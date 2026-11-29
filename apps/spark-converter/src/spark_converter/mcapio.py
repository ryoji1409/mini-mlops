"""MCAP のバイト列を読む（Spark を使わない部分）。

Spark の binaryFile は、ファイルの中身を丸ごと 1 行（content 列のバイト列）として渡してくる。
そこで、ファイルシステムではなくメモリ上のバイト列から、事前チェックとメッセージの取り出しを行う。

- 事前チェックの判定（件数・型）は、Ray 版の変換器（converter.preflight）の関数をそのまま使う
- メッセージの表の列名は Ray Data の read_mcap と同じ（topic / log_time / sequence / data）にする。
  こうすると、変換器の build_tables（デコード → 列の作成）にそのまま渡せる

注意: binaryFile は 1 ファイルを 1 行として読むので、1 ファイル 2GB を超える MCAP は読めない（Spark の制限）。
"""

from __future__ import annotations

import hashlib
import io

import pyarrow as pa
from mcap.reader import make_reader

from converter.layout import SessionRef
from converter.preflight import PreflightError, TopicSchema, _check_counts, _check_schemas

# メッセージの表の列（Ray Data の read_mcap と同じ名前・型）
MESSAGES_SCHEMA = pa.schema(
    [
        ("topic", pa.string()),
        ("log_time", pa.uint64()),
        ("sequence", pa.uint32()),
        ("data", pa.binary()),
    ]
)


def _check_size_and_sha256(ref: SessionRef, data: bytes) -> None:
    """サイズと sha256 が metadata.json の値と一致するか（転送中の破損・取り違えの検出）。"""
    if len(data) != ref.input_size:
        raise PreflightError(f"サイズが metadata.json と違います（実際 {len(data)} / 期待 {ref.input_size}）")
    if hashlib.sha256(data).hexdigest() != ref.input_sha256:
        raise PreflightError("sha256 が metadata.json と違います（ファイルが壊れているか、別のファイルです）")


def _read_schemas_and_counts(data: bytes) -> tuple[dict[str, TopicSchema], dict[str, int]]:
    """MCAP の summary から、トピックごとのスキーマとメッセージ数を読む（converter.preflight と同じ読み方）。"""
    try:
        summary = make_reader(io.BytesIO(data)).get_summary()
    except Exception as e:  # noqa: BLE001  途中で切れたファイルは、mcap のどの例外になるか決まっていない
        raise PreflightError(f"MCAP の summary が読めません（{type(e).__name__}: {e}）") from e
    if summary is None:
        raise PreflightError("MCAP に summary がありません（書き込みが途中で止まったファイルの可能性）")
    if summary.statistics is None:
        raise PreflightError("MCAP の summary に統計（Statistics）がありません")
    schemas: dict[str, TopicSchema] = {}
    counts: dict[str, int] = {}
    for channel_id, channel in summary.channels.items():
        schema = summary.schemas.get(channel.schema_id)
        if schema is not None:
            schemas[channel.topic] = TopicSchema(schema.name, schema.encoding, schema.data, channel.message_encoding)
        counts[channel.topic] = counts.get(channel.topic, 0) + summary.statistics.channel_message_counts.get(channel_id, 0)
    return schemas, counts


def preflight_bytes(ref: SessionRef, data: bytes) -> dict[str, TopicSchema]:
    """1 セッション分の事前チェック。合格ならトピック → スキーマを返し、不合格なら PreflightError を投げる。"""
    _check_size_and_sha256(ref, data)
    schemas, counts = _read_schemas_and_counts(data)
    _check_counts(ref, counts)
    _check_schemas(schemas)
    return schemas


def messages_table(data: bytes) -> pa.Table:
    """MCAP の全メッセージを、read_mcap と同じ列の表にする（並べ替えは build_tables の中で行う）。"""
    topics: list[str] = []
    log_times: list[int] = []
    sequences: list[int] = []
    payloads: list[bytes] = []
    for _schema, channel, message in make_reader(io.BytesIO(data)).iter_messages():
        topics.append(channel.topic)
        log_times.append(message.log_time)
        sequences.append(message.sequence)
        payloads.append(message.data)
    return pa.table([topics, log_times, sequences, payloads], schema=MESSAGES_SCHEMA)
