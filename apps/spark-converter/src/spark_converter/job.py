"""Spark を使った変換の全体の流れ（convert コマンドの本体）。

1. 未処理のセッションを探す（discover。driver の上で、Hadoop FileSystem API で小さなファイルを読む）
2. 未処理のセッションの MCAP だけを binaryFile で読む（1 ファイル = 1 行、content 列にファイルの中身）
3. 検査のパス（executor）: 1 ファイルずつ、事前チェック → メッセージの取り出し → 件数の照合 → 変換を試す。
   結果（合格 / 隔離 / 失敗、データセットごとの行数）だけを driver に集める
   - 事前チェックで不合格、または変換で例外 … 入力の問題なので隔離（Ray 版と同じ）
   - 件数が metadata.json と合わない … 処理側の問題なので隔離せず failed（次回やり直す）
4. データセット（imu / gnss / frames_front）ごとに、合格したセッションを変換して DataFrame にし、Parquet で書く
   - 1 回で 3 種類の表を作れない（Spark の DataFrame は 1 つのスキーマしか持てない）ので、
     データセットごとに読み込み済みのファイル（persist）から変換し直す。デコードは 3 回になるが、読み込みは 1 回
5. セッションごとにマニフェストを書く（Ray 版と同じ「マニフェスト = 完了の印」。書き込みが全部終わってから）

Ray 版との違い:
- 出力ファイルの名前は Spark が付ける（part-<連番>-<UUID>.parquet）。パーティションの名前は device / date / session
- 書き込みは「そのセッションの古い出力を消してから追記」。クラスタでは S3A の magic committer（一時ディレクトリを経由しない
  S3 用の書き込み方。設定は SparkApplication の sparkConf）を使うので、Spark の dynamic overwrite は使えない
  （Spark の partitionBy は、切った列をファイルから抜くので、ファイルの列 device_id / session_id の写しで切る）
- timestamp 列はマイクロ秒（Spark はナノ秒の時刻を持てない）。ナノ秒の値は log_time_ns 列に残る
"""

from __future__ import annotations

import logging
import pickle
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
from pyspark import StorageLevel
from pyspark.broadcast import Broadcast
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.pandas.types import from_arrow_schema, to_arrow_schema
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from converter.layout import DATASETS, DatasetSpec, SessionRef, manifest_key, quarantine_key
from converter.preflight import PreflightError, TopicSchema
from converter.session import build_tables, count_topics
from converter.transform import BUILDERS
from spark_converter import SPARK_CONVERTER_VERSION
from spark_converter.discover import find_pending
from spark_converter.hstore import HadoopStore
from spark_converter.mcapio import messages_table, preflight_bytes
from spark_converter.records import build_manifest, build_quarantine

log = logging.getLogger(__name__)

# パーティションの列（ファイルの列 device_id / date / session_id の写し）
PARTITION_COLUMNS = ("device", "date", "session")
# 検査のパスが返す 1 行（1 セッション）
CHECK_SCHEMA = StructType(
    [
        StructField("mcap_key", StringType()),
        StructField("status", StringType()),  # ok / quarantined / failed
        StructField("stage", StringType()),  # 隔離したときの段階（preflight / convert）
        StructField("error", StringType()),
        StructField("result", StringType()),  # ok のとき: pickle したスキーマと件数の 16 進文字列
        StructField("batch_rows", IntegerType()),  # このファイルと一緒に Python に渡されたファイルの数（メモリの確認用）
    ]
)


@dataclass
class ConvertReport:
    """convert コマンドの結果（最後に JSON でログに出す）。"""

    converted: list[str] = field(default_factory=list)
    skipped: dict[str, str] = field(default_factory=dict)  # session_id → converted / quarantined
    quarantined: dict[str, str] = field(default_factory=dict)  # session_id → 段階とエラー（入力の問題）
    failed: dict[str, str] = field(default_factory=dict)  # session_id → エラー（処理側の問題。次回やり直す）
    max_files_per_batch: int = 0  # Arrow の 1 回分で Python に渡したファイルの数の最大（1 のはず）

    def summary(self) -> dict[str, Any]:
        return {
            "converted": len(self.converted),
            "skipped": len(self.skipped),
            "quarantined": self.quarantined,
            "failed": self.failed,
            "max_files_per_batch": self.max_files_per_batch,
        }


@dataclass(frozen=True)
class _Checked:
    """検査に合格したセッションの情報（driver → executor に broadcast する）。"""

    ref: SessionRef
    schemas: dict[str, TopicSchema]
    topic_counts: dict[str, int]
    rows: dict[str, int]  # データセット名 → 行数


def _mcap_key(path: str) -> str:
    """binaryFile の path 列（例 s3a://raw/device=…/x.mcap、file:/tmp/raw/device=…/x.mcap）→ raw の中の相対パス。"""
    return path[path.index("/device=") + 1 :]


# ---- executor の上で動く関数（SparkSession は使えない。引数はすべて pickle されて送られる） ----


def _check_one(ref: SessionRef, data: bytes) -> dict[str, Any]:
    """1 セッションの検査。結果を CHECK_SCHEMA の 1 行（dict）で返す。例外は投げない。"""
    row = {"mcap_key": ref.mcap_key, "status": "ok", "stage": None, "error": None, "result": None}
    try:
        schemas = preflight_bytes(ref, data)
    except PreflightError as e:
        return {**row, "status": "quarantined", "stage": "preflight", "error": f"PreflightError: {e}"}
    try:
        messages = messages_table(data)
        counts = count_topics(messages)
        if counts != ref.expected():
            return {**row, "status": "failed", "error": f"受け取ったメッセージ数が metadata.json と違います（実際 {counts} / 期待 {ref.expected()}）"}
        tables = build_tables(ref, schemas, messages)
    except Exception as e:  # noqa: BLE001  デコード・変換の例外は入力の問題として隔離する（Ray 版と同じ）
        return {**row, "status": "quarantined", "stage": "convert", "error": f"{type(e).__name__}: {e}"}
    rows = {name: t.num_rows for name, t in tables.items()}
    return {**row, "result": pickle.dumps((schemas, counts, rows)).hex()}


def _check_batches(refs: dict[str, SessionRef], arrow_schema: pa.Schema):
    def run(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        for batch in batches:
            out = []
            for path, content in zip(batch.column("path").to_pylist(), batch.column("content").to_pylist(), strict=True):
                out.append({**_check_one(refs[_mcap_key(path)], content), "batch_rows": batch.num_rows})
            yield pa.RecordBatch.from_pylist(out, schema=arrow_schema)

    return run


def _dataset_batches(spec: DatasetSpec, shared: Broadcast, arrow_schema: pa.Schema):
    """合格したセッションの、あるデータセットの表を返す関数（mapInArrow 用）。shared は broadcast した {mcap_key: _Checked}。"""

    def run(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        checked: dict[str, _Checked] = shared.value  # executor の上で、broadcast された値を取り出す
        for batch in batches:
            for path, content in zip(batch.column("path").to_pylist(), batch.column("content").to_pylist(), strict=True):
                c = checked.get(_mcap_key(path))
                if c is None:
                    continue  # 検査で不合格だったセッション
                table = build_tables(c.ref, c.schemas, messages_table(content)).get(spec.name)
                if table is None:
                    continue  # このセッションにはこのトピックが無い
                n = table.num_rows
                table = table.append_column("device", pa.array([c.ref.device_id] * n, pa.string()))
                table = table.append_column("date", pa.array([c.ref.date] * n, pa.string()))
                table = table.append_column("session", pa.array([c.ref.session_id] * n, pa.string()))
                # Spark の型に合わせる（timestamp はナノ秒 → マイクロ秒。safe=True なので、端数が落ちるならエラーになる）
                yield from table.cast(arrow_schema, safe=True).to_batches()

    return run


# ---- driver の上の処理 ----


def _arrow_schema(spark: SparkSession, schema: StructType) -> pa.Schema:
    """mapInArrow が返すべき Arrow の型。Spark の設定（時刻の型・大きな文字列 / バイト列の型）に合わせて driver で決める。"""
    large = spark.conf.get("spark.sql.execution.arrow.useLargeVarTypes", "false") == "true"
    return to_arrow_schema(schema, timezone="UTC", prefers_large_types=large)


def _spark_schema(spec: DatasetSpec) -> StructType:
    """データセットの Spark のスキーマ（変換器の列 + パーティションの列）。変換器の関数に空の入力を渡して型を得る。"""
    dummy = SessionRef("d", "2000-01-01", "s", "", "", "", 0, "", ())
    fields = list(from_arrow_schema(BUILDERS[spec.name](dummy, [], []).schema).fields)
    fields += [StructField(c, StringType(), nullable=False) for c in PARTITION_COLUMNS]
    return StructType(fields)


def _check_all(spark: SparkSession, files: DataFrame, refs: dict[str, SessionRef]) -> list[dict[str, Any]]:
    run = _check_batches(refs, _arrow_schema(spark, CHECK_SCHEMA))
    return [r.asDict() for r in files.mapInArrow(run, CHECK_SCHEMA).collect()]


def _partition_dir(spec: DatasetSpec, ref: SessionRef) -> str:
    return f"{spec.prefix}/device={ref.device_id}/date={ref.date}/session={ref.session_id}"


def _write_datasets(spark: SparkSession, files: DataFrame, out: HadoopStore, checked: dict[str, _Checked]) -> None:
    """データセットごとに変換して Parquet で書く。"""
    shared = spark.sparkContext.broadcast(checked)  # 全 executor に 1 回だけ送る
    # 時刻は標準の TIMESTAMP(MICROS) で書く。Spark の既定は INT96 という古い形式で、
    # pyarrow・DuckDB などがナノ秒・時差なしとして読むため、型がずれる（データの形式の決めごとなので、環境の設定ではなくコードで決める）
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    for spec in DATASETS.values():
        schema = _spark_schema(spec)
        df = files.mapInArrow(_dataset_batches(spec, shared, _arrow_schema(spark, schema)), schema)
        (
            # シャッフル（repartition）はしない。1 ファイル = 1 行 = 1 セッションなので、1 セッションの行はもともと
            # 1 つのタスクから出てきて、1 ファイルになる（JPEG の列をもう一度ネットワークとメモリに載せずに済む）
            df.sortWithinPartitions(*PARTITION_COLUMNS, "log_time_ns")  # 行の順番を決めて、何度やっても同じ中身にする
            # 追記で書く。このセッションの古い出力は書く前に消してある（run_convert）。
            # dynamic overwrite は使わない: S3 用の書き込み方（S3A の magic committer）が受け付けないため
            .write.mode("append")
            .option("compression", "zstd")
            .partitionBy(*PARTITION_COLUMNS)
            .parquet(out.uri_of(spec.prefix))
        )
        log.info("%s を書きました（%s）", spec.name, out.uri_of(spec.prefix))


def _write_manifest(out: HadoopStore, raw_uri: str, c: _Checked, image: str | None) -> None:
    outputs: dict[str, dict[str, Any]] = {}
    for spec in DATASETS.values():
        sizes = out.file_sizes(_partition_dir(spec, c.ref), suffix=".parquet")
        # 行数は検査のパスで数えた値（ファイルごとの行数は持たない。Spark が何ファイルに分けたかに依らない）
        outputs[spec.name] = {
            "rows": c.rows.get(spec.name, 0),
            "files": [{"path": out.uri_of(rel), "size_bytes": n} for rel, n in sorted(sizes.items())],
        }
    ignored = {t: n for t, n in c.topic_counts.items() if t not in DATASETS}
    manifest = build_manifest(raw_uri, c.ref, SPARK_CONVERTER_VERSION, image, outputs, c.topic_counts, ignored)
    out.write_json(manifest_key(c.ref.session_id), manifest)
    out.delete(quarantine_key(c.ref.session_id))  # 以前隔離されていたが、今回は変換できた場合


# MCAP は 1 行が 1 ファイル丸ごと（数 MB〜）なので、Arrow の 1 回分（既定 10000 行）に何ファイルも入ると、
# executor の Python（memoryOverhead の範囲）のメモリが溢れる。1 回に 1 ファイルずつ渡す
_ARROW_BATCH_KEY = "spark.sql.execution.arrow.maxRecordsPerBatch"


def run_convert(
    spark: SparkSession,
    raw_uri: str,
    out_uri: str,
    *,
    force: bool = False,
    device_ids: set[str] | None = None,
    image: str | None = None,
) -> ConvertReport:
    """未処理のセッションを変換して out_uri に書く。"""
    raw, out = HadoopStore(spark, raw_uri), HadoopStore(spark, out_uri)
    report = ConvertReport()
    pending, states = find_pending(raw, out, SPARK_CONVERTER_VERSION, force, device_ids)
    report.skipped = {sid: s for sid, s in states.items() if sid not in {r.session_id for r in pending}}
    if not pending:
        log.info("変換するセッションはありません")
        return report

    refs = {r.mcap_key: r for r in pending}
    previous = spark.conf.get(_ARROW_BATCH_KEY, None)
    spark.conf.set(_ARROW_BATCH_KEY, "1")
    # 読むのは未処理のセッションの MCAP だけ（パスの一覧を渡す。ディレクトリ全体は読まない）
    files = spark.read.format("binaryFile").load([raw.uri_of(k) for k in sorted(refs)]).select("path", "content")
    files = files.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        checked: dict[str, _Checked] = {}
        rows = _check_all(spark, files, refs)
        report.max_files_per_batch = max(r["batch_rows"] for r in rows)
        for row in rows:
            ref = refs[row["mcap_key"]]
            if row["status"] == "ok":
                schemas, counts, rows = pickle.loads(bytes.fromhex(row["result"]))
                checked[ref.mcap_key] = _Checked(ref, schemas, counts, rows)
            elif row["status"] == "quarantined":
                log.warning("%s: 隔離します（%s）: %s", ref.session_id, row["stage"], row["error"])
                out.write_json(quarantine_key(ref.session_id), build_quarantine(raw_uri, ref, SPARK_CONVERTER_VERSION, image, row["stage"], row["error"]))
                report.quarantined[ref.session_id] = f"{row['stage']}: {row['error']}"
            else:
                log.error("%s: 失敗（隔離しない。次回やり直す）: %s", ref.session_id, row["error"])
                report.failed[ref.session_id] = row["error"]
        if checked:
            # 書く前に、マニフェストと、このセッションの全データセットの古い出力を消す
            # （今回は無いデータセットの古いファイルが残らないように。マニフェストが無い間は「未処理」と判定される）
            for c in checked.values():
                out.delete(manifest_key(c.ref.session_id))
                for spec in DATASETS.values():
                    out.delete(_partition_dir(spec, c.ref), recursive=True)
            _write_datasets(spark, files, out, checked)
            for c in checked.values():
                _write_manifest(out, raw_uri, c, image)
                report.converted.append(c.ref.session_id)
                log.info("%s: 変換しました %s", c.ref.session_id, c.rows)
    finally:
        files.unpersist()
        # 呼び出し側の設定に戻す（同じ SparkSession で別の処理をするときに影響させない）
        if previous is None:
            spark.conf.unset(_ARROW_BATCH_KEY)
        else:
            spark.conf.set(_ARROW_BATCH_KEY, previous)
    return report
