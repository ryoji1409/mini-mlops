"""テスト用のデータを作る（ホストで実行する。Java の無いホストでも動く）。

Spark を使うテストはコンテナの中で動かすが、コンテナには MCAP の生成器も Ray 版の変換器も入っていない。
そこで、ホストで次の 2 つを作り、コンテナにはディレクトリとして渡す（環境変数 SPARK_CONVERTER_FIXTURES）:

    <出力>/raw/          生成器の正常なセッション 2 本 + gnss の無いセッション 1 本 + 壊れたセッション 1 本（raw ゾーンと同じ並び）
    <出力>/ray-derived/  上の raw を Ray 版の変換器（apps/converter）で変換した結果（照合の正解）

使い方:
    uv run python tests/make_fixtures.py <出力ディレクトリ>
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

APP_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = APP_DIR.parents[1]
GENERATOR_DIR = REPO_ROOT / "apps" / "mcap-generator"
CONVERTER_DIR = REPO_ROOT / "apps" / "converter"
BROKEN_SCRIPT = REPO_ROOT / "scripts" / "lib" / "make_broken_session.py"
# gnss のトピックを抜いたセッション（あるデータセットが無いセッションの扱いを確かめる）
NO_GNSS_DEVICE = "dev-902"
NO_GNSS_DATE = "2026-11-01"
NO_GNSS_SESSION = f"{NO_GNSS_DEVICE}-20261101T000000Z"


def _uv() -> str:
    uv = shutil.which("uv")
    if uv is None:
        raise RuntimeError("uv が見つかりません（生成器・Ray 版の変換器を呼ぶのに使う）")
    return uv


def _without_topic(data: bytes, topic: str) -> bytes:
    """MCAP から 1 つのトピックを抜いて書き直す（スキーマ・チャンネル・メッセージをそのまま写す）。"""
    from mcap.reader import make_reader
    from mcap.writer import Writer

    buf = io.BytesIO()
    writer = Writer(buf)
    writer.start()
    schema_ids: dict[int, int] = {}
    channel_ids: dict[int, int] = {}
    for schema, channel, message in make_reader(io.BytesIO(data)).iter_messages():
        if channel.topic == topic:
            continue
        if schema.id not in schema_ids:
            schema_ids[schema.id] = writer.register_schema(schema.name, schema.encoding, schema.data)
        if channel.id not in channel_ids:
            channel_ids[channel.id] = writer.register_channel(channel.topic, channel.message_encoding, schema_ids[schema.id])
        writer.add_message(channel_ids[channel.id], message.log_time, message.data, message.publish_time, message.sequence)
    writer.finish()
    return buf.getvalue()


def make_no_gnss_session(src_dir: Path, raw: Path) -> None:
    """正常なセッションから /gnss を抜いた、別のセッションを作る（metadata.json も合わせる）。"""
    meta = json.loads((src_dir / "metadata.json").read_text())
    data = _without_topic((src_dir / meta["file"]["name"]).read_bytes(), "/gnss")
    dst = raw / f"device={NO_GNSS_DEVICE}" / f"date={NO_GNSS_DATE}" / f"session_id={NO_GNSS_SESSION}"
    dst.mkdir(parents=True)
    name = f"{NO_GNSS_SESSION}.mcap"
    (dst / name).write_bytes(data)
    meta.update(device_id=NO_GNSS_DEVICE, session_id=NO_GNSS_SESSION)
    meta["topics"] = [t for t in meta["topics"] if t["topic"] != "/gnss"]
    meta["file"].update(name=name, size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    meta["note"] = "テスト用: /gnss のトピックを抜いたセッション"
    (dst / "metadata.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2) + "\n")


def make_raw(out: Path) -> Path:
    """生成器で正常なセッション 2 本（各 3〜4 秒）を作り、壊れたセッションを 1 本足す。変換器のテストと同じ条件。"""
    raw = out / "raw"
    if raw.exists():
        return raw
    tmp = out / "raw.tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    subprocess.run(
        [_uv(), "run", "--project", str(GENERATOR_DIR), "mcap-generate",
         "--devices", "1", "--sessions-per-device", "2", "--min-duration", "3", "--max-duration", "4",
         "--seed", "7", "--out", str(tmp)],
        check=True,
    )
    first = next(p.parent for p in sorted(tmp.rglob("metadata.json")))
    make_no_gnss_session(first, tmp)
    subprocess.run([sys.executable, "-I", str(BROKEN_SCRIPT), str(first), str(tmp)], check=True)
    tmp.rename(raw)  # 作り終えてから正式な名前にする（途中で止まっても、半端なものを使わない）
    return raw


def make_ray_derived(raw: Path, out: Path) -> Path:
    """Ray 版の変換器（apps/converter）で raw を変換した結果を作る（照合の正解）。"""
    derived = out / "ray-derived"
    if derived.exists():
        return derived
    tmp = out / "ray-derived.tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    # Ray 版はフェーズ 7 から telemetry を Iceberg の表に書く。照合に使うのは frames（Parquet）だけなので、
    # 表のカタログは使い捨ての SQLite（作業用のディレクトリの中）にする
    iceberg = out / "ray-iceberg"
    shutil.rmtree(iceberg, ignore_errors=True)
    iceberg.mkdir()
    env = {
        **os.environ,
        "RAW_URI": str(raw),
        "DERIVED_URI": str(tmp),
        "PYICEBERG_CATALOG__MINI_MLOPS__TYPE": "sql",
        "PYICEBERG_CATALOG__MINI_MLOPS__URI": f"sqlite:///{iceberg}/catalog.db",
        "PYICEBERG_CATALOG__MINI_MLOPS__WAREHOUSE": f"file://{iceberg}",
    }
    # Ray は uv で動かすとき「作業ディレクトリ = プロジェクト」であることを求めるので、cwd を変換器のディレクトリにする
    subprocess.run([_uv(), "run", "converter", "convert"], check=True, env=env, cwd=CONVERTER_DIR)
    tmp.rename(derived)
    return derived


if __name__ == "__main__":
    target = Path(sys.argv[1]).resolve()
    target.mkdir(parents=True, exist_ok=True)
    make_ray_derived(make_raw(target), target)
    print(target)
