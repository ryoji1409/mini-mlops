"""Spark を使う部分のテスト。Java が要るので、コンテナの中で動かす（README の「動作確認」）。"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
if shutil.which("java") is None and not Path("/opt/java").exists():
    pytest.skip("Java が無いので Spark のテストは動かせません（コンテナの中で動かす）", allow_module_level=True)

from pyspark.sql import SparkSession  # noqa: E402

from converter.layout import manifest_key  # noqa: E402
from spark_converter.discover import find_pending  # noqa: E402
from spark_converter.hstore import HadoopStore  # noqa: E402

BROKEN_SESSION = "dev-901-20261101T000000Z"
NO_GNSS_SESSION = "dev-902-20261101T000000Z"  # make_fixtures.py が作る、/gnss の無いセッション


def _uri(path: Path) -> str:
    """ローカルのディレクトリの URI。Path.as_uri() は日本語を %xx にするが、Hadoop は %xx を戻さずにそのまま
    ディレクトリ名にしてしまう（テストの名前が日本語なので、tmp_path に日本語が入る）。そこで、そのままの文字で渡す。"""
    return f"file://{path}"


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("spark-converter-test")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_HadoopStoreで読み書き一覧削除(spark: SparkSession, tmp_path: Path) -> None:
    store = HadoopStore(spark, _uri(tmp_path))
    store.write_json("a/b/x.json", {"k": 1})
    store.write_bytes("a/c.bin", b"\x00\x01")
    assert store.exists("a/b/x.json") and not store.exists("a/none.json")
    assert store.read_json("a/b/x.json") == {"k": 1} and store.read_json("a/none.json") is None
    assert store.list_files("a") == ["a/b/x.json", "a/c.bin"]
    assert store.list_files("a", suffix=".json") == ["a/b/x.json"]
    assert store.list_files("missing") == []
    store.delete("a/b", recursive=True)
    assert store.list_files("a") == ["a/c.bin"]
    assert store.uri_of("a/c.bin").endswith("/a/c.bin")


def test_未処理の判定(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    raw, out = HadoopStore(spark, _uri(raw_dir)), HadoopStore(spark, _uri(tmp_path))
    pending, states = find_pending(raw, out, "0.1.0")
    assert len(pending) == 4 and set(states.values()) == {"pending"}

    # 同じ sha256・同じ版のマニフェストがあれば変換済み、版が違えば未処理
    ref = next(r for r in pending if r.session_id != BROKEN_SESSION)
    out.write_json(manifest_key(ref.session_id), {"input": {"sha256": ref.input_sha256}, "converter": {"version": "0.1.0"}})
    pending, states = find_pending(raw, out, "0.1.0")
    assert states[ref.session_id] == "converted" and len(pending) == 3
    assert len(find_pending(raw, out, "0.2.0")[0]) == 4
    # force なら全部
    _, forced = find_pending(raw, out, "0.1.0", force=True)
    assert forced[ref.session_id] == "forced(converted)"
    # デバイスで絞る
    assert {r.device_id for r in find_pending(raw, out, "0.1.0", device_ids={"dev-901"})[0]} == {"dev-901"}


# ---- 変換（job.run_convert） ----

from converter.layout import quarantine_key  # noqa: E402
from spark_converter.job import run_convert  # noqa: E402

DATASET_PREFIXES = {"imu": "telemetry/imu", "gnss": "telemetry/gnss", "frames_front": "frames/front"}
TOPICS = {"imu": "/imu", "gnss": "/gnss", "frames_front": "/camera/front/image_compressed"}


def _metadata(raw_dir: Path) -> dict[str, dict]:
    """session_id → metadata.json の中身（正常なセッションだけ）。"""
    out = {}
    for p in raw_dir.rglob("metadata.json"):
        meta = json.loads(p.read_text())
        if meta["session_id"] != BROKEN_SESSION:
            out[meta["session_id"]] = meta
    return out


def _count(meta: dict, topic: str) -> int:
    """metadata.json のトピックのメッセージ数（トピックが無ければ 0）。"""
    return next((t["message_count"] for t in meta["topics"] if t["topic"] == topic), 0)


def test_変換して行数がmetadataと一致(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    report = run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    metas = _metadata(raw_dir)
    assert sorted(report.converted) == sorted(metas)
    out = HadoopStore(spark, _uri(tmp_path))
    for name, prefix in DATASET_PREFIXES.items():
        df = spark.read.parquet(out.uri_of(prefix))
        for session_id, meta in metas.items():
            expected = _count(meta, TOPICS[name])
            assert df.where(df.session_id == session_id).count() == expected, (name, session_id)
    for session_id in metas:
        manifest = out.read_json(manifest_key(session_id))
        assert manifest["status"] == "converted" and manifest["converter"]["version"]
        assert all(f["path"].endswith(".parquet") for files in manifest["outputs"].values() for f in files["files"])


def test_壊れたセッションだけ隔離(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    report = run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    assert list(report.quarantined) == [BROKEN_SESSION] and len(report.converted) == 3 and not report.failed
    record = HadoopStore(spark, _uri(tmp_path)).read_json(quarantine_key(BROKEN_SESSION))
    assert record["status"] == "quarantined" and record["stage"] == "preflight"


def test_再実行は読まずにスキップ(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    again = run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    assert again.converted == [] and len(again.skipped) == 4
    assert sorted(again.skipped.values()) == ["converted", "converted", "converted", "quarantined"]


def test_欠けたデータセットの古いファイルは消える(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    """前回はあったが今回は無いデータセットの出力が、作り直したときに残らないこと。

    今回も書くパーティションは Spark の dynamic overwrite が置き換えるが、今回 1 行も無いデータセットの
    パーティションには Spark は触らない。gnss の無いセッションに、前の版で書かれた gnss の出力があった状況を作る。
    """
    run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    out = HadoopStore(spark, _uri(tmp_path))
    stale = f"telemetry/gnss/device=dev-902/date=2026-11-01/session={NO_GNSS_SESSION}/part-zzz-stale.parquet"
    out.write_bytes(stale, b"stale")
    run_convert(spark, _uri(raw_dir), _uri(tmp_path), force=True)
    assert not out.exists(stale)
    assert spark.read.parquet(out.uri_of("telemetry/gnss")).count() == sum(_count(m, "/gnss") for m in _metadata(raw_dir).values())


# ---- Ray 版との照合（compare） ----

from spark_converter.compare import compare  # noqa: E402


def test_Ray版と行数も中身も一致(spark: SparkSession, raw_dir: Path, ray_derived_dir: Path, tmp_path: Path) -> None:
    run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    diffs = compare(spark, _uri(ray_derived_dir), _uri(tmp_path))
    # 既定は frames だけ（Ray 版の telemetry はフェーズ 7 から Iceberg の表にあり、Parquet には無い）。変換できた 3 セッション
    converted = set(_metadata(raw_dir))
    assert {(d.session_id, d.dataset) for d in diffs} == {(s, "frames_front") for s in converted}
    assert all(d.ok for d in diffs), [d for d in diffs if not d.ok]
    assert all(d.ray_rows > 0 for d in diffs)


def test_中身が違えば見つかる(spark: SparkSession, raw_dir: Path, ray_derived_dir: Path, tmp_path: Path) -> None:
    import pyarrow.parquet as pq

    run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    out = HadoopStore(spark, _uri(tmp_path))
    rel = out.list_files("frames/front", suffix=".parquet")[0]
    target = tmp_path / rel
    table = pq.ParquetFile(target).read()
    pq.write_table(table.slice(0, table.num_rows - 1), target)  # 1 行落とす
    # ローカルのファイルシステムでは Hadoop が .crc（チェックサム）で書き換えを見つけて読めなくなるので、消しておく
    (target.parent / f".{target.name}.crc").unlink(missing_ok=True)
    session = rel.split("session=")[1].split("/")[0]

    bad = [d for d in compare(spark, _uri(ray_derived_dir), _uri(tmp_path)) if not d.ok]
    assert [(d.session_id, d.dataset) for d in bad] == [(session, "frames_front")]
    assert bad[0].spark_rows == bad[0].ray_rows - 1


def test_timestampは標準のマイクロ秒の型で書く(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    """Spark の既定（INT96 という古い形式）だと、他のツール（pyarrow・DuckDB）がナノ秒として読み、型がずれる。"""
    import pyarrow as pa
    import pyarrow.parquet as pq

    run_convert(spark, _uri(raw_dir), _uri(tmp_path))
    rel = HadoopStore(spark, _uri(tmp_path)).list_files("telemetry/imu", suffix=".parquet")[0]
    assert pq.ParquetFile(tmp_path / rel).schema_arrow.field("timestamp").type == pa.timestamp("us", tz="UTC")


# ---- コマンド（cli） ----

from spark_converter.cli import main  # noqa: E402


def test_コマンドで変換して照合できる(spark: SparkSession, raw_dir: Path, ray_derived_dir: Path, tmp_path: Path) -> None:
    out = tmp_path / "out"
    summary = tmp_path / "summary.json"
    assert main(["convert", "--raw", _uri(raw_dir), "--out", _uri(out), "--summary-file", str(summary)]) == 0
    assert json.loads(summary.read_text())["converted"] == 3
    assert main(["compare", "--ray", _uri(ray_derived_dir), "--spark", _uri(out), "--fail-on-diff"]) == 0
    # 存在しないデバイスの指定はエラー（終了コード 1。Ray 版と同じ）
    assert main(["convert", "--raw", _uri(raw_dir), "--out", _uri(out), "--device-id", "dev-999"]) == 1


def test_MCAPは1ファイルずつPythonに渡す(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    """MCAP は 1 行が大きい（1 ファイル丸ごと）ので、Arrow の 1 回分に何ファイルも入ると executor の Python のメモリが溢れる。
    呼び出し側の設定（既定は 1 回 10000 行）に依らず、1 回に 1 ファイルずつ渡すこと。呼び出し側の設定は元に戻すこと。"""
    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")
    spark.conf.set("spark.sql.files.maxPartitionBytes", str(1 << 30))  # 全ファイルを 1 つのパーティションに入れる
    try:
        report = run_convert(spark, _uri(raw_dir), _uri(tmp_path))
        assert report.max_files_per_batch == 1
        assert spark.conf.get("spark.sql.execution.arrow.maxRecordsPerBatch") == "10000"
    finally:
        spark.conf.unset("spark.sql.execution.arrow.maxRecordsPerBatch")
        spark.conf.unset("spark.sql.files.maxPartitionBytes")


def test_S3用のcommitterの設定でも書ける(spark: SparkSession, raw_dir: Path, tmp_path: Path) -> None:
    """クラスタでは、一時ディレクトリを経由しない S3 用の書き込み方（PathOutputCommitProtocol + S3A の magic committer）を使う。
    この仕組みは Spark の dynamic overwrite を受け付けないので、それに頼らずに書けること（古い出力は自分で消してから追記）。"""
    keys = {
        "spark.sql.sources.commitProtocolClass": "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol",
        "spark.sql.parquet.output.committer.class": "org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter",
    }
    for k, v in keys.items():
        spark.conf.set(k, v)
    try:
        report = run_convert(spark, _uri(raw_dir), _uri(tmp_path))
        assert len(report.converted) == 3
        # 作り直しても行が増えない（追記の前に古い出力を消している）
        run_convert(spark, _uri(raw_dir), _uri(tmp_path), force=True)
        imu = spark.read.parquet(_uri(tmp_path) + "/telemetry/imu").count()
        assert imu == sum(_count(m, "/imu") for m in _metadata(raw_dir).values())
    finally:
        for k in keys:
            spark.conf.unset(k)
