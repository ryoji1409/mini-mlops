"""棚卸しライブラリ（lake_inventory）のテスト。ローカルのディレクトリを S3 のバケットに見立てて動かす。"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from lake_inventory import (
    dataset_key,
    iceberg_tables,
    list_files,
    open_zone,
    parquet_summary,
    preview,
    raw_sessions,
    summarize,
)


def _write_parquet(path: Path, n: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"x": list(range(n)), "s": [f"v{i}" for i in range(n)]}), path)


# --- dataset_key: ファイルの相対パス → 「データセット」の名前 ---


def test_dataset_key_stops_at_hive_partition() -> None:
    assert dataset_key("frames/front/device=d1/date=2026-11-04/session_id=s1/part-00000.parquet") == "frames/front"


def test_dataset_key_file_directly_under_dataset_dir() -> None:
    assert dataset_key("tags/segments.parquet") == "tags"


def test_dataset_key_partition_at_top_is_root() -> None:
    # raw は最上位からパーティションが始まる
    assert dataset_key("device=d1/date=2026-11-04/session_id=s1/metadata.json") == "."


def test_dataset_key_file_at_top_is_root() -> None:
    assert dataset_key("README.txt") == "."


def test_dataset_key_collapses_iceberg_table() -> None:
    roots = ["iceberg/telemetry/imu"]
    assert dataset_key("iceberg/telemetry/imu/data/session_id=s1/a.parquet", roots) == "iceberg/telemetry/imu (Iceberg)"
    assert dataset_key("iceberg/telemetry/imu/metadata/00001-x.metadata.json", roots) == "iceberg/telemetry/imu (Iceberg)"
    # 名前の前方一致だけで判定しない（imu2 は imu の表ではない）
    assert dataset_key("iceberg/telemetry/imu2/x.parquet", roots) == "iceberg/telemetry/imu2"


# --- list_files / summarize ---


def test_list_files_and_summarize(tmp_path: Path) -> None:
    _write_parquet(tmp_path / "frames/front/device=d1/date=2026-11-04/session_id=s1/part-00000.parquet", 3)
    _write_parquet(tmp_path / "frames/front/device=d1/date=2026-11-04/session_id=s2/part-00000.parquet", 4)
    (tmp_path / "_manifests").mkdir()
    (tmp_path / "_manifests/s1.json").write_text("{}")

    zone = open_zone(str(tmp_path))
    files = list_files(zone)
    assert sorted(f.rel for f in files) == [
        "_manifests/s1.json",
        "frames/front/device=d1/date=2026-11-04/session_id=s1/part-00000.parquet",
        "frames/front/device=d1/date=2026-11-04/session_id=s2/part-00000.parquet",
    ]

    df = summarize(files).set_index("dataset")
    assert df.loc["frames/front", "files"] == 2
    assert df.loc["frames/front", "extensions"] == ".parquet"
    assert df.loc["frames/front", "sessions"] == 2
    assert df.loc["_manifests", "files"] == 1
    assert df.loc["frames/front", "bytes"] == sum(f.size for f in files if f.rel.startswith("frames/"))


def test_list_files_missing_root_is_empty(tmp_path: Path) -> None:
    assert list_files(open_zone(str(tmp_path / "nope"))) == []


# --- parquet_summary / preview ---


def test_parquet_summary_counts_rows_from_footers(tmp_path: Path) -> None:
    _write_parquet(tmp_path / "tags/a.parquet", 3)
    _write_parquet(tmp_path / "tags/b.parquet", 5)
    zone = open_zone(str(tmp_path))
    files = list_files(zone)

    s = parquet_summary(zone, files, "tags")
    assert s.files == 2
    assert s.rows == 8
    assert s.schema.names == ["x", "s"]


def test_parquet_summary_unknown_dataset_raises(tmp_path: Path) -> None:
    zone = open_zone(str(tmp_path))
    with pytest.raises(ValueError):
        parquet_summary(zone, [], "nope")


def test_preview_returns_first_rows(tmp_path: Path) -> None:
    _write_parquet(tmp_path / "tags/a.parquet", 10)
    zone = open_zone(str(tmp_path))
    df = preview(zone, list_files(zone), "tags", n=3)
    assert list(df["x"]) == [0, 1, 2]


# --- raw_sessions: metadata.json の一覧 ---


def test_raw_sessions_reads_metadata(tmp_path: Path) -> None:
    meta = {
        "device_id": "d1",
        "session_id": "s1",
        "start_time": "2026-11-04T10:06:24Z",
        "duration_s": 60,
        "conditions": {"time_of_day": "night", "weather": "rain"},
        "topics": [{"topic": "/imu", "message_count": 6000}, {"topic": "/gnss", "message_count": 600}],
        "file": {"name": "s1.mcap", "size_bytes": 1234},
    }
    d = tmp_path / "device=d1/date=2026-11-04/session_id=s1"
    d.mkdir(parents=True)
    (d / "metadata.json").write_text(json.dumps(meta))
    (d / "s1.mcap").write_bytes(b"x" * 10)

    zone = open_zone(str(tmp_path))
    df = raw_sessions(zone, list_files(zone))
    row = df.iloc[0]
    assert row["device_id"] == "d1"
    assert row["session_id"] == "s1"
    assert row["time_of_day"] == "night"
    assert row["weather"] == "rain"
    assert row["mcap_bytes"] == 1234
    assert row["messages"] == 6600


# --- iceberg_tables ---


def test_iceberg_tables_lists_tables_with_snapshot_summary(tmp_path: Path) -> None:
    catalog = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}/wh")
    catalog.create_namespace("telemetry")
    t = catalog.create_table("telemetry.imu", schema=pa.schema([("x", pa.int64())]))
    t.append(pa.table({"x": pa.array([1, 2, 3], pa.int64())}))

    df = iceberg_tables(catalog).set_index("table")
    assert df.loc["telemetry.imu", "rows"] == 3
    assert df.loc["telemetry.imu", "data_files"] == 1
    assert df.loc["telemetry.imu", "snapshots"] == 1
    assert df.loc["telemetry.imu", "location"].rstrip("/").endswith("imu")


def test_iceberg_files_are_grouped_as_one_table_in_summary(tmp_path: Path) -> None:
    from lake_inventory import iceberg_roots

    wh = tmp_path / "derived" / "iceberg"
    catalog = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{wh}")
    catalog.create_namespace("telemetry")
    t = catalog.create_table("telemetry.imu", schema=pa.schema([("x", pa.int64())]))
    t.append(pa.table({"x": pa.array([1], pa.int64())}))

    zone = open_zone(str(tmp_path / "derived"))
    roots = iceberg_roots(iceberg_tables(catalog), zone)
    assert roots == ["iceberg/telemetry.db/imu"] or roots == ["iceberg/telemetry/imu"]

    df = summarize(list_files(zone), roots)
    # data/ と metadata/ が 1 行にまとまる
    assert list(df["dataset"]) == [roots[0] + " (Iceberg)"]


def test_catalog_properties_from_env() -> None:
    from lake_inventory.iceberg import catalog_properties

    env = {
        "PYICEBERG_CATALOG__MINI_MLOPS__TYPE": "rest",
        "PYICEBERG_CATALOG__MINI_MLOPS__S3__PATH_STYLE_ACCESS": "true",
        "PYICEBERG_CATALOG__MINI_MLOPS__HEADER__X_ICEBERG_ACCESS_DELEGATION": "",  # header.* は空でも渡す
        "PYICEBERG_CATALOG__MINI_MLOPS__CREDENTIAL": "",  # それ以外の空は渡さない
        "OTHER": "x",
    }
    assert catalog_properties(env) == {
        "type": "rest",
        "s3.path-style-access": "true",
        "header.x-iceberg-access-delegation": "",
    }


def test_open_catalog_uses_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from lake_inventory import open_catalog

    monkeypatch.setenv("PYICEBERG_CATALOG__MINI_MLOPS__TYPE", "sql")
    monkeypatch.setenv("PYICEBERG_CATALOG__MINI_MLOPS__URI", f"sqlite:///{tmp_path}/c.db")
    monkeypatch.setenv("PYICEBERG_CATALOG__MINI_MLOPS__WAREHOUSE", f"file://{tmp_path}/wh")
    assert open_catalog().list_namespaces() == []
