"""lake.py（Iceberg の表への書き込み）のテスト。

カタログは SQLite（PyIceberg の SqlCatalog）で代用する。クラスタでは Polaris（REST）になるが、
どちらも環境変数 PYICEBERG_CATALOG__MINI_MLOPS__* で切り替わるだけで、コードは同じ。
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest

from converter import lake


def _imu(device: str, session: str, n: int, value: float, ts_ns: int = 1_700_000_000_000_000_000) -> pa.Table:
    """imu と同じ列の表（値はすべて value）。timestamp は 1 マイクロ秒ずつ進める。"""
    schema = lake.dataset_schema("imu")
    cols: dict[str, pa.Array] = {}
    for field in schema:
        if field.name == "device_id":
            cols[field.name] = pa.array([device] * n, pa.string())
        elif field.name == "session_id":
            cols[field.name] = pa.array([session] * n, pa.string())
        elif field.name == "timestamp":
            cols[field.name] = pa.array([ts_ns + i * 1000 for i in range(n)], pa.int64()).cast(pa.timestamp("ns", tz="UTC"))
        elif field.name == "log_time_ns":
            cols[field.name] = pa.array([ts_ns + i * 1000 for i in range(n)], pa.int64())
        elif field.name == "frame_id":
            cols[field.name] = pa.array(["imu"] * n, pa.string())
        else:
            cols[field.name] = pa.array([value] * n, pa.float64())
    return pa.table(cols)


def _write(catalog, device: str, session: str, n: int, value: float) -> str:
    return lake.write_data_file(catalog, "imu", session, lake.to_iceberg_arrow(_imu(device, session, n, value))).path


def _rows(catalog) -> dict[str, list[float]]:
    """session_id → orientation_x の値の一覧（表の今の中身）。"""
    t = catalog.load_table(lake.TELEMETRY_TABLES["imu"]).scan().to_arrow()
    out: dict[str, list[float]] = {}
    for sid, v in zip(t["session_id"].to_pylist(), t["orientation_x"].to_pylist()):
        out.setdefault(sid, []).append(v)
    return out


@pytest.fixture()
def catalog(iceberg_env: Path):
    cat = lake.open_catalog()
    lake.ensure_tables(cat)
    return cat


def test_commit_replaces_session_rows(catalog) -> None:
    lake.commit_sessions(catalog, "imu", ["s1", "s2"], [_write(catalog, "d1", "s1", 10, 1.0), _write(catalog, "d1", "s2", 5, 1.0)])
    assert {k: len(v) for k, v in _rows(catalog).items()} == {"s1": 10, "s2": 5}

    # s1 だけ作り直す → s1 は新しい 3 行だけ、s2 はそのまま
    lake.commit_sessions(catalog, "imu", ["s1"], [_write(catalog, "d1", "s1", 3, 2.0)])
    rows = _rows(catalog)
    assert rows["s1"] == [2.0, 2.0, 2.0]
    assert len(rows["s2"]) == 5


def test_commit_empty_files_removes_rows(catalog) -> None:
    lake.commit_sessions(catalog, "imu", ["s1"], [_write(catalog, "d1", "s1", 4, 1.0)])
    lake.commit_sessions(catalog, "imu", ["s1"], [])
    assert _rows(catalog) == {}


def _replace_b1_after_a1(catalog) -> None:
    """b1 を作り直そうとしている間に、別のワークフローが a1 を先にコミットした状況を作る。

    古い表のオブジェクト（a1 を知らない）で b1 の行を消そうとするので、カタログが衝突として拒否する。
    """
    lake.commit_sessions(catalog, "imu", ["b1"], [_write(catalog, "dB", "b1", 2, 1.0)])
    stale = catalog.load_table(lake.TELEMETRY_TABLES["imu"])
    lake.commit_sessions(catalog, "imu", ["a1"], [_write(catalog, "dA", "a1", 3, 1.0)])
    lake.commit_sessions(catalog, "imu", ["b1"], [_write(catalog, "dB", "b1", 4, 2.0)], table=stale)


def test_concurrent_commit_retries(catalog) -> None:
    # 衝突しても PyIceberg が読み直してやり直す → a1 と新しい b1 の両方が残る
    _replace_b1_after_a1(catalog)
    rows = _rows(catalog)
    assert len(rows["a1"]) == 3
    assert rows["b1"] == [2.0] * 4


def test_concurrent_commit_conflicts_without_retry(catalog) -> None:
    # 上のテストが本当に衝突を起こしていることの確認: やり直しを 0 回にすると失敗する
    from pyiceberg.exceptions import CommitFailedException

    with catalog.load_table(lake.TELEMETRY_TABLES["imu"]).transaction() as tx:
        tx.set_properties({"commit.retry.num-retries": "0"})
    with pytest.raises(CommitFailedException):
        _replace_b1_after_a1(catalog)


def test_sub_microsecond_timestamp_rejected() -> None:
    table = _imu("d1", "s1", 2, 1.0, ts_ns=1_700_000_000_000_000_001)  # 1 ナノ秒の端数
    with pytest.raises(ValueError, match="マイクロ秒"):
        lake.to_iceberg_arrow(table)


def test_to_iceberg_arrow_keeps_log_time_ns() -> None:
    out = lake.to_iceberg_arrow(_imu("d1", "s1", 2, 1.0))
    assert out.schema.field("timestamp").type == pa.timestamp("us", tz="UTC")
    assert out["log_time_ns"].to_pylist() == [1_700_000_000_000_000_000, 1_700_000_000_000_001_000]


def test_count_by_session(catalog) -> None:
    lake.commit_sessions(catalog, "imu", ["s1", "s2"], [_write(catalog, "d1", "s1", 4, 1.0), _write(catalog, "d2", "s2", 6, 1.0)])
    assert lake.count_by_session(catalog, "imu", None) == {"s1": 4, "s2": 6}
    assert lake.count_by_session(catalog, "imu", {"d2"}) == {"s2": 6}


def test_ensure_tables_is_idempotent(catalog) -> None:
    lake.ensure_tables(catalog)  # 2 回目は何もしない
    spec = catalog.load_table(lake.TELEMETRY_TABLES["gnss"]).spec()
    assert [f.name for f in spec.fields] == ["device_id", "timestamp_day"]


def test_catalog_properties_from_env() -> None:
    env = {
        "PYICEBERG_CATALOG__MINI_MLOPS__TYPE": "rest",
        "PYICEBERG_CATALOG__MINI_MLOPS__S3__PATH_STYLE_ACCESS": "true",
        "PYICEBERG_CATALOG__MINI_MLOPS__CREDENTIAL": "",  # 空は未設定と同じ
        "PYICEBERG_CATALOG__MINI_MLOPS__HEADER__X_ICEBERG_ACCESS_DELEGATION": "",  # ヘッダは空も渡す
        "PYICEBERG_CATALOG__OTHER__URI": "x",
    }
    assert lake.catalog_properties(env) == {
        "type": "rest",
        "s3.path-style-access": "true",
        "header.x-iceberg-access-delegation": "",
    }


def test_write_data_file_records_sha256(catalog) -> None:
    import hashlib

    f = lake.write_data_file(catalog, "imu", "s1", lake.to_iceberg_arrow(_imu("d1", "s1", 3, 1.0)))
    data = open(f.path.removeprefix("file://"), "rb").read()
    assert (f.rows, f.size_bytes, f.sha256) == (3, len(data), hashlib.sha256(data).hexdigest())
    assert "/telemetry/imu/data/session_id=s1/" in f.path
