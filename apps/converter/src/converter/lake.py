"""telemetry（imu / gnss）を Iceberg の表に書くモジュール（フェーズ 7）。

カタログ（どの表がどこにあるかを管理する所）は PyIceberg の load_catalog で開き、設定は環境変数だけで渡す:
    PYICEBERG_CATALOG__MINI_MLOPS__TYPE / __URI / __WAREHOUSE / __CREDENTIAL / __S3__ENDPOINT …
クラスタでは REST（Apache Polaris）、テストでは SQLite（SqlCatalog）を指す。コードは同じ。
（AWS では Glue Data Catalog / S3 Tables の REST の口に差し替える想定）

書き方の方針:
- 各タスク（1 セッション）は、表の data/ の下に Parquet を 1 つ書くだけ（write_data_file。コミットしない）
- driver が表ごとに 1 回だけコミットする（commit_sessions）。1 つのトランザクションで
  「そのセッションの行を消す + 今回のファイルを足す」を行うので、読む側に半端な状態は見えない。
  各タスクが並行にコミットすると衝突してやり直しが増えるので、コミットは 1 か所にまとめる（Iceberg の定石）
- 1 ファイル = 1 セッションなので、行の削除はふつうファイルを表から外すだけで済む。
  保守（Trino の optimize）で複数のセッションが 1 ファイルにまとめられた後は、そのファイルを書き直す（他のセッションの行は残る）
"""

from __future__ import annotations

import hashlib
import logging
import os
import uuid
import warnings
from collections.abc import Mapping

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import AlwaysTrue, In
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform

from converter.layout import SessionRef
from converter.records import WrittenFile
from converter.transform import gnss_table, imu_table

log = logging.getLogger(__name__)

CATALOG_NAME = "mini_mlops"
# データセット名（layout.DATASETS の name）→ 表の名前（名前空間.表）
TELEMETRY_TABLES: dict[str, str] = {"imu": "telemetry.imu", "gnss": "telemetry.gnss"}
NAMESPACE = "telemetry"
# Iceberg v2 の timestamp はマイクロ秒まで（ナノ秒の値は log_time_ns 列に残る）
ICEBERG_TS_TYPE = pa.timestamp("us", tz="UTC")

_BUILDERS = {"imu": imu_table, "gnss": gnss_table}


_ENV_PREFIX = f"PYICEBERG_CATALOG__{CATALOG_NAME.upper()}__"


def catalog_properties(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """環境変数 PYICEBERG_CATALOG__MINI_MLOPS__* を、PyIceberg のカタログの設定にする。

    名前の変換は PyIceberg と同じ: "__" → "."、"_" → "-"、小文字に
    （例: PYICEBERG_CATALOG__MINI_MLOPS__S3__PATH_STYLE_ACCESS → s3.path-style-access）。
    PyIceberg 自身も環境変数を読むが、import した時点の値を覚えてしまうので、呼ぶたびにここで読む。
    空の値は「未設定」とみなして渡さない。ただし header.*（REST のリクエストに付けるヘッダ）は空も意味を持つので渡す:
    PyIceberg は既定で X-Iceberg-Access-Delegation: vended-credentials（カタログに一時的な S3 の資格情報を配ってもらう）を付けるが、
    この環境の S3（SeaweedFS）には STS が無く、Polaris は配れないので「Credential vending was requested … but no credentials
    are available」で表を作れない。…__HEADER__X_ICEBERG_ACCESS_DELEGATION を空にして、この要求を外す
    （S3 へは各 Pod の AWS_ACCESS_KEY_ID などで直接つなぐ。AWS では外さずに、Polaris に配ってもらう形にできる）。
    """
    env = os.environ if environ is None else environ
    props: dict[str, str] = {}
    for key, value in env.items():
        if not key.startswith(_ENV_PREFIX):
            continue
        name = ".".join(part.replace("_", "-") for part in key[len(_ENV_PREFIX):].lower().split("__"))
        if value or name.startswith("header."):
            props[name] = value
    return props


def open_catalog(props: Mapping[str, str] | None = None) -> Catalog:
    """カタログを開く。props を省くと環境変数 PYICEBERG_CATALOG__MINI_MLOPS__* から。

    Ray のタスクには、driver で読んだ props を渡す（ワーカーの環境変数に頼らない）。
    """
    return load_catalog(CATALOG_NAME, **(catalog_properties() if props is None else props))


def to_iceberg_arrow(table: pa.Table) -> pa.Table:
    """Iceberg に書ける形にする: timestamp をナノ秒 → マイクロ秒。

    1 マイクロ秒未満の端数があると値が変わってしまうので、黙って切り捨てずに ValueError にする
    （安全なキャスト。端数があれば pyarrow が ArrowInvalid を投げる）。
    """
    i = table.schema.get_field_index("timestamp")
    try:
        ts = pc.cast(table.column(i), ICEBERG_TS_TYPE, safe=True)
    except pa.ArrowInvalid as e:
        raise ValueError(f"timestamp に 1 マイクロ秒未満の端数があり、Iceberg（マイクロ秒）に入れられません: {e}") from e
    return table.set_column(i, pa.field("timestamp", ICEBERG_TS_TYPE), ts)


def dataset_schema(dataset: str) -> pa.Schema:
    """データセットの列（Iceberg に書く形）。変換と同じ関数に空の入力を渡して作る（列の定義を 1 か所にするため）。"""
    empty_ref = SessionRef("", "", "", "", "", "", 0, "", ())
    return to_iceberg_arrow(_BUILDERS[dataset](empty_ref, [], [])).schema


def ensure_tables(catalog: Catalog) -> None:
    """名前空間と表を、無ければ作る（あれば何もしない）。"""
    catalog.create_namespace_if_not_exists(NAMESPACE)
    for dataset, identifier in TELEMETRY_TABLES.items():
        if catalog.table_exists(identifier):
            continue
        # 全列 optional（null 可）にする。add_files は Parquet の列が null 可のときに、必須の列と食い違って失敗するため
        arrow = dataset_schema(dataset)
        arrow = pa.schema([f.with_nullable(True) for f in arrow])
        table = catalog.create_table(identifier, schema=arrow, properties={"format-version": "2"})
        # パーティションはスキーマ（列の番号）が決まってから付ける
        with table.update_spec() as spec:
            spec.add_identity("device_id")
            spec.add_field("timestamp", DayTransform(), "timestamp_day")
        log.info("Iceberg の表を作りました: %s", identifier)


def write_data_file(catalog: Catalog, dataset: str, session_id: str, table: pa.Table) -> WrittenFile:
    """1 セッション分を、表の data/ の下に Parquet で書く（コミットはしない）。マニフェスト用にパス・行数・sha256 を返す。

    ファイル名は毎回新しい UUID にする。同じ名前で上書きすると、コミット済みの古いスナップショットが
    参照しているファイルを壊してしまうため（古いファイルは保守の expire_snapshots / remove_orphan_files で消える）。
    いったんメモリ上に作って sha256 を計算してから、1 回で書く（frames の書き方と同じ）。
    """
    tbl = catalog.load_table(TELEMETRY_TABLES[dataset])
    path = f"{tbl.location().rstrip('/')}/data/session_id={session_id}/{uuid.uuid4()}.parquet"
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd")
    data = sink.getvalue().to_pybytes()
    with tbl.io.new_output(path).create(overwrite=False) as out:
        out.write(data)
    return WrittenFile(path=path, rows=table.num_rows, size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest())


def _commit_once(table: Table, session_ids: list[str], files: list[str]) -> None:
    """1 つのトランザクションで「そのセッションの行を消す + ファイルを足す」。"""
    with table.transaction() as tx:
        if session_ids:
            # 初めて変換するセッションは消す行が無く、PyIceberg が警告を出す（想定どおりなので抑える）
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", message="Delete operation did not match any records")
                tx.delete(In("session_id", session_ids))
        if files:
            tx.add_files(files)


def commit_sessions(
    catalog: Catalog,
    dataset: str,
    session_ids: list[str],
    files: list[str],
    table: Table | None = None,
) -> None:
    """session_ids の行を、files の中身で入れ替える（files が空なら、そのセッションの行を消すだけ）。

    別のワークフロー（別のデバイス）が同じ表に先にコミットしていると、カタログがコミットを拒否する（衝突）。
    PyIceberg 0.12 は、そのとき表を読み直して「消す・足す」を組み立て直し、自動でやり直す
    （表のプロパティ commit.retry.num-retries、既定 4 回）。なので、ここでは 1 回呼ぶだけ。
    table はテスト用（古い表のオブジェクトを渡して衝突を起こす）。
    """
    identifier = TELEMETRY_TABLES[dataset]
    tbl = table if table is not None else catalog.load_table(identifier)
    _commit_once(tbl, session_ids, files)
    log.info("%s にコミットしました（セッション %d 件、ファイル %d 個）", identifier, len(session_ids), len(files))


def count_by_session(catalog: Catalog, dataset: str, device_ids: set[str] | None) -> dict[str, int]:
    """session_id ごとの行数（検証用）。device_ids を渡すと、そのデバイスだけ。"""
    tbl = catalog.load_table(TELEMETRY_TABLES[dataset])
    row_filter = In("device_id", sorted(device_ids)) if device_ids else AlwaysTrue()
    ids = tbl.scan(row_filter=row_filter, selected_fields=("session_id",)).to_arrow()["session_id"]
    counts = pc.value_counts(ids)
    return {v["values"].as_py(): v["counts"].as_py() for v in counts}
