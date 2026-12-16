"""Iceberg の表の一覧（カタログに聞く）。

件数・ファイル数・サイズは、今のスナップショットの summary（コミット時に書かれた集計値）から読むので、
データファイルは開かない。カタログの接続先は環境変数 PYICEBERG_CATALOG__MINI_MLOPS__*（converter と同じ）。
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence

import pandas as pd
from pyiceberg.catalog import Catalog, load_catalog

from lake_inventory.storage import Zone

CATALOG_NAME = "mini_mlops"
_ENV_PREFIX = f"PYICEBERG_CATALOG__{CATALOG_NAME.upper()}__"


def catalog_properties(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """環境変数 PYICEBERG_CATALOG__MINI_MLOPS__* を、カタログの設定にする（converter の lake.catalog_properties と同じ）。

    PyIceberg 自身に読ませると、カタログ名の "_" も "-" に変わって "mini-mlops" になり、設定が見つからない。
    そこで自分で読み、名前は PyIceberg と同じ規則（"__" → "."、"_" → "-"、小文字）で変換する。
    空の値は渡さない。ただし header.*（REST のリクエストに付けるヘッダ）は、空にすること自体に意味があるので渡す
    （この環境では X-Iceberg-Access-Delegation を空にして、資格情報の配布の要求を外している。docs/setup/07-iceberg.md）。
    """
    env = os.environ if environ is None else environ
    props: dict[str, str] = {}
    for key, value in env.items():
        if not key.startswith(_ENV_PREFIX):
            continue
        name = ".".join(part.replace("_", "-") for part in key[len(_ENV_PREFIX) :].lower().split("__"))
        if value or name.startswith("header."):
            props[name] = value
    return props


def open_catalog() -> Catalog:
    """環境変数 PYICEBERG_CATALOG__MINI_MLOPS__* からカタログを開く。"""
    return load_catalog(CATALOG_NAME, **catalog_properties())


def _int(summary: object, key: str) -> int | None:
    """スナップショットの summary から整数の値を取る（無ければ None）。"""
    value = summary.get(key) if summary is not None else None  # type: ignore[attr-defined]
    return int(value) if value is not None else None


def iceberg_tables(catalog: Catalog) -> pd.DataFrame:
    """カタログにある全部の表について、件数・ファイル数・サイズ・スナップショット数などを並べる。"""
    rows = []
    for ns in catalog.list_namespaces():
        for ident in catalog.list_tables(ns):
            tbl = catalog.load_table(ident)
            snap = tbl.current_snapshot()
            summary = snap.summary if snap is not None else None
            rows.append(
                {
                    "table": ".".join(ident),
                    "rows": _int(summary, "total-records"),
                    "data_files": _int(summary, "total-data-files"),
                    "bytes": _int(summary, "total-files-size"),
                    "snapshots": len(tbl.snapshots()),
                    "partition": str(tbl.spec()),
                    "location": tbl.location(),
                }
            )
    return pd.DataFrame(rows, columns=["table", "rows", "data_files", "bytes", "snapshots", "partition", "location"])


def iceberg_roots(tables: pd.DataFrame, zone: Zone) -> list[str]:
    """表の置き場のうち、このゾーンの中にあるものを、ゾーンからの相対パスにする（summarize に渡す用）。"""
    roots: list[str] = []
    prefix = zone.uri.rstrip("/") + "/"
    for location in tables.get("location", []):
        loc = str(location).removeprefix("file://")
        if loc.startswith(prefix):
            roots.append(loc[len(prefix) :].rstrip("/"))
    return roots


def iceberg_preview(catalog: Catalog, table: str, n: int = 5) -> pd.DataFrame:
    """表の最初の n 行（カタログ経由で、今のスナップショットを読む）。"""
    return catalog.load_table(table).scan(limit=n).to_pandas()


def iceberg_schema(catalog: Catalog, tables: Sequence[str]) -> dict[str, str]:
    """表ごとのスキーマ（フィールド ID 付き）を文字列で返す。"""
    return {t: str(catalog.load_table(t).schema()) for t in tables}
