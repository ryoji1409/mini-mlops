"""ファイルの一覧を「データセット」ごとにまとめ、Parquet の中身（件数・スキーマ・先頭行）を見る。

データセットの決め方（このリポジトリのキー設計に合わせている）:
- パス先頭から、Hive 形式のパーティション（device=… など、= を含む部分）の手前までを名前にする
  例: frames/front/device=d1/date=…/session_id=…/part-00000.parquet → frames/front
- パーティションが無ければ、ファイルの置かれたディレクトリ（tags/segments.parquet → tags）
- 最上位から始まるもの（raw の device=…/…）は "."
- Iceberg の表の置き場（data/ と metadata/）は 1 つにまとめ、名前に " (Iceberg)" を付ける
  （Iceberg の表は置き場のファイルを直接読まず、カタログ経由で読むため。iceberg.py を参照）
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from lake_inventory.storage import FileEntry, Zone

ICEBERG_SUFFIX = " (Iceberg)"
_SESSION_RE = re.compile(r"(?:^|/)session_id=([^/]+)")


def dataset_key(rel: str, iceberg_roots: Sequence[str] = ()) -> str:
    """ファイルの相対パスから、そのファイルが属するデータセットの名前を決める。"""
    for root in iceberg_roots:
        if rel.startswith(root.rstrip("/") + "/"):  # 前方一致は / まで含めて見る（imu と imu2 を区別する）
            return root.rstrip("/") + ICEBERG_SUFFIX
    parts = rel.split("/")[:-1]  # 最後はファイル名なので除く
    kept: list[str] = []
    for part in parts:
        if "=" in part:
            break
        kept.append(part)
    return "/".join(kept) or "."


def _human(n: float) -> str:
    """バイト数を読みやすくする（例: 12.3 MB）。"""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"  # ここには来ない（型チェッカー向け）


def summarize(files: Iterable[FileEntry], iceberg_roots: Sequence[str] = ()) -> pd.DataFrame:
    """データセットごとに、ファイル数・合計サイズ・セッション数・拡張子・最終更新を集計する。"""
    rows: dict[str, dict] = {}
    for f in files:
        key = dataset_key(f.rel, iceberg_roots)
        r = rows.setdefault(key, {"dataset": key, "files": 0, "bytes": 0, "_sessions": set(), "_exts": set(), "last_modified": None})
        r["files"] += 1
        r["bytes"] += f.size
        m = _SESSION_RE.search(f.rel)
        if m:
            r["_sessions"].add(m.group(1))
        r["_exts"].add(posixpath.splitext(f.rel)[1] or "(なし)")
        if f.mtime is not None and (r["last_modified"] is None or f.mtime > r["last_modified"]):
            r["last_modified"] = f.mtime
    out = []
    for r in sorted(rows.values(), key=lambda r: r["dataset"]):
        out.append(
            {
                "dataset": r["dataset"],
                "files": r["files"],
                "bytes": r["bytes"],
                "size": _human(r["bytes"]),
                "sessions": len(r["_sessions"]),
                "extensions": ", ".join(sorted(r["_exts"])),
                "last_modified": r["last_modified"],
            }
        )
    columns = ["dataset", "files", "bytes", "size", "sessions", "extensions", "last_modified"]
    return pd.DataFrame(out, columns=columns)


@dataclass(frozen=True)
class ParquetSummary:
    """1 つのデータセット（Parquet の集まり）の概要。"""

    dataset: str
    files: int
    rows: int  # 全ファイルのフッターに書かれた行数の合計（中身は読まない）
    bytes: int
    schema: pa.Schema  # 先頭のファイルのスキーマ


def _parquet_files(files: Iterable[FileEntry], dataset: str, iceberg_roots: Sequence[str]) -> list[FileEntry]:
    return [f for f in files if f.rel.endswith(".parquet") and dataset_key(f.rel, iceberg_roots) == dataset]


def parquet_summary(zone: Zone, files: Iterable[FileEntry], dataset: str, iceberg_roots: Sequence[str] = ()) -> ParquetSummary:
    """データセットの Parquet のフッターだけを読んで、行数とスキーマを出す（データ本体は読まない）。"""
    targets = _parquet_files(files, dataset, iceberg_roots)
    if not targets:
        raise ValueError(f"データセット {dataset!r} に Parquet ファイルがありません")
    rows = 0
    for f in targets:
        with zone.fs.open_input_file(zone.path(f.rel)) as src:
            rows += pq.ParquetFile(src).metadata.num_rows
    with zone.fs.open_input_file(zone.path(targets[0].rel)) as src:
        schema = pq.ParquetFile(src).schema_arrow
    return ParquetSummary(dataset=dataset, files=len(targets), rows=rows, bytes=sum(f.size for f in targets), schema=schema)


def preview(zone: Zone, files: Iterable[FileEntry], dataset: str, n: int = 5, iceberg_roots: Sequence[str] = ()) -> pd.DataFrame:
    """データセットの先頭のファイルから、最初の n 行を取り出す。"""
    targets = _parquet_files(files, dataset, iceberg_roots)
    if not targets:
        raise ValueError(f"データセット {dataset!r} に Parquet ファイルがありません")
    with zone.fs.open_input_file(zone.path(targets[0].rel)) as src:
        batch = next(pq.ParquetFile(src).iter_batches(batch_size=n), None)
    table = pa.Table.from_batches([batch]) if batch is not None else pa.table({})
    return table.slice(0, n).to_pandas()
