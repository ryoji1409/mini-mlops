"""ゾーン（raw / derived / curated などのバケット）を開いて、ファイルを一覧にする。

converter と同じく pyarrow の FileSystem を使う。s3:// なら S3 互換ストレージ、それ以外はローカルのディレクトリ。
S3 の接続先・認証は環境変数（AWS_ENDPOINT_URL / AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION）から読む。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from urllib.parse import urlparse

import pyarrow.fs as pafs


@dataclass(frozen=True)
class Zone:
    """1 つのゾーン（例: s3://derived）。"""

    fs: pafs.FileSystem
    root: str  # ファイルシステム上のルート（S3 なら "derived"、ローカルなら絶対パス）
    uri: str  # 人が読む用（例: "s3://derived"）

    def path(self, rel: str) -> str:
        """ゾーンの中の相対パスを、ファイルシステム上のパスにする。"""
        return f"{self.root}/{rel}"


@dataclass(frozen=True)
class FileEntry:
    """ゾーンの中の 1 ファイル。"""

    rel: str  # ゾーンのルートからの相対パス
    size: int  # バイト数
    mtime: datetime | None  # 最終更新時刻（取れない場合は None）


def _s3_filesystem() -> pafs.S3FileSystem:
    """環境変数から S3 の FileSystem を作る（.env を読み込んだシェルから起動すれば、そのまま使える）。"""
    kwargs: dict[str, Any] = {"region": os.environ.get("AWS_REGION", "us-east-1")}
    key, secret = os.environ.get("AWS_ACCESS_KEY_ID"), os.environ.get("AWS_SECRET_ACCESS_KEY")
    if key and secret:
        kwargs.update(access_key=key, secret_key=secret)
    endpoint = os.environ.get("AWS_ENDPOINT_URL")
    if endpoint:
        # pyarrow は「ホスト:ポート」と「http / https」を別々に受け取るので分解する
        parsed = urlparse(endpoint)
        kwargs.update(endpoint_override=parsed.netloc, scheme=parsed.scheme or "https")
    return pafs.S3FileSystem(**kwargs)


def open_zone(uri: str) -> Zone:
    """URI からゾーンを開く。s3://<バケット> なら S3、それ以外（file:// やパス）はローカル。"""
    if uri.startswith("s3://"):
        return Zone(fs=_s3_filesystem(), root=uri.removeprefix("s3://").rstrip("/"), uri=uri.rstrip("/"))
    root = uri.removeprefix("file://").rstrip("/")
    return Zone(fs=pafs.LocalFileSystem(), root=root, uri=root)


def list_files(zone: Zone) -> list[FileEntry]:
    """ゾーンの中のファイルを、再帰的にすべて一覧にする（ゾーンが無ければ空）。

    S3 の「ディレクトリの印」（キーが / で終わる 0 バイトのオブジェクト）はファイルとして数えない。
    """
    selector = pafs.FileSelector(zone.root, recursive=True, allow_not_found=True)
    entries: list[FileEntry] = []
    for info in zone.fs.get_file_info(selector):
        if info.type != pafs.FileType.File:
            continue
        rel = info.path[len(zone.root) + 1 :]
        entries.append(FileEntry(rel=rel, size=info.size or 0, mtime=info.mtime))
    return sorted(entries, key=lambda f: f.rel)
