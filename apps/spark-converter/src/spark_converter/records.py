"""マニフェスト（_manifests）と隔離記録（_quarantine）の中身を作る。

キーは Ray 版の変換器（converter.records）と同じにする（discover の照合 converter.records.matches がそのまま使える）。
違うのは次の 2 つ:
- converter の項目に、Ray の版ではなく Spark の版を書く
- 出力ファイルごとの sha256 は持たない。Spark の書き込みは executor が直接書くので、sha256 を取るには
  書いたものを読み直す必要があるため。中身が正しいかは、照合（compare）で Ray 版と比べて確かめる
"""

from __future__ import annotations

import platform
import traceback
from datetime import UTC, datetime
from typing import Any

from converter.layout import SessionRef
from spark_converter import SPARK_CONVERTER_NAME

SCHEMA_VERSION = 1


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _converter_info(version: str, image: str | None) -> dict[str, Any]:
    import pyarrow
    import pyspark

    return {
        "name": SPARK_CONVERTER_NAME,
        "version": version,
        "image": image,
        "spark_version": pyspark.__version__,
        "pyarrow_version": pyarrow.__version__,
        "python_version": platform.python_version(),
    }


def _input_info(raw_uri: str, ref: SessionRef) -> dict[str, Any]:
    return {
        "uri": f"{raw_uri.rstrip('/')}/{ref.mcap_key}",
        "sha256": ref.input_sha256,
        "size_bytes": ref.input_size,
        "metadata_uri": f"{raw_uri.rstrip('/')}/{ref.metadata_key}",
        "metadata_sha256": ref.metadata_sha256,
    }


def _header(ref: SessionRef, status: str) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "device_id": ref.device_id,
        "date": ref.date,
        "session_id": ref.session_id,
    }


def build_manifest(
    raw_uri: str,
    ref: SessionRef,
    version: str,
    image: str | None,
    outputs: dict[str, dict[str, Any]],
    topic_counts: dict[str, int],
    ignored: dict[str, int],
) -> dict[str, Any]:
    """1 セッション分のマニフェスト。outputs はデータセット名 → {"rows": 行数, "files": [{"path", "size_bytes"}]}。"""
    return {
        **_header(ref, "converted"),
        "converted_at": _now(),
        "converter": _converter_info(version, image),
        "input": _input_info(raw_uri, ref),
        "outputs": outputs,
        "topic_row_counts": topic_counts,
        "ignored_topics": ignored,
    }


def build_quarantine(raw_uri: str, ref: SessionRef, version: str, image: str | None, stage: str, error: BaseException | str) -> dict[str, Any]:
    """変換できなかったセッションの記録。error は例外か、executor から受け取ったエラーの文字列。"""
    if isinstance(error, BaseException):
        message = f"{type(error).__name__}: {error}"
        tail = "".join(traceback.format_exception(error))[-2000:]
    else:
        message, tail = error, ""
    return {
        **_header(ref, "quarantined"),
        "quarantined_at": _now(),
        "stage": stage,  # preflight（事前チェック）/ convert（変換）
        "error": message,
        "traceback_tail": tail,
        "converter": _converter_info(version, image),
        "input": _input_info(raw_uri, ref),
    }
