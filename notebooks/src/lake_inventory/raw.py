"""raw ゾーンのセッション一覧を、各セッションの metadata.json から作る（MCAP 本体は開かない）。"""

from __future__ import annotations

import json
from collections.abc import Iterable

import pandas as pd

from lake_inventory.storage import FileEntry, Zone


def _row(meta: dict, rel: str) -> dict:
    """metadata.json 1 つを、一覧の 1 行にする（項目が無くても落ちないように get で読む）。"""
    conditions = meta.get("conditions", {})
    topics = meta.get("topics", [])
    return {
        "device_id": meta.get("device_id"),
        "session_id": meta.get("session_id"),
        "start_time": meta.get("start_time"),
        "duration_s": meta.get("duration_s"),
        "time_of_day": conditions.get("time_of_day"),
        "weather": conditions.get("weather"),
        "topics": len(topics),
        "messages": sum(int(t.get("message_count", 0)) for t in topics),
        "mcap_bytes": meta.get("file", {}).get("size_bytes"),
        "metadata": rel,
    }


def raw_sessions(zone: Zone, files: Iterable[FileEntry]) -> pd.DataFrame:
    """metadata.json を全部読んで、1 セッション 1 行の表にする。"""
    rows = []
    for f in files:
        if not f.rel.endswith("/metadata.json"):
            continue
        with zone.fs.open_input_stream(zone.path(f.rel)) as src:
            rows.append(_row(json.loads(src.read()), f.rel))
    return pd.DataFrame(rows)
