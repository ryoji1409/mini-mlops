"""未処理のセッションを探す（raw の metadata.json ⇔ 出力先の _manifests / _quarantine）。

判定の規則は Ray 版の変換器と同じ（converter.records.matches）:
マニフェストか隔離記録が「同じ入力 sha256・同じ変換器の版」なら済み、そうでなければ未処理。
違うのはファイルの読み方だけ（Hadoop FileSystem API）。
"""

from __future__ import annotations

import logging
from collections import Counter

from converter.discover import check_devices_exist
from converter.layout import SessionRef, manifest_key, parse_partition, quarantine_key, session_ref_from_metadata
from converter.records import matches
from spark_converter.hstore import HadoopStore

log = logging.getLogger(__name__)


def list_raw_sessions(raw: HadoopStore, device_ids: set[str] | None = None) -> tuple[list[SessionRef], list[str]]:
    """raw の metadata.json を全部読んで SessionRef にする。読めなかったもののパスは 2 つ目に返す。"""
    dirs = sorted(f"device={d}" for d in device_ids) if device_ids else [""]
    refs: list[SessionRef] = []
    invalid: list[str] = []
    for d in dirs:
        for key in raw.list_files(d, suffix="/metadata.json"):
            if parse_partition(key) is None:
                continue  # パーティション形式でない場所の metadata.json は対象外
            try:
                refs.append(session_ref_from_metadata(key, raw.read_bytes(key)))
            except Exception as e:  # noqa: BLE001  中身の壊れた metadata.json は数えて報告するだけ
                log.warning("metadata.json を読めません: %s（%s: %s）", key, type(e).__name__, e)
                invalid.append(key)
    return refs, invalid


def session_state(out: HadoopStore, ref: SessionRef, version: str) -> str:
    """converted（変換済み）/ quarantined（隔離済み）/ pending（未処理・要再変換）。"""
    if matches(out.read_json(manifest_key(ref.session_id)), ref, version):
        return "converted"
    if matches(out.read_json(quarantine_key(ref.session_id)), ref, version):
        return "quarantined"
    return "pending"


def find_pending(
    raw: HadoopStore, out: HadoopStore, version: str, force: bool = False, device_ids: set[str] | None = None
) -> tuple[list[SessionRef], dict[str, str]]:
    """変換が必要なセッションと、全セッションの状態（session_id → 状態）を返す。"""
    refs, invalid = list_raw_sessions(raw, device_ids)
    check_devices_exist(device_ids, refs, invalid)  # 存在しないデバイスの指定はエラー（Ray 版と同じ）
    pending: list[SessionRef] = []
    states: dict[str, str] = {}
    for ref in refs:
        state = session_state(out, ref, version)
        states[ref.session_id] = f"forced({state})" if force else state
        if force or state == "pending":
            pending.append(ref)
    counts = Counter(s.removeprefix("forced(").removesuffix(")") for s in states.values())
    log.info("セッション %d 件: 変換対象 %d / %s / metadata 不正 %d", len(states), len(pending), dict(counts), len(invalid))
    return pending, states
