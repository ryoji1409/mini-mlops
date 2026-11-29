"""MCAP のバイト列の読み取り（mcapio）のテスト。Spark を使わないので、ホストで動く。"""

from __future__ import annotations

from pathlib import Path

import pytest

from converter.layout import SessionRef, session_ref_from_metadata
from converter.preflight import PreflightError
from converter.session import build_tables
from spark_converter.mcapio import messages_table, preflight_bytes

BROKEN_SESSION = "dev-901-20261101T000000Z"  # scripts/lib/make_broken_session.py が作るセッション


def _sessions(raw: Path) -> list[tuple[SessionRef, bytes]]:
    """raw の全セッションの (SessionRef, MCAP のバイト列)。"""
    out = []
    for meta in sorted(raw.rglob("metadata.json")):
        ref = session_ref_from_metadata(str(meta.relative_to(raw)), meta.read_bytes())
        out.append((ref, (raw / ref.mcap_key).read_bytes()))
    return out


def _good(raw: Path) -> list[tuple[SessionRef, bytes]]:
    return [(r, d) for r, d in _sessions(raw) if r.session_id != BROKEN_SESSION]


def test_正常なMCAPは事前チェックを通りスキーマが取れる(raw_dir: Path) -> None:
    for ref, data in _good(raw_dir):
        schemas = preflight_bytes(ref, data)
        assert set(schemas) == set(ref.expected())  # metadata.json に書かれたトピック（gnss の無いセッションもある）


def test_メッセージの表から変換器と同じテーブルが作れる(raw_dir: Path) -> None:
    ref, data = _good(raw_dir)[0]
    tables = build_tables(ref, preflight_bytes(ref, data), messages_table(data))
    expected = ref.expected()
    assert tables["imu"].num_rows == expected["/imu"]
    assert tables["gnss"].num_rows == expected["/gnss"]
    assert tables["frames_front"].num_rows == expected["/camera/front/image_compressed"]


def test_壊れたMCAPはPreflightError(raw_dir: Path) -> None:
    ref, data = next((r, d) for r, d in _sessions(raw_dir) if r.session_id == BROKEN_SESSION)
    with pytest.raises(PreflightError):
        preflight_bytes(ref, data)


def test_sha256が違えばPreflightError(raw_dir: Path) -> None:
    ref, data = _good(raw_dir)[0]
    with pytest.raises(PreflightError, match="sha256"):
        preflight_bytes(ref, data[:-1] + bytes([data[-1] ^ 1]))
