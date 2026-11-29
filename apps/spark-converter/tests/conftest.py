"""テストの共通準備。

テスト用のデータ（raw と Ray 版の変換結果）は tests/make_fixtures.py で作る。
- 環境変数 SPARK_CONVERTER_FIXTURES があれば、その下の raw/・ray-derived/ を使う（コンテナの中で動かすとき）
- 無ければ、ホストでその場で作る（生成器と Ray 版の変換器を uv で呼ぶ）
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from make_fixtures import make_raw, make_ray_derived


@pytest.fixture(scope="session")
def fixtures_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    given = os.environ.get("SPARK_CONVERTER_FIXTURES")
    return Path(given) if given else tmp_path_factory.mktemp("fixtures")


@pytest.fixture(scope="session")
def raw_dir(fixtures_dir: Path) -> Path:
    """raw ゾーンに見立てたディレクトリ（正常 2 本 + 壊れた 1 本）。読むだけ（書き換えない）。"""
    return make_raw(fixtures_dir)


@pytest.fixture(scope="session")
def ray_derived_dir(fixtures_dir: Path, raw_dir: Path) -> Path:
    """Ray 版の変換器の出力（照合の正解）。読むだけ。"""
    return make_ray_derived(raw_dir, fixtures_dir)
