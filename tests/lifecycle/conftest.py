from __future__ import annotations

from pathlib import Path

import pytest

from lifecycle_helpers import Repository


@pytest.fixture
def repository(tmp_path: Path) -> Repository:
    return Repository(tmp_path / "payments")
