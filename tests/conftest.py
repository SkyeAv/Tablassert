from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any

import pytest

# Redirect global path constants before any test module imports Tablassert.
# Each xdist worker gets its own root, and no test can touch the developer's real home.
os.environ.pop("TABLASSERT_DIR", None)
os.environ["TABLASSERT_HOME"] = tempfile.mkdtemp(prefix="tablassert-test-workspace-")


@pytest.fixture(autouse=True)
def _isolate_runtime_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the original cwd-relative STORE contract inside tests only.

    WHY: build fixtures chdir into isolated run directories and create their own stores.
    Production uses an absolute global path; retaining the old relative value here avoids
    shared writes without changing how those fixtures seed and inspect cache artifacts.
    """
    from tablassert import utils

    monkeypatch.setattr(utils, "STORE", Path(".tablassert/store"))


@pytest.fixture
def fixtures_path() -> Path:
    return Path(__file__).parent / "fixtures"


@pytest.fixture
def rig_factory() -> Any:
    """Build minimal VALID `rig:` dicts for graph configs in tests.

    Every field required by the RIG contract is present; callers override or
    extend via keyword arguments (``source_info={...}`` replaces the whole
    section, ``infores_id="..."` patches one value). ``artifact_base_path``
    defaults to the calling test's ``tmp_path`` when that fixture is in scope
    via the ``path`` override -- builds write artifacts there and the RIG
    audit cross-checks the directory.
    """

    def _make(path: Path | str = ".", infores_id: str = "infores:test-kg", **overrides: Any) -> dict[str, Any]:
        rig: dict[str, Any] = {
            "source_info": {
                "infores_id": infores_id,
                "terms_of_use_info": {"license_name": "CC0 1.0 Universal"},
                "data_access_locations": ["Test source - https://example.org/data"],
                "source_status": "unknown",
            },
            "ingest_info": {"utility": "Test utility.", "scope": "Test scope."},
            "provenance_info": {"contributions": ["Test author - code author"]},
            "artifact_base_url": f"https://example.org/{str(infores_id).removeprefix('infores:')}",
            "artifact_base_path": str(path),
        }
        for key, value in overrides.items():
            if key in ("source_info", "ingest_info", "provenance_info") and isinstance(value, dict) and key in rig:
                rig[key].update(value)
            else:
                rig[key] = value
        return rig

    return _make
