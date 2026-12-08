"""Global workspace resolution and safe migration tests.

The path tests protect the move away from cwd-local hidden state. Migration tests are
added with the CLI story; keeping all workspace coverage here makes the data-safety
contract visible in one place.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from tablassert import log, qc, utils
from tablassert.errors import TablassertError

IMPORT_BASE: Path = utils.BASE
IMPORT_STORE: Path = utils.STORE
IMPORT_MODELS: Path = utils.MODELS
IMPORT_PROJECTS: Path = utils.PROJECTS
IMPORT_LOG: Path = log.LOGASSERT
IMPORT_MODEL: Path = qc.MODEL


def test_workspace_root_defaults_to_xdg_config_directory(monkeypatch: pytest.MonkeyPatch) -> None:
    """With no overrides, runtime artifacts belong under ~/.config/tablassert.

    WHY: a build invoked from different projects must still use the same workspace,
    rather than silently recreating hidden state in each current directory.
    """
    monkeypatch.delenv("TABLASSERT_HOME")
    monkeypatch.delenv("XDG_CONFIG_HOME")
    assert utils.workspace_root() == Path.home() / ".config" / "tablassert"


def test_workspace_root_honors_absolute_xdg_config_home(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """An absolute XDG_CONFIG_HOME relocates the default application directory.

    WHY: this is the standard user-level override documented by the XDG Base
    Directory Specification and avoids hardcoding one home-layout assumption.
    """
    monkeypatch.delenv("TABLASSERT_HOME")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    assert utils.workspace_root() == tmp_path / "xdg" / "tablassert"


@pytest.mark.parametrize("value", ["", "relative-config"])
def test_workspace_root_ignores_empty_or_relative_xdg_config_home(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """Empty and relative XDG paths fall back to ~/.config.

    WHY: the XDG specification declares relative values invalid, and silently making
    them cwd-relative would recreate the local hidden-directory problem.
    """
    monkeypatch.delenv("TABLASSERT_HOME")
    monkeypatch.setenv("XDG_CONFIG_HOME", value)
    assert utils.workspace_root() == Path.home() / ".config" / "tablassert"


def test_tablassert_home_takes_precedence_and_expands_user(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """TABLASSERT_HOME is the highest-priority workspace override.

    WHY: test workers, containers, and users with large shared caches need one
    application-specific override even when their global XDG location is set.
    """
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "ignored"))
    monkeypatch.setenv("TABLASSERT_HOME", "~/custom-tablassert")
    assert utils.workspace_root() == Path.home() / "custom-tablassert"


@pytest.mark.parametrize("value", ["", "relative", "./relative", "~tablassert-user-that-does-not-exist-71f34c"])
def test_tablassert_home_rejects_empty_or_relative_values(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """Invalid explicit overrides fail with a stable code instead of falling back.

    WHY: a typo must never write artifacts to an unexpected local or global path.
    """
    monkeypatch.setenv("TABLASSERT_HOME", value)
    with pytest.raises(TablassertError) as excinfo:
        utils.workspace_root()
    assert excinfo.value.code == "workspace-invalid-home"
    assert "TABLASSERT_HOME" in str(excinfo.value)


def test_runtime_constants_use_the_organized_layout() -> None:
    """Store, logs, models, and project archives have distinct stable homes.

    WHY: this pins the public path constants so experiment data cannot become mixed
    with disposable subgraph parquet or the downloaded SapBERT model.
    """
    assert IMPORT_STORE == IMPORT_BASE / "store"
    assert IMPORT_MODELS == IMPORT_BASE / "models"
    assert IMPORT_PROJECTS == IMPORT_BASE / "projects"
    assert IMPORT_LOG == IMPORT_BASE / "log"
    assert IMPORT_MODEL == IMPORT_MODELS / "sapbert-babel"
    assert IMPORT_BASE.stat().st_mode & 0o777 == 0o700
    assert IMPORT_STORE.stat().st_mode & 0o777 == 0o700
