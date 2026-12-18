"""Global workspace resolution and safe migration tests.

The path tests protect the move away from cwd-local hidden state. Migration tests are
added with the CLI story; keeping all workspace coverage here makes the data-safety
contract visible in one place.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from tablassert import cli, log, qc, utils, workspace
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
    monkeypatch.delenv("TABLASSERT_DIR", raising=False)
    monkeypatch.delenv("TABLASSERT_HOME")
    monkeypatch.delenv("XDG_CONFIG_HOME")
    assert utils.workspace_root() == Path.home() / ".config" / "tablassert"


def test_workspace_root_honors_absolute_xdg_config_home(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """An absolute XDG_CONFIG_HOME relocates the default application directory.

    WHY: this is the standard user-level override documented by the XDG Base
    Directory Specification and avoids hardcoding one home-layout assumption.
    """
    monkeypatch.delenv("TABLASSERT_DIR", raising=False)
    monkeypatch.delenv("TABLASSERT_HOME")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    assert utils.workspace_root() == tmp_path / "xdg" / "tablassert"


@pytest.mark.parametrize("value", ["", "relative-config"])
def test_workspace_root_ignores_empty_or_relative_xdg_config_home(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """Empty and relative XDG paths fall back to ~/.config.

    WHY: the XDG specification declares relative values invalid, and silently making
    them cwd-relative would recreate the local hidden-directory problem.
    """
    monkeypatch.delenv("TABLASSERT_DIR", raising=False)
    monkeypatch.delenv("TABLASSERT_HOME")
    monkeypatch.setenv("XDG_CONFIG_HOME", value)
    assert utils.workspace_root() == Path.home() / ".config" / "tablassert"


def test_tablassert_home_takes_precedence_and_expands_user(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """TABLASSERT_HOME remains a compatible override above XDG_CONFIG_HOME.

    WHY: existing test workers, containers, and users with large shared caches must
    keep working after TABLASSERT_DIR becomes the preferred variable.
    """
    monkeypatch.delenv("TABLASSERT_DIR", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "ignored"))
    monkeypatch.setenv("TABLASSERT_HOME", "~/custom-tablassert")
    assert utils.workspace_root() == Path.home() / "custom-tablassert"


def test_tablassert_dir_takes_precedence_over_home_and_xdg(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """TABLASSERT_DIR is the highest-priority workspace override.

    WHY: users need one explicit variable that replaces the ~/.config-based directory
    even when an older TABLASSERT_HOME or XDG_CONFIG_HOME setting is still exported.
    """
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.setenv("TABLASSERT_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("TABLASSERT_DIR", "~/tablassert-dir")
    assert utils.workspace_root() == Path.home() / "tablassert-dir"


@pytest.mark.parametrize("value", ["", "relative", "./relative", "~tablassert-user-that-does-not-exist-71f34c"])
def test_tablassert_dir_rejects_empty_or_relative_values(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, value: str) -> None:
    """An invalid TABLASSERT_DIR fails instead of falling back to TABLASSERT_HOME.

    WHY: falling back would hide a typo and write large artifacts to a different directory.
    """
    monkeypatch.setenv("TABLASSERT_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("TABLASSERT_DIR", value)
    with pytest.raises(TablassertError) as excinfo:
        utils.workspace_root()
    assert excinfo.value.code == "workspace-invalid-dir"
    assert "TABLASSERT_DIR" in str(excinfo.value)


@pytest.mark.parametrize("value", ["", "relative", "./relative", "~tablassert-user-that-does-not-exist-71f34c"])
def test_tablassert_home_rejects_empty_or_relative_values(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """Invalid explicit overrides fail with a stable code instead of falling back.

    WHY: a typo must never write artifacts to an unexpected local or global path.
    """
    monkeypatch.delenv("TABLASSERT_DIR", raising=False)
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
    assert utils.FULLMAP == IMPORT_BASE / "fullmap"
    assert utils.FULLMAP_DB == IMPORT_BASE / "fullmap" / "data" / "fullmap.redb"
    assert utils.FULLMAP_DOWNLOADS == IMPORT_BASE / "fullmap" / "downloads"
    assert IMPORT_LOG == IMPORT_BASE / "log"
    assert IMPORT_MODEL == IMPORT_MODELS / "sapbert-babel-v2026-07-22"


def test_ensure_store_creates_a_private_store_on_demand(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Store creation happens at build time, not package import.

    WHY: commands such as ``migrate-workspace --dry-run`` must be side-effect free,
    so importing or resolving paths can never create the global workspace.
    """
    store: Path = tmp_path / "global" / "store"
    monkeypatch.setattr(utils, "STORE", store)
    assert utils.ensure_store() == store
    assert store.stat().st_mode & 0o777 == 0o700
    assert store.parent.stat().st_mode & 0o777 == 0o700


def test_initialize_workspace_creates_private_layout_and_preserves_readme(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The workspace command initializes a documented private layout exactly once.

    WHY: users need a stable place for shared state, and an existing README may contain
    local notes that initialization must never overwrite.
    """
    base: Path = tmp_path / "global"
    monkeypatch.setattr(workspace, "BASE", base)
    assert cli.workspace() is None
    assert capsys.readouterr().out.strip() == str(base)
    for name in ("store", "log", "models", "fullmap", "projects"):
        assert (base / name).is_dir()
        assert (base / name).stat().st_mode & 0o777 == 0o700
    assert base.stat().st_mode & 0o777 == 0o700
    text: str = (base / "README.md").read_text()
    for expected in (
        "store/",
        "log/",
        "models/sapbert-babel-v2026-07-22/",
        "fullmap/data/fullmap.redb",
        "fullmap/downloads/",
        "projects/",
        "TABLASSERT_DIR",
        "TABLASSERT_HOME",
        "XDG_CONFIG_HOME",
        "--dry-run",
        "disposable cache",
        "Maintenance",
        "never performs garbage collection",
    ):
        assert expected in text

    (base / "README.md").write_text("local notes\n")
    workspace.initialize_workspace(base)
    assert (base / "README.md").read_text() == "local notes\n"


def test_initialize_workspace_rejects_a_file_root(tmp_path: Path) -> None:
    """A regular file at BASE is a loud conflict, not a mkdir traceback.

    WHY: initialization must report the destination problem with the same stable
    conflict code used by migration preflight.
    """
    base: Path = tmp_path / "global"
    base.write_text("not a directory")
    with pytest.raises(TablassertError) as excinfo:
        workspace.initialize_workspace(base)
    assert excinfo.value.code == "workspace-destination-conflict"


def _seed_local_workspace(source: Path) -> None:
    """Create representative shared and project-owned legacy artifacts."""
    (source / "store").mkdir(parents=True)
    (source / "store" / "section.parquet").write_bytes(b"parquet")
    (source / "log").mkdir()
    (source / "log" / "tablassert.log").write_text("log line\n")
    (source / "sapbert-babel").mkdir()
    (source / "sapbert-babel" / "config.json").write_text("legacy model")
    (source / "models" / "other-model").mkdir(parents=True)
    (source / "models" / "other-model" / "weights.bin").write_bytes(b"weights")
    (source / "experiment").mkdir()
    (source / "experiment" / "result.json").write_text("result")
    (source / "agent-state.json").write_text("state")


def test_migration_routes_shared_and_project_artifacts_then_removes_source(tmp_path: Path) -> None:
    """Migration separates reusable runtime state from project-owned experiment data.

    WHY: this is the central organization contract; every source byte must land at its
    planned global destination and the emptied legacy directory must disappear.
    """
    source: Path = tmp_path / "demo" / ".tablassert"
    base: Path = tmp_path / "global"
    _seed_local_workspace(source)
    plan: workspace.MigrationPlan = workspace.build_migration_plan(source, base=base)
    assert plan.project == "demo"
    assert len(plan.moves) == 6
    workspace.execute_migration(plan)

    assert not source.exists()
    assert (base / "store" / "section.parquet").read_bytes() == b"parquet"
    assert (base / "log" / "tablassert.log").read_text() == "log line\n"
    assert (base / "models" / "sapbert-babel" / "config.json").read_text() == "legacy model"
    assert (base / "models" / "other-model" / "weights.bin").read_bytes() == b"weights"
    assert (base / "projects" / "demo" / "experiment" / "result.json").read_text() == "result"
    assert (base / "projects" / "demo" / "agent-state.json").read_text() == "state"
    assert (base / "README.md").is_file()


def test_migration_routes_current_versioned_model_to_shared_models(tmp_path: Path) -> None:
    """The current legacy model cache remains shared instead of becoming project data."""
    source: Path = tmp_path / "demo" / ".tablassert"
    model_name: str = "sapbert-babel-v2026-07-22"
    (source / model_name).mkdir(parents=True)
    (source / model_name / "config.json").write_text("current model")
    base: Path = tmp_path / "global"
    plan: workspace.MigrationPlan = workspace.build_migration_plan(source, base=base)
    assert plan.moves == (workspace.Move(source / model_name, base / "models" / model_name),)
    workspace.execute_migration(plan)
    assert (base / "models" / model_name / "config.json").read_text() == "current model"
    assert not (base / "projects" / "demo" / model_name).exists()


def test_empty_migration_initializes_destination_and_removes_source(tmp_path: Path) -> None:
    """An empty legacy directory is a successful no-op with initialized global state.

    WHY: repeated or partially completed user cleanup should not be reported as a
    missing-source failure when the source directory itself is present and empty.
    """
    source: Path = tmp_path / "demo" / ".tablassert"
    source.mkdir(parents=True)
    base: Path = tmp_path / "global"
    plan: workspace.MigrationPlan = workspace.build_migration_plan(source, base=base)
    assert plan.moves == ()
    workspace.execute_migration(plan)
    assert not source.exists()
    assert (base / "README.md").is_file()


def test_cli_dry_run_prints_full_plan_without_side_effects(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Dry-run exposes every move without creating the global root or moving data.

    WHY: users migrating multi-gigabyte workspaces need to inspect the exact mapping
    before authorizing a rename.
    """
    source: Path = tmp_path / "demo" / ".tablassert"
    _seed_local_workspace(source)
    base: Path = tmp_path / "global"
    monkeypatch.setattr(workspace, "BASE", base)
    cli.migrate_workspace(source, dry_run=True)
    output: str = capsys.readouterr().out
    assert output.count(" -> ") == 6
    assert "Dry run" in output
    assert not base.exists()
    assert (source / "store" / "section.parquet").is_file()
    assert (source / "experiment" / "result.json").is_file()


def test_cli_empty_dry_run_reports_no_entries_without_side_effects(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An empty source has an explicit no-entry dry-run plan and no destination side effects.

    WHY: repeated cleanup should not look like an error or silently initialize global
    state while the user only requested a preview.
    """
    source: Path = tmp_path / "demo" / ".tablassert"
    source.mkdir(parents=True)
    base: Path = tmp_path / "global"
    monkeypatch.setattr(workspace, "BASE", base)
    cli.migrate_workspace(source, dry_run=True)
    output: str = capsys.readouterr().out
    assert "no entries to migrate" in output
    assert "Dry run" in output
    assert not base.exists()
    assert source.is_dir()


@pytest.mark.parametrize("override_variable", ["TABLASSERT_HOME", "TABLASSERT_DIR"])
def test_real_cli_dry_run_has_no_workspace_side_effects(tmp_path: Path, override_variable: str) -> None:
    """A subprocess CLI dry-run must honor either override without creating its global root.

    WHY: importing the CLI pulls in path and logging modules. This guards the boundary
    that neither module may create directories before the command explicitly acts.
    """
    source: Path = tmp_path / "demo" / ".tablassert"
    (source / "store").mkdir(parents=True)
    (source / "store" / "section.parquet").write_bytes(b"source")
    global_root: Path = tmp_path / "global"
    env: dict[str, str] = {key: value for key, value in os.environ.items() if key not in {"TABLASSERT_DIR", "TABLASSERT_HOME"}}
    env[override_variable] = str(global_root)
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; sys.argv = ['tablassert', 'migrate-workspace', *sys.argv[1:]]; from tablassert.cli_entry import main; main()",
            str(source),
            "--dry-run",
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "Dry run" in result.stdout
    assert str(global_root) in result.stdout
    assert not global_root.exists()
    assert (source / "store" / "section.parquet").read_bytes() == b"source"


@pytest.mark.parametrize("source_kind", ["missing", "file", "symlink"])
def test_migration_rejects_missing_file_and_symlink_sources(tmp_path: Path, source_kind: str) -> None:
    """Only a real source directory can be migrated.

    WHY: missing paths, regular files, and symlinked roots have different ownership
    semantics; guessing could move data outside the directory the user selected.
    """
    source: Path = tmp_path / ".tablassert"
    if source_kind == "file":
        source.write_text("not a directory")
    elif source_kind == "symlink":
        target: Path = tmp_path / "target"
        target.mkdir()
        source.symlink_to(target, target_is_directory=True)
    with pytest.raises(TablassertError) as excinfo:
        workspace.build_migration_plan(source, base=tmp_path / "global")
    assert excinfo.value.code == "workspace-source-invalid"


def test_migration_rejects_non_directory_shared_entries(tmp_path: Path) -> None:
    """A legacy store/log/models path must be a real directory when present.

    WHY: treating a regular file or symlink as a shared directory would produce an
    incomplete plan and strand data in the old source root.
    """
    source: Path = tmp_path / ".tablassert"
    source.mkdir()
    (source / "store").write_text("not a directory")
    with pytest.raises(TablassertError) as excinfo:
        workspace.build_migration_plan(source, base=tmp_path / "global")
    assert excinfo.value.code == "workspace-source-invalid"


def test_migration_rejects_source_and_destination_containment(tmp_path: Path) -> None:
    """Source and destination may not contain one another in either direction.

    WHY: nesting can make a migration rename its own destination or recursively plan
    artifacts that are already in the global workspace.
    """
    base: Path = tmp_path / "global"
    nested_source: Path = base / "projects" / "demo"
    nested_source.mkdir(parents=True)
    with pytest.raises(TablassertError) as nested:
        workspace.build_migration_plan(nested_source, base=base)
    assert nested.value.code == "workspace-source-invalid"

    source: Path = tmp_path / ".tablassert"
    source.mkdir()
    with pytest.raises(TablassertError) as enclosing:
        workspace.build_migration_plan(source, base=source / "global")
    assert enclosing.value.code == "workspace-source-invalid"


@pytest.mark.parametrize("project", ["", ".", "..", "a/b", "a\\b", "x" * 129])
def test_migration_rejects_unsafe_project_names(tmp_path: Path, project: str) -> None:
    """Project names must be bounded single path components without traversal.

    WHY: this prevents path traversal and ambiguous archive names while allowing ordinary
    source-parent names that contain spaces, dots, or non-ASCII characters.
    """
    source: Path = tmp_path / ".tablassert"
    source.mkdir()
    with pytest.raises(TablassertError) as excinfo:
        workspace.build_migration_plan(source, project=project, base=tmp_path / "global")
    assert excinfo.value.code == "workspace-project-invalid"


def test_cli_conflict_preflight_moves_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A conflict late in the plan prevents even the first shared artifact from moving.

    WHY: preflight must cover all destinations before execution; otherwise a project
    collision could leave shared caches migrated while the source is only partly archived.
    """
    source: Path = tmp_path / "demo" / ".tablassert"
    _seed_local_workspace(source)
    base: Path = tmp_path / "global"
    conflict: Path = base / "projects" / "demo" / "experiment"
    conflict.mkdir(parents=True)
    monkeypatch.setattr(workspace, "BASE", base)
    with pytest.raises(TablassertError) as excinfo:
        cli.migrate_workspace(source)
    assert excinfo.value.code == "workspace-destination-conflict"
    assert str(conflict) in str(excinfo.value)
    assert (source / "store" / "section.parquet").is_file()
    assert (source / "experiment" / "result.json").is_file()
    assert not (base / "store" / "section.parquet").exists()


def test_migration_rejects_duplicate_model_destinations(tmp_path: Path) -> None:
    """Legacy and already-grouped SapBERT paths cannot both claim one destination.

    WHY: no-overwrite applies even when the colliding source entries originate inside
    the same legacy workspace and the destination does not exist yet.
    """
    source: Path = tmp_path / ".tablassert"
    (source / "sapbert-babel").mkdir(parents=True)
    (source / "models" / "sapbert-babel").mkdir(parents=True)
    with pytest.raises(TablassertError) as excinfo:
        workspace.build_migration_plan(source, base=tmp_path / "global")
    assert excinfo.value.code == "workspace-destination-conflict"


def test_migration_rejects_cross_device_moves_before_execution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cross-device requests fail during planning, before global initialization.

    WHY: rename cannot cross filesystems, and a multi-gigabyte copy/delete fallback
    could leave a dangerous partial migration.
    """
    source: Path = tmp_path / ".tablassert"
    _seed_local_workspace(source)
    monkeypatch.setattr(workspace, "_filesystem_id", lambda path: 1 if path == source or source in path.parents else 2)
    with pytest.raises(TablassertError) as excinfo:
        workspace.build_migration_plan(source, base=tmp_path / "global")
    assert excinfo.value.code == "workspace-cross-device"
    assert (source / "store" / "section.parquet").is_file()
    assert not (tmp_path / "global").exists()


def test_migration_rejects_non_directory_destination_ancestor_during_preflight(tmp_path: Path) -> None:
    """A file where the project archive directory belongs blocks the whole plan.

    WHY: accepting the ancestor's device would let earlier shared moves execute before
    project parent creation fails, violating the all-destinations-preflighted contract.
    """
    source: Path = tmp_path / "demo" / ".tablassert"
    _seed_local_workspace(source)
    base: Path = tmp_path / "global"
    (base / "projects").mkdir(parents=True)
    (base / "projects" / "demo").write_text("not a directory")
    with pytest.raises(TablassertError) as excinfo:
        workspace.build_migration_plan(source, base=base)
    assert excinfo.value.code == "workspace-destination-conflict"
    assert (source / "store" / "section.parquet").is_file()


@pytest.mark.parametrize("container", ["store", "projects/demo"])
def test_migration_rejects_symlinked_destination_components(tmp_path: Path, container: str) -> None:
    """Destination containers may not redirect migrated artifacts outside the workspace."""
    source: Path = tmp_path / "demo" / ".tablassert"
    _seed_local_workspace(source)
    base: Path = tmp_path / "global"
    linked: Path = base / container
    linked.parent.mkdir(parents=True, exist_ok=True)
    outside: Path = tmp_path / "outside"
    outside.mkdir()
    linked.symlink_to(outside, target_is_directory=True)
    with pytest.raises(TablassertError) as excinfo:
        workspace.build_migration_plan(source, base=base)
    assert excinfo.value.code == "workspace-destination-conflict"
    assert str(linked) in str(excinfo.value)
    assert not any(outside.iterdir())


def test_execute_rejects_destination_that_appears_after_preflight(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A destination created after planning is still never overwritten.

    WHY: preflight alone is not enough at the execution boundary. This checks the final
    destination guard before rename, protecting user data if state changes between steps.
    """
    source: Path = tmp_path / ".tablassert"
    (source / "store").mkdir(parents=True)
    artifact: Path = source / "store" / "section.parquet"
    artifact.write_bytes(b"source")
    base: Path = tmp_path / "global"
    plan: workspace.MigrationPlan = workspace.build_migration_plan(source, base=base)

    original_initialize = workspace.initialize_workspace

    def initialize_then_create_conflict(base_path: Path) -> Path:
        result: Path = original_initialize(base_path)
        conflict: Path = plan.moves[0].destination
        conflict.write_bytes(b"existing destination")
        return result

    monkeypatch.setattr(workspace, "initialize_workspace", initialize_then_create_conflict)
    with pytest.raises(TablassertError) as excinfo:
        workspace.execute_migration(plan)
    assert excinfo.value.code == "workspace-destination-conflict"
    assert "appeared before move" in str(excinfo.value)
    assert artifact.read_bytes() == b"source"
    assert plan.moves[0].destination.read_bytes() == b"existing destination"


def test_darwin_rename_uses_native_excl_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """macOS receives RENAME_EXCL=0x4, not Linux's RENAME_NOREPLACE=0x1."""

    class FakeRename:
        def __init__(self) -> None:
            self.calls: list[tuple[object, ...]] = []
            self.argtypes: list[object] = []
            self.restype: object = None

        def __call__(self, *args: object) -> int:
            self.calls.append(args)
            return 0

    rename: FakeRename = FakeRename()
    monkeypatch.setattr(workspace.sys, "platform", "darwin")
    monkeypatch.setattr(workspace.ctypes, "CDLL", lambda *args, **kwargs: SimpleNamespace(renameatx_np=rename))
    workspace._rename_noreplace(Path("source"), Path("destination"))
    assert rename.calls == [(-2, b"source", -2, b"destination", 0x4)]


@pytest.mark.parametrize("source_kind", ["file", "directory"])
def test_execute_atomic_no_replace_preserves_concurrent_destination(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_kind: str) -> None:
    """A destination created between the final check and rename is never replaced.

    WHY: the execution-boundary existence check cannot close a concurrent-writer race;
    the native no-replace rename must reject both file and directory collisions atomically.
    """
    source: Path = tmp_path / ".tablassert"
    if source_kind == "file":
        (source / "store").mkdir(parents=True)
        artifact: Path = source / "store" / "section.parquet"
        artifact.write_bytes(b"source")
    else:
        artifact = source / "experiment"
        artifact.mkdir(parents=True)
        (artifact / "result.json").write_text("source")
    plan: workspace.MigrationPlan = workspace.build_migration_plan(source, base=tmp_path / "global")
    move: workspace.Move = plan.moves[0]
    real_rename = workspace._rename_noreplace

    def create_conflict_then_rename(source_path: Path, destination_path: Path) -> None:
        if source_kind == "file":
            destination_path.write_bytes(b"existing destination")
        else:
            destination_path.mkdir()
            (destination_path / "existing.json").write_text("existing destination")
        real_rename(source_path, destination_path)

    monkeypatch.setattr(workspace, "_rename_noreplace", create_conflict_then_rename)
    with pytest.raises(TablassertError) as excinfo:
        workspace.execute_migration(plan)
    assert excinfo.value.code == "workspace-destination-conflict"
    assert artifact.exists()
    if source_kind == "file":
        assert move.destination.read_bytes() == b"existing destination"
    else:
        assert (move.destination / "existing.json").read_text() == "existing destination"


def test_execute_reports_rename_failure_with_both_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An OS rename failure names its source and destination with a stable code.

    WHY: filesystem failures after preflight must remain actionable and can never be
    swallowed as a successful migration.
    """
    source: Path = tmp_path / ".tablassert"
    (source / "store").mkdir(parents=True)
    (source / "store" / "section.parquet").write_bytes(b"parquet")
    plan: workspace.MigrationPlan = workspace.build_migration_plan(source, base=tmp_path / "global")

    def fail_rename(source_path: Path, destination_path: Path) -> None:
        raise OSError("injected rename failure")

    monkeypatch.setattr(workspace, "_rename_noreplace", fail_rename)
    with pytest.raises(TablassertError) as excinfo:
        workspace.execute_migration(plan)
    assert excinfo.value.code == "workspace-move-failed"
    assert str(plan.moves[0].source) in str(excinfo.value)
    assert str(plan.moves[0].destination) in str(excinfo.value)
    assert "migration may be partially applied" in str(excinfo.value)
    assert "resolve destination conflicts before retrying" in str(excinfo.value)
    assert (source / "store" / "section.parquet").is_file()


def test_execute_reports_cleanup_failure_as_partial_migration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cleanup errors explicitly disclose that entries were already moved.

    WHY: a nonempty or locked source directory discovered after renaming must not be
    presented as though no migration occurred.
    """
    source: Path = tmp_path / ".tablassert"
    (source / "store").mkdir(parents=True)
    (source / "store" / "section.parquet").write_bytes(b"parquet")
    base: Path = tmp_path / "global"
    plan: workspace.MigrationPlan = workspace.build_migration_plan(source, base=base)

    def fail_rmdir(self: Path) -> None:
        raise OSError("injected cleanup failure")

    monkeypatch.setattr(Path, "rmdir", fail_rmdir)
    with pytest.raises(TablassertError) as excinfo:
        workspace.execute_migration(plan)
    assert excinfo.value.code == "workspace-move-failed"
    assert "entries were moved" in str(excinfo.value)
    assert (base / "store" / "section.parquet").read_bytes() == b"parquet"
