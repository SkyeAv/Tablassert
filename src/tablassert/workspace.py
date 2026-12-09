"""Initialize and explicitly migrate Tablassert's user-global workspace."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Literal, TypeAlias

from tablassert.errors import TablassertError
from tablassert.utils import BASE

_MAX_PROJECT_LENGTH: int = 128
WorkspaceErrorCodes: TypeAlias = Literal[
    "workspace-source-invalid", "workspace-project-invalid", "workspace-destination-conflict", "workspace-cross-device", "workspace-move-failed"
]
_SHARED_CONTAINERS: tuple[str, ...] = ("store", "log", "models")
_LEGACY_MODEL_NAMES: tuple[str, ...] = ("sapbert-babel", "sapbert-babel-v2026-07-22")
_WORKSPACE_README: str = """# Tablassert workspace

This directory holds user-global Tablassert runtime state. It is not project
configuration and does not need to be checked into version control.

## Layout

- `store/`: shared, content-addressed compiled subgraph parquet files. This is a
  disposable cache; Tablassert rebuilds missing entries from graph and table configs.
- `log/`: shared rotating `tablassert.log` files when the optional `log` extra is installed.
- `models/sapbert-babel-v2026-07-22/`: the shared downloaded SapBERT checkpoint used by QC.
- `projects/<name>/`: project-specific experiment outputs, agent state, and other
  artifacts preserved by workspace migration. These are not managed as cache entries.

## Location overrides

The default is `~/.config/tablassert`. An absolute `XDG_CONFIG_HOME` changes the
parent directory. `TABLASSERT_HOME` takes precedence and must be a non-empty
absolute path after `~` expansion.

```bash
export TABLASSERT_HOME=/absolute/path/to/tablassert
```

## Inspect or initialize

```bash
tablassert workspace
```

Initialization creates missing directories and this README. It never overwrites an
existing README or any cached, model, log, or project artifact.

## Migrate a project-local workspace

Inspect the complete plan without creating, moving, or deleting anything:

```bash
tablassert migrate-workspace .tablassert --dry-run
```

Then run the explicit migration:

```bash
tablassert migrate-workspace .tablassert
```

Use `--project NAME` to override the archive name, which defaults to the source
parent's directory name. Shared store, log, and model entries move to their global
directories. Every other entry moves under `projects/NAME/` unchanged.

Migration preflights every destination and refuses to overwrite or recursively merge
existing entries. It accepts only same-filesystem renames; cross-device requests fail
before movement. Run no active Tablassert builds against the source during migration.
Other projects are never discovered or migrated automatically.

## Maintenance

Remove `store/` entries only when a cold cache is acceptable. Keep `projects/` until
the archived experiment or agent artifacts are no longer needed. Model and log cleanup
is manual; migration never performs garbage collection.
"""


@dataclass(frozen=True)
class Move:
    """One preflighted same-filesystem rename."""

    source: Path
    destination: Path


@dataclass(frozen=True)
class MigrationPlan:
    """Complete migration mapping plus source directories to remove after moving."""

    source: Path
    base: Path
    project: str
    moves: tuple[Move, ...]
    cleanup: tuple[Path, ...]


def _workspace_error(message: str, code: WorkspaceErrorCodes) -> TablassertError:
    return TablassertError(message, code=code)


def initialize_workspace(base: Path | None = None) -> Path:
    """Create the private global layout and a README without replacing user content."""
    base_path: Path = (BASE if base is None else base).expanduser().resolve()
    if (base_path.exists() and not base_path.is_dir()) or (base_path.is_symlink() and not base_path.is_dir()):
        raise _workspace_error(f"workspace destination is not a directory: {base_path}", "workspace-destination-conflict")
    base_path.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in (*_SHARED_CONTAINERS, "projects"):
        (base_path / name).mkdir(mode=0o700, exist_ok=True)
    try:
        with (base_path / "README.md").open("x", encoding="utf-8") as readme:
            readme.write(_WORKSPACE_README)
    except FileExistsError:
        pass
    return base_path


def _shared_children(source: Path) -> tuple[Path, ...]:
    if not source.exists() and not source.is_symlink():
        return ()
    if source.is_symlink() or not source.is_dir():
        raise _workspace_error(f"shared workspace entry must be a real directory: {source}", "workspace-source-invalid")
    return tuple(sorted(source.iterdir(), key=lambda path: path.name))


def _filesystem_id(path: Path) -> int:
    """Return the device for a path or its nearest existing destination ancestor."""
    candidate: Path = path
    while not candidate.exists() and candidate.parent != candidate:
        candidate = candidate.parent
    return candidate.stat().st_dev


def _validate_project(project: str) -> None:
    if not project or project in (".", "..") or "/" in project or "\\" in project or len(project) > _MAX_PROJECT_LENGTH:
        raise _workspace_error(
            f"project must be a non-empty single path component of at most {_MAX_PROJECT_LENGTH} characters; got {project!r}",
            "workspace-project-invalid",
        )


def build_migration_plan(source: Path = Path(".tablassert"), project: str | None = None, *, base: Path | None = None) -> MigrationPlan:
    """Validate and preflight a complete legacy-to-global mapping without writing."""
    try:
        if source.is_symlink():
            raise _workspace_error(f"workspace source must not be a symlink: {source}", "workspace-source-invalid")
        source_path: Path = source.expanduser().resolve(strict=True)
    except TablassertError:
        raise
    except (OSError, RuntimeError) as exc:
        raise _workspace_error(f"workspace source must be an existing real directory: {source} ({exc})", "workspace-source-invalid") from exc
    if not source_path.is_dir():
        raise _workspace_error(f"workspace source must be an existing real directory: {source_path}", "workspace-source-invalid")

    base_path: Path = (BASE if base is None else base).expanduser().resolve()
    if (base_path.exists() and not base_path.is_dir()) or (base_path.is_symlink() and not base_path.is_dir()):
        raise _workspace_error(f"workspace destination is not a directory: {base_path}", "workspace-destination-conflict")
    if source_path == base_path or base_path in source_path.parents or source_path in base_path.parents:
        raise _workspace_error(
            f"workspace source and destination cannot contain one another: {source_path} and {base_path}", "workspace-source-invalid"
        )

    project_name: str = source_path.parent.name if project is None else project
    _validate_project(project_name)
    moves: list[Move] = []
    cleanup: list[Path] = [source_path]
    for name in _SHARED_CONTAINERS:
        container: Path = source_path / name
        children: tuple[Path, ...] = _shared_children(container)
        if container.exists():
            cleanup.append(container)
        moves.extend(Move(child, base_path / name / child.name) for child in children)

    for model_name in _LEGACY_MODEL_NAMES:
        legacy_model: Path = source_path / model_name
        if legacy_model.exists() or legacy_model.is_symlink():
            if legacy_model.is_symlink() or not legacy_model.is_dir():
                raise _workspace_error(f"legacy SapBERT path must be a real directory: {legacy_model}", "workspace-source-invalid")
            moves.append(Move(legacy_model, base_path / "models" / model_name))

    shared_names: set[str] = {*_SHARED_CONTAINERS, *_LEGACY_MODEL_NAMES}
    for entry in sorted(source_path.iterdir(), key=lambda path: path.name):
        if entry.name not in shared_names:
            moves.append(Move(entry, base_path / "projects" / project_name / entry.name))

    seen: set[Path] = set()
    for move in moves:
        if move.destination in seen or move.destination.exists() or move.destination.is_symlink():
            raise _workspace_error(f"workspace destination already exists: {move.destination}", "workspace-destination-conflict")
        seen.add(move.destination)
        if move.source.lstat().st_dev != _filesystem_id(move.destination):
            raise _workspace_error(
                f"cross-device migration is not supported; move {move.source} to a workspace on the same filesystem as {move.destination}",
                "workspace-cross-device",
            )

    ordered_moves: tuple[Move, ...] = tuple(sorted(moves, key=lambda move: str(move.source)))
    ordered_cleanup: tuple[Path, ...] = tuple(sorted(cleanup, key=lambda path: len(path.parts), reverse=True))
    return MigrationPlan(source_path, base_path, project_name, ordered_moves, ordered_cleanup)


def execute_migration(plan: MigrationPlan) -> None:
    """Execute a preflighted plan, rejecting new conflicts and reporting OS failures."""
    initialize_workspace(plan.base)
    for move in plan.moves:
        if move.destination.exists() or move.destination.is_symlink():
            raise _workspace_error(f"workspace destination appeared before move: {move.destination}", "workspace-destination-conflict")
        move.destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            move.source.rename(move.destination)
        except OSError as exc:
            raise _workspace_error(f"could not move {move.source} to {move.destination}: {exc}", "workspace-move-failed") from exc
    for directory in plan.cleanup:
        try:
            directory.rmdir()
        except OSError as exc:
            raise _workspace_error(
                f"workspace entries were moved, but emptied source directory {directory} could not be removed: {exc}", "workspace-move-failed"
            ) from exc
