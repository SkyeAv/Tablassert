from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Literal

from tablassert import rs
from tablassert.errors import SourceFileError, TablassertError


def _explicit_workspace(name: str, code: Literal["workspace-invalid-dir", "workspace-invalid-home"]) -> Path | None:
    """Return a validated absolute workspace override, or ``None`` when it is unset."""
    override: str | None = os.environ.get(name)
    if override is None:
        return None
    try:
        path: Path = Path(override).expanduser()
    except (OSError, RuntimeError) as exc:
        raise TablassertError(f"{name} is invalid: {override!r} ({exc})", code=code) from exc
    if not override or not path.is_absolute():
        raise TablassertError(f"{name} must be a non-empty absolute path after ~ expansion; got {override!r}", code=code)
    return path


def workspace_root() -> Path:
    """Resolve the user-global Tablassert workspace without creating it.

    ``TABLASSERT_DIR`` is the highest-priority application-specific override.
    ``TABLASSERT_HOME`` remains supported below it. Both must be absolute after
    expanding ``~``. Otherwise an absolute ``XDG_CONFIG_HOME`` is honored; empty or
    relative XDG values fall back to ``~/.config`` as required by the XDG Base
    Directory Specification.
    """
    path: Path | None = _explicit_workspace("TABLASSERT_DIR", "workspace-invalid-dir")
    if path is None:
        path = _explicit_workspace("TABLASSERT_HOME", "workspace-invalid-home")
    if path is not None:
        return path

    xdg_config: str = os.environ.get("XDG_CONFIG_HOME", "")
    config_home: Path = Path(xdg_config) if xdg_config and Path(xdg_config).is_absolute() else Path.home() / ".config"
    return config_home / "tablassert"


BASE: Path = workspace_root()
STORE: Path = BASE / "store"
MODELS: Path = BASE / "models"
PROJECTS: Path = BASE / "projects"


def ensure_store() -> Path:
    """Create the private section-store directory on first build use.

    Importing Tablassert must not create global directories: CLI commands such as
    ``migrate-workspace --dry-run`` promise no filesystem side effects.
    """
    STORE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    STORE.mkdir(mode=0o700, exist_ok=True)
    return STORE


def mkhash(x: Any) -> str:
    # xxh64 (not xxh32): the digest is the content-addressed identity for section
    # parquet stores and the section label in validation errors. 32 bits invites
    # birthday collisions (~50% at ~77k sections) that would silently reuse another
    # section's cached subgraph; the full 16-hex 64-bit digest avoids that.
    return rs.xxh64(str(x))


def file_content_hash(path: Path, *, config: Path | None = None, section_label: str | None = None) -> str:
    """XXH64 hex digest of a source file's raw bytes, or a loud :class:`SourceFileError`.

    Pure: no caching, so the digest always reflects the file's bytes at call time and an
    edited source always yields a new section store key. ``config`` / ``section_label``
    are optional build context forwarded to the error message when available.
    """
    resolved: Path = path.resolve()
    if not resolved.exists():
        raise SourceFileError(resolved, "no such file", config=config, section_label=section_label)
    if not resolved.is_file():
        raise SourceFileError(resolved, "not a regular file", config=config, section_label=section_label)
    try:
        return rs.xxh64_file(str(resolved))
    except OSError as e:
        raise SourceFileError(resolved, str(e), config=config, section_label=section_label) from e


def directory_content_hash(path: Path, *, config: Path | None = None, section_label: str | None = None) -> str:
    """XXH64 digest over all regular files inside a directory (used for Delta Lake tables)."""
    resolved: Path = path.resolve()
    if not resolved.exists():
        raise SourceFileError(resolved, "no such directory", config=config, section_label=section_label)
    if not resolved.is_dir():
        raise SourceFileError(resolved, "not a directory", config=config, section_label=section_label)
    entries: list[tuple[str, str]] = []
    for item in sorted(p for p in resolved.rglob("*") if p.is_file()):
        rel: str = item.relative_to(resolved).as_posix()
        try:
            entries.append((rel, rs.xxh64_file(str(item))))
        except OSError as e:
            raise SourceFileError(item, str(e), config=config, section_label=section_label) from e
    return mkhash(entries)


def section_store_key(section: Any, local: Path | None = None, *, content_digest: str | None = None) -> str:
    """Content-addressed identity for a section's cached parquet store.

    With a ``local`` source file or a precomputed ``content_digest`` the key mixes the
    section config hash with the file's content digest, so editing the source file
    invalidates the cache; without one the key is the plain section hash. Always a
    single 16-hex xxh64 digest. ``content_digest`` lets a caller memoize file reads
    without changing the key formula.
    """
    if content_digest is None:
        if local is None:
            return mkhash(section)
        content_digest = file_content_hash(local)
    return mkhash(f"{mkhash(section)}:{content_digest}")
