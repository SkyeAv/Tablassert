from __future__ import annotations

import hashlib
from io import BytesIO
from pathlib import Path
from typing import Any
from urllib.error import URLError

import pydantic
import pytest

from tablassert import ingests, utils
from tablassert.errors import TablassertError
from tablassert.lib import Tcode
from tablassert.utils import section_store_key


def test_parse_github_ref_requires_pinned_ref() -> None:
    assert ingests.parse_github_ref("github:org/repo/templates/gene.yaml@v1.0.0") == ("org", "repo", "templates/gene.yaml", "v1.0.0")
    for bad in (
        "https://example.org/t.yaml",
        "github:org/repo/t.yaml",
        "github:org/repo@v1",
        "github:org/repo/../../etc/passwd@v1",
        "github:org/repo/templates/a.yaml?raw=1@v1",
        "github:org/repo/templates/a.yaml@v1#frag",
        "github:../repo/t.yaml@v1",
    ):
        with pytest.raises(TablassertError, match="template-bad-github-ref"):
            ingests.parse_github_ref(bad)


def test_fetch_github_template_does_not_cache_invalid_yaml_or_http_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cache_dir = tmp_path / "cache"

    def _fail_urlopen(_req: Any, timeout: int = 30) -> Any:
        raise URLError("offline")

    monkeypatch.setattr(ingests, "urlopen", _fail_urlopen)
    with pytest.raises(TablassertError, match="template-bad-github-ref"):
        ingests.fetch_github_template("github:org/repo/t.yaml@v1", cache_dir=cache_dir)
    assert not cache_dir.exists()

    class _BadResp(BytesIO):
        def __enter__(self) -> _BadResp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    monkeypatch.setattr(ingests, "urlopen", lambda _req, timeout=30: _BadResp(b"- just a list\n"))
    with pytest.raises(TablassertError, match="template-bad-github-ref"):
        ingests.fetch_github_template("github:org/repo/t.yaml@v1", cache_dir=cache_dir)
    assert not cache_dir.exists()


def test_to_sections_inherits_and_caches_github_template(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    remote_yaml = b"""template:
  source:
    kind: text
    local: data.tsv
    delimiter: "\\t"
    url:
      - https://example.org/data.tsv
  statement:
    subject:
      method: column
      encoding: A
    predicate: associated_with
    object:
      method: column
      encoding: B
  provenance:
    repo: PMID
    publication: "12345678"
"""
    fetches: list[str] = []

    class _Resp(BytesIO):
        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    def _fake_urlopen(req: Any, timeout: int = 30) -> _Resp:
        fetches.append(req.full_url)
        return _Resp(remote_yaml)

    monkeypatch.setattr(ingests, "urlopen", _fake_urlopen)
    cache_dir = tmp_path / "cache"
    table_path = tmp_path / "table.yaml"

    instructions = {
        "template": {"from": "github:SkyeAv/Tablassert-templates/gene_disease.yaml@abc123", "statement": {"predicate": "related_to"}},
        "sections": [{}],
    }

    first = ingests.to_sections(instructions, table_path, cache_dir=cache_dir)
    assert len(fetches) == 1
    assert fetches[0] == "https://raw.githubusercontent.com/SkyeAv/Tablassert-templates/abc123/gene_disease.yaml"
    assert first[0]["statement"]["predicate"] == "related_to"
    assert first[0]["statement"]["subject"]["encoding"] == "A"

    # Second call must hit the local cache without calling urlopen again.
    second = ingests.to_sections(instructions, table_path, cache_dir=cache_dir)
    assert len(fetches) == 1
    assert second == first
    assert not list(cache_dir.glob("*.tmp"))

    expected_sha256 = hashlib.sha256(remote_yaml).hexdigest()
    assert first[0]["remote_template"] == {
        "ref": "github:SkyeAv/Tablassert-templates/gene_disease.yaml@abc123",
        "select": "template",
        "sha256": expected_sha256,
    }
    tc = Tcode.model_validate({**first[0], "store": tmp_path / "store.parquet"})
    assert tc.remote_template == first[0]["remote_template"]


def test_fetch_github_template_wraps_cache_io_errors_and_cleans_atomic_tmp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class _Resp(BytesIO):
        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    remote_yaml = b"template:\n  statement:\n    predicate: related_to\n"
    monkeypatch.setattr(ingests, "urlopen", lambda _req, timeout=30: _Resp(remote_yaml))

    # Unwritable cache publish failure wraps OSError in TablassertError and removes temp files.
    cache_dir = tmp_path / "cache"

    def _fail_replace(_src: Any, _dst: Any) -> None:
        raise PermissionError("read-only cache")

    monkeypatch.setattr(ingests.os, "replace", _fail_replace)
    with pytest.raises(TablassertError, match="template-bad-github-ref") as exc_info:
        ingests.fetch_github_template("github:org/repo/t.yaml@v1", cache_dir=cache_dir)
    assert isinstance(exc_info.value.__cause__, OSError)
    assert not list(cache_dir.glob("*.tmp"))

    # Unreadable existing cache file wraps OSError in TablassertError.
    spec = "github:org/repo/t.yaml@v2"
    key = hashlib.sha256(b"org/repo/v2/t.yaml").hexdigest()
    cached_file = cache_dir / f"{key}.yaml"
    cached_file.write_bytes(remote_yaml)

    def _fail_read_bytes(self: Path) -> bytes:
        raise PermissionError("cannot read")

    monkeypatch.setattr(Path, "read_bytes", _fail_read_bytes)
    with pytest.raises(TablassertError, match="template-bad-github-ref") as read_exc:
        ingests.fetch_github_template(spec, cache_dir=cache_dir)
    assert isinstance(read_exc.value.__cause__, OSError)


def test_remote_template_identity_and_digest_distinguish_store_keys(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def _doc(extra_comment: str) -> bytes:
        return (
            f"# {extra_comment}\n"
            "template:\n"
            "  source:\n"
            "    kind: text\n"
            "    local: data.tsv\n"
            "    url:\n"
            "      - https://example.org/data.tsv\n"
            "  statement:\n"
            "    subject: {method: column, encoding: A}\n"
            "    predicate: associated_with\n"
            "    object: {method: column, encoding: B}\n"
            "  provenance:\n"
            "    repo: PMID\n"
            "    publication: '12345678'\n"
        ).encode()

    class _Resp(BytesIO):
        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    payloads = {
        "https://raw.githubusercontent.com/org/repo/v1/t.yaml": _doc("rev1"),
        "https://raw.githubusercontent.com/org/repo/v2/t.yaml": _doc("rev2"),
    }
    monkeypatch.setattr(ingests, "urlopen", lambda req, timeout=30: _Resp(payloads[req.full_url]))

    cache_dir = tmp_path / "cache"
    table_path = tmp_path / "table.yaml"
    s1 = ingests.to_sections({"template": {"from": "github:org/repo/t.yaml@v1"}, "sections": [{}]}, table_path, cache_dir=cache_dir)[0]
    s2 = ingests.to_sections({"template": {"from": "github:org/repo/t.yaml@v2"}, "sections": [{}]}, table_path, cache_dir=cache_dir)[0]
    assert s1["remote_template"]["ref"] != s2["remote_template"]["ref"]
    assert s1["remote_template"]["sha256"] != s2["remote_template"]["sha256"]
    assert section_store_key(s1) != section_store_key(s2)


def test_invalid_fetched_remote_template_fails_pydantic_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fetched remote templates undergo the exact same Pydantic validation as local files."""

    class _Resp(BytesIO):
        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    invalid_remote_yaml = b"""template:
  source:
    kind: nonexistent_kind
    local: data.tsv
    url:
      - https://example.org/data.tsv
  statement:
    subject: {method: column, encoding: A}
    predicate: associated_with
    object: {method: column, encoding: B}
  provenance:
    repo: PMID
    publication: "12345678"
"""
    monkeypatch.setattr(ingests, "urlopen", lambda _req, timeout=30: _Resp(invalid_remote_yaml))
    sections = ingests.to_sections(
        {"template": {"from": "github:org/repo/bad.yaml@v1"}, "sections": [{}]}, tmp_path / "table.yaml", cache_dir=tmp_path / "cache"
    )
    with pytest.raises(pydantic.ValidationError):
        Tcode.model_validate({**sections[0], "store": tmp_path / "store.parquet"})


def test_fetch_github_template_defaults_to_global_workspace_templates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class _Resp(BytesIO):
        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    remote_yaml = b"template:\n  statement:\n    predicate: related_to\n"
    monkeypatch.setattr(utils, "BASE", tmp_path / "workspace")
    monkeypatch.setattr(ingests, "urlopen", lambda _req, timeout=30: _Resp(remote_yaml))

    doc, digest = ingests.fetch_github_template("github:org/repo/templates/gene.yaml@v1")
    expected_cache = tmp_path / "workspace" / "templates"
    assert doc == {"template": {"statement": {"predicate": "related_to"}}}
    assert len(digest) == 64
    assert expected_cache.is_dir()
    assert len(list(expected_cache.glob("*.yaml"))) == 1


@pytest.mark.network
def test_live_fetch_pinned_github_template(tmp_path: Path) -> None:
    """Live fetch of a pinned repo YAML template works and caches locally (skips when offline)."""
    spec = "github:SkyeAv/Tablassert/docs/examples/tutorial-table.yaml@1ce93b76e833fcd86b097995854e4b40a2efda79"
    try:
        doc, digest = ingests.fetch_github_template(spec, cache_dir=tmp_path)
    except TablassertError as exc:
        if isinstance(exc.__cause__, (URLError, OSError)):
            pytest.skip(f"network unavailable, live GitHub template fetch skipped: {exc}")
        raise
    assert isinstance(doc.get("template"), dict)
    assert len(digest) == 64
    assert len(list(tmp_path.glob("*.yaml"))) == 1


def test_to_sections_selects_named_key_and_rejects_missing_or_invalid_select(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class _Resp(BytesIO):
        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    remote_yaml = b"""gene_disease:
  statement:
    subject:
      method: column
      encoding: A
    predicate: associated_with
    object:
      method: column
      encoding: B
template:
  statement:
    predicate: related_to
"""
    monkeypatch.setattr(ingests, "urlopen", lambda _req, timeout=30: _Resp(remote_yaml))
    cache_dir = tmp_path / "cache"
    table_path = tmp_path / "table.yaml"
    spec = "github:org/repo/gene.yaml@v1"

    sections = ingests.to_sections({"template": {"from": spec, "select": "gene_disease"}, "sections": [{}]}, table_path, cache_dir=cache_dir)
    assert sections[0]["statement"]["predicate"] == "associated_with"
    assert sections[0]["statement"]["subject"]["encoding"] == "A"
    assert sections[0]["remote_template"]["select"] == "gene_disease"

    with pytest.raises(TablassertError, match="template-bad-github-ref"):
        ingests.to_sections({"template": {"from": spec, "select": "missing_key"}, "sections": [{}]}, table_path, cache_dir=cache_dir)
    for bad_select in (["template"], "", "   ", 3):
        with pytest.raises(TablassertError, match="template-bad-github-ref"):
            ingests.to_sections({"template": {"from": spec, "select": bad_select}, "sections": [{}]}, table_path, cache_dir=cache_dir)


def test_fetch_github_template_wraps_http_protocol_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import http.client

    def _truncated(_req: Any, timeout: int = 30) -> Any:
        raise http.client.IncompleteRead(b"partial")

    monkeypatch.setattr(ingests, "urlopen", _truncated)
    cache_dir = tmp_path / "cache"
    with pytest.raises(TablassertError, match="template-bad-github-ref") as exc_info:
        ingests.fetch_github_template("github:org/repo/t.yaml@v1", cache_dir=cache_dir)
    assert isinstance(exc_info.value.__cause__, http.client.HTTPException)
    assert not cache_dir.exists()


@pytest.mark.parametrize(
    "bad_ref",
    [
        "github:org\n/repo/t.yaml@v1",
        "github:org/repo\n/t.yaml@v1",
        "github:org/repo/%2e%2e/t.yaml@v1",
        "github:org/repo/t.yaml@a//b",
        "github:org/repo/t.yaml@v1%2e0",
        "github:org/repo/t.yaml@v1\n",
    ],
)
def test_parse_github_ref_rejects_encoded_double_slash_and_newlines(bad_ref: str) -> None:
    with pytest.raises(TablassertError, match="template-bad-github-ref"):
        ingests.parse_github_ref(bad_ref)


def test_to_sections_handles_null_template_and_rejects_orphan_select(tmp_path: Path) -> None:
    sections = ingests.to_sections({"template": None, "sections": [{"a": 1}]}, tmp_path / "table.yaml")
    assert sections[0]["a"] == 1

    with pytest.raises(TablassertError, match="template-bad-github-ref"):
        ingests.to_sections({"template": {"select": "gene_disease"}, "sections": [{}]}, tmp_path / "table.yaml")


def test_fetch_github_template_rejects_oversized_payload_without_caching(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class _BigResp(BytesIO):
        def __enter__(self) -> _BigResp:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    oversized = b"x" * (ingests._MAX_REMOTE_TEMPLATE_BYTES + 10)
    monkeypatch.setattr(ingests, "urlopen", lambda _req, timeout=30: _BigResp(oversized))
    cache_dir = tmp_path / "cache"
    with pytest.raises(TablassertError, match="maximum allowed size"):
        ingests.fetch_github_template("github:org/repo/big.yaml@v1", cache_dir=cache_dir)
    assert not cache_dir.exists()
