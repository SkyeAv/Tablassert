from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pydantic
import pytest

from tablassert import cli, extras, runcache
from tablassert.errors import MissingExtraError, TablassertError
from tablassert.lib import Tcode, hf
from tablassert.models import HFSource


def test_hf_source_model_defaults_url_and_pinning() -> None:
    src = HFSource.model_validate({"kind": "hf", "repo_id": "org/my-dataset", "revision": "abc123"})
    assert src.kind == "hf"
    assert src.split == "train"
    assert str(src.url[0]) == "https://huggingface.co/datasets/org/my-dataset"


def test_hf_reader_requires_extra_when_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(extras, "find_spec", lambda name: None)
    with pytest.raises(MissingExtraError, match="datasets"):
        hf("org/my-dataset")


def test_hf_reader_renames_columns_positionally_and_forwards_revision(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(extras, "require", lambda *a, **_kw: None)
    seen: list[tuple[str, str | None, str, str | None]] = []

    def _fake_load_dataset(repo_id: str, **kwargs: Any) -> Any:
        seen.append((repo_id, kwargs.get("name"), kwargs["split"], kwargs.get("revision")))
        tbl = pa.table({"gene": ["BRCA1"], "disease": ["MONDO:0007254"]})
        return SimpleNamespace(data=SimpleNamespace(table=tbl))

    monkeypatch.setitem(sys.modules, "datasets", SimpleNamespace(load_dataset=_fake_load_dataset))
    df = hf("org/my-dataset", config="v1", split="test", revision="rev1").collect()
    assert seen == [("org/my-dataset", "v1", "test", "rev1")]
    assert df.columns == ["column_1", "column_2"]
    assert df["column_1"].to_list() == ["BRCA1"]


def test_tcode_dispatches_hf_source(tmp_path: Path) -> None:
    tc = Tcode.model_validate(
        {
            "config": tmp_path / "t.yaml",
            "store": tmp_path / "s.parquet",
            "source": {"kind": "hf", "repo_id": "org/my-dataset", "revision": "rev1"},
            "statement": {
                "subject": {"method": "column", "encoding": "A"},
                "predicate": "associated_with",
                "object": {"method": "column", "encoding": "B"},
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )
    ops = tc._source_ops()
    assert (hf, ("org/my-dataset", None, "train", "rev1")) in ops


@pytest.mark.parametrize("bad_repo", ["", "../evil", "org/bad name", "org/.", "a/b/c", "org/ds\n"])
def test_hf_source_rejects_invalid_repo_id(bad_repo: str) -> None:
    with pytest.raises(pydantic.ValidationError):
        HFSource.model_validate({"kind": "hf", "repo_id": bad_repo})


def test_hf_source_rejects_blank_split_and_dataset_dict(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(pydantic.ValidationError):
        HFSource.model_validate({"kind": "hf", "repo_id": "org/ds", "split": "   "})

    monkeypatch.setattr(extras, "require", lambda *a, **_kw: None)
    monkeypatch.setitem(sys.modules, "datasets", SimpleNamespace(load_dataset=lambda *a, **_kw: {"train": [], "test": []}))
    with pytest.raises(TablassertError, match="multi-split mapping"):
        hf("org/ds", split="train")


def test_hf_section_store_key_and_runcache(tmp_path: Path) -> None:
    base_src: dict[str, Any] = {"kind": "hf", "repo_id": "org/my-dataset", "revision": "rev1"}
    key1, _ = cli._section_store_key_for_build({"config": tmp_path / "t.yaml", "source": base_src}, tmp_path / "g.yaml", {})
    key2, _ = cli._section_store_key_for_build({"config": tmp_path / "t.yaml", "source": {**base_src, "revision": "rev2"}}, tmp_path / "g.yaml", {})
    assert key1 != key2

    tc = Tcode.model_validate(
        {
            "config": tmp_path / "t.yaml",
            "store": tmp_path / "s.parquet",
            "source": base_src,
            "statement": {
                "subject": {"method": "column", "encoding": "A"},
                "predicate": "associated_with",
                "object": {"method": "column", "encoding": "B"},
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )
    ops = tc.collect(tmp_path / "fullmap.redb")
    assert isinstance(ops, list)
    plan = runcache.plan_run([ops])
    assert len(plan.entries) == 1
