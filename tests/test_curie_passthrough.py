from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pydantic
import pytest

from tablassert import extras, rs
from tablassert.cli import APP
from tablassert.errors import TablassertError
from tablassert.fullmap import resolve_batch
from tablassert.lib import Tcode, normalize, passthrough_audit, passthrough_qc_audit
from tablassert.models import Graph, NodeEncoding, Qualifier, Statement
from tablassert.qc import fullmap_audit


def _rig_block(out_dir: Path) -> str:
    return f"""  source_info:
    infores_id: infores:passthrough-test
    terms_of_use_info:
      terms_of_use_description: CC0
    data_access_locations:
      - https://example.org/data.tsv
    source_status: unknown
  ingest_info:
    utility: Test passthrough build
    scope: Minimal fixture
  provenance_info:
    contributions:
      - Test Author - author
  artifact_base_url: https://example.org/out
  artifact_base_path: {out_dir}
"""


def test_identified_rejects_resolution_options_and_bad_literal_category() -> None:
    with pytest.raises(pydantic.ValidationError, match="identified-resolution-conflict"):
        NodeEncoding.model_validate(
            {
                "method": "column",
                "encoding": "A",
                "taxon": 9606,
                "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "value", "encoding": "Gene"}},
            }
        )

    with pytest.raises(pydantic.ValidationError, match="identified-bad-category"):
        NodeEncoding.model_validate(
            {
                "method": "column",
                "encoding": "A",
                "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "value", "encoding": "NotACategory"}},
            }
        )

    with pytest.raises(pydantic.ValidationError, match="qualifier-identified-unsupported"):
        Qualifier.model_validate(
            {
                "qualifier": "anatomical_context_qualifier",
                "method": "column",
                "encoding": "A",
                "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "value", "encoding": "AnatomicalEntity"}},
            }
        )


@pytest.mark.parametrize("bad_curie_val", ["not-a-curie", "HGNC:", "HGNC:   ", ":11998", "HGNC:11998 extra"])
def test_passthrough_audit_rejects_malformed_curies(bad_curie_val: str) -> None:
    bad_curie = pl.LazyFrame({"subject": [bad_curie_val], "subject_name": ["TP53"], "subject_category": ["Gene"]})
    with pytest.raises(TablassertError, match="identified-bad-curie"):
        passthrough_audit(bad_curie, "subject").collect()


def test_passthrough_audit_validates_category() -> None:
    bad_cat = pl.LazyFrame({"subject": ["HGNC:11998"], "subject_name": ["TP53"], "subject_category": ["FakeCategory"]})
    with pytest.raises(TablassertError, match="identified-bad-category"):
        passthrough_audit(bad_cat, "subject").collect()


def test_full_passthrough_builds_without_fullmap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".tablassert" / "store").mkdir(parents=True, exist_ok=True)
    data = tmp_path / "data.tsv"
    data.write_text("HGNC:11998\tTP53\tGene\tMONDO:0007254\tbreast cancer\tDisease\n", encoding="utf-8")

    table = tmp_path / "table.yaml"
    table.write_text(
        f"""template:
  source:
    kind: text
    local: {data}
    delimiter: "\\t"
    url:
      - https://example.org/data.tsv
  statement:
    subject:
      method: column
      encoding: A
      identified:
        name:
          method: column
          encoding: B
        category:
          method: column
          encoding: C
    predicate: associated_with
    object:
      method: column
      encoding: D
      identified:
        name:
          method: column
          encoding: E
        category:
          method: value
          encoding: Disease
  provenance:
    repo: PMID
    publication: "12345678"
sections:
  - {{}}
""",
        encoding="utf-8",
    )

    out_dir = tmp_path / "out"
    out_dir.mkdir()
    graph_file = tmp_path / "graph.yaml"
    graph_file.write_text(
        f"""name: passthrough-kg
version: 0.1.0
tables:
  - {table}
rig:
{_rig_block(out_dir)}""",
        encoding="utf-8",
    )

    Graph.model_validate(
        {
            "name": "passthrough-kg",
            "version": "0.1.0",
            "tables": [table],
            "rig": {
                "source_info": {
                    "infores_id": "infores:passthrough-test",
                    "terms_of_use_info": {"terms_of_use_description": "CC0"},
                    "data_access_locations": ["https://example.org/data.tsv"],
                    "source_status": "unknown",
                },
                "ingest_info": {"utility": "Test", "scope": "Test"},
                "provenance_info": {"contributions": ["Test - author"]},
                "artifact_base_url": "https://example.org/out",
                "artifact_base_path": out_dir,
            },
        }
    )

    APP(["validate", str(graph_file), "--schema", "graph"], exit_on_error=False, result_action="return_value")
    APP(["build-kg", str(graph_file)], exit_on_error=False, result_action="return_value")

    nodes_file = out_dir / "passthrough-kg_0.1.0.nodes.ndjson"
    edges_file = out_dir / "passthrough-kg_0.1.0.edges.ndjson"
    assert nodes_file.is_file()
    assert edges_file.is_file()

    nodes = {row["id"]: row for row in (json.loads(line) for line in nodes_file.read_text(encoding="utf-8").splitlines() if line.strip())}
    assert nodes["HGNC:11998"]["name"] == "TP53"
    assert nodes["HGNC:11998"]["category"] == ["biolink:Gene"]
    assert nodes["MONDO:0007254"]["name"] == "breast cancer"
    assert nodes["MONDO:0007254"]["category"] == ["biolink:Disease"]


def test_mixed_section_without_fullmap_is_rejected(tmp_path: Path) -> None:
    table = tmp_path / "table.yaml"
    table.write_text(
        """template:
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
      identified:
        name:
          method: column
          encoding: B
        category:
          method: value
          encoding: Gene
    predicate: associated_with
    object:
      method: column
      encoding: C
  provenance:
    repo: PMID
    publication: "12345678"
sections:
  - {}
""",
        encoding="utf-8",
    )

    out_dir = tmp_path / "out"
    out_dir.mkdir()
    graph_file = tmp_path / "graph.yaml"
    graph_file.write_text(
        f"""name: mixed-kg
version: 0.1.0
tables:
  - {table}
rig:
{_rig_block(out_dir)}""",
        encoding="utf-8",
    )

    with pytest.raises(TablassertError, match="fullmap is required") as exc_info:
        APP(["validate", str(graph_file), "--schema", "graph"], exit_on_error=False, result_action="return_value")
    assert exc_info.value.code == "fullmap-required"


def test_tcode_requires_fullmap_reflects_mixed_vs_full_passthrough(tmp_path: Path) -> None:
    mixed = Tcode.model_validate(
        {
            "config": tmp_path / "t.yaml",
            "store": tmp_path / "s.parquet",
            "source": {"kind": "text", "local": "d.tsv", "url": ["https://example.org/d.tsv"]},
            "statement": {
                "subject": {
                    "method": "column",
                    "encoding": "A",
                    "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "value", "encoding": "Gene"}},
                },
                "predicate": "associated_with",
                "object": {"method": "column", "encoding": "C"},
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )
    assert mixed.requires_fullmap() is True
    with pytest.raises(TablassertError, match="fullmap-required"):
        mixed.collect(None)


@pytest.mark.skipif(not extras.is_installed("qc"), reason="requires [qc] extra")
def test_mixed_passthrough_and_fullmap_resolution_with_qc(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".tablassert" / "store").mkdir(parents=True, exist_ok=True)

    fullmap_root = tmp_path / "fullmap"
    fullmap_root.mkdir()
    classes = fullmap_root / "classes.ndjson"
    classes.write_text(json.dumps({"id": "HGNC:1100", "equivalent_identifiers": [{"identifier": "NCBIGene:672"}]}) + "\n", encoding="utf-8")
    synonyms = fullmap_root / "synonyms.ndjson"
    synonyms.write_text(
        json.dumps({"curie": "HGNC:1100", "preferred_name": "BRCA1", "names": ["BRCA1", "brca1"], "types": ["Gene"], "taxa": ["NCBITaxon:9606"]})
        + "\n",
        encoding="utf-8",
    )
    db_path = fullmap_root / "data" / "fullmap.redb"
    rs.build_fullmap_db(db_path, [classes], [synonyms])

    data = tmp_path / "data.tsv"
    data.write_text("MONDO:0007254\tbreast cancer\tDisease\tbrca1\n", encoding="utf-8")

    table = tmp_path / "table.yaml"
    table.write_text(
        f"""template:
  source:
    kind: text
    local: {data}
    delimiter: "\\t"
    url:
      - https://example.org/data.tsv
  statement:
    subject:
      method: column
      encoding: A
      identified:
        name:
          method: column
          encoding: B
        category:
          method: column
          encoding: C
    predicate: associated_with
    object:
      method: column
      encoding: D
  provenance:
    repo: PMID
    publication: "12345678"
sections:
  - {{}}
""",
        encoding="utf-8",
    )

    out_dir = tmp_path / "out"
    out_dir.mkdir()
    graph_file = tmp_path / "graph.yaml"
    graph_file.write_text(
        f"""name: mixed-qc-kg
version: 0.1.0
fullmap: {db_path}
tables:
  - {table}
rig:
{_rig_block(out_dir)}""",
        encoding="utf-8",
    )

    mixed_tc = Tcode.model_validate(
        {
            "config": table,
            "store": tmp_path / ".tablassert" / "store" / "mixed.parquet",
            "qc": True,
            "source": {"kind": "text", "local": data, "delimiter": "\t", "url": ["https://example.org/data.tsv"]},
            "statement": {
                "subject": {
                    "method": "column",
                    "encoding": "A",
                    "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "column", "encoding": "C"}},
                },
                "predicate": "associated_with",
                "object": {"method": "column", "encoding": "D"},
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )
    ops = mixed_tc.collect(db_path)
    assert isinstance(ops, list)
    op_fns = [fn for fn, _ in ops]
    assert passthrough_audit in op_fns
    assert resolve_batch in op_fns
    assert passthrough_qc_audit in op_fns
    assert fullmap_audit in op_fns
    resolve_specs = next(args[0] for fn, args in ops if fn is resolve_batch)
    assert [spec.col for spec in resolve_specs] == ["object"]

    qc_messages: list[str] = []
    from tablassert.log import logger as tab_logger

    sink_id = tab_logger.add(lambda msg: qc_messages.append(str(msg)), level="INFO")
    try:
        APP(["build-kg", str(graph_file), "--qc", "--log"], exit_on_error=False, result_action="return_value")
    finally:
        tab_logger.remove(sink_id)

    assert any("QC passthrough" in m and "'subject'" in m for m in qc_messages)

    nodes_file = out_dir / "mixed-qc-kg_0.1.0.nodes.ndjson"
    edges_file = out_dir / "mixed-qc-kg_0.1.0.edges.ndjson"
    assert nodes_file.is_file()
    assert edges_file.is_file()

    nodes = {row["id"]: row for row in (json.loads(line) for line in nodes_file.read_text(encoding="utf-8").splitlines() if line.strip())}
    assert nodes["MONDO:0007254"]["name"] == "breast cancer"
    assert nodes["MONDO:0007254"]["category"] == ["biolink:Disease"]
    assert nodes["HGNC:1100"]["name"] == "BRCA1"
    assert nodes["HGNC:1100"]["category"] == ["biolink:Gene"]

    edges = [json.loads(line) for line in edges_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(edges) == 1
    assert edges[0]["subject"] == "MONDO:0007254"
    assert edges[0]["object"] == "HGNC:1100"


def test_taxon_from_rejects_identified_targets() -> None:
    identified_subj = {
        "method": "column",
        "encoding": "A",
        "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "value", "encoding": "Gene"}},
    }
    identified_obj = {
        "method": "column",
        "encoding": "C",
        "identified": {"name": {"method": "column", "encoding": "D"}, "category": {"method": "value", "encoding": "Disease"}},
    }
    with pytest.raises(pydantic.ValidationError, match="taxon-from-unknown-column"):
        Statement.model_validate(
            {"subject": identified_subj, "predicate": "associated_with", "object": {"method": "column", "encoding": "E", "taxon_from": "subject"}}
        )
    with pytest.raises(pydantic.ValidationError, match="taxon-from-unknown-column"):
        Statement.model_validate(
            {
                "subject": {"method": "column", "encoding": "E"},
                "predicate": "associated_with",
                "object": identified_obj,
                "qualifiers": [{"qualifier": "anatomical_context_qualifier", "method": "column", "encoding": "F", "taxon_from": "object"}],
            }
        )


def test_identified_rejects_unemittable_categories_and_normalizes_clean_strings() -> None:
    # Un-emittable mixin/abstract-like category rejected at config time...
    with pytest.raises(pydantic.ValidationError, match="identified-bad-category"):
        NodeEncoding.model_validate(
            {
                "method": "column",
                "encoding": "A",
                "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "value", "encoding": "GenomicEntity"}},
            }
        )

    # ...and rejected at build time when read from a table column (never silently demoted).
    bad_lf = pl.DataFrame({"subject": ["HGNC:11998"], "subject_name": ["TP53"], "subject_category": ["GenomicEntity"]}).lazy()
    with pytest.raises(TablassertError, match="identified-bad-category"):
        passthrough_audit(bad_lf, "subject")

    # Padded CURIE/category and numeric name normalize to clean strings and preserve emittable categories.
    padded_lf = pl.DataFrame({"subject": [" HGNC:11998 "], "subject_name": [123], "subject_category": [" Gene "]}).lazy()
    audited = passthrough_audit(padded_lf, "subject").collect()
    assert audited["subject"].to_list() == ["HGNC:11998"]
    assert audited["subject_name"].to_list() == ["123"]
    assert audited["subject_category"].to_list() == ["Gene"]
    nodes, _ = normalize(audited.lazy(), "subject", demote_categories=False)
    node_row = nodes.collect().to_dicts()[0]
    assert node_row == {"id": "HGNC:11998", "name": "123", "category": ["biolink:Gene"]}


def test_curie_ranged_qualifier_still_requires_fullmap(tmp_path: Path) -> None:
    tc = Tcode.model_validate(
        {
            "config": tmp_path / "t.yaml",
            "store": tmp_path / "s.parquet",
            "source": {"kind": "text", "local": "d.tsv", "url": ["https://example.org/d.tsv"]},
            "statement": {
                "subject": {
                    "method": "column",
                    "encoding": "A",
                    "identified": {"name": {"method": "column", "encoding": "B"}, "category": {"method": "value", "encoding": "Gene"}},
                },
                "predicate": "associated_with",
                "object": {
                    "method": "column",
                    "encoding": "C",
                    "identified": {"name": {"method": "column", "encoding": "D"}, "category": {"method": "value", "encoding": "Disease"}},
                },
                "qualifiers": [{"qualifier": "anatomical_context_qualifier", "method": "column", "encoding": "E"}],
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )
    assert tc.requires_fullmap() is True
    with pytest.raises(TablassertError, match="fullmap-required"):
        tc.collect(None)
