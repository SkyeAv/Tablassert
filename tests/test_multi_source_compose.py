from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl
import pydantic
import pytest

from tablassert import rs, runcache
from tablassert.cli import APP
from tablassert.coerce import coerce_columns
from tablassert.errors import SectionValidationError, TablassertError
from tablassert.ingests import from_yaml, to_sections
from tablassert.lib import Tcode, clean_numeric, compose_sources, idxname, numeric_columns, trim
from tablassert.models import ComposeStep, Encoding, Section


def test_section_source_and_compose_validation() -> None:
    base_stmt = {
        "subject": {"method": "column", "encoding": "A"},
        "predicate": "associated_with",
        "object": {"method": "column", "encoding": "lookup:B"},
    }
    base_prov = {"repo": "PMID", "publication": "12345678"}

    with pytest.raises(pydantic.ValidationError, match="section-source-conflict"):
        Section.model_validate(
            {
                "source": {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]},
                "sources": {"facts": {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]}},
                "statement": base_stmt,
                "provenance": base_prov,
            }
        )

    with pytest.raises(pydantic.ValidationError, match="section-source-required"):
        Section.model_validate({"statement": base_stmt, "provenance": base_prov})

    with pytest.raises(pydantic.ValidationError, match="compose-unknown-source"):
        Section.model_validate(
            {
                "sources": {"facts": {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]}},
                "compose": [{"left": "facts", "right": "missing", "how": "left", "on": "A"}],
                "statement": {
                    "subject": {"method": "column", "encoding": "A"},
                    "predicate": "associated_with",
                    "object": {"method": "column", "encoding": "B"},
                },
                "provenance": base_prov,
            }
        )

    with pytest.raises(pydantic.ValidationError, match="encoding-unknown-source"):
        Section.model_validate(
            {
                "sources": {"facts": {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]}},
                "statement": base_stmt,
                "provenance": base_prov,
            }
        )


def test_compose_sources_left_join_and_antijoin(tmp_path: Path) -> None:
    facts = tmp_path / "facts.tsv"
    facts.write_text("G1\tD1\nG2\tD2\nG3\tD3\n", encoding="utf-8")
    lookup = tmp_path / "lookup.tsv"
    lookup.write_text("G1\tBRCA1\nG2\tTP53\n", encoding="utf-8")
    blocklist = tmp_path / "block.tsv"
    blocklist.write_text("G2\n", encoding="utf-8")

    sources = {
        "facts": {"kind": "text", "local": str(facts), "delimiter": "\t", "url": ["https://example.org/facts.tsv"]},
        "lookup": {"kind": "text", "local": str(lookup), "delimiter": "\t", "url": ["https://example.org/lookup.tsv"]},
        "block": {"kind": "text", "local": str(blocklist), "delimiter": "\t", "url": ["https://example.org/block.tsv"]},
    }
    compose = [{"left": "facts", "right": "lookup", "how": "left", "on": "A"}, {"left": "composed", "right": "block", "how": "anti", "on": "A"}]

    lf = compose_sources(sources, compose)
    df = lf.collect()
    assert df["facts__column_1"].to_list() == ["G1", "G3"]
    assert df["lookup__column_2"].to_list() == ["BRCA1", None]
    assert df["extracted_from_row_number"].to_list() == [1, 3]

    trimmed = trim(lf).collect()
    assert trimmed.columns == ["extracted_from_row_number"]


def test_idxname_supports_namespaced_and_bare_columns() -> None:
    assert idxname("A") == "column_1"
    assert idxname("lookup:B") == "lookup__column_2"
    assert idxname("A", primary_prefix="facts__") == "facts__column_1"


def test_tcode_multi_source_builds_source_ops(tmp_path: Path) -> None:
    facts = tmp_path / "facts.tsv"
    facts.write_text("G1\tD1\n", encoding="utf-8")
    lookup = tmp_path / "lookup.tsv"
    lookup.write_text("G1\tBRCA1\n", encoding="utf-8")

    tc = Tcode.model_validate(
        {
            "config": tmp_path / "t.yaml",
            "store": tmp_path / "s.parquet",
            "sources": {
                "facts": {"kind": "text", "local": facts, "delimiter": "\t", "url": ["https://example.org/facts.tsv"]},
                "lookup": {"kind": "text", "local": lookup, "delimiter": "\t", "url": ["https://example.org/lookup.tsv"]},
            },
            "compose": [{"left": "facts", "right": "lookup", "how": "inner", "on": "A"}],
            "statement": {
                "subject": {"method": "column", "encoding": "lookup:B"},
                "predicate": "associated_with",
                "object": {"method": "column", "encoding": "B"},
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )
    ops = tc._source_ops()
    assert ops[0][0] is compose_sources


def test_compose_chain_validation_rejects_non_primary_or_unavailable_left() -> None:
    base_prov = {"repo": "PMID", "publication": "12345678"}
    sources = {
        "a": {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]},
        "b": {"kind": "text", "local": "b.tsv", "url": ["https://example.org/b.tsv"]},
        "c": {"kind": "text", "local": "c.tsv", "url": ["https://example.org/c.tsv"]},
        "d": {"kind": "text", "local": "d.tsv", "url": ["https://example.org/d.tsv"]},
    }
    stmt = {"subject": {"method": "column", "encoding": "A"}, "predicate": "associated_with", "object": {"method": "column", "encoding": "B"}}

    with pytest.raises(pydantic.ValidationError, match="compose-bad-chain"):
        Section.model_validate(
            {"sources": sources, "compose": [{"left": "b", "right": "c", "how": "left", "on": "A"}], "statement": stmt, "provenance": base_prov}
        )

    with pytest.raises(pydantic.ValidationError, match="compose-bad-chain"):
        Section.model_validate(
            {
                "sources": sources,
                "compose": [{"left": "a", "right": "b", "how": "left", "on": "A"}, {"left": "c", "right": "d", "how": "left", "on": "A"}],
                "statement": stmt,
                "provenance": base_prov,
            }
        )

    with pytest.raises(pydantic.ValidationError, match="compose-bad-chain"):
        Section.model_validate(
            {
                "sources": sources,
                "compose": [{"left": "a", "right": "b", "how": "anti", "on": "A"}],
                "statement": {
                    "subject": {"method": "column", "encoding": "A"},
                    "predicate": "associated_with",
                    "object": {"method": "column", "encoding": "b:B"},
                },
                "provenance": base_prov,
            }
        )

    with pytest.raises(TablassertError, match="compose-bad-chain"):
        compose_sources(
            {k: {**v, "local": "missing.tsv"} for k, v in sources.items()},
            [{"left": "a", "right": "b", "how": "left", "on": "A"}, {"left": "c", "right": "d", "how": "left", "on": "A"}],
        )


def test_compose_sources_applies_reindex_and_preserves_right_join_keys(tmp_path: Path) -> None:
    facts = tmp_path / "facts.tsv"
    facts.write_text("G1\tD1\nG2\tD2\nG3\tD3\n", encoding="utf-8")
    lookup = tmp_path / "lookup.tsv"
    lookup.write_text("G1\tBRCA1\nG2\tTP53\nG3\tEGFR\n", encoding="utf-8")
    extra = tmp_path / "extra.tsv"
    extra.write_text("G1\tK1\nG3\tK3\n", encoding="utf-8")

    sources = {
        "facts": {
            "kind": "text",
            "local": str(facts),
            "delimiter": "\t",
            "url": ["https://example.org/facts.tsv"],
            "reindex": [{"column": "A", "comparison": "ne", "comparator": "G2"}],
        },
        "lookup": {"kind": "text", "local": str(lookup), "delimiter": "\t", "url": ["https://example.org/lookup.tsv"]},
        "extra": {"kind": "text", "local": str(extra), "delimiter": "\t", "url": ["https://example.org/extra.tsv"]},
    }
    compose = [{"left": "facts", "right": "lookup", "how": "left", "on": "A"}, {"left": "lookup", "right": "extra", "how": "inner", "on": "A"}]
    df = compose_sources(sources, compose).collect()
    assert df["facts__column_1"].to_list() == ["G1", "G3"]
    assert df["lookup__column_1"].to_list() == ["G1", "G3"]
    assert df["lookup__column_2"].to_list() == ["BRCA1", "EGFR"]
    assert df["extra__column_2"].to_list() == ["K1", "K3"]


def test_multi_source_plan_run_digest_and_full_build_provenance(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rig_factory: Any) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".tablassert" / "store").mkdir(parents=True, exist_ok=True)

    fullmap_root = tmp_path / "fullmap"
    fullmap_root.mkdir()
    classes = fullmap_root / "classes.ndjson"
    classes.write_text(json.dumps({"id": "HGNC:1100", "equivalent_identifiers": [{"identifier": "NCBIGene:672"}]}) + "\n", encoding="utf-8")
    synonyms = fullmap_root / "synonyms.ndjson"
    synonyms.write_text(
        "\n".join(
            [
                json.dumps({"curie": "HGNC:1100", "preferred_name": "BRCA1", "names": ["BRCA1"], "types": ["Gene"], "taxa": ["NCBITaxon:9606"]}),
                json.dumps(
                    {
                        "curie": "MONDO:0007254",
                        "preferred_name": "breast cancer",
                        "names": ["breast cancer"],
                        "types": ["Disease"],
                        "taxa": ["NCBITaxon:9606"],
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    db_path = fullmap_root / "data" / "fullmap.redb"
    rs.build_fullmap_db(db_path, [classes], [synonyms])

    facts = tmp_path / "facts.tsv"
    facts.write_text("G1\tbreast cancer\n", encoding="utf-8")
    lookup = tmp_path / "lookup.tsv"
    lookup.write_text("G1\tBRCA1\n", encoding="utf-8")

    table_file = tmp_path / "table.yaml"
    table_file.write_text(
        f"""template:
  sources:
    facts:
      kind: text
      local: {facts}
      delimiter: "\\t"
      url:
        - https://example.org/facts.tsv
    lookup:
      kind: text
      local: {lookup}
      delimiter: "\\t"
      url:
        - https://example.org/lookup.tsv
  compose:
    - left: facts
      right: lookup
      how: left
      on: A
  statement:
    subject:
      method: column
      encoding: lookup:B
    predicate: associated_with
    object:
      method: column
      encoding: B
  provenance:
    repo: PMID
    publication: "12345678"
sections:
  - {{}}
""",
        encoding="utf-8",
    )

    tc_ab = Tcode.model_validate(
        {
            "config": table_file,
            "store": tmp_path / ".tablassert" / "store" / "ab.parquet",
            "sources": {
                "facts": {"kind": "text", "local": facts, "delimiter": "\t", "url": ["https://example.org/facts.tsv"]},
                "lookup": {"kind": "text", "local": lookup, "delimiter": "\t", "url": ["https://example.org/lookup.tsv"]},
            },
            "compose": [{"left": "facts", "right": "lookup", "how": "left", "on": "A"}],
            "statement": {
                "subject": {"method": "column", "encoding": "lookup:B"},
                "predicate": "associated_with",
                "object": {"method": "column", "encoding": "B"},
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )
    tc_ba = Tcode.model_validate(
        {
            "config": table_file,
            "store": tmp_path / ".tablassert" / "store" / "ba.parquet",
            "sources": {
                "lookup": {"kind": "text", "local": lookup, "delimiter": "\t", "url": ["https://example.org/lookup.tsv"]},
                "facts": {"kind": "text", "local": facts, "delimiter": "\t", "url": ["https://example.org/facts.tsv"]},
            },
            "compose": [{"left": "lookup", "right": "facts", "how": "left", "on": "A"}],
            "statement": {
                "subject": {"method": "column", "encoding": "B"},
                "predicate": "associated_with",
                "object": {"method": "column", "encoding": "facts:B"},
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
        }
    )

    ops_ab = tc_ab.collect(db_path)
    ops_ba = tc_ba.collect(db_path)
    assert isinstance(ops_ab, list)
    assert isinstance(ops_ba, list)
    # Must serialize HttpUrl/Path cleanly without runcache-unserializable-arg, and source order must affect digest.
    plan = runcache.plan_run([ops_ab])
    assert plan is not None
    assert runcache.prefix_digest(ops_ab) != runcache.prefix_digest(ops_ba)

    out_dir = tmp_path / "out"
    out_dir.mkdir()
    graph_file = tmp_path / "graph.yaml"
    rig = rig_factory(path=out_dir)
    import yaml

    graph_file.write_text(
        yaml.safe_dump({"name": "compose-kg", "version": "0.1.0", "fullmap": str(db_path), "tables": [str(table_file)], "rig": rig}, sort_keys=False),
        encoding="utf-8",
    )

    APP(["build-kg", str(graph_file)], exit_on_error=False, result_action="return_value")
    edges_file = out_dir / "compose-kg_0.1.0.edges.ndjson"
    assert edges_file.is_file()
    edges = [json.loads(line) for line in edges_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(edges) == 1
    assert edges[0]["subject"] == "HGNC:1100"
    assert edges[0]["object"] == "MONDO:0007254"
    supporting_urls = [url for src in edges[0].get("sources", []) for url in src.get("source_record_urls", [])]
    assert "https://example.org/facts.tsv" in supporting_urls
    assert "https://example.org/lookup.tsv" in supporting_urls


@pytest.mark.parametrize(
    ("how", "expected_keys", "expected_rows", "retains_lookup"),
    [
        ("inner", ["G1", "G2"], [1, 2], True),
        ("left", ["G1", "G2", "G3"], [1, 2, 3], True),
        ("right", ["G1", "G2"], [1, 2], True),
        ("full", ["G1", "G2"], [1, 2], True),
        ("semi", ["G1", "G2"], [1, 2], False),
        ("anti", ["G3"], [3], False),
    ],
)
def test_compose_sources_all_six_join_modes_preserve_order_and_row_ids(
    tmp_path: Path, how: str, expected_keys: list[str], expected_rows: list[int], retains_lookup: bool
) -> None:
    facts = tmp_path / "facts.tsv"
    facts.write_text("G1\tD1\nG2\tD2\nG3\tD3\n", encoding="utf-8")
    lookup = tmp_path / "lookup.tsv"
    # Deliberately reversed order vs facts; right/full match all lookup rows to primary rows.
    if how in ("right", "full"):
        lookup.write_text("G2\tTP53\nG1\tBRCA1\n", encoding="utf-8")
    else:
        lookup.write_text("G2\tTP53\nG1\tBRCA1\nG4\tEXTRA\n", encoding="utf-8")
    if how == "full":
        facts.write_text("G1\tD1\nG2\tD2\n", encoding="utf-8")

    sources = {
        "facts": {"kind": "text", "local": str(facts), "delimiter": "\t", "url": ["https://example.org/facts.tsv"]},
        "lookup": {"kind": "text", "local": str(lookup), "delimiter": "\t", "url": ["https://example.org/lookup.tsv"]},
    }
    df = compose_sources(sources, [{"left": "facts", "right": "lookup", "how": how, "on": "A"}]).collect()
    assert df["facts__column_1"].to_list() == expected_keys
    assert df["extracted_from_row_number"].to_list() == expected_rows
    if retains_lookup:
        assert "lookup__column_2" in df.columns
    else:
        assert "lookup__column_2" not in df.columns


@pytest.mark.parametrize("how", ["right", "full"])
def test_compose_sources_right_and_full_reject_unmatched_primary_rows(tmp_path: Path, how: str) -> None:
    facts = tmp_path / "facts.tsv"
    facts.write_text("G1\tD1\nG2\tD2\n", encoding="utf-8")
    lookup = tmp_path / "lookup.tsv"
    lookup.write_text("G2\tTP53\nG3\tUNMATCHED\n", encoding="utf-8")

    sources = {
        "facts": {"kind": "text", "local": str(facts), "delimiter": "\t", "url": ["https://example.org/facts.tsv"]},
        "lookup": {"kind": "text", "local": str(lookup), "delimiter": "\t", "url": ["https://example.org/lookup.tsv"]},
    }
    with pytest.raises(TablassertError, match="compose-unmatched-primary-row"):
        compose_sources(sources, [{"left": "facts", "right": "lookup", "how": how, "on": "A"}])


def test_compose_validation_rejects_reserved_composed_duplicate_right_missing_compose_and_single_source_prefix(tmp_path: Path) -> None:
    base_prov = {"repo": "PMID", "publication": "12345678"}
    src_a = {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]}
    src_b = {"kind": "text", "local": "b.tsv", "url": ["https://example.org/b.tsv"]}
    stmt = {"subject": {"method": "column", "encoding": "A"}, "predicate": "associated_with", "object": {"method": "column", "encoding": "B"}}

    # Reserved alias `composed` rejected at config and runtime.
    with pytest.raises(pydantic.ValidationError, match="compose-bad-chain"):
        Section.model_validate(
            {
                "sources": {"composed": src_a, "b": src_b},
                "compose": [{"left": "composed", "right": "b", "how": "left", "on": "A"}],
                "statement": stmt,
                "provenance": base_prov,
            }
        )
    with pytest.raises(TablassertError, match="compose-bad-chain"):
        compose_sources({"composed": src_a, "b": src_b}, [{"left": "composed", "right": "b", "how": "left", "on": "A"}])

    # Duplicate retained right alias rejected at config and runtime.
    with pytest.raises(pydantic.ValidationError, match="compose-bad-chain"):
        Section.model_validate(
            {
                "sources": {"a": src_a, "b": src_b},
                "compose": [{"left": "a", "right": "b", "how": "left", "on": "A"}, {"left": "composed", "right": "b", "how": "left", "on": "A"}],
                "statement": stmt,
                "provenance": base_prov,
            }
        )
    with pytest.raises(TablassertError, match="compose-bad-chain"):
        compose_sources(
            {"a": src_a, "b": src_b},
            [{"left": "a", "right": "b", "how": "left", "on": "A"}, {"left": "composed", "right": "b", "how": "left", "on": "A"}],
        )

    # Multiple sources without compose rejected at config and runtime.
    with pytest.raises(pydantic.ValidationError, match="compose-bad-chain"):
        Section.model_validate({"sources": {"a": src_a, "b": src_b}, "statement": stmt, "provenance": base_prov})
    with pytest.raises(TablassertError, match="compose-bad-chain"):
        compose_sources({"a": src_a, "b": src_b}, None)

    # Namespaced alias:COL encoding rejected in single-source sections.
    with pytest.raises(pydantic.ValidationError, match="encoding-bad-excel-column"):
        Section.model_validate(
            {
                "source": src_a,
                "statement": {
                    "subject": {"method": "column", "encoding": "foo:A"},
                    "predicate": "associated_with",
                    "object": {"method": "column", "encoding": "B"},
                },
                "provenance": base_prov,
            }
        )

    # Direct library call omitting `how` defaults to `left`.
    f1 = tmp_path / "f1.tsv"
    f1.write_text("G1\tD1\nG2\tD2\n", encoding="utf-8")
    f2 = tmp_path / "f2.tsv"
    f2.write_text("G1\tBRCA1\n", encoding="utf-8")
    df = compose_sources(
        {"a": {"kind": "text", "local": str(f1), "delimiter": "\t"}, "b": {"kind": "text", "local": str(f2), "delimiter": "\t"}},
        [{"left": "a", "right": "b", "on": "A"}],
    ).collect()
    assert df["a__column_1"].to_list() == ["G1", "G2"]
    assert df["b__column_2"].to_list() == ["BRCA1", None]


def test_compose_rejects_declared_sources_missing_from_compose_plan(tmp_path: Path) -> None:
    base_prov = {"repo": "PMID", "publication": "12345678"}
    src_a = {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]}
    src_b = {"kind": "text", "local": "b.tsv", "url": ["https://example.org/b.tsv"]}
    src_c = {"kind": "text", "local": "c.tsv", "url": ["https://example.org/c.tsv"]}
    stmt = {"subject": {"method": "column", "encoding": "A"}, "predicate": "associated_with", "object": {"method": "column", "encoding": "B"}}

    # `c` is declared but never joined: reject instead of scanning and dropping it.
    with pytest.raises(pydantic.ValidationError, match="compose-unused-source"):
        Section.model_validate(
            {
                "sources": {"a": src_a, "b": src_b, "c": src_c},
                "compose": [{"left": "a", "right": "b", "how": "left", "on": "A"}],
                "statement": stmt,
                "provenance": base_prov,
            }
        )
    with pytest.raises(TablassertError, match="compose-unused-source"):
        compose_sources({"a": src_a, "b": src_b, "c": src_c}, [{"left": "a", "right": "b", "how": "left", "on": "A"}])

    # A complete three-source plan validates.
    section = Section.model_validate(
        {
            "sources": {"a": src_a, "b": src_b, "c": src_c},
            "compose": [{"left": "a", "right": "b", "how": "left", "on": "A"}, {"left": "composed", "right": "c", "how": "anti", "on": "A"}],
            "statement": stmt,
            "provenance": base_prov,
        }
    )
    assert [step.right for step in section.compose or []] == ["b", "c"]

    # Runtime parity: a valid three-source plan still composes all declared sources.
    f1 = tmp_path / "f1.tsv"
    f1.write_text("G1\tD1\nG2\tD2\n", encoding="utf-8")
    f2 = tmp_path / "f2.tsv"
    f2.write_text("G1\tBRCA1\nG2\tTP53\n", encoding="utf-8")
    f3 = tmp_path / "f3.tsv"
    f3.write_text("G2\n", encoding="utf-8")
    df = compose_sources(
        {
            "a": {"kind": "text", "local": str(f1), "delimiter": "\t"},
            "b": {"kind": "text", "local": str(f2), "delimiter": "\t"},
            "c": {"kind": "text", "local": str(f3), "delimiter": "\t"},
        },
        [{"left": "a", "right": "b", "how": "left", "on": "A"}, {"left": "composed", "right": "c", "how": "anti", "on": "A"}],
    ).collect()
    assert df["a__column_1"].to_list() == ["G1"]
    assert df["b__column_2"].to_list() == ["BRCA1"]


def test_raw_source_columns_excluded_from_statistical_coercion() -> None:
    lf = pl.DataFrame(
        {"p__column_1": ["G1"], "p__column_2": ["TP53"], "p_value__column_1": ["not_a_number"], "column_3": ["raw_text"], "p_value": ["1e-4"]}
    ).lazy()
    coerced = coerce_columns(lf)
    names = coerced.collect_schema().names()
    assert "p__column_1" in names
    assert "p__column_2" in names
    assert "p_value__column_1" in names
    assert "column_3" in names
    assert "p_value" in names
    assert numeric_columns(names) == ["p_value"]
    cleaned = clean_numeric(coerced).collect()
    assert cleaned["p_value__column_1"].dtype == pl.String
    assert cleaned["p_value__column_1"].to_list() == ["not_a_number"]
    assert cleaned["p_value"].dtype == pl.Float64
    assert cleaned["p_value"].to_list() == pytest.approx([1e-4])


@pytest.mark.parametrize("bad_alias", ["lookup-v2", "1bad", "lookup\n"])
def test_compose_rejects_unaddressable_source_aliases(bad_alias: str) -> None:
    src = {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]}
    stmt = {"subject": {"method": "column", "encoding": "A"}, "predicate": "associated_with", "object": {"method": "column", "encoding": "B"}}
    with pytest.raises(pydantic.ValidationError, match="compose-bad-chain"):
        Section.model_validate({"sources": {bad_alias: src}, "statement": stmt, "provenance": {"repo": "PMID", "publication": "12345678"}})
    with pytest.raises(TablassertError, match="compose-bad-chain"):
        compose_sources({bad_alias: src}, None)

    valid = Section.model_validate({"sources": {"lookup_v2": src}, "statement": stmt, "provenance": {"repo": "PMID", "publication": "12345678"}})
    assert valid.sources is not None
    assert "lookup_v2" in valid.sources


def test_column_and_join_key_validators_reject_trailing_newlines() -> None:
    for bad in ("A\n", "lookup:A\n"):
        with pytest.raises(pydantic.ValidationError, match="encoding-bad-excel-column"):
            Encoding.model_validate({"method": "column", "encoding": bad})
    for bad_on in ("A\n", {"left": "A\n", "right": "B"}):
        with pytest.raises(pydantic.ValidationError, match="compose-bad-on"):
            ComposeStep.model_validate({"left": "facts", "right": "lookup", "on": bad_on})

    assert Encoding.model_validate({"method": "column", "encoding": "A"}).encoding == "A"
    assert Encoding.model_validate({"method": "column", "encoding": "lookup:A"}).encoding == "lookup:A"
    assert ComposeStep.model_validate({"left": "facts", "right": "lookup", "on": {"left": "A", "right": "B"}}).on == {"left": "A", "right": "B"}


def test_yaml_loader_preserves_literal_on_key_without_coercing_bool_keys(tmp_path: Path) -> None:
    unquoted = tmp_path / "unquoted.yaml"
    unquoted.write_text("left: facts\nright: lookup\nhow: left\non: A\nflag: on\n", encoding="utf-8")
    parsed_unquoted: Any = from_yaml(unquoted)
    assert parsed_unquoted["on"] == "A"
    assert parsed_unquoted["flag"] is True
    step = ComposeStep.model_validate({k: v for k, v in parsed_unquoted.items() if k != "flag"})
    assert step.on == "A"

    quoted = tmp_path / "quoted.yaml"
    quoted.write_text("left: facts\nright: lookup\n'on': A\n", encoding="utf-8")
    assert ComposeStep.model_validate(from_yaml(quoted)).on == "A"

    colliding = tmp_path / "colliding.yaml"
    colliding.write_text("left: facts\nright: lookup\non: A\nyes: B\n", encoding="utf-8")
    with pytest.raises(pydantic.ValidationError):
        ComposeStep.model_validate(from_yaml(colliding))

    numeric = tmp_path / "numeric.yaml"
    numeric.write_text("left: facts\nright: lookup\n1: A\n", encoding="utf-8")
    with pytest.raises(pydantic.ValidationError):
        ComposeStep.model_validate(from_yaml(numeric))

    yes_key = tmp_path / "yes.yaml"
    yes_key.write_text("left: facts\nright: lookup\nyes: A\n", encoding="utf-8")
    with pytest.raises(pydantic.ValidationError):
        ComposeStep.model_validate(from_yaml(yes_key))


def test_to_sections_preserves_explicit_source_order_when_redeclaring_primary(tmp_path: Path) -> None:
    src_a = {"kind": "text", "local": "a.tsv", "url": ["https://example.org/a.tsv"]}
    src_b = {"kind": "text", "local": "b.tsv", "url": ["https://example.org/b.tsv"]}
    stmt = {"subject": {"method": "column", "encoding": "A"}, "predicate": "associated_with", "object": {"method": "column", "encoding": "B"}}
    prov = {"repo": "PMID", "publication": "12345678"}

    # Redeclaring template's primary alias `a` in a different order makes `b` primary.
    reordered = to_sections(
        {
            "template": {"sources": {"a": src_a}, "statement": stmt, "provenance": prov},
            "sections": [{"sources": {"b": src_b, "a": src_a}, "compose": [{"left": "b", "right": "a", "how": "left", "on": "A"}]}],
        },
        tmp_path / "table.yaml",
    )
    assert list(reordered[0]["sources"].keys()) == ["b", "a"]
    validated = Section.model_validate({k: v for k, v in reordered[0].items() if k not in ("config", "section_index")})
    assert validated.sources is not None
    assert list(validated.sources.keys()) == ["b", "a"]

    # Patching only a secondary inherited source preserves the template's primary alias first.
    patched = to_sections(
        {
            "template": {"sources": {"a": src_a, "b": src_b}, "statement": stmt, "provenance": prov},
            "sections": [{"sources": {"b": {"local": "b2.tsv"}}, "compose": [{"left": "a", "right": "b", "how": "left", "on": "A"}]}],
        },
        tmp_path / "table.yaml",
    )
    assert list(patched[0]["sources"].keys()) == ["a", "b"]
    assert patched[0]["sources"]["b"]["local"] == "b2.tsv"


def test_build_kg_reports_malformed_source_url_as_section_validation_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".tablassert" / "store").mkdir(parents=True, exist_ok=True)
    data = tmp_path / "a.tsv"
    data.write_text("G1\tD1\n", encoding="utf-8")
    table = tmp_path / "table.yaml"
    table.write_text(
        f"""template:
  sources:
    facts:
      kind: text
      local: {data}
      url: 123
  statement:
    subject: {{method: column, encoding: A}}
    predicate: associated_with
    object: {{method: column, encoding: B}}
  provenance:
    repo: PMID
    publication: "12345678"
sections:
  - {{}}
""",
        encoding="utf-8",
    )
    graph_file = tmp_path / "graph.yaml"
    graph_file.write_text(
        f"""name: bad-url-kg
version: 0.1.0
fullmap: {tmp_path / "fullmap.redb"}
tables:
  - {table}
""",
        encoding="utf-8",
    )

    with pytest.raises(SectionValidationError):
        APP(["build-kg", str(graph_file)], exit_on_error=False, result_action="return_value")
