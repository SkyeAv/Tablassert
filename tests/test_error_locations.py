from __future__ import annotations

from pathlib import Path
from typing import get_args

import pytest

from tablassert import ingests
from tablassert.cli import APP
from tablassert.errors import (
    SKILL_ANCHORS,
    SKILL_URL,
    GraphValidationError,
    SectionValidationError,
    TablassertErrorCodes,
    TablassertValidationError,
    YamlParseError,
    flatten_pydantic_error,
)


def test_malformed_yaml_reports_exact_location_and_skill_link(tmp_path: Path) -> None:
    bad = tmp_path / "broken.yaml"
    bad.write_text("name: test\nbad_indent: [\n  unclosed\n", encoding="utf-8")

    with pytest.raises(YamlParseError) as exc:
        ingests.from_yaml(bad)

    msg = str(exc.value)
    assert f"{bad}:" in msg
    assert f"{SKILL_URL}yaml-parse-error" in msg


def test_yaml_parse_error_without_mark_does_not_fabricate_location() -> None:
    err = YamlParseError(Path("graph.yaml"), None, None, "unexpected error")
    msg = str(err)
    assert "at graph.yaml:" in msg
    assert "graph.yaml:1:" not in msg
    assert f"{SKILL_URL}yaml-parse-error" in msg


def test_graph_validation_reports_exact_line_column_and_skill_link(tmp_path: Path) -> None:
    graph = tmp_path / "graph.yaml"
    graph.write_text(
        """name: demo
version: 0.1.0
tables: []
fullmap: .fullmap
description: legacy top-level key
""",
        encoding="utf-8",
    )

    with pytest.raises(GraphValidationError) as exc:
        APP(["validate", str(graph), "--schema", "graph"], exit_on_error=False, result_action="return_value")

    msg = str(exc.value)
    assert f"{SKILL_URL}graph-validation-failed" in msg
    assert "rig-legacy-keys" in msg


def test_template_inherited_error_preserves_template_source_location(tmp_path: Path) -> None:
    data = tmp_path / "data.tsv"
    data.write_text("A\tB\n", encoding="utf-8")
    table = tmp_path / "table.yaml"
    table.write_text(
        f"""template:
  source:
    kind: text
    local: {data}
    url:
      - https://example.org/data.tsv
  statement:
    subject:
      method: column
      encoding: NOT_AN_EXCEL_COL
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

    with pytest.raises(SectionValidationError) as exc:
        APP(["validate", str(table), "--schema", "table"], exit_on_error=False, result_action="return_value")

    msg = str(exc.value)
    # Line 9, col 7 is the `statement.subject` mapping inside `template:`
    assert f"{table}:9:7" in msg
    assert f"{SKILL_URL}encoding-bad-excel-column" in msg
    assert f"{SKILL_URL}section-validation-failed" in msg


def test_skill_anchors_match_skill_md_headings_without_broken_syntax() -> None:
    skill_text = Path("SKILL.md").read_text(encoding="utf-8")
    assert "{#" not in skill_text
    valid_codes = set(get_args(TablassertErrorCodes))
    for anchor in SKILL_ANCHORS:
        assert anchor in valid_codes
        assert f"## `{anchor}`" in skill_text


def test_flatten_pydantic_error_omits_link_for_undocumented_codes() -> None:
    from types import SimpleNamespace

    fake_err = SimpleNamespace(
        errors=lambda: [
            {"loc": ("x",), "msg": "boom", "type": "value_error", "ctx": {"error": TablassertValidationError("boom", code="field-disabled")}}
        ]
    )
    assert "field-disabled" not in SKILL_ANCHORS
    rendered = flatten_pydantic_error(fake_err)  # type: ignore[arg-type]
    assert "[field-disabled]" in rendered
    assert SKILL_URL not in rendered


def test_build_kg_reports_exact_locations_for_graph_and_section_errors(tmp_path: Path) -> None:
    bad_graph = tmp_path / "bad_graph.yaml"
    bad_graph.write_text("name: demo\nversion: 0.1.0\ntables: []\nfullmap: .fullmap\ndescription: legacy\n", encoding="utf-8")
    with pytest.raises(GraphValidationError) as g_exc:
        APP(["build-kg", str(bad_graph)], exit_on_error=False, result_action="return_value")
    assert f"{bad_graph} " in str(g_exc.value)
    assert f"{SKILL_URL}rig-legacy-keys" in str(g_exc.value)

    data = tmp_path / "data.tsv"
    data.write_text("A\tB\n", encoding="utf-8")
    table = tmp_path / "table.yaml"
    table.write_text(
        f"""template:
  source:
    kind: text
    local: {data}
    url:
      - https://example.org/data.tsv
  statement:
    subject:
      method: column
      encoding: NOT_AN_EXCEL_COL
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
    graph = tmp_path / "graph.yaml"
    graph.write_text(f"name: demo\nversion: 0.1.0\nfullmap: .fullmap\ntables:\n  - {table}\n", encoding="utf-8")
    with pytest.raises(SectionValidationError) as s_exc:
        APP(["build-kg", str(graph)], exit_on_error=False, result_action="return_value")
    assert f"{table}:9:7" in str(s_exc.value)
    assert f"{SKILL_URL}encoding-bad-excel-column" in str(s_exc.value)


def test_to_sections_with_locations_shifts_appended_list_item_coords(tmp_path: Path) -> None:
    data = tmp_path / "data.tsv"
    data.write_text("A\tB\n", encoding="utf-8")
    table = tmp_path / "table.yaml"
    table.write_text(
        f"""template:
  source:
    kind: text
    local: {data}
    url:
      - https://example.org/data.tsv
  annotations:
    - annotation: p_value
      method: column
      encoding: C
sections:
  - annotations:
      - annotation: effect_size
        method: column
        encoding: NOT_A_COL
""",
        encoding="utf-8",
    )
    parsed, locs = ingests.from_yaml_with_locations(table)
    assert isinstance(parsed, dict)
    sections, section_locs = ingests.to_sections_with_locations(parsed, table, locs)
    assert len(sections) == 1
    assert section_locs[0][("annotations", 0)][1] == 8
    assert section_locs[0][("annotations", 1)][1] == 13
    assert section_locs[0][("annotations", 1, "encoding")][1] == 15
