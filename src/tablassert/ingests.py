from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any

import yaml

# PyYAML does not provide libyaml wheels for every new interpreter. Both loaders
# reject unsafe Python object construction; prefer the C implementation when available.
_BASE_SAFE_YAML_LOADER: type[yaml.SafeLoader] = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


class _SafeConfigLoader(_BASE_SAFE_YAML_LOADER):
    """Safe YAML loader that preserves literal ``on`` mapping keys before YAML 1.1 bool resolution."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        for key_node, _ in node.value:
            if isinstance(key_node, yaml.ScalarNode) and key_node.value == "on" and key_node.tag == "tag:yaml.org,2002:bool":
                key_node.tag = "tag:yaml.org,2002:str"
        return super().construct_mapping(node, deep=deep)


SAFE_YAML_LOADER = _SafeConfigLoader


def fastmerge(a: list[Any] | dict[str, Any], b: list[Any] | dict[str, Any]) -> Any:
    """Recursively merge ``b`` into ``a`` in place and return the result.

    Mirrors the legacy deepmerge config but with the slow generic walk stripped
    out: dict-on-dict merges recurse, list-on-list extends, and any other
    scalar-vs-anything collision falls back to ``b`` overwriting ``a``.

    Args:
        a: Left operand (mutated in place when it is a container).
        b: Right operand; wins on scalar collisions.

    Returns:
        The merged value (same object as ``a`` when types aligned, else ``b``).
    """
    if isinstance(a, dict) and isinstance(b, dict):
        for k, v in b.items():
            if k in a:
                av: Any = a[k]
                if isinstance(av, dict) and isinstance(v, dict):
                    fastmerge(av, v)
                elif isinstance(av, list) and isinstance(v, list):
                    av.extend(v)
                else:
                    a[k] = v
            else:
                a[k] = v
        return a

    if isinstance(a, list) and isinstance(b, list):
        a.extend(b)
        return a
    return b


def from_yaml(p: Path) -> object:
    """Read a YAML config file into a Python object.

    Args:
        p: Path to the YAML file.

    Returns:
        Parsed YAML content (typically a ``dict``).
    """
    with p.open("r") as f:
        # Config files may be untrusted. SAFE_YAML_LOADER prefers CSafeLoader (not the
        # unsafe CLoader) and falls back to SafeLoader when libyaml is unavailable.
        return yaml.load(f, Loader=SAFE_YAML_LOADER)


class _IndentedSafeDumper(yaml.SafeDumper):
    """SafeDumper that indents block sequences under their parent mapping key."""

    def increase_indent(self, flow: bool = False, indentless: bool = False) -> Any:
        return super().increase_indent(flow, False)


def to_yaml(p: Path, data: object) -> None:
    """Write dict-like data to YAML preserving declared key order.

    Block sequences are indented under their parent mapping key (PyYAML's
    default indentless style makes nested RIG entries hard to scan), and the
    line width is relaxed so long prose fields are not chopped mid-sentence.

    Args:
        p: Destination path.
        data: Object to serialize.
    """
    with p.open("w") as f:
        # `yaml.dump` with an explicit SafeDumper subclass: `safe_dump` accepts no
        # Dumper argument, and the subclass still refuses unsafe object construction.
        yaml.dump(data, f, Dumper=_IndentedSafeDumper, sort_keys=False, default_flow_style=False, allow_unicode=True, width=120)


def to_sections(instructions: dict[str, Any], table: Path) -> list[dict[str, Any]]:
    """Expand a table config dict into a list of section dicts.

    Each section is the deep merge of the table-level ``template`` over a
    per-section entry. The originating ``table`` path is stamped into each
    section as ``config``, and the section's 1-based position in the file
    (document order) as ``section_index`` so provenance can name the inlined
    Study after its origin ("<table config> SECTION <n>").

    Args:
        instructions: Parsed YAML config with optional ``template`` and
            ``sections`` keys.
        table: Path of the source table file (recorded on each section).

    Returns:
        One merged dict per section.
    """
    template: dict[str, Any] = instructions.get("template", {})
    template["config"] = table
    template_sources: Any = template.get("sources")
    sections: list[dict[str, Any]] = instructions.get("sections", [{}])
    merged: list[dict[str, Any]] = [fastmerge(deepcopy(template), x) for x in sections]
    for index, (raw_section, section) in enumerate(zip(sections, merged, strict=True), start=1):
        # Preserve a section's explicit source order when it declares sources without inheriting
        # an earlier template primary alias, or when it redeclares the template's primary alias.
        # Partial overrides targeting only secondary inherited sources keep the template's primary first.
        if isinstance(raw_section, dict) and isinstance(raw_section.get("sources"), dict) and isinstance(section.get("sources"), dict):
            sec_sources: dict[str, Any] = raw_section["sources"]
            merged_sources: dict[str, Any] = section["sources"]
            has_template_primary: bool = isinstance(template_sources, dict) and bool(template_sources)
            if not has_template_primary or next(iter(template_sources)) in sec_sources:
                section["sources"] = {
                    **{k: merged_sources[k] for k in sec_sources if k in merged_sources},
                    **{k: v for k, v in merged_sources.items() if k not in sec_sources},
                }
        section["section_index"] = index
    return merged
