from __future__ import annotations

import contextlib
import json
import operator
import re
from collections.abc import Callable, Iterable
from functools import cache
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any, Literal, Self, cast

from pydantic import Field, NonNegativeInt

from tablassert import rs
from tablassert._lazy import LazyModule
from tablassert.biolink import (
    ALLOWED_EDGE_FIELDS,
    CLASS_FIELD_OVERRIDES,
    DISABLED_EDGE_FIELDS,
    ENUM_RANGED_QUALIFIERS,
    STUDY_METADATA_FIELDS,
    UNSATISFIABLE_EDGE_FIELDS,
    Categories,
    EdgeCategories,
    association_class,
    class_fields,
    is_multivalued,
    legal_predicates,
    numeric_slot_kind,
    resolve_association_class,
    resolve_node_category,
)
from tablassert.coerce import (
    RAW_SOURCE_COLUMN_RE,
    coerce_columns,
    coerce_effect_size_columns,
    coerce_effect_type_columns,
    coerce_pvalue_columns,
    coerce_study_metadata_columns,
    coerce_study_size_columns,
    coerced_target,
    effect_size_target,
    effect_type_target,
    is_neglog10_column,
    pvalue_target,
    sig,
    study_size_target,
)
from tablassert.enums import Comparisons, EncodingMethods, Files, Functions, InformationResources, Repositories, Tokens
from tablassert.errors import SourceFileError, TablassertError
from tablassert.fullmap import ResolveSpec, fullmap_db_path, resolve, resolve_batch
from tablassert.log import cat
from tablassert.models import EDGE_ID_PLACEHOLDER, Encoding, NodeEncoding, Qualifier, Reindex, RIGConfig, Section
from tablassert.nlp import level_one, level_two
from tablassert.qc import fullmap_audit
from tablassert.rig import (
    as_list,
    clean_values,
    compile_rig,
    curie_prefix,
    infores,
    normalize_biolink_category,
    rig_edge_type_info,
    rig_node_type_info,
    strip_nulls,
    unique_dicts,
)

if TYPE_CHECKING:
    import polars as pl
else:
    pl = LazyModule("polars")

logger = cat("PIPELINE")

__all__ = [
    "as_list",
    "clean_values",
    "coerce_columns",
    "coerce_effect_size_columns",
    "coerce_effect_type_columns",
    "coerce_pvalue_columns",
    "coerce_study_metadata_columns",
    "coerce_study_size_columns",
    "coerced_target",
    "compile_rig",
    "curie_prefix",
    "drop_zero_effect_size",
    "effect_size_target",
    "effect_type_target",
    "infores",
    "is_neglog10_column",
    "normalize_biolink_category",
    "predicate_options",
    "pvalue_target",
    "rig_edge_type_info",
    "rig_node_type_info",
    "sig",
    "strip_nulls",
    "study_size_target",
    "unique_dicts",
]


CATEGORY_PARENT: dict[str, str] = {
    # Curated leaf -> parent *role* map used to roll concrete categories up to the
    # role names that appear in Biolink association class names (e.g. Protein -> Gene
    # so a Protein subject matches GeneToDiseaseAssociation). This is a semantic
    # roll-up, NOT a literal Biolink is_a step -- in the model `protein` is not is_a
    # `gene`, `haplotype` is not is_a `genotype`, and `Variant` is an association-role
    # name rather than a class -- so it cannot be auto-derived from the model and is
    # maintained here. All keys/values are nonetheless valid Biolink categories.
    "SmallMolecule": "MolecularEntity",
    "MolecularEntity": "ChemicalEntity",
    "Drug": "MolecularMixture",
    "MolecularMixture": "ChemicalMixture",
    "ChemicalMixture": "ChemicalEntity",
    "Protein": "Gene",
    "SequenceVariant": "Variant",
    "Haplotype": "Genotype",
}


def parse_edge_name(name: str) -> tuple[str, list[str]] | None:
    """Parse ``{Subject}To{Object}Association`` into ``(subject, [object roles])``.

    Args:
        name: Edge category name (e.g. ``ChemicalEntityToGeneOrProteinAssociation``).

    Returns:
        Tuple of ``(subject_role, object_roles)`` with the trailing
        ``Association`` suffix removed and object side split on ``Or``, or
        ``None`` if ``name`` does not contain ``"To"``.
    """
    name = name.removesuffix("Association")
    if "To" not in name:
        return None
    subj: str = ""
    rest: str = ""
    subj, rest = name.split("To", 1)
    # Split on Camel-case "Or" tokens only, so embedded "Or" substrings such as
    # the one in "Organism" are not treated as object-role separators.
    return (subj, re.split(r"(?<=[a-z])Or(?=[A-Z])", rest))


@cache
def edge_tables() -> tuple[dict[str, str], dict[str, str]]:
    """Generate and cache ``CATEGORY_ROLE`` and ``EDGE_LOOKUP`` on first call.

    Returns:
        Tuple of ``(CATEGORY_ROLE, EDGE_LOOKUP)`` where ``CATEGORY_ROLE`` maps
        each ``CATEGORY_PARENT`` leaf to its root role (via the parent chain),
        and ``EDGE_LOOKUP`` maps ``"subj_role|obj_role"`` to the biolink CURIE
        of the corresponding ``EdgeCategories`` value (falling back to explicit
        overrides and ultimately to ``biolink:Association``).
    """
    # Flattened leaf -> root role (walks CATEGORY_PARENT chain to root).
    CATEGORY_ROLE: dict[str, str] = {}
    for leaf in CATEGORY_PARENT:
        role: str = leaf
        while role in CATEGORY_PARENT:
            role = CATEGORY_PARENT[role]
        CATEGORY_ROLE[leaf] = role

    # Auto-generated (subject role, object role) -> EdgeCategories.
    EDGE_MAP: dict[tuple[str, str], EdgeCategories] = {}
    for ec in EdgeCategories:
        if ec is not EdgeCategories.ASSOCIATION:
            parsed: tuple[str, list[str]] | None = parse_edge_name(ec.value)
            if parsed is not None:
                subj: str = ""
                objs: list[str] = []
                subj, objs = parsed
                for obj in objs:
                    EDGE_MAP[(subj, obj)] = ec

    # Non-standard names -- explicit overrides.
    EDGE_MAP[("ChemicalEntity", "Gene")] = EdgeCategories.CHEMICAL_GENE_INTERACTION_ASSOCIATION

    # Flattened "subj_role|obj_role" -> biolink CURIE (for polars replace_strict).
    EDGE_LOOKUP: dict[str, str] = {f"{s}|{o}": f"biolink:{ec.value}" for (s, o), ec in EDGE_MAP.items()}

    return CATEGORY_ROLE, EDGE_LOOKUP


@cache
def derived_edge_category(subject_category: str, object_category: str) -> str:
    """Return the edge category the build derives for a (subject, object) category pair.

    The pure-Python twin of the ``(subject role, object role)`` lookup :func:`edge_category`
    performs inside a LazyFrame, so an authoring-time caller can ask what class a statement
    would land in without building anything.

    Args:
        subject_category: Subject category, with or without the ``biolink:`` prefix.
        object_category: Object category, with or without the ``biolink:`` prefix.

    Returns:
        The unresolved edge category CURIE, ``"biolink:Association"`` when the pair has no
        specific mapping.
    """
    cat_role: dict[str, str]
    edge_lookup: dict[str, str]
    cat_role, edge_lookup = edge_tables()
    subject: str = subject_category.removeprefix("biolink:")
    obj: str = object_category.removeprefix("biolink:")
    key: str = f"{cat_role.get(subject, subject)}|{cat_role.get(obj, obj)}"
    return edge_lookup.get(key, f"biolink:{EdgeCategories.ASSOCIATION.value}")


def predicate_options(subject_category: str, object_category: str) -> frozenset[str] | None:
    """Return the predicates a (subject, object) category pair may carry without demotion.

    Composes :func:`derived_edge_category` with :func:`biolink.legal_predicates` to answer
    the question config authors (and the agent) actually have: *which predicate keeps this
    edge's specific association class?* A predicate outside this set is not an error -- it
    silently costs the edge its class via :func:`biolink.resolve_association_class`, taking
    every qualifier and evidence slot that class declared with it.

    Args:
        subject_category: Subject category, with or without the ``biolink:`` prefix.
        object_category: Object category, with or without the ``biolink:`` prefix.

    Returns:
        The permitted predicate CURIEs, or ``None`` when the pair derives an association
        class with an open ``predicate`` slot (anything is legal, nothing is specific).
    """
    return legal_predicates(derived_edge_category(subject_category, object_category))


def edge_category(lf: pl.LazyFrame, predicate: str | None = None, category_override: dict[str, str] | None = None) -> pl.LazyFrame:
    """Add the derived ``category`` column using native polars replace operations.

    The ``(subject role, object role)`` lookup alone routinely produces a category
    that contradicts the predicate: ``GeneToDiseaseAssociation`` restricts its
    ``predicate`` slot to ``contributes_to|associated_with|affects``, so a
    ``biolink:gene_associated_with_condition`` edge labelled with that category can
    never validate. When ``predicate`` is supplied the raw category is post-resolved
    by :func:`biolink.resolve_association_class`, which walks up the association
    hierarchy only as far as the predicate requires.

    ``category_override`` pins the association class per *object* category (the
    config's ``statement.category_override``): a row whose raw object category --
    before the role rollup that merges e.g. ``Disease`` and ``PhenotypicFeature``
    into one pair key -- appears in the map carries the pinned class instead of the
    pair-derived one. Pinned classes pass through the same predicate reconciliation.

    Args:
        lf: Source LazyFrame with ``subject category`` and ``object category``
            columns (biolink-prefixed).
        predicate: Section predicate CURIE used to reconcile the derived category.
        category_override: ``{object category (bare name): biolink: CURIE}`` map
            applied per row in place of the pair lookup.

    Returns:
        LazyFrame with a new list-typed ``category`` column containing the
        resolved biolink edge-category CURIE (falling back to
        ``biolink:Association`` when no specific mapping matches).
    """
    cat_role: dict[str, str]
    edge_lookup: dict[str, str]
    cat_role, edge_lookup = edge_tables()
    default: str = f"biolink:{EdgeCategories.ASSOCIATION.value}"
    if predicate:
        # The predicate is a section constant, so the reconciliation collapses to a
        # small raw-category -> resolved-category remap resolved once at plan time.
        edge_lookup = {k: f"biolink:{resolve_association_class(v, predicate).__name__}" for k, v in edge_lookup.items()}
        default = f"biolink:{resolve_association_class(default, predicate).__name__}"
        if category_override:
            category_override = {k: f"biolink:{resolve_association_class(v, predicate).__name__}" for k, v in category_override.items()}
    names: list[str] = lf.collect_schema().names()
    subject_col: str = "subject_category" if "subject_category" in names else "subject category"
    object_col: str = "object_category" if "object_category" in names else "object category"
    sr: pl.Expr = pl.col(subject_col).str.replace("biolink:", "").replace(cat_role).fill_null("")
    or_: pl.Expr = pl.col(object_col).str.replace("biolink:", "").replace(cat_role).fill_null("")
    derived: pl.Expr = pl.concat_str([sr, pl.lit("|"), or_]).replace_strict(edge_lookup, default=default)
    if category_override:
        # Key on the RAW object category: the role rollup above collapses exactly the
        # distinction (Disease vs PhenotypicFeature) the override exists to preserve.
        hit: pl.Expr = pl.col(object_col).str.replace("biolink:", "").replace_strict(category_override, default=None, return_dtype=pl.String)
        derived = pl.when(hit.is_not_null()).then(hit).otherwise(derived)
    return lf.with_columns(pl.concat_list(derived).alias("category"))


def prune_to_class(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Null out edge columns the row's own association class does not declare.

    ``ALLOWED_EDGE_FIELDS`` is a per-*family* allow-list: it says a column is a slot
    of *some* association class. Whether the specific class chosen for a given row
    accepts it is a separate question, and getting it wrong is the single largest
    source of ``extra_forbidden`` failures for qualifier fields on a class that has
    no such slot. Tablassert-disabled fields are removed before this class-specific
    masking so they cannot be rescued into study metadata. Slots granted to a class by
    :data:`biolink.CLASS_FIELD_OVERRIDES` survive the mask -- the grant is a deliberate
    step ahead of the pinned model, not a pruning target.

    Categories vary per row within a section, so this masks per row rather than
    dropping columns: values are nulled where the row's class rejects them, and the
    Rust null-stripper then removes the key entirely. Scalars are wrapped into
    one-element lists when the slot is multivalued on every class that declares it
    (a column has one dtype, so per-row wrapping is impossible; a slot Biolink
    declares scalar on some classes and multivalued on others stays scalar).

    Args:
        lf: Edges LazyFrame carrying a resolved ``category`` column.

    Returns:
        LazyFrame whose every remaining value is legal for its own row's class.
    """
    schema: pl.Schema = lf.collect_schema()
    names: list[str] = schema.names()
    disabled: list[str] = [c for c in names if c in DISABLED_EDGE_FIELDS]
    if disabled:
        lf = lf.drop(disabled)
        names = [c for c in names if c not in DISABLED_EDGE_FIELDS]
    if "category" not in names:
        return lf

    core: frozenset[str] = frozenset({"category", "subject", "object", "predicate", "id"})
    candidates: list[str] = [c for c in names if c not in core]
    if not candidates:
        return lf

    categories: list[str] = [f"biolink:{c.value}" for c in EdgeCategories]
    first: pl.Expr = pl.col("category").list.first()
    updates: list[pl.Expr] = []
    rescued: list[pl.Expr] = []
    for col in candidates:
        text: pl.Expr = (
            pl.col(col).list.eval(pl.element().cast(pl.String)).list.join(", ") if isinstance(schema[col], pl.List) else pl.col(col).cast(pl.String)
        )
        declares: dict[str, bool] = {cat: col in class_fields(association_class(cat)) for cat in categories}
        # CLASS_FIELD_OVERRIDES grants a slot to a class that does not declare it
        # (deliberately ahead of the pinned model); granted rows keep the value.
        accepts: dict[str, bool] = {
            cat: declares[cat] or col in CLASS_FIELD_OVERRIDES.get(cat.removeprefix("biolink:"), frozenset()) for cat in categories
        }
        # A closed-vocabulary slot additionally constrains the *value*. A qualifier
        # encoded from a column carries whatever the sheet holds, so the token can only
        # be checked here -- config-time validation sees no data.
        vocabulary: frozenset[str] | None = ENUM_RANGED_QUALIFIERS.get(col)
        ok: pl.Expr = first.replace_strict(accepts, default=False) if not all(accepts.values()) else pl.lit(True)
        if vocabulary is not None:
            ok = ok & text.is_in(list(vocabulary))
        if all(accepts.values()) and vocabulary is None:
            keep: pl.Expr = pl.col(col)
        elif not any(accepts.values()):
            continue  # Handled upstream by the allow-list / study routing.
        else:
            keep = pl.when(ok).then(pl.col(col)).otherwise(None)
            # Preserve what the class refuses rather than deleting it outright; the
            # value is real evidence, it just has no slot on this association class.
            rescued.append(pl.when(ok | text.is_null()).then(None).otherwise(pl.concat_str([pl.lit(f"{col}="), text])))
        # A column has one dtype, so the multivalued wrap must be uniform across rows:
        # wrap every value into a one-element list when every class declaring the slot
        # types it multivalued. `is_multivalued` is False for classes that do not declare
        # the slot at all, so the scan is restricted to declaring classes -- including
        # them is what produced a spuriously mixed per-row wrap that died in
        # strict_cast at collect. Rows whose class rejects the slot are already null and
        # stay null. A hypothetically mixed slot keeps its scalar rather than crashing.
        declaring: list[str] = [cat for cat in categories if declares[cat]]
        listed: dict[str, bool] = {cat: is_multivalued(association_class(cat), col) for cat in declaring}
        if listed and all(listed.values()) and not isinstance(schema[col], pl.List):
            # concat_list maps null -> [null]; the when preserves real nulls instead.
            keep = pl.when(keep.is_null()).then(None).otherwise(pl.concat_list(keep))
        updates.append(keep.alias(col))
    if rescued:
        updates.append(pl.concat_list(rescued).list.drop_nulls().alias(PRUNED_COLUMN))
    return lf.with_columns(updates) if updates else lf


def value(lf: pl.LazyFrame, col: str, x: object) -> pl.LazyFrame:
    """Add a new column populated with a literal value.

    Args:
        lf: Source LazyFrame.
        col: Name of the new column.
        x: Literal value to populate every row with.

    Returns:
        LazyFrame with the new literal column appended.
    """
    return lf.with_columns(pl.lit(x).alias(col))


def _retrieval_source(resource_id: str, resource_role: str, upstream: list[str] | None = None, urls: list[str] | None = None) -> pl.Expr:
    """Build one ``RetrievalSource`` struct expression.

    Every entry declares the same four fields so that :func:`retrieval_sources` can
    ``concat_list`` them into a single ``list[struct]`` column; absent list fields are
    typed nulls, which the Rust null-stripper removes from the emitted JSON.
    """
    empty: pl.Expr = pl.lit(None, dtype=pl.List(pl.String))
    return pl.struct(
        pl.lit(resource_id).alias("resource_id"),
        pl.lit(resource_role).alias("resource_role"),
        (pl.concat_list([pl.lit(x) for x in upstream]) if upstream else empty).alias("upstream_resource_ids"),
        (pl.concat_list([pl.lit(x) for x in urls]) if urls else empty).alias("source_record_urls"),
    )


PRUNED_COLUMN: str = "_pruned_by_class"
"""Internal handoff column: values `prune_to_class` removed, for the study to absorb.

Never reaches output -- :func:`inline_supporting_study` folds it into the
``StudyResult`` description and drops it.
"""

_NULL_LIKE_TEXT: tuple[str, ...] = ("", "na", "nan", "null", "none")


def _has_nonblank_study_value(col: str, dtype: Any) -> pl.Expr:
    """Return a row-wise presence test for a routed Study value."""
    value: pl.Expr = pl.col(col)
    if isinstance(dtype, pl.List):
        normalized: pl.Expr = value.list.eval(pl.element().cast(pl.String).str.strip_chars().str.to_lowercase())
        present: pl.Expr = normalized.list.eval(pl.element().is_not_null() & ~pl.element().is_in(_NULL_LIKE_TEXT)).list.sum()
        return present.gt(0).fill_null(False)
    kind: str | None = numeric_slot_kind(col)
    if kind == "int":
        number: pl.Expr = value.cast(pl.Float64, strict=False)
        return (number.is_finite() & (number >= 0) & (number.floor() == number)).fill_null(False)
    if kind == "float":
        return value.cast(pl.Float64, strict=False).is_finite().fill_null(False)
    if dtype == pl.String:
        text: pl.Expr = value.cast(pl.String).str.strip_chars().str.to_lowercase()
        return text.is_not_null() & ~text.is_in(_NULL_LIKE_TEXT)
    if dtype in {pl.Float32, pl.Float64}:
        return value.cast(pl.Float64, strict=False).is_finite().fill_null(False)
    return value.is_not_null()


def _study_metadata_expr(col: str, dtype: Any) -> pl.Expr:
    """Build a Study field expression, normalizing scalar method types to a list."""
    value: pl.Expr = pl.col(col)
    kind: str | None = numeric_slot_kind(col)
    if kind == "int":
        number: pl.Expr = value.cast(pl.Float64, strict=False)
        valid_count: pl.Expr = number.is_finite() & (number >= 0) & (number.floor() == number)
        return pl.when(valid_count).then(number.cast(pl.Int64, strict=False)).otherwise(None).alias(col)
    if kind == "float":
        return value.cast(pl.Float64, strict=False).alias(col)
    if col != "study_method_types":
        if dtype == pl.String:
            text: pl.Expr = value.cast(pl.String).str.strip_chars()
            return pl.when(text.is_null() | text.str.to_lowercase().is_in(_NULL_LIKE_TEXT)).then(None).otherwise(text).alias(col)
        return value.alias(col)

    if isinstance(dtype, pl.List):
        cleaned: pl.Expr = value.list.eval(pl.element().cast(pl.String).str.strip_chars())
        valid: pl.Expr = cleaned.list.eval(
            pl.when(pl.element().is_null() | pl.element().str.to_lowercase().is_in(_NULL_LIKE_TEXT)).then(None).otherwise(pl.element())
        ).list.drop_nulls()
        return pl.when(valid.list.len() == 0).then(pl.lit(None, dtype=pl.List(pl.String))).otherwise(valid).alias(col)

    text: pl.Expr = value.cast(pl.String).str.strip_chars()
    return (
        pl.when(text.is_null() | text.str.to_lowercase().is_in(_NULL_LIKE_TEXT))
        .then(pl.lit(None, dtype=pl.List(pl.String)))
        .otherwise(pl.concat_list(text))
        .alias(col)
    )


def inline_supporting_study(lf: pl.LazyFrame, study_id: str, study_name: str | None, identified: bool = True) -> pl.LazyFrame:
    """Attach table provenance and homeless statistics as an inlined Biolink ``Study``.

    Follows the COHD/ICEES pattern in ``translator-ingests``: the edge carries
    ``has_supporting_studies`` (``dict[str, Study]``, ``inlined: true`` on
    ``Association``) and each ``Study`` may carry ``has_study_results``. The Study is
    deliberately *not* written to the nodes file, matching those ingests.

    The struct is shaped by the current Biolink Model (4.4.4+):

    * ``Study.id`` is a real identifier -- the section's publication CURIE -- and
      ``Study.name`` a DISJOINT human label (the table config file plus the section's
      1-based index); the two are never composed into one string.
    * Study-level metadata declared as annotations (``study_size``, ``study_cohort``,
      ``study_context``, ``study_date_range``, ``study_method_description``,
      ``study_method_types`` -- see :data:`biolink.STUDY_METADATA_FIELDS`) lands as
      real typed fields ON the Study. Biolink PR #1770 deprecated the old
      ``supporting_study_*`` association slots in favor of exactly these Study node
      properties; the coercion phase renames the legacy spellings onto them before
      this op runs.
    * Each ``StudyResult`` is identified by the scoped CURIE ``row:<N>`` (its source
      row; local to the containing inlined Study -- results are never standalone
      nodes) and carries NO name: row provenance is fully expressed by the id.
    * ``StudyResult.description`` preserves only what has no structured home:
      leftover unsatisfiable columns and class-pruned qualifiers, as ``col=value``
      entries.

    **Nothing to say, nothing emitted.** Biolink defines ``has supporting studies`` as
    "studies that produced information used as evidence", so the struct has to earn its
    place. An UNIDENTIFIED section -- one whose ``study_id`` fell back to the config
    stem because it declares no publication -- with no study metadata, no routed
    columns and nothing pruned would otherwise emit a Study named after a config file
    on every edge. That is a fabricated study, and no translator-ingests source models
    evidence that way. In that case the struct is skipped; the metadata/routed/sheet/row
    columns are dropped either way. A section WITH a publication always keeps the
    wrapper -- the publication CURIE is genuine provenance -- as does any section that
    has content to carry.

    ``study_id`` is a per-section constant, so it can key a static struct field.

    Args:
        lf: Edges LazyFrame after annotation and provenance ops.
        study_id: Stable study identifier (publication CURIE, or the config stem when
            unidentified).
        study_name: Human-readable study label (table config file plus 1-based section
            index), or ``None`` to omit it.
        identified: Whether ``study_id`` names a real publication rather than falling
            back to the config stem. ``False`` lets a contentless study be skipped.

    Returns:
        LazyFrame with ``has_supporting_studies`` appended (when it carries anything)
        and the metadata/routed columns dropped.
    """
    schema: Any = lf.collect_schema()
    names: list[str] = schema.names()
    metadata: list[str] = sorted(c for c in names if c in STUDY_METADATA_FIELDS)
    routed: list[str] = sorted(
        c for c in names if c in UNSATISFIABLE_EDGE_FIELDS and c not in DISABLED_EDGE_FIELDS and c not in STUDY_METADATA_FIELDS
    )
    disabled: list[str] = sorted(c for c in names if c in DISABLED_EDGE_FIELDS)
    row: str = "extracted_from_row_number"
    has_row: bool = row in names
    pruned: bool = PRUNED_COLUMN in names
    content_columns: list[str] = [*metadata, *routed, *([PRUNED_COLUMN] if pruned else [])]
    has_content: pl.Expr = pl.lit(False)
    for col in content_columns:
        has_content = has_content | _has_nonblank_study_value(col, schema[col])

    drop: list[str] = [
        *metadata,
        *routed,
        *disabled,
        *([row] if has_row else []),
        *(["sheet_name"] if "sheet_name" in names else []),
        *([PRUNED_COLUMN] if pruned else []),
    ]
    if not identified and not content_columns:
        return lf.drop(drop)

    if not has_row and (routed or pruned):
        raise ValueError("StudyResult descriptions require `extracted_from_row_number` for a row:<N> id")

    normalized_name: str | None = None if study_name == study_id else study_name
    study_fields: list[pl.Expr] = [
        pl.lit(study_id).alias("id"),
        pl.lit(normalized_name, dtype=pl.String).alias("name"),
        *(_study_metadata_expr(c, schema[c]) for c in metadata),
    ]
    # A StudyResult exists only for a row that carries content worth anchoring: study
    # metadata, leftover unsatisfiable columns, or class-pruned values. A direct frame
    # without a row index can still carry Study metadata, but cannot invent a result id.
    if has_row and content_columns:
        result_id: pl.Expr = pl.concat_str([pl.lit("row:"), pl.col(row).cast(pl.String)])
        fields: list[pl.Expr] = [result_id.alias("id")]
        if routed or pruned:
            parts: list[pl.Expr] = []
            for col in routed:
                text: pl.Expr = pl.col(col).cast(pl.String).str.strip_chars()
                blank: pl.Expr = text.is_null() | (text.str.len_chars() == 0) | text.str.to_lowercase().is_in(_NULL_LIKE_TEXT)
                parts.append(pl.when(blank).then(pl.lit(None, dtype=pl.String)).otherwise(pl.concat_str([pl.lit(f"{col}="), text])))
            # Qualifiers the resolved association class refuses (see `prune_to_class`) are
            # appended to the routed leftovers. Build from whichever sources exist: an
            # empty list literal would be a zero-length series and fail to broadcast.
            summary: pl.Expr
            if parts and pruned:
                summary = pl.concat_list(parts).list.drop_nulls().list.concat(pl.col(PRUNED_COLUMN))
            elif parts:
                summary = pl.concat_list(parts)
            else:
                summary = pl.col(PRUNED_COLUMN)
            joined: pl.Expr = summary.list.drop_nulls().list.join("; ")
            fields.append(pl.when(joined.str.len_chars() == 0).then(pl.lit(None, dtype=pl.String)).otherwise(joined).alias("description"))
        result: pl.Expr = pl.concat_list(pl.struct(fields))
        study_fields.append(pl.when(has_content).then(result).otherwise(None).alias("has_study_results"))

    study: pl.Expr = pl.struct(study_fields)
    supporting: pl.Expr = pl.struct(study.alias(study_id))
    if not identified:
        supporting = pl.when(has_content).then(supporting).otherwise(None)
    out: pl.LazyFrame = lf.with_columns(supporting.alias("has_supporting_studies"))
    return out.drop(drop)


#: Per-edge record URL carried by the graph-infores primary ``sources`` entry when
#: ``build-kg --linkouts`` is set - the EdgeLinkouts app (linkouts.skyelanegoetz.com)
#: deep-links each edge by its own id. ``{edge_id}`` stays literal through the polars
#: build and is resolved by the post-dedup sweep (``_resolve_edge_id_placeholders``).
EDGE_LINKOUT_URL_TEMPLATE: str = "https://linkouts.skyelanegoetz.com/edges/{edge_id}"


def retrieval_sources(
    lf: pl.LazyFrame,
    primary: str,
    upstream: list[str],
    urls: list[str],
    upstream_urls: dict[str, list[str]] | None = None,
    explicit: list[dict[str, Any]] | None = None,
) -> pl.LazyFrame:
    """Add the Biolink ``sources`` retrieval-provenance column.

    ``upstream_resource_ids`` and ``source_record_urls`` have ``domain: retrieval
    source`` in the Biolink Model, so they are properties of an entry in ``sources``
    -- not of the association. Emitting them flat on the edge makes every record fail
    validation with ``extra_forbidden``.

    Mirrors ``build_association_knowledge_sources()`` from
    ``translator-ingests/util/biolink.py``: the primary knowledge source lists the
    upstream resources, and each upstream resource additionally appears as its own
    ``supporting_data_source`` entry. URL placement is determined by ``upstream_urls``
    whenever it is given (the derived build path passes it unconditionally): each
    listed upstream entry carries its own ``source_record_urls``, because the section's
    record URLs describe the upstream repository's downloadable record, not the
    transforming primary. The primary entry still emits ``urls`` that are not source
    records -- the per-edge EdgeLinkouts template when ``--linkouts`` is set. Without
    ``upstream_urls`` (override sections that set no explicit mapping), the primary
    entry carries ``urls`` verbatim and the supporting entries stay bare.

    When ``explicit`` is given, exactly those entries are emitted, in order, and
    ``primary``/``upstream``/``urls``/``upstream_urls`` are ignored. Each entry
    template carries ``resource_id``, ``resource_role``, and optional
    ``upstream_resource_ids``/``source_record_urls``; ``source_record_urls`` values
    may contain the literal ``{edge_id}`` placeholder, which is NOT resolved here
    (the edge id is only assigned at the final dedup stage) but in a post-dedup
    sweep of the final edges NDJSON.

    Args:
        lf: Source LazyFrame.
        primary: Infores CURIE of the primary knowledge source.
        upstream: Infores CURIEs of upstream/supporting data sources.
        urls: URLs for the primary entry (when ``upstream_urls`` is set these must not be
            source records -- e.g. the per-edge EdgeLinkouts template -- since record URLs
            ride the supporting entries in that mode).
        upstream_urls: Optional per-upstream source record URLs keyed by infores CURIE.
        explicit: Optional explicit entry templates emitted verbatim, in order.

    Returns:
        LazyFrame with a ``sources`` ``list[struct]`` column appended.
    """
    if explicit is not None:
        entries: list[pl.Expr] = [
            _retrieval_source(entry["resource_id"], entry["resource_role"], entry.get("upstream_resource_ids"), entry.get("source_record_urls"))
            for entry in explicit
        ]
    elif upstream_urls is not None:
        entries = [_retrieval_source(primary, "primary_knowledge_source", upstream, urls)]
        entries.extend(_retrieval_source(x, "supporting_data_source", urls=upstream_urls.get(x)) for x in upstream)
    else:
        entries = [_retrieval_source(primary, "primary_knowledge_source", upstream, urls)]
        entries.extend(_retrieval_source(x, "supporting_data_source") for x in upstream)
    return lf.with_columns(pl.concat_list(entries).alias("sources"))


def publications(lf: pl.LazyFrame, curies: str | list[str]) -> pl.LazyFrame:
    """Add publication CURIEs as a Biolink-compliant ``list[str]`` column.

    Args:
        lf: Source LazyFrame.
        curies: One publication CURIE or a list of publication CURIEs.

    Returns:
        LazyFrame with the new ``publications`` list column appended.
    """
    values: list[str] = [curies] if isinstance(curies, str) else curies
    return lf.with_columns(pl.concat_list([pl.lit(curie) for curie in values]).alias("publications"))


def column(lf: pl.LazyFrame, col: str, x: str) -> pl.LazyFrame:
    """Add a new column copied from an existing column.

    Args:
        lf: Source LazyFrame.
        col: Name of the new column.
        x: Name of the source column to copy.

    Returns:
        LazyFrame with the new column appended.
    """
    return lf.with_columns(pl.col(x).alias(col))


def math_op(lf: pl.LazyFrame, col: str, func: Functions, args: list[Literal[Tokens.VALUES] | float | int]) -> pl.LazyFrame:
    """Transform values in a column using a native polars expression.

    Args:
        lf: Source LazyFrame.
        col: Column to transform in place.
        func: One of the allowed ``Functions`` members (``pow``, ``copysign``).
        args: Argument list, where ``"values"`` is replaced by the current
            cell value.

    Returns:
        LazyFrame with the transformed column.

    Notes:
        ``strict=False`` tolerates residual non-numeric junk in numeric
        annotation columns. ``copysign(x, y)`` is expressed as ``|x|`` with
        the sign of ``y``, matching ``math.copysign`` including ``y == 0``.
    """
    values: pl.Expr = pl.col(col).cast(pl.Float64, strict=False)
    exprs: list[pl.Expr] = [values if a == Tokens.VALUES else pl.lit(a) for a in args]
    match Functions(func):
        case Functions.POW:
            out: pl.Expr = exprs[0].pow(exprs[1])
        case Functions.COPYSIGN:
            out = pl.when(exprs[1] >= 0).then(exprs[0].abs()).otherwise(-exprs[0].abs())
    return lf.with_columns(out.alias(col))


def numeric_columns(names: list[str]) -> list[str]:
    """Return column names that should be coerced and formatted as numbers.

    P-value columns by substring plus the exact ``effect_size``,
    ``number_of_cases`` and ``study_size`` fields. The old ``sample_size`` /
    ``relationship_strength`` / ``supporting_study_size`` names are absent on
    purpose: the column coercions rename them to ``study_size`` / ``effect_size``
    before ``clean_numeric`` / ``format_numeric`` run.

    Args:
        names: Schema column names to filter.

    Returns:
        Subset of ``names`` destined for numeric coercion/formatting.
    """
    # P-value columns by substring plus exact effect-size, case-count and study-size fields.
    # Raw source columns (`column_<n>` or `<alias>__column_<n>`) are excluded so aliases like
    # `p_value` never get cast to Float64 before node/annotation encoding.
    exact: set[str] = {"effect_size", "number_of_cases", "study_size"}
    return [c for c in names if not RAW_SOURCE_COLUMN_RE.fullmatch(c) and (("p_value" in c.lower()) or (c in exact))]


def clean_numeric(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Coerce numeric annotation columns to Float64, dropping non-numeric values to null.

    Only touches p-value, effect-size, number-of-cases and study-size columns.

    Args:
        lf: Source LazyFrame.

    Returns:
        LazyFrame with the matched columns cast to Float64 (no-op if none match).
    """
    # Only touches p-value, effect-size and study-size columns.
    cols: list[str] = numeric_columns(lf.collect_schema().names())
    if not cols:
        return lf
    return lf.with_columns([pl.col(c).cast(pl.Float64, strict=False) for c in cols])


def format_numeric(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Normalize numeric annotation columns for output.

    P-value columns (any name containing ``p_value``) are always emitted as
    controlled scientific-notation strings (``{:.4e}``, e.g. ``"1.0000e-03"``):
    notation is part of the output contract (see the tutorial's edge example), and
    shortest-repr JSON numbers would render the same values as ``0.0001`` / ``0.05``.
    Biolink types ``p_value`` / ``adjusted_p_value`` as ``float``, but the validation
    here and downstream runs in Pydantic's lax mode, which coerces the numeric string
    back -- so the notation control costs no KGX validity.

    Remaining numeric columns are emitted as real JSON numbers when the installed
    biolink model types them ``int`` / ``float`` -- ``effect_size`` (``float``,
    biolink-model#1774), ``number_of_cases`` (``int`` on the disease/phenotype
    ``Association`` classes) and ``study_size`` (``int`` on the inlined ``Study``,
    biolink-model#1770) -- and keep the controlled decimal general string notation
    (``{:.4g}``) only while a slot stays untyped, since such values end up in
    human-readable text. Null values stay null.

    Args:
        lf: Source LazyFrame.

    Returns:
        New LazyFrame (eagerly collected then re-lazied) with matched columns
        typed or formatted.

    Notes:
        Collection point: the column is formatted in one batch so notation is
        controlled across all rows at once.
    """
    # Collection point: batch formatting for notation control.
    df: pl.DataFrame = lf.collect()
    for c in numeric_columns(df.columns):
        df = df.with_columns(pl.col(c).cast(pl.Float64, strict=False).alias(c))
        if "p_value" in c.lower():
            # Scientific notation is the p-value output contract; the branch ordering is
            # the guard, so the numeric-slot short-circuits below can never fire for
            # these columns even though the model types them ``float``.
            fmt: str = "{:.4e}"
        else:
            kind: str | None = numeric_slot_kind(c)
            if kind == "float":
                continue
            if kind == "int":
                number: pl.Expr = pl.col(c).cast(pl.Float64, strict=False)
                valid_count: pl.Expr = number.is_finite() & (number >= 0) & (number.floor() == number)
                df = df.with_columns(pl.when(valid_count).then(number.cast(pl.Int64, strict=False)).otherwise(None).alias(c))
                continue
            fmt = "{:.4g}"
        if fmt == "{:.4e}":
            formatted: list[str | None] = rs.format_scientific_4e(df[c].to_list())
        else:
            formatted = [None if v is None else fmt.format(v) for v in df[c].to_list()]
        df = df.with_columns(pl.Series(c, formatted))
    return df.lazy()


def split_expr(col: str, delimiter: str) -> pl.Expr:
    """Build the shared "split a delimited cell into items" expression.

    The single splitting primitive behind both delimiter-driven ops: ``explode_by``
    fans the items out into rows (node encodings), ``split_by`` keeps them as a real
    JSON array on the row (annotations). Only what happens to the items afterwards
    differs, so the parsing rules stay defined in exactly one place.

    Items are trimmed and blanks are dropped -- a trailing or doubled separator
    (``"a;b;"``, ``"a;;b"``) is a delimited-text artifact, not a value. A null cell
    stays null rather than becoming a one-element list of null.

    Args:
        col: Column whose string values should be split.
        delimiter: Separator to split on.

    Returns:
        Expression yielding a ``list[str]`` column (null preserved).
    """
    text: pl.Expr = pl.col(col).cast(pl.String)
    items: pl.Expr = text.str.split(delimiter).list.eval(pl.element().str.strip_chars()).list.drop_nulls()
    return pl.when(text.is_null()).then(None).otherwise(items.list.eval(pl.element().filter(pl.element() != "")))


def split_list(lf: pl.LazyFrame, col: str, delimiter: str) -> pl.LazyFrame:
    """Split a delimited cell into a real JSON array, in place.

    A column encoding is scalar by construction, so a multivalued Biolink slot such as
    ``has_evidence`` fed from an aggregated cell would otherwise be emitted as a single
    joined string -- and ``prune_to_class`` wraps that scalar into a
    one-element list, so the value survives Biolink validation while consumers iterate a
    single ``"a|b|c"`` blob instead of three ids.

    Same split as ``explode``, minus the fan-out: this is the one multivalued
    encoding (``split_by``), turning each row's cell into its own JSON array.

    Args:
        lf: Source LazyFrame.
        col: Annotation column to split.
        delimiter: Separator to split on.

    Returns:
        LazyFrame with ``col`` converted to a ``list[str]`` column, blanks dropped.
    """
    return lf.with_columns(split_expr(col, delimiter).alias(col))


def prefix(lf: pl.LazyFrame, col: str, prefix: str) -> pl.LazyFrame:
    expr: pl.Expr = pl.lit(prefix) + pl.col(col).cast(pl.String)
    return lf.with_columns(expr.alias(col))


def suffix(lf: pl.LazyFrame, col: str, suffix: str) -> pl.LazyFrame:
    expr: pl.Expr = pl.col(col).cast(pl.String) + pl.lit(suffix)
    return lf.with_columns(expr.alias(col))


def regex(lf: pl.LazyFrame, col: str, pattern: str, replacement: str = "") -> pl.LazyFrame:
    expr: pl.Expr = pl.col(col).cast(pl.String).str.replace_all(pattern, replacement)
    return lf.with_columns(expr.alias(col))


def fill(lf: pl.LazyFrame, col: str, method: str) -> pl.LazyFrame:
    expr: pl.Expr = pl.col(col).fill_null(strategy=method)  # pyright: ignore
    return lf.with_columns(expr.alias(col))


def explode(lf: pl.LazyFrame, col: str, delimiter: str) -> pl.LazyFrame:
    """Explode one row with delimited items into many rows.

    Args:
        lf: Source LazyFrame.
        col: Column whose string values should be split.
        delimiter: Delimiter to split on.

    Returns:
        LazyFrame with one row per item (the split column becomes a list
        before the explode).

    Notes:
        Shares ``split_expr`` with ``split_list`` (the ``split_by`` annotation op), so
        both read a delimited cell the same way: items trimmed, blanks dropped. A
        trailing/doubled separator therefore no longer fans out rows carrying ``""``,
        which only ever failed entity resolution and dropped the edge downstream.
    """
    return lf.with_columns(split_expr(col, delimiter).alias(col)).explode(col)


def idx(lf: pl.LazyFrame, col: str = "extracted_from_row_number") -> pl.LazyFrame:
    """Create a 1-based index column recording the original source row.

    Args:
        lf: Source LazyFrame.
        col: Name of the new index column.

    Returns:
        LazyFrame with the index column appended.

    Notes:
        Matches pre-8.0.0 behavior; ``inline_supporting_study`` consumes the
        column as the scoped ``StudyResult.id`` (``row:<N>``), not as edge text.
    """
    return lf.with_row_index(col, offset=1)


def _polars_auto_column_names(names: list[str]) -> bool:
    """Return True when ``names`` is exactly polars' headerless auto-naming scheme.

    Polars 2.0 autogenerates headerless column names as ``column_0``.. ``column_{n-1}``
    (1.x used ``column_1``.. ``column_n``). Matching the full consecutive run keeps the
    remap below strictly scoped to machine-generated names, never user data.
    """
    return bool(names) and all(name == f"column_{i}" for i, name in enumerate(names))


def csv(p: Path, sep: str) -> pl.LazyFrame:
    """Read a CSV or TSV source as a LazyFrame.

    Args:
        p: Path to the delimited text file.
        sep: Column delimiter character.

    Returns:
        LazyFrame over the file (no header inference; all columns raw).

    Notes:
        Headerless auto column names are remapped to the 1-based ``column_1``..
        convention so existing table configs keep referencing the same names as
        under polars 1.x (output parity).
    """
    lf: pl.LazyFrame = pl.scan_csv(source=p, separator=sep, has_header=False, infer_schema_length=None, truncate_ragged_lines=True)
    schema_names: list[str] = list(lf.collect_schema().names())
    if _polars_auto_column_names(schema_names):
        lf = lf.rename(dict(zip(schema_names, (f"column_{i + 1}" for i in range(len(schema_names))), strict=True)))
    return lf


def excel(p: Path, sheet: str, engine: str = "calamine") -> pl.LazyFrame:
    """Read an Excel sheet as a LazyFrame.

    Args:
        p: Path to the workbook.
        sheet: Sheet name to read.
        engine: Polars Excel engine name.

    Returns:
        LazyFrame over the sheet contents (no header inference).

    Raises:
        MissingExtraError: When ``engine == "calamine"`` and the ``[excel]`` extra
            (``fastexcel``) is not installed.

    Notes:
        Headerless auto column names are remapped to the 1-based ``column_1``..
        convention so existing table configs keep referencing the same names as
        under polars 1.x (output parity).
    """
    if engine == "calamine":
        from tablassert.extras import require

        require("excel", required_by="Excel input")
    df: pl.DataFrame = pl.read_excel(
        source=p,
        sheet_name=sheet,
        engine=engine,  # pyright: ignore
        has_header=False,
        infer_schema_length=None,
    )
    if _polars_auto_column_names(df.columns):
        df = df.rename(dict(zip(df.columns, (f"column_{i + 1}" for i in range(len(df.columns))), strict=True)))
    return df.lazy()


def parquet(p: Path) -> pl.LazyFrame:
    """Read a parquet source as a LazyFrame with positional ``column_<n>`` names.

    Args:
        p: Path to the parquet file.

    Returns:
        LazyFrame whose columns are renamed to ``column_1..`` in schema order.

    Notes:
        Parquet carries its own column names, but the config contract addresses columns
        positionally (Excel-style ``A-ZZ`` encoding letters resolve to ``column_<n>``), so
        the reader renames whatever names the file carries to ``column_1..`` -- the same
        convention the headerless ``csv``/``excel`` readers produce.
    """
    lf: pl.LazyFrame = pl.scan_parquet(source=p)
    names: list[str] = list(lf.collect_schema().names())
    return lf.rename(dict(zip(names, (f"column_{i + 1}" for i in range(len(names))), strict=True)))


def _has_top_level_order_by(query: str) -> bool:
    """Return True if ``query`` contains an ``ORDER BY`` clause at parenthesis depth 0 outside comments and literals."""
    tokens: list[str] = []
    depth: int = 0
    i: int = 0
    n: int = len(query)
    while i < n:
        ch: str = query[i]
        nxt: str = query[i + 1] if i + 1 < n else ""
        if ch == "-" and nxt == "-":
            end: int = query.find("\n", i + 2)
            i = n if end == -1 else end + 1
            tokens.append(" ")
            continue
        if ch == "/" and nxt == "*":
            end = query.find("*/", i + 2)
            i = n if end == -1 else end + 2
            tokens.append(" ")
            continue
        if ch in ("'", '"', "`"):
            quote: str = ch
            i += 1
            while i < n:
                if query[i] == quote:
                    if i + 1 < n and query[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            tokens.append(" ")
            continue
        if ch == "[":
            end = query.find("]", i + 1)
            i = n if end == -1 else end + 1
            tokens.append(" ")
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0:
            tokens.append(ch)
        i += 1
    top_level: str = "".join(tokens)
    return re.search(r"\bORDER\s+BY\b", top_level, re.IGNORECASE) is not None


_TABLE_SCAN_SQL = 'SELECT * FROM "{table}" ORDER BY rowid'


def sql(p: Path, table: str | None, query: str | None) -> pl.LazyFrame:
    """Read a SQLite source as a LazyFrame with positional ``column_<n>`` names.

    Args:
        p: Path to the SQLite database file.
        table: Table to scan as ``SELECT * FROM "table" ORDER BY rowid``.
        query: Full SELECT query; must carry its own top-level ``ORDER BY`` clause.

    Returns:
        LazyFrame whose columns are named ``column_1..`` in result order.

    Raises:
        SourceFileError: ``source-file-unreadable`` when ``p`` does not exist as a file.
        TablassertError: ``sql-invalid-table-name`` when ``table`` is not a plain identifier.
        TablassertError: ``sql-query-needs-order-by`` when a ``query`` has no top-level ORDER BY —
            row indices and ``row:<N>`` StudyResult ids must be reproducible across runs.
        TablassertError: ``sql-query-not-read-only`` when a ``query`` attempts writes or non-read-only operations.

    Notes:
        The result carries its own column names, but the config contract addresses columns
        positionally (Excel-style ``A-ZZ`` encoding letters resolve to ``column_<n>``), so
        the reader names result columns ``column_1..`` directly at DataFrame construction --
        the same convention the ``parquet`` reader produces. Opens the database in read-only
        mode (``?mode=ro``) with an authorizer permitting only ``SELECT`` / ``READ`` /
        ``FUNCTION``. Uses stdlib ``sqlite3``: zero new dependencies, single-engine by design;
        multi-engine ``connection`` strings are a documented follow-up. ``table`` quoting uses
        bound-parameter-style double quotes with the identifier validated as a plain name first.
    """
    import sqlite3

    if not p.is_file():
        raise SourceFileError(p, "SQLite database file does not exist.")

    if query is not None:
        if not _has_top_level_order_by(query):
            raise TablassertError(
                f"`sql` query for {p} has no top-level ORDER BY clause; row order (and row:<N> ids) would not be reproducible across runs.",
                code="sql-query-needs-order-by",
            )
        statement: str = query
    else:
        if not table or not table.replace("_", "a").isalnum() or table[0].isdigit():
            raise TablassertError(f"`sql` table name {table!r} for {p} is not a plain identifier.", code="sql-invalid-table-name")
        statement = _TABLE_SCAN_SQL.format(table=table)

    allowed_actions: frozenset[int] = frozenset({sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE})

    def _authorizer(action: int, _arg1: str | None, _arg2: str | None, _db_name: str | None, _trigger: str | None) -> int:
        return sqlite3.SQLITE_OK if action in allowed_actions else sqlite3.SQLITE_DENY

    uri: str = f"{p.resolve().as_uri()}?mode=ro"
    with contextlib.closing(sqlite3.connect(uri, uri=True)) as conn:
        conn.set_authorizer(_authorizer)
        try:
            cur: sqlite3.Cursor = conn.execute(statement)
            if cur.description is None:
                raise TablassertError(f"`sql` query for {p} did not return a result set.", code="sql-query-not-read-only")
            col_names: list[str] = [f"column_{i + 1}" for i in range(len(cur.description))]
            rows: list[tuple[Any, ...]] = cur.fetchall()
        except sqlite3.DatabaseError as exc:
            if "not authorized" in str(exc).lower():
                raise TablassertError(f"`sql` query for {p} must be read-only: {exc}", code="sql-query-not-read-only") from exc
            raise
    df: pl.DataFrame = pl.DataFrame(rows, schema=col_names, orient="row") if rows else pl.DataFrame({n: [] for n in col_names})
    return df.lazy()


def ipc(p: Path) -> pl.LazyFrame:
    """Read an Arrow IPC (Feather v2 / `.arrow`) source as a LazyFrame with positional ``column_<n>`` names.

    Args:
        p: Path to the IPC file (file layout; stream layout is rejected).

    Returns:
        LazyFrame whose columns are renamed to ``column_1..`` in schema order.

    Raises:
        TablassertError: ``ipc-stream-unsupported`` when the file is not Arrow IPC file
            layout (a stream-layout file lacks the leading ``ARROW1`` magic polars'
            ``scan_ipc`` requires a footer for).

    Notes:
        IPC carries its own column names, but the config contract addresses columns
        positionally (Excel-style ``A-ZZ`` encoding letters resolve to ``column_<n>``), so
        the reader renames whatever names the file carries to ``column_1..`` -- the same
        convention the ``parquet`` reader produces. File layout only: ``scan_ipc`` cannot
        read stream layout (it raises an opaque ``InvalidFooter`` compute error), so the
        reader checks the leading ``ARROW1`` magic and fails with a clear, coded message.
    """
    with p.open("rb") as f:
        if f.read(6) != b"ARROW1":
            raise TablassertError(
                f"`ipc` source {p} is not Arrow IPC file layout (missing ARROW1 magic); stream layout is not supported -- convert it to file layout.",
                code="ipc-stream-unsupported",
            )
    lf: pl.LazyFrame = pl.scan_ipc(source=p)
    names: list[str] = list(lf.collect_schema().names())
    return lf.rename(dict(zip(names, (f"column_{i + 1}" for i in range(len(names))), strict=True)))


def ndjson(p: Path) -> pl.LazyFrame:
    """Read an NDJSON (newline-delimited JSON) source as a LazyFrame with positional ``column_<n>`` names.

    Args:
        p: Path to the NDJSON file; one flat JSON object per line.

    Returns:
        LazyFrame whose columns are renamed to ``column_1..`` in schema order.

    Raises:
        TablassertError: ``ndjson-empty`` when the file has no records — NDJSON
            is schemaless, so polars cannot infer columns from an empty input.

    Notes:
        NDJSON records carry their own key names, but the config contract addresses
        columns positionally (Excel-style ``A-ZZ`` encoding letters resolve to
        ``column_<n>``), so the reader renames whatever names the schema infers to
        ``column_1..`` -- the same convention the ``parquet`` reader produces.
        Polars infers the schema across the file and unions ragged keys (a record
        missing a key scans as null in that column); columns follow first-seen
        key order.
    """
    if p.stat().st_size == 0:
        raise TablassertError(
            f"`ndjson` source {p} has no records; NDJSON is schemaless and column names cannot be inferred from an empty file.", code="ndjson-empty"
        )
    lf: pl.LazyFrame = pl.scan_ndjson(source=p)
    names: list[str] = list(lf.collect_schema().names())
    return lf.rename(dict(zip(names, (f"column_{i + 1}" for i in range(len(names))), strict=True)))


def crop(lf: pl.LazyFrame, row_slice: list[NonNegativeInt | Literal[Tokens.AUTO]]) -> pl.LazyFrame:
    """Take a contiguous slice from a LazyFrame.

    Args:
        lf: Source LazyFrame.
        row_slice: Two-element ``[start, stop]`` list, where either bound may
            be the literal ``Tokens.AUTO`` sentinel.

    Returns:
        LazyFrame restricted to the requested row range.

    Notes:
        Collection point: height must be computed eagerly to resolve
        ``Tokens.AUTO`` bounds.
    """
    df: pl.DataFrame = lf.collect()
    n: int = df.select(pl.len()).item()
    start: int | Literal[Tokens.AUTO] = row_slice[0]
    stop: int | Literal[Tokens.AUTO] = row_slice[1]
    offset: int = 0 if start == Tokens.AUTO else start  # pyright: ignore
    length: int = n if stop == Tokens.AUTO else (stop - offset)  # pyright: ignore
    df = df.slice(offset=offset, length=length)
    return df.lazy()


def pick(lf: pl.LazyFrame, rows: list[int]) -> pl.LazyFrame:
    """Pick an explicit list of rows from a LazyFrame.

    Args:
        lf: Source LazyFrame.
        rows: Row indices to retain.

    Returns:
        LazyFrame containing only the requested rows, in the given order.

    Notes:
        Collection point: ``gather()`` requires an eager frame, so the result
        is re-lazied afterwards.
    """
    df: pl.DataFrame = lf.collect()
    df = df.select(pl.all().gather(indices=rows))
    return df.lazy()


HEAD_ROWS: int = 5


def head(lf: pl.LazyFrame, n: int = HEAD_ROWS) -> pl.LazyFrame:
    """Randomly sample up to ``min(n, height)`` rows for a fast ``--head`` preview.

    Args:
        lf: Source LazyFrame.
        n: Maximum number of rows to keep.

    Returns:
        LazyFrame with at most ``n`` randomly chosen rows (fewer when the source
        has fewer than ``n``).

    Notes:
        ``LazyFrame`` has no ``.sample`` and ``DataFrame.sample`` raises when ``n``
        exceeds the height, so the frame is collected and sampled with
        ``min(n, height)`` (mirroring ``pick``), then re-lazied.
    """
    df: pl.DataFrame = lf.collect()
    return df.sample(n=min(n, df.height), shuffle=True).lazy()


def reindex(df: pl.LazyFrame, col: str, op: Callable, comp: str | int | float, cast: bool = True) -> pl.LazyFrame:
    """Reindex a LazyFrame by filtering rows on a column condition.

    Args:
        df: Source LazyFrame.
        col: Column to compare.
        op: Binary comparison callable (e.g. ``operator.lt``).
        comp: Right-hand comparison value.
        cast: When True, cast ``col`` to Float64 before comparison.

    Returns:
        LazyFrame containing only rows where ``op(col, comp)`` is true.
    """
    expr: pl.Expr = pl.col(col).cast(pl.Float64) if cast else pl.col(col)
    return df.filter(op(expr, comp))


MEMBERSHIP_KEY_COLUMN: str = "_reindex_membership_key"
"""Base name for the throwaway join key column on the cast branch; extended with underscores until
it is unused if a source frame already carries it, and dropped again before the op returns."""

MEMBERSHIP_UNCASTABLE_DTYPES: frozenset[str] = frozenset({"List", "Array", "Struct", "Object", "Binary"})
"""polars dtype class NAMES whose cells have no single-string identity, so membership is refused.

Matched by name because a module-level ``pl.List`` reference would resolve the lazy proxy and import
polars at ``import tablassert.lib``, which is exactly what :mod:`tablassert._lazy` exists to avoid.
Every parametrized variant reports its base name (``List(String)`` is named ``List``).

A ``List``/``Array`` cell cannot be cast to ``String`` at all (``InvalidOperationError``), an
``Object`` cell casts through python and never compares equal to an identifier, a ``Struct`` casts to
a brace literal no identifier is spelled to match, and a ``Binary`` cell casts only when it happens to
be valid UTF-8, so one list would match some rows and raise on the rest. Joining list cells on a
separator instead would make a multi-value cell never match a single identifier, a silent wrong
answer, so these dtypes raise a coded error.
"""


def _membership_key_column(schema: pl.Schema) -> str:
    """Return a join key column name the frame does not already use.

    Args:
        schema: Collected schema of the frame being filtered.

    Returns:
        :data:`MEMBERSHIP_KEY_COLUMN`, or that name extended with underscores until it is free.
    """
    key_col: str = MEMBERSHIP_KEY_COLUMN
    while key_col in schema:
        key_col = f"{key_col}_"
    return key_col


def reindex_membership(df: pl.LazyFrame, col: str, keys: list[str], anti: bool = False) -> pl.LazyFrame:
    """Reindex a LazyFrame by exact membership in a list of identifiers (join / antijoin).

    Args:
        df: Source LazyFrame.
        col: Column whose raw (pre-resolution) cell values are tested.
        keys: Identifier list. Duplicates are ignored: a semi/anti join cannot multiply left
            rows, and the join build side is cheaper once deduplicated.
        anti: ``False`` (join) keeps rows whose value is in ``keys``; ``True`` (antijoin) keeps
            the rows that are not.

    Returns:
        Filtered LazyFrame keeping the surviving rows in left-frame order, with every original
        column and its original dtype.

    Raises:
        TablassertError: ``comparison-membership-empty`` for an empty list,
            ``reindex-membership-column-missing`` when the source lacks ``col``, and
            ``reindex-membership-column-dtype-unsupported`` for cells with no single string form
            (``List``, ``Array``, ``Struct``, ``Object``, ``Binary``).

    Notes:
        Why a join and not ``is_in``: on the pinned polars (``>=2.0.0rc2``) a semi/anti hash join
        against a once-built key frame is the faster measured path once the list is non-trivial (1M
        rows, median of three collects: 100k keys 0.018s vs 0.029s filtered; 1k keys 0.003s vs
        0.004s; a tie at ten keys), and it is the membership idiom already used in
        :mod:`tablassert.qc`. No ``is_in`` fast path exists for tiny lists: it propagates nulls
        differently from antijoin, and the gap is milliseconds per million rows.

        ``maintain_order="left"`` is explicit, not incidental: polars documents the default order as
        unspecified ("might differ across Polars versions or even between different runs"), and the
        dependency is an open range, so a future 2.x must not be able to reshuffle a section's rows.
        Measured free here (1M rows / 100k keys, five runs, median): semi 5.1ms -> 4.6ms, anti 5.4ms
        -> 5.4ms.

        The string path joins straight on ``col``, because semi/anti joins emit only the left frame's
        columns. Only the cast path adds a throwaway helper column, and it is dropped again, so
        entity resolution downstream sees the cell exactly as the source produced it.

        Null semantics are join semantics and deliberately differ from ``ne``: a null cell never
        matches, so join drops it while antijoin KEEPS it.

        Membership is textual, so an identifier must be spelled the way polars' cast renders it.
        Measured forms: ``Int64`` 3 -> ``"3"``; ``Float64`` 3.0 -> ``"3.0"`` (1e+20 keeps scientific
        form); ``Bool`` -> ``"true"``/``"false"``; ``Date`` -> ``"2024-01-15"``; ``Datetime`` ->
        ``"2024-01-15 06:24:30.000000"`` (space, not ``T``, with microsecond precision); ``Time`` ->
        ``"01:02:03"``; ``Decimal(10,2)`` 1.5 -> ``"1.50"`` (scale kept). A misspelled list is not an
        error: join emits an empty section and antijoin emits every row. No zero-match warning is
        emitted, because detecting it would cost an extra pass over the frame on every build.
    """
    if not keys:
        raise TablassertError("`join`/`antijoin` reindex requires at least one identifier.", code="comparison-membership-empty")

    schema: pl.Schema = df.collect_schema()
    if col not in schema:
        raise TablassertError(f"`join`/`antijoin` reindex targets `{col}`, which the source does not have.", code="reindex-membership-column-missing")
    if type(schema[col]).__name__ in MEMBERSHIP_UNCASTABLE_DTYPES:
        raise TablassertError(
            f"`join`/`antijoin` reindex cannot test `{col}`: {schema[col]} cells have no single string form to match identifiers against.",
            code="reindex-membership-column-dtype-unsupported",
        )

    unique: list[str] = list(dict.fromkeys(keys))
    how: Literal["semi", "anti"] = "anti" if anti else "semi"
    if isinstance(schema[col], pl.String):
        # No helper column: the join returns the left frame's columns unchanged.
        return df.join(pl.DataFrame({col: unique}).lazy(), on=col, how=how, maintain_order="left")
    key_col: str = _membership_key_column(schema)
    left: pl.LazyFrame = df.with_columns(pl.col(col).cast(pl.String, strict=False).alias(key_col))
    return left.join(pl.DataFrame({key_col: unique}).lazy(), on=key_col, how=how, maintain_order="left").drop(key_col)


def reindex_regex(df: pl.LazyFrame, col: str, pattern: str, negate: bool = False) -> pl.LazyFrame:
    """Reindex a LazyFrame by filtering rows on a polars regex match against a column.

    Args:
        df: Source LazyFrame.
        col: Column to test.
        pattern: Polars-compatible regex, matched unanchored and case-sensitively (write `^`/`$`
            to pin a whole cell).
        negate: When True keep the rows that do NOT match (the `ne` filter); when False keep the
            matches (the `eq` filter).

    Returns:
        LazyFrame containing only rows whose predicate is true.

    Notes:
        The column is cast to String first, so a typed source (parquet, or a numeric column in a
        text table) filters on its text form instead of raising polars' ``InvalidOperationError:
        expected String type``. A null cell matches nothing and ``not_()`` leaves it null, so null
        rows drop under both directions -- the same null rule literal `eq`/`ne` already have, since
        a null comparison is never true.
    """
    match: pl.Expr = pl.col(col).cast(pl.String).str.contains(pattern)
    return df.filter(match.not_() if negate else match)


def reindex_op(entry: Reindex) -> tuple[Callable, tuple[Any, ...]]:
    """Compile one ``Reindex`` config entry into its Tcode op tuple.

    Args:
        entry: Validated ``Reindex`` model. The validator guarantees the pairing: a membership entry
            carries a non-empty ``list[str]`` comparator, ``regex`` only ever sits on ``eq``/``ne``,
            and a scalar entry carries a scalar comparator.

    Returns:
        ``(callable, args)`` for the pipeline: :func:`reindex_membership` for ``join``/``antijoin``,
        :func:`reindex_regex` for a ``regex`` entry, otherwise :func:`reindex` with the ``operator``
        module callable and the same ``cast`` choice it has always used (numeric comparisons cast to
        Float64, ``eq``/``ne`` do not).

    Notes:
        Legacy entries keep emitting exactly the tuples they always did, so their run-cache op digests
        do not move; membership is the only new shape.

        ``Reindex.comparison`` carries the plain enum *value* at runtime because ``TablaBase`` sets
        ``use_enum_values=True``, so this branches on the strings, exactly as the inline comprehension
        it replaces did.
    """
    col: str = idxname(entry.column)
    comparison: str = entry.comparison
    if comparison in (Comparisons.JOIN.value, Comparisons.ANTIJOIN.value):
        if not isinstance(entry.comparator, list):
            raise TablassertError(
                f"`{comparison}` reindex requires a list of identifiers, got {type(entry.comparator).__name__}.",
                code="comparison-membership-comparator-required",
            )
        return (reindex_membership, (col, entry.comparator, comparison == Comparisons.ANTIJOIN.value))
    if entry.regex:
        # models.Reindex rejects `regex` off eq/ne, so this arm never needs the numeric cast or an
        # operator lookup.
        return (reindex_regex, (col, entry.comparator, comparison == Comparisons.NE.value))
    if comparison in (Comparisons.NE.value, Comparisons.EQ.value):
        return (reindex, (col, getattr(operator, comparison), entry.comparator, False))
    return (reindex, (col, getattr(operator, comparison), entry.comparator))


def drop_not_significant(lf: pl.LazyFrame, col: str = "statistical_significance_qualifier") -> pl.LazyFrame:
    """Drop release-mode edges whose significance qualifier is ``not_significant``.

    Args:
        lf: Source LazyFrame.
        col: Significance qualifier column name.

    Returns:
        LazyFrame with non-significant edges removed.

    Notes:
        Only filters when the qualifier column exists; no-op for sections
        without a ``p_value`` column. ``ne_missing`` keeps null qualifiers
        (null p-value → null qualifier → kept, not dropped). The band value is
        the bare ``StatisticalSignificanceQualifierEnum`` token -- biolink-model
        4.4.4 types the slot with that enum, so no ``biolink:`` prefix exists.
    """
    names: list[str] = lf.collect_schema().names()
    if col not in names:
        return lf
    return lf.filter(pl.col(col).cast(pl.String).ne_missing("not_significant"))


NEGATED_TRUE_VALUES: tuple[str, ...] = ("true", "t", "yes", "y", "on", "1", "1.0")
"""Lowercased, stripped spellings of a truthy ``negated`` cell that :func:`drop_negated` drops.

Mirrors the truthy strings Pydantic's lax ``bool`` accepts (what Biolink validation would
read as ``negated: true``), plus ``1.0`` because a YAML ``encoding: true`` literal arrives as
the number 1 and a float-typed source column stringifies it as ``1.0``.
"""


def drop_negated(lf: pl.LazyFrame, col: str = "negated") -> pl.LazyFrame:
    """Drop release-mode edges whose Biolink ``negated`` slot is true.

    Args:
        lf: Source LazyFrame.
        col: Negation column name (the Biolink ``Association.negated`` slot).

    Returns:
        LazyFrame with negated edges removed.

    Notes:
        Only filters when the column exists; no-op for sections that never set
        ``negated``. A negated edge asserts the relationship does NOT hold, so a
        release graph of positive assertions must not ship it. The cell is cast to a
        stripped lowercase string and matched against :data:`NEGATED_TRUE_VALUES`, so a
        Boolean column, a literal ``1`` and text cells (``TRUE``, ``yes``) all behave the
        same. False, null and unrecognized cells are kept: only an explicit true drops
        an edge.
    """
    names: list[str] = lf.collect_schema().names()
    if col not in names:
        return lf
    truthy: pl.Expr = pl.col(col).cast(pl.String).str.strip_chars().str.to_lowercase().is_in(NEGATED_TRUE_VALUES)
    return lf.filter(truthy.not_().fill_null(True))


def drop_zero_effect_size(lf: pl.LazyFrame, col: str = "effect_size") -> pl.LazyFrame:
    """Drop release-mode edges whose effect size is exactly zero.

    Args:
        lf: Source LazyFrame.
        col: Effect-size column name.

    Returns:
        LazyFrame with zero effect-size edges removed.

    Notes:
        Only filters when the effect-size column exists; no-op for sections
        without an ``effect_size`` column. Null effect sizes are kept (no
        score was detected for that row). The cast is non-strict (like
        ``clean_numeric``) and paired with ``ne_missing``: a non-numeric cell --
        e.g. a header row flowing through as data because the ``csv`` op reads
        with ``has_header=False`` -- becomes null and is kept, dying later at
        entity resolution instead of crashing the build with a strict-cast error.
    """
    names: list[str] = lf.collect_schema().names()
    if col not in names:
        return lf
    return lf.filter(pl.col(col).cast(pl.Float64, strict=False).ne_missing(0.0))


def drop_low_number_of_cases(lf: pl.LazyFrame, col: str = "number_of_cases", threshold: float = 10.0) -> pl.LazyFrame:
    """Drop release-mode ``applied_to_treat`` edges whose number of cases is below the threshold.

    Args:
        lf: Source LazyFrame.
        col: Number-of-cases column name.
        threshold: Minimum number of cases required to keep the edge.

    Returns:
        LazyFrame with low-number-of-cases edges removed.

    Notes:
        Only filters when the number-of-cases column exists; no-op for sections
        without a ``number_of_cases`` column. Null case counts are kept (no count
        was detected for that row). The cast is non-strict (like ``clean_numeric``)
        with ``fill_null(True)``: a non-numeric cell -- e.g. a header row flowing
        through as data because the ``csv`` op reads with ``has_header=False`` --
        becomes null and is kept, dying later at entity resolution instead of
        crashing the build with a strict-cast error. Only wired in for
        ``applied_to_treat`` sections at op-construction time, so it never
        touches other predicates.
    """
    names: list[str] = lf.collect_schema().names()
    if col not in names:
        return lf
    return lf.filter(pl.col(col).cast(pl.Float64, strict=False).ge(threshold).fill_null(True))


def _scan_source_dict(src: dict[str, Any]) -> pl.LazyFrame:
    """Scan a single source dict (used by ``compose_sources``)."""
    kind: str = str(src["kind"])
    local: Path = Path(src["local"])
    if kind == Files.TEXT.value:
        lf = csv(local, src.get("delimiter", ","))
    elif kind == Files.EXCEL.value:
        lf = excel(local, src.get("sheet", "Sheet1"))
    elif kind == Files.PARQUET.value:
        lf = parquet(local)
    elif kind == Files.IPC.value:
        lf = ipc(local)
    elif kind == Files.NDJSON.value:
        lf = ndjson(local)
    elif kind == Files.SQL.value:
        lf = sql(local, src.get("table"), src.get("query"))
    else:
        raise TablassertError(f"Unsupported source kind: {kind!r}", code="source-file-unreadable")
    lf = idx(lf)
    if src.get("row_slice"):
        lf = crop(lf, src["row_slice"])
    if src.get("rows"):
        lf = pick(lf, src["rows"])
    for raw_entry in src.get("reindex") or ():
        entry: Reindex = raw_entry if isinstance(raw_entry, Reindex) else Reindex.model_validate(raw_entry)
        fn, args = reindex_op(entry)
        lf = fn(lf, *args)
    return lf


def compose_sources(sources: dict[str, dict[str, Any]], compose: list[dict[str, Any]] | None, source_order: list[str] | None = None) -> pl.LazyFrame:
    """Scan named sources and execute lazy polars join/antijoin composition.

    Each source's ``column_<n>`` columns are namespaced to ``<alias>__column_<n>`` so
    columns never collide across joined tables. The first declared source's ``row_index``
    is preserved as the composed frame's row identity.
    """
    ordered_aliases: list[str] = list(source_order) if source_order is not None else list(sources.keys())
    alias_re: re.Pattern[str] = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
    for alias in ordered_aliases:
        if not alias_re.fullmatch(alias):
            raise TablassertError(
                f"Source alias {alias!r} must match [a-zA-Z_][a-zA-Z0-9_]* so `alias:COL` references and column trimming work cleanly.",
                code="compose-bad-chain",
            )
    if "composed" in ordered_aliases:
        raise TablassertError("`composed` is reserved for chaining in `compose` and cannot be declared as a source alias.", code="compose-bad-chain")
    if len(ordered_aliases) > 1 and not compose:
        raise TablassertError("`compose` is required when more than one source is declared in `sources`.", code="compose-bad-chain")
    primary_alias: str = ordered_aliases[0]
    if compose:
        available: set[str] = {primary_alias}
        for i, step in enumerate(compose):
            left_name = str(step["left"])
            right_name = str(step["right"])
            how_val = str(step.get("how", "left"))
            if i == 0 and left_name != primary_alias:
                raise TablassertError(
                    f"`compose[0].left` must be the primary (first declared) source {primary_alias!r}, got {left_name!r}.", code="compose-bad-chain"
                )
            if i > 0 and left_name != "composed" and left_name not in available:
                raise TablassertError(
                    f"`compose[{i}].left` references {left_name!r}, which is not in the accumulated frame (available: {sorted(available)}).",
                    code="compose-bad-chain",
                )
            if how_val not in ("semi", "anti"):
                if right_name in available:
                    raise TablassertError(
                        f"`compose[{i}].right` joins already-retained source {right_name!r} again; "
                        "each retained source alias may appear at most once in the composed frame.",
                        code="compose-bad-chain",
                    )
                available.add(right_name)
        used_right: set[str] = {str(step["right"]) for step in compose}
        unused_sources: list[str] = sorted(set(ordered_aliases) - {primary_alias} - used_right)
        if unused_sources:
            raise TablassertError(
                f"`sources` declares {unused_sources} but no `compose` step joins them as `right`, so their rows would be "
                "silently dropped while their provenance is still emitted; add a `compose` step for each declared source.",
                code="compose-unused-source",
            )

    frames: dict[str, pl.LazyFrame] = {}
    for alias in ordered_aliases:
        src: dict[str, Any] = sources[alias]
        lf = _scan_source_dict(src)
        schema_names: list[str] = lf.collect_schema().names()
        renames: dict[str, str] = {c: f"{alias}__{c}" for c in schema_names if c.startswith("column_")}
        if renames:
            lf = lf.rename(renames)
        frames[alias] = lf

    composed: pl.LazyFrame = frames[primary_alias]
    if not compose:
        return composed

    for i, step in enumerate(compose):
        left_name: str = str(step["left"])
        right_name: str = str(step["right"])
        how: Literal["inner", "left", "right", "full", "semi", "anti"] = cast(
            Literal["inner", "left", "right", "full", "semi", "anti"], step.get("how", "left")
        )
        on: str | dict[str, str] = step["on"]
        if isinstance(on, str):
            left_letter = right_letter = on
        else:
            left_letter = on["left"]
            right_letter = on["right"]

        left_prefix_alias: str = primary_alias if (i > 0 and left_name == "composed") else left_name
        left_lf: pl.LazyFrame = composed if (i > 0 or left_name == primary_alias) else frames[left_name]
        right_lf: pl.LazyFrame = (
            frames[right_name].drop("extracted_from_row_number")
            if "extracted_from_row_number" in frames[right_name].collect_schema().names()
            else frames[right_name]
        )
        left_on: str = f"{left_prefix_alias}__{idxname(left_letter)}"
        right_on: str = f"{right_name}__{idxname(right_letter)}"
        if how in ("semi", "anti"):
            composed = left_lf.join(right_lf, left_on=left_on, right_on=right_on, how=how, maintain_order="left")
        elif how in ("right", "full"):
            # Key-only anti join narrows the unmatched-right check to the join keys, so the
            # right/full join itself is materialized once by downstream consumers rather than
            # being collected here for validation and then re-executed.
            unmatched: int = (
                right_lf.select(pl.col(right_on).alias("__compose_unmatched_key"))
                .join(left_lf.select(pl.col(left_on).alias("__compose_unmatched_key")).unique(), on="__compose_unmatched_key", how="anti")
                .select(pl.len())
                .collect()
                .item()
            )
            if unmatched > 0:
                raise TablassertError(
                    f"`compose[{i}]` ({how} join) produced {unmatched} unmatched right-only row(s) without a primary-source "
                    "`extracted_from_row_number`; ensure every right row matches the primary source or use `left`/`inner`.",
                    code="compose-unmatched-primary-row",
                )
            composed = left_lf.join(right_lf, left_on=left_on, right_on=right_on, how=how, coalesce=False, maintain_order="left_right")
        else:
            composed = left_lf.join(right_lf, left_on=left_on, right_on=right_on, how=how, coalesce=False, maintain_order="left")
    return composed


def idxname(col: Any, primary_prefix: str = "") -> str:
    """Convert Excel-style column letters (e.g. ``"AA"`` or ``"lookup:B"``) to a polars column name."""
    scol: str = str(col)
    if ":" in scol:
        alias, letter = scol.split(":", 1)
        return f"{alias}__{idxname(letter)}"
    idx: int = 0
    for char in scol:
        idx = idx * 26 + (ord(char) - 65 + 1)

    return f"{primary_prefix}column_{idx}"


def trim(lf: pl.LazyFrame, regex: str = r"^(?:[a-zA-Z_][a-zA-Z0-9_]*__)?column_\d+$") -> pl.LazyFrame:
    """Remove columns whose names match the Excel-style ``column_<n>`` convention.

    Args:
        lf: Source LazyFrame.
        regex: Column-name pattern to drop.

    Returns:
        LazyFrame with matching columns excluded.
    """
    return lf.select(pl.exclude(regex))


def qualifier_vocabulary_audit(lf: pl.LazyFrame, col: str, vocabulary: Iterable[str]) -> pl.LazyFrame:
    """Fail the build when an enum-ranged qualifier column holds off-vocabulary tokens.

    Enum-ranged qualifiers (``ENUM_RANGED_QUALIFIERS``) bypass entity resolution, so nothing
    else checks that ``method: column`` cells -- or a ``method: value`` literal mutated by
    fill/regex/prefix/suffix -- carry tokens from the closed Biolink vocabulary. This op runs
    after the column's full encoding chain and raises a coded error naming the offending
    values instead of emitting KGX that fails validation much later, far from the cause.

    Args:
        lf: Source LazyFrame.
        col: The enum-ranged qualifier column (named after the qualifier key).
        vocabulary: The closed set of permitted tokens (any iterable; sorted for the check).

    Returns:
        The LazyFrame unchanged; the op exists for its check.

    Notes:
        Nulls and null-like text (``""``, ``"NA"``, ...) are exempt: the Rust
        ``strip_nulls`` drops them at emission, so they never reach the output. Matching is
        exact -- the vocabularies are closed, and the config-time literal validator
        (``qualifier-bad-value``) applies the same rule.
    """
    values: pl.Series = lf.select(pl.col(col)).collect().get_column(col)
    if values.dtype.base_type() in (pl.List, pl.Array):
        values = values.explode()
    values = values.drop_nulls()
    if values.len() == 0:
        return lf
    allowed: list[str] = sorted(vocabulary)
    null_like: pl.Series = values.str.strip_chars().str.to_lowercase().is_in(list(_NULL_LIKE_TEXT))
    offending: pl.Series = values.filter(~null_like & ~values.is_in(allowed)).unique().sort()
    if offending.len() == 0:
        return lf
    shown: list[str] = offending.head(10).to_list()
    more: str = "..." if offending.len() > len(shown) else ""
    raise TablassertError(
        f"{col} has a closed Biolink vocabulary; {offending.len()} offending value(s) found in the built column: "
        f"{', '.join(repr(x) for x in shown)}{more}. Permitted values include: "
        f"{', '.join(repr(x) for x in allowed[:8])}... Null or blank cells are exempt "
        "(they are stripped from the output); fix the source table or the qualifier's encoding.",
        code="qualifier-vocabulary-violation",
    )


def to_store(lf: pl.LazyFrame, p: Path, config_name: str) -> Path:
    """Collect and write a section LazyFrame to a parquet file.

    Args:
        lf: Section LazyFrame to materialize.
        p: Destination parquet path.
        config_name: Human-readable section name used in the empty-row warning.

    Returns:
        The parquet path written.

    Notes:
        Warns when the collected frame has zero rows.
    """
    df: pl.DataFrame = lf.collect()

    if df.height == 0:
        logger.warning("Section {config} ({hash}) produced 0 rows", config=config_name, hash=p.stem)
    df.write_parquet(p)

    return p


class Tcode(Section):
    """Extend ``Section`` with the per-section operation list that compiles a knowledge graph."""

    config: Path = Field(...)
    store: Path = Field(...)
    log: bool = Field(False)
    qc: bool = Field(False)
    release: bool = Field(False)
    head: bool = Field(False)
    name: str | None = Field(None)
    infores: str | None = Field(None)
    linkouts: bool = Field(False)
    section_index: int = Field(
        1,
        description="1-based position of this section within its table config file (document order); stamped by ingests.to_sections and used to name the inlined Study.",
    )
    qc_similarity_threshold: float = Field(0.5)
    qc_fuzzy_ratio_threshold: float = Field(70.0)
    qc_fuzzy_partial_threshold: float = Field(80.0)
    qc_aliases: dict[str, str] = Field(default_factory=dict)

    def encoding(self: Self, x: Encoding, col: str, table_literal: bool = False) -> list[Any]:
        """Collect helper for Encoding classes.

        Builds the ordered list of (callable, args) tuples that implement an
        ``Encoding`` against a single column.

        Args:
            x: Encoding configuration.
            col: Target column name.
            table_literal: When True, also emit a tuple preserving the raw
                column under an ``original_`` prefix.

        Returns:
            Flat list of ``Any`` items (tuples or lists of tuples, possibly
            containing ``None`` placeholders) ready for ``clean`` to filter.
        """
        primary_prefix: str = f"{next(iter(self.sources))}__" if self.sources else ""
        return [
            (value, (col, x.encoding)) if x.method == EncodingMethods.VALUE else None,
            (column, (col, idxname(x.encoding, primary_prefix))) if x.method == EncodingMethods.COLUMN else None,
            (column, (f"original_{col}", col)) if table_literal else None,
            (fill, (col, x.fill)) if x.fill else None,
            (explode, (col, x.explode_by)) if x.explode_by else None,
            [(regex, (col, r.pattern, r.replacement)) for r in x.regex] if x.regex else None,
            [(regex, (col, r)) for r in x.remove] if x.remove else None,
            (prefix, (col, x.prefix)) if x.prefix else None,
            (suffix, (col, x.suffix)) if x.suffix else None,
            [(math_op, (col, t.function, t.arguments)) for t in x.transformations] if x.transformations else None,
        ]

    def node_prep(self: Self, x: NodeEncoding, col: str) -> list[Any]:
        """Collect helper for NodeEncoding classes.

        Encoding plus NLP normalization, before ``resolve_batch``.

        Args:
            x: NodeEncoding configuration.
            col: Target column name.

        Returns:
            Combined list of encoding tuples plus the pre-resolution column
            copy and ``level_one``/``level_two`` normalization tuples.
        """
        encoding: list[Any] = self.encoding(x, col, table_literal=True)
        prep: list[Any] = [(column, (f"{col}_pre_resolution", col)), (level_one, (col,)), (level_two, (col,))]
        return encoding + prep

    def clean(self: Self, tcode: list[tuple[Callable, Any]]) -> list[tuple[Callable, tuple[Any]]]:
        """Clean a Tcode list so it can be used with ``reduce`` from functools.

        Args:
            tcode: Raw list possibly containing ``None`` placeholders and
                nested lists of tuples.

        Returns:
            Flat list of ``(callable, tuple[Any, ...])`` pairs with falsy
            entries removed.
        """
        return [op for x in tcode if x for op in (self.clean(x) if isinstance(x, list) else [x])]

    def _source_ops(self: Self) -> list[Any]:
        """Collect the load/filter/clean/significance ops that precede entity resolution."""
        if self.sources is not None:
            dumped_sources: dict[str, dict[str, Any]] = {k: v.model_dump(mode="json") for k, v in self.sources.items()}
            dumped_compose: list[dict[str, Any]] | None = [step.model_dump(mode="json") for step in self.compose] if self.compose else None
            source_order: list[str] = list(self.sources.keys())
            load_and_filter_ops: list[Any] = [(compose_sources, (dumped_sources, dumped_compose, source_order))]
        else:
            assert self.source is not None
            load_and_filter_ops = [
                (csv, (self.source.local, self.source.delimiter)) if self.source.kind == Files.TEXT else None,  # pyright: ignore
                (excel, (self.source.local, self.source.sheet)) if self.source.kind == Files.EXCEL else None,  # pyright: ignore
                (parquet, (self.source.local,)) if self.source.kind == Files.PARQUET else None,  # pyright: ignore
                (ipc, (self.source.local,)) if self.source.kind == Files.IPC else None,  # pyright: ignore
                (ndjson, (self.source.local,)) if self.source.kind == Files.NDJSON else None,  # pyright: ignore
                (sql, (self.source.local, getattr(self.source, "table", None), getattr(self.source, "query", None)))
                if self.source.kind == Files.SQL
                else None,  # pyright: ignore
                (idx, ()),
                (crop, (self.source.row_slice,)) if self.source.row_slice else None,
                (pick, (self.source.rows,)) if self.source.rows else None,
                [reindex_op(x) for x in self.source.reindex] if self.source.reindex else None,
            ]
        return [
            *load_and_filter_ops,
            # --head preview: randomly sample min(HEAD_ROWS, height) rows before any encoding/resolve.
            (head, (HEAD_ROWS,)) if self.head else None,
            [
                op
                for x in self.annotations
                for op in [*self.encoding(x, x.annotation), *([(split_list, (x.annotation, x.split_by))] if x.split_by else [])]
            ]
            if self.annotations
            else None,
            # One op, not five: the coercions share the "clean" phase label and one plan,
            # so `compile_subgraph` emits the same single phase transition either way.
            (coerce_columns, ()),
            (clean_numeric, ()),
            # Drop insignificant rows before they ever reach the expensive fullmap resolution below.
            (sig, ()),
            (drop_not_significant, ()) if self.release else None,
            (drop_negated, ()) if self.release else None,
            (drop_zero_effect_size, ()) if self.release else None,
            (drop_low_number_of_cases, ()) if self.release and self.statement.predicate == "applied_to_treat" else None,
        ]

    def _node_ops(self: Self, db: Path) -> list[Any]:
        """Collect the per-node encoding/resolve/QC ops shared across subject/object/qualifiers.

        Args:
            db: Path to the fullmap redb used for entity resolution.

        Returns:
            Raw op list: one ``node_prep`` block per node column, ``trim`` to drop
            the spent raw ``column_<n>`` columns, the single shared
            ``resolve_batch`` op, then per-column ``fullmap_audit`` ops when QC is
            enabled.
        """
        # Subject/object/qualifiers share one resolve_batch call instead of one per column.
        # Enum-ranged qualifiers are excluded from resolution: their range is a closed
        # Biolink vocabulary, so sending them through the fullmap would turn the required
        # token `increased` into the CURIE `UMLS:C0205217`, which the slot rejects.
        qualifiers: list[Qualifier] = self.statement.qualifiers or []
        node_columns: list[tuple[NodeEncoding, str]] = [
            (self.statement.subject, "subject"),
            (self.statement.object, "object"),
            *[(x, x.qualifier) for x in qualifiers if x.resolved],
        ]
        literals: list[Qualifier] = [x for x in qualifiers if not x.resolved]
        # A nullable qualifier keeps its edge when the cell is blank or unresolvable (the
        # column stays null and the null-stripper omits the key); subject/object and
        # strict qualifiers drop the row as before.
        specs: list[ResolveSpec] = [
            ResolveSpec(
                col,
                str(x.taxon) if x.taxon else None,
                x.prioritize,
                x.avoid,
                x.exclude_prefixes,
                x.exclude_regex,
                x.nullable if isinstance(x, Qualifier) else False,
                x.taxon_from,
            )
            for x, col in node_columns
        ]
        # Per-row taxon scoping (ResolveSpec.taxon_from): a scoped column reads the
        # taxon metadata its source column's resolution emits, so sources must resolve
        # first. Layer the specs by dependency (config validation has already rejected
        # cycles and unknown targets); with no taxon_from anywhere this is one batch
        # and the op list is exactly what it always was.
        spec_cols: set[str] = {spec.col for spec in specs}
        batches: list[list[ResolveSpec]] = []
        placed: set[str] = set()
        pending: list[ResolveSpec] = list(specs)
        while pending:
            ready: list[ResolveSpec] = [s for s in pending if s.taxon_from is None or s.taxon_from in placed or s.taxon_from not in spec_cols]
            if not ready:
                raise TablassertError(
                    f"taxon_from references form a cycle among {', '.join(sorted(s.col for s in pending))}; "
                    "no column can resolve first. This is rejected at config time, so a build reaching here means the "
                    "section was assembled programmatically -- fix the spec layering.",
                    code="taxon-from-cycle",
                )
            batches.append(ready)
            placed.update(s.col for s in ready)
            pending = [s for s in pending if s.col not in placed]
        resolve_ops: list[Any] = [(resolve_batch, (batch, db, self.log, self.store.stem, self.config.name, True, "_two")) for batch in batches]
        return [
            [self.node_prep(x, col) for x, col in node_columns],
            # Encode only: no pre-resolution snapshot and no NLP normalization, both of
            # which exist to feed entity resolution these columns never undergo. Each enum-
            # ranged column ends with a vocabulary audit: nothing else validates its cell
            # values against the closed Biolink range before KGX emission.
            [[*self.encoding(x, x.qualifier), (qualifier_vocabulary_audit, (str(x.qualifier), sorted(x.vocabulary or ())))] for x in literals],
            # Raw ``column_<n>`` columns are dead weight once the encodings above have
            # copied them into named slots; trim before resolution so the frame that
            # resolve_batch materializes and joins stays narrow.
            (trim, ()),
            *resolve_ops,
            # QC audits only the strict columns: a nullable qualifier's nulls are expected
            # (blank cell / no match), not resolution errors for the audit to delete.
            [
                (
                    fullmap_audit,
                    (
                        (col, self.store.stem, self.config.name, "passed", True)
                        if (
                            self.qc_similarity_threshold == 0.5
                            and self.qc_fuzzy_ratio_threshold == 70.0
                            and self.qc_fuzzy_partial_threshold == 80.0
                            and not self.qc_aliases
                        )
                        else (
                            col,
                            self.store.stem,
                            self.config.name,
                            "passed",
                            True,
                            None,
                            self.qc_similarity_threshold,
                            self.qc_fuzzy_ratio_threshold,
                            self.qc_fuzzy_partial_threshold,
                            self.qc_aliases,
                        )
                    ),
                )
                for x, col in node_columns
                if not (isinstance(x, Qualifier) and x.nullable)
            ]
            if self.qc
            else None,
        ]

    def _provenance_ops(self: Self) -> list[Any]:
        """Collect the edge/provenance/finalize ops that follow entity resolution.

        Returns:
            Raw op list: predicate and edge category, provenance metadata,
            then the format/write finalize ops. (``trim`` now runs earlier, in
            ``_node_ops``, so resolution joins never carry the spent raw
            ``column_<n>`` columns.)
        """
        override = self.provenance.override
        # The edge primary knowledge source is ALWAYS the explicit graph-level infores
        # (rig.source_info.infores_id); there is no implicit derivation from the graph
        # name, so a RIG and its edges can never disagree about the source identity.
        primary_knowledge_source: str | None = self.infores
        # Record URLs: the section's declared source URLs. On the derived path they
        # describe the UPSTREAM record the data was extracted from, so they are emitted
        # on the supporting entry of the publication repository (infores:pubmed-central
        # for PMC sections) and the primary entry -- the transforming resource --
        # carries only the EdgeLinkouts template when --linkouts is set. A section with
        # ANY provenance.override is author-controlled (DAKP hand-writes the same
        # template into override.sources): an upstream_source_record_urls mapping
        # re-homes URLs exactly as specified (primary gets nothing), any other override
        # keeps the legacy primary-entry emission, and the flag injects nothing there.
        record_urls: list[str] = (
            list(dict.fromkeys(str(u) for src in self.sources.values() for u in src.url))
            if self.sources is not None
            else [str(u) for u in self.primary_source.url]
        )
        upstream_ids = override.upstream_resource_ids if override else upstream_resource_ids(self.provenance.repo)
        primary_urls: list[str]
        upstream_urls: dict[str, list[str]] | None
        if override is None:
            upstream_urls = {upstream_ids[0]: record_urls}
            primary_urls = [EDGE_LINKOUT_URL_TEMPLATE] if self.linkouts else []
        elif override.upstream_source_record_urls is not None:
            upstream_urls = {key: [str(u) for u in urls] for key, urls in override.upstream_source_record_urls.items()}
            primary_urls = []
        else:
            upstream_urls = None
            primary_urls = record_urls
        # An explicit `sources` template replaces the derived primary/upstream
        # emission entirely; the model already forbids combining it with
        # `upstream_resource_ids`/`upstream_source_record_urls`.
        explicit_sources: list[dict[str, Any]] | None = (
            [entry.model_dump(exclude_none=True) for entry in override.sources] if override and override.sources is not None else None
        )
        knowledge_level = override.knowledge_level if override else self.provenance.knowledge_level
        agent_type = override.agent_type if override else self.provenance.agent_type
        publication_values = override.publications if override else [publication_curie(self.provenance.repo, self.provenance.publication or "")]
        # The study is the table section itself: one publication, one config section.
        # The publication CURIE is the study's IDENTIFIER; the originating table config
        # file plus the section's 1-based index is its human-readable NAME (e.g.
        # "KANG12.yaml SECTION 2"). The two stay disjoint fields and are never composed
        # into one string, so neither ever duplicates the other.
        # No publication means no study to name: the fallback id is the config stem (the
        # YAML filename without its extension), not an identifier, so
        # `inline_supporting_study` skips the struct unless it has content to carry.
        identified: bool = bool(publication_values)
        study_id: str = publication_values[0] if publication_values else self.config.stem
        study_name: str = f"{self.config.name} SECTION {self.section_index}"
        # `use_enum_values` stores the override's enum keys/values as plain strings.
        category_override: dict[str, str] | None = (
            {obj: f"biolink:{pinned}" for obj, pinned in self.statement.category_override.items()} if self.statement.category_override else None
        )
        return [
            (value, ("predicate", "biolink:" + self.statement.predicate)),
            (edge_category, ("biolink:" + self.statement.predicate, category_override)),
            (value, ("knowledge_level", knowledge_level)),
            (value, ("agent_type", agent_type)),
            # Retrieval provenance lives only in the nested `sources` list (Biolink
            # RetrievalSource); current translator-ingests emits no flat
            # `primary_knowledge_source` scalar, so neither do we. The derived path maps
            # the section's record URLs onto the upstream repository's supporting entry
            # (see above); an explicit `sources` template (override.sources) replaces
            # the whole derivation.
            (retrieval_sources, (primary_knowledge_source, upstream_ids, primary_urls, upstream_urls, explicit_sources))
            if primary_knowledge_source
            else None,
            (publications, (publication_values,)) if publication_values else None,
            # Prune first so class-rejected values are handed to the study rather than lost.
            (prune_to_class, ()),
            # Format numeric columns BEFORE the study struct absorbs them, so the inlined
            # Study carries the model-typed value (`study_size` as an int, Biolink PR #1770)
            # rather than a raw float.
            (format_numeric, ()),
            (inline_supporting_study, (study_id, study_name, identified)),
            (trim, ()),
            (to_store, (self.store, self.config.name)),
        ]

    def collect(self: Self, db: Path) -> list[tuple[Callable, tuple[Any]]] | Path:
        """Build the ordered operation list that drives section transformation.

        Args:
            db: Path to the fullmap redb used for entity resolution.

        Returns:
            Either the existing store path (quick exit when the subgraph
            parquet is already present), or a cleaned list of
            ``(callable, args)`` tuples consumed by ``compile_subgraph``.
        """
        if self.store.is_file():
            # Quick exit if subgraph already exists.
            return self.store

        # Returns a list of: (function, (arguments)).
        tcode: list[Any] = [*self._source_ops(), *self._node_ops(db), *self._provenance_ops()]
        return self.clean(tcode)


PHASE_OF: dict[Callable, str] = {
    # Maps each Tcode op callable to a short lowercase phase label for progress UX.
    csv: "load",
    excel: "load",
    parquet: "load",
    compose_sources: "load",
    idx: "load",
    crop: "filter",
    pick: "filter",
    reindex: "filter",
    reindex_membership: "filter",
    reindex_regex: "filter",
    head: "filter",
    coerce_columns: "clean",
    clean_numeric: "clean",
    level_one: "resolve",
    level_two: "resolve",
    resolve: "resolve",
    resolve_batch: "resolve",
    fullmap_audit: "qc",
    column: "encode",
    qualifier_vocabulary_audit: "encode",
    edge_category: "edge",
    publications: "provenance",
    retrieval_sources: "provenance",
    inline_supporting_study: "provenance",
    prune_to_class: "finalize",
    split_list: "encode",
    sig: "significance",
    drop_not_significant: "significance",
    drop_negated: "significance",
    drop_zero_effect_size: "significance",
    drop_low_number_of_cases: "significance",
    format_numeric: "finalize",
    to_store: "write",
}

# Ops that accept an ``on_phase`` callback so ``compile_subgraph`` can forward fine-grained sub-phases.
PHASE_AWARE: frozenset[Callable] = frozenset({resolve_batch, fullmap_audit})

UNKNOWN_PHASE: str = "transform"

CACHE_PHASE: str = "cache"
"""Phase tag fired once for a section resumed from a run-cache snapshot.

It stands in for the phase tags of the skipped prefix ops (load → filter → clean → resolve …), so
progress shows a resumed section reading a sibling's snapshot instead of claiming to redo work it
never did. It is a label and nothing else: ``PHASE_OF``/``PHASE_AWARE`` are keyed on op callables,
so no lookup ever needs ``CACHE_PHASE``, and ``PipelineProgress.section_loop``'s ``sub_step``
renders any string it is handed.
"""

_VALUE_PROVENANCE_COLS: frozenset[str] = frozenset({"knowledge_level", "agent_type", "sheet_name"})


def _phase_of(fn: Callable, args: tuple[Any, ...]) -> str:
    """Resolve the phase label for an op, handling ``value()`` specially since it spans phases.

    Args:
        fn: Op callable.
        args: Op argument tuple.

    Returns:
        Short lowercase phase label (e.g. ``"load"``, ``"resolve"``,
        ``"edge"``); falls back to ``UNKNOWN_PHASE`` when unrecognized.
    """
    if fn is value:
        col: str = str(args[0]) if args else ""
        if col == "predicate":
            return "edge"
        if col in _VALUE_PROVENANCE_COLS:
            return "provenance"
        return UNKNOWN_PHASE
    return PHASE_OF.get(fn, UNKNOWN_PHASE)


def compile_subgraph(
    tcode: list[tuple[Callable, tuple[Any]]],
    *,
    on_phase: Callable[[str], None] | None = None,
    resume: tuple[int, pl.LazyFrame] | None = None,
    snapshot: Callable[[int, pl.LazyFrame], pl.LazyFrame | None] | None = None,
) -> Path:
    """Execute a Tcode operation list to build a subgraph parquet.

    Args:
        tcode: Cleaned list of ``(callable, args)`` tuples from ``Tcode.collect``.
        on_phase: Optional callback fired when the phase label changes, and
            forwarded into phase-aware ops (``resolve_batch``/``fullmap_audit``)
            so they can emit fine-grained sub-phases; used to drive progress UX.
        resume: ``(prefix_len, frame)`` seeding the accumulator with ``frame`` — a snapshot of
            what ``tcode[:prefix_len]`` produced — and skipping those first ``prefix_len`` ops,
            with ``on_phase(CACHE_PHASE)`` fired once in place of their phase tags. ``None`` (the
            default) runs every op from the first, i.e. the historical behavior.
        snapshot: Called as ``snapshot(position, frame)`` right after the op at each checkpoint
            position (``runcache.checkpoints(tcode)``) has run, with the frame ``tcode[:position]``
            produced. A callback may return a materialized replacement LazyFrame; when it does,
            that replacement becomes the accumulator for the remaining producer tail, so the
            stored prefix is not lazily recomputed by the producer's final write. ``None`` (the
            default) checkpoints nothing and never consults the cost guards.

    Returns:
        Path to the written subgraph parquet.

    Notes:
        ``resume``'s ``prefix_len`` must be ``< len(tcode)``: a section always replays its own
        final write op, which ``runcache.checkpoints`` guarantees by never selecting ``len(ops)``
        for a write-final list, so a resumed tail is never empty and the return is always the
        written ``Path``.

        The two new parameters are keyword-only and default to ``None`` so every existing call
        site keeps its exact behavior. ``runcache`` is imported lazily inside the body because it
        imports this module at module level (``OP_COST`` is keyed on the real op callables); a
        top-level import here would be circular.
    """
    if not tcode:
        from tablassert.runcache import RunCacheError

        raise RunCacheError(
            "invalid run-cache resume: an empty subgraph instruction list has no final write operation", code="runcache-invalid-resume"
        )
    if resume is not None:
        prefix_len: int = resume[0]
        if not 0 <= prefix_len < len(tcode):
            from tablassert.runcache import RunCacheError

            raise RunCacheError(
                f"invalid run-cache resume: prefix_len={prefix_len} must satisfy 0 <= prefix_len < {len(tcode)} "
                "so the resumed tail contains the final write operation",
                code="runcache-invalid-resume",
            )

    checkpoint_positions: frozenset[int] = frozenset()
    if snapshot is not None:
        # Lazy and conditional: runcache imports lib at module level (OP_COST is keyed on the real
        # op callables), so a top-level import here would be a cycle — and the default path, which
        # checkpoints nothing, must not pay for the import at all.
        from tablassert.runcache import checkpoints

        checkpoint_positions = frozenset(checkpoints(tcode))
    last_phase: str | None = None
    acc: pl.LazyFrame | Path | None = None
    skip: int = 0
    if resume is not None:
        skip, acc = resume
        if on_phase is not None:
            on_phase(CACHE_PHASE)
    for position, op in enumerate(tcode):
        if position < skip:
            continue
        fn: Callable = op[0]
        args: tuple[Any, ...] = op[1]
        if on_phase is not None:
            phase: str = _phase_of(fn, args)
            if phase != last_phase:
                last_phase = phase
                on_phase(phase)
        if fn in PHASE_AWARE and on_phase is not None:
            acc = fn(acc, *args, on_phase=on_phase) if acc is not None else fn(*args, on_phase=on_phase)  # pyright: ignore
        else:
            acc = fn(acc, *args) if acc is not None else fn(*args)  # pyright: ignore
        if snapshot is not None and position + 1 in checkpoint_positions:
            # A checkpoint never lands on a write op (runcache.WRITE_OPS), so acc is the frame
            # tcode[:position + 1] produced, never the Path a final to_store returned. A producer
            # may return a scan of its stored snapshot here; replacing the accumulator at this
            # seam makes the final write consume that materialization instead of recomputing the
            # original lazy prefix.
            replacement: pl.LazyFrame | None = snapshot(position + 1, acc)  # pyright: ignore[reportArgumentType]
            if replacement is not None:
                acc = replacement
    return acc  # pyright: ignore


def normalize(edges: pl.LazyFrame, col: str, names: list[str] | None = None, infores_id: str | None = None) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """Normalize disparate node columns into a unified format and remove them from edges.

    Emits Biolink ``NamedThing`` slots only. The fullmap's ``<col>_source`` (a file
    name such as ``gene.txt``) and ``<col>_source_version`` are build provenance, not
    node properties -- ``source``/``source_version`` are ``extra_forbidden`` on every
    Biolink node class, and the version belongs at graph level (the RIG), matching
    ``translator-ingests/util/metadata.py``. The taxon is emitted as ``in_taxon`` plus
    ``in_taxon_label``, the slots ``translator-ingests`` uses.

    Args:
        edges: Source edges LazyFrame containing ``<col>``, ``<col>_name``,
            ``<col>_category``, ``<col>_taxon``, ``<col>_source``, and
            ``<col>_source_version`` columns.
        col: Base node column name (e.g. ``"subject"``).
        names: Output column names for the produced nodes frame.
        infores_id: Graph-level infores CURIE recorded as ``provided_by``.

    Returns:
        Tuple of ``(partial_nodes, modified_edges)`` as LazyFrames.
    """
    if names is None:
        names = ["id", "name", "category", "in_taxon", "in_taxon_label"]
    cols: list[str] = [col, f"{col}_name", f"{col}_category", f"{col}_taxon", f"{col}_taxon_label"]
    available: list[str] = edges.collect_schema().names()
    # `<col>_taxon_label` is not produced by every fullmap revision.
    pairs: list[tuple[str, str]] = [(c, n) for c, n in zip(cols, names, strict=True) if c in available]
    nodes: pl.LazyFrame = edges.select([c for c, _ in pairs]).unique(maintain_order=True).rename(dict(pairs))
    # Ensures category has biolink: prefix.
    nodes = nodes.with_columns(
        pl.when(pl.col("category").str.starts_with("biolink:"))
        .then(pl.col("category"))
        .otherwise(pl.lit("biolink:") + pl.col("category"))
        .alias("category")
    )
    # Entity resolution can land on a class that cannot be emitted as a KGX node --
    # `Publication` requires `publication_type`, `ClinicalAttribute` requires
    # `has_attribute_type`, and mixins like `GenomicEntity` reject their own name in the
    # `category` literal. Demote those to the nearest emittable ancestor.
    # `replace` (not `replace_strict`) so nulls and unrecognized spellings pass through
    # untouched -- only categories that genuinely need demoting are rewritten.
    emittable: dict[str, str] = {
        curie: resolved for c in Categories for curie in (f"biolink:{c.value}",) if (resolved := resolve_node_category(curie)) != curie
    }
    nodes = nodes.with_columns(pl.col("category").replace(emittable).alias("category"))
    # Exports category within a list (null categories stay null for strip_nulls).
    nodes = nodes.with_columns(pl.when(pl.col("category").is_not_null()).then(pl.concat_list(pl.col("category"))).alias("category"))
    if "in_taxon" in nodes.collect_schema().names():
        # `in_taxon` is multivalued on Biolink `thing with taxon`.
        nodes = nodes.with_columns(pl.when(pl.col("in_taxon").is_not_null()).then(pl.concat_list(pl.col("in_taxon"))).alias("in_taxon"))
    if infores_id:
        nodes = nodes.with_columns(pl.concat_list(pl.lit(infores_id)).alias("provided_by"))
    # Drop every derived node column from the edges, including the ones not emitted.
    drop: list[str] = [c for c in (*cols[1:], f"{col}_source", f"{col}_source_version") if c in available]
    edges_out: pl.LazyFrame = edges.drop(drop)
    return nodes, edges_out


def publication_curie(repo: str, publication: str) -> str:
    """Build the publication CURIE.

    Uses the ``PMCID:`` namespace for PubMed Central and ``<REPO>:`` for
    other repositories.

    Args:
        repo: Repository identifier (a ``Repositories`` enum value).
        publication: Publication identifier (e.g. PMID or PMCID).

    Returns:
        CURIE string of the form ``"<prefix>:<publication>"``.
    """
    if repo == Repositories.PUBMED_CENTRAL:
        return "PMCID:" + publication
    return repo + ":" + publication


def upstream_resource_ids(repo: Repositories) -> list[str]:
    """Map a publication repository to Translator infores upstream source IDs.

    Args:
        repo: Repository enum value.

    Returns:
        Single-element list containing the matching infores identifier.
    """
    if repo == Repositories.PUBMED_CENTRAL:
        return [InformationResources.PUBMED_CENTRAL.value]
    return [InformationResources.PUBMED.value]


def dedup_stream(p_in: Path, is_edges: bool, domain: str = "TABLASSERT", uuid_fields: list[str] | None = None, on_collision: str = "error") -> None:
    """Remove null values from and deduplicate an NDJSON stream.

    Args:
        p_in: Path to the input ``.ndjson.tmp`` file.
        is_edges: When True, also add UUIDs to edges via the Rust deduper.
        domain: UUID namespace for derived edge ids (``Graph.uuid_namespace``).
            Ignored for nodes, whose ids are CURIEs rather than derived hashes.
        uuid_fields: Optional edge fields that constitute edge identity
            (``Graph.uuid_fields``). ``None`` hashes the whole record.
        on_collision: ``error`` aborts on two different edges deriving one id;
            ``merge`` folds them into one edge (``Graph.uuid_on_collision``). During a merge,
            distinct non-empty scalar ``original_*`` fields are sorted and rendered as
            ``A``, ``A|B``, or ``A|B|C``.

    Notes:
        Also adds UUIDs to edges. Edges deduplicate on their derived id, so the
        output can never carry the same id twice: an exact repeat is collapsed,
        while two genuinely different edges deriving one id abort the build with
        ``uuid-fields-not-a-key`` rather than shipping a duplicate -- unless
        ``on_collision="merge"``, which unions their list fields (sorted, so the
        output is merge-order independent), keeps the first value of conflicting
        scalars, and buffers one full record per unique id until end-of-stream.
        One scalar is exempt from first-wins: when a merged edge carries the
        build-internal ``supporting_case_ids`` list and either side carried
        ``number_of_cases``, the count is recomputed as the union length. The
        carrier is stripped from every edge record before write, in both modes,
        so it never ships in the final NDJSON.

    Returns:
        ``None``; atomically replaces the deduplicated stream alongside ``p_in`` with no
        ``.tmp`` suffix, then deletes ``p_in``. Parsing, collision, and native writer
        failures preserve the existing output and the input for diagnosis.
    """
    p_out: Path = p_in.with_suffix("")
    if p_out == p_in:
        raise ValueError("dedup_stream requires an input filename with a removable suffix")

    # Keep the previous artifact intact until native parsing/dedup completes.
    # A sibling directory keeps replacement on the same filesystem and retains
    # the public basename for native collision diagnostics and fold reports.
    with TemporaryDirectory(prefix=f".{p_out.name}.dedup-", dir=p_out.parent) as stage_dir:
        staged: Path = Path(stage_dir) / p_out.name
        merged, scalar_conflicts = rs.dedup_ndjson(p_in, staged, is_edges, domain, uuid_fields, on_collision)
        report: Path = staged.with_name(staged.name + ".foldreport.json")
        staged.replace(p_out)
        if report.exists():
            report.replace(p_out.with_name(p_out.name + ".foldreport.json"))
    if merged:
        logger.warning(
            "uuid_on_collision=merge folded {merged} divergent edge records into their first-seen edges; {conflicts} conflicting scalar fields kept the first value",
            merged=merged,
            conflicts=scalar_conflicts,
        )

    p_in.unlink()


def _resolve_edge_id_placeholders(edges_path: Path) -> None:
    """Resolve ``{edge_id}`` placeholders in a final edges NDJSON file.

    The edge ``id`` is a deterministic content hash assigned by the Rust deduper
    after subgraphs are written, so explicit ``override.sources`` record URLs
    cannot embed it during the polars build: the literal placeholder is what
    gets hashed, and this post-dedup sweep substitutes each record's own id into
    every string inside every ``sources[].source_record_urls`` list. The pass is
    skipped entirely when no line contains the marker (cheap substring precheck,
    no full parse), leaving the file byte-identical.

    Args:
        edges_path: Path to the deduplicated ``*.edges.ndjson`` file.

    Returns:
        ``None``; rewrites ``edges_path`` in place via a temp file when any
        placeholder was resolved.
    """
    tmp_path: Path = edges_path.with_name(edges_path.name + ".placeholder.tmp")
    resolved: bool = False
    with edges_path.open("r", encoding="utf-8") as src, tmp_path.open("w", encoding="utf-8") as dst:
        for line in src:
            if EDGE_ID_PLACEHOLDER not in line:
                dst.write(line)
                continue
            record: dict[str, Any] = json.loads(line)
            for source in record.get("sources") or []:
                urls: list[str] | None = source.get("source_record_urls")
                if urls:
                    source["source_record_urls"] = [url.replace(EDGE_ID_PLACEHOLDER, record["id"]) for url in urls]
            dst.write(json.dumps(record, ensure_ascii=False) + "\n")
            resolved = True
    if resolved:
        tmp_path.replace(edges_path)
    else:
        tmp_path.unlink()


def fold_unknown_to_supporting_text(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Fold any non-Biolink edge column into ``supporting_text`` as ``col: value`` strings.

    Args:
        lf: Edges LazyFrame possibly carrying non-allowed columns.

    Returns:
        LazyFrame with all non-allowed columns folded into ``supporting_text``
        and dropped.

    Notes:
        Stays fully lazy; null/blank values produce no entry; sorted for
        deterministic output. Existing ``list[str]`` ``supporting_text`` has
        derived entries appended (never clobbered); scalar
        ``supporting_text`` (e.g. a ``method: value`` annotation) is coerced
        to ``list[str]`` first.
    """
    schema: pl.Schema = lf.collect_schema()
    schema_names: list[str] = schema.names()
    disabled: list[str] = sorted(c for c in schema_names if c in DISABLED_EDGE_FIELDS)
    unknown: list[str] = sorted(c for c in schema_names if c not in ALLOWED_EDGE_FIELDS and c not in DISABLED_EDGE_FIELDS)
    if not unknown:
        return lf.drop(disabled) if disabled else lf

    parts: list[pl.Expr] = []
    for col in unknown:
        # List-typed columns cannot be cast to String directly; join their elements so
        # a folded `sources`-style column degrades readably instead of raising.
        s: pl.Expr = (
            pl.col(col).list.eval(pl.element().cast(pl.String)).list.join(", ") if isinstance(schema[col], pl.List) else pl.col(col).cast(pl.String)
        ).str.strip_chars()
        blank: pl.Expr = s.is_null() | (s.str.len_chars() == 0)
        entry: pl.Expr = pl.when(blank).then(pl.lit(None, dtype=pl.String)).otherwise(pl.concat_str([pl.lit(f"{col}: "), s]))
        parts.append(entry)

    derived: pl.Expr = pl.concat_list(parts).list.drop_nulls()

    if "supporting_text" in schema_names:
        # Coerce scalar supporting_text to list[str] first, then append derived entries.
        existing: pl.Expr = pl.col("supporting_text") if isinstance(schema["supporting_text"], pl.List) else pl.concat_list(pl.col("supporting_text"))
        combined: pl.Expr = existing.list.concat(derived).list.drop_nulls()
    else:
        combined = derived

    return lf.with_columns(combined.alias("supporting_text")).drop([*unknown, *disabled])


def _collect_subframes(
    subgraphs: list[Path], on_phase: Callable[[str], None] | None = None, on_subgraph: Callable[[], None] | None = None, infores_id: str | None = None
) -> tuple[list[pl.LazyFrame], list[pl.LazyFrame]]:
    """Scan and normalize subgraph parquets into node/edge subframes.

    Covers the ``scan`` and ``normalize`` phases of ``compile_graph``; the
    phase boundaries inside the loop are the hook points for the US-009
    ``on_phase`` progress callback.

    Args:
        subgraphs: Section parquet paths to merge.
        on_phase: Optional callback fired with ``"scan"`` then ``"normalize"``
            for each subgraph, used to drive progress UX.
        on_subgraph: Optional callback fired once after each subgraph is
            processed, used to tick the progress bar.
        infores_id: Graph-level infores CURIE recorded as node ``provided_by``.

    Returns:
        Tuple of ``(subnodes, subedges)``: per-section node and edge
        LazyFrames. RIG summaries are computed later from the FINAL emitted
        KGX files, never from these intermediate frames.
    """
    subnodes: list[pl.LazyFrame] = []
    subedges: list[pl.LazyFrame] = []
    for s in subgraphs:
        # Phase: scan.
        if on_phase is not None:
            on_phase("scan")
        lf: pl.LazyFrame = pl.scan_parquet(s)

        # Phase: normalize. Only subject and object become nodes; qualifier columns stay as edge attributes.
        if on_phase is not None:
            on_phase("normalize")
        originals: list[str] = [c.removesuffix("_pre_resolution") for c in lf.collect_schema().names() if c.endswith("_pre_resolution")]
        node_cols: list[str] = [c for c in originals if c in ("subject", "object")]
        for col in node_cols:
            partial, lf = normalize(lf, col, infores_id=infores_id)
            subnodes.append(partial)
        # Drop internal pre-resolution snapshot columns from final edges.
        lf = lf.drop([c for c in lf.collect_schema().names() if c.endswith("_pre_resolution")])
        lf = fold_unknown_to_supporting_text(lf)
        subedges.append(lf)
        if on_subgraph is not None:
            on_subgraph()
    return subnodes, subedges


def _write_ndjson(
    subnodes: list[pl.LazyFrame],
    subedges: list[pl.LazyFrame],
    nodes_tmp: Path,
    edges_tmp: Path,
    name: str,
    version: str,
    rig: RIGConfig | None,
    section_sources: list[dict[str, object]] | None,
    on_phase: Callable[[str], None] | None = None,
    domain: str = "TABLASSERT",
    uuid_fields: list[str] | None = None,
    on_collision: str = "error",
) -> None:
    """Write, dedup, and RIG the KGX NDJSON outputs.

    Covers the ``write-nodes``, ``write-edges``, ``dedup`` and ``rig`` phases of
    ``compile_graph``; each commented phase boundary below is a hook point for
    the US-009 ``on_phase`` progress callback.

    Dedup assigns each edge ``id`` as the deterministic content hash of the
    PRE-resolution record -- the literal ``{edge_id}`` placeholder in explicit
    ``override.sources`` record URLs is what gets hashed -- and the placeholder
    sweep that follows substitutes the assigned id into the final edges file
    only, keeping ids deterministic.

    Args:
        subnodes: Per-section node LazyFrames from ``_collect_subframes``.
        subedges: Per-section edge LazyFrames from ``_collect_subframes``.
        nodes_tmp: Working ``.nodes.ndjson.tmp`` output path.
        edges_tmp: Working ``.edges.ndjson.tmp`` output path.
        name: Graph name (output stems and RIG).
        version: Graph version string.
        rig: Optional validated ``rig:`` graph-config section driving the RIG;
            ``None`` (RIG-less build) skips the ``rig`` phase.
        section_sources: Per-section source descriptors for the RIG
            relevant-file cross-check.
        on_phase: Optional callback fired with ``"write-nodes"``,
            ``"write-edges"``, ``"dedup"`` and ``"rig"`` at each phase
            boundary, used to drive progress UX.
        domain: UUID namespace for derived edge ids (``Graph.uuid_namespace``).
        uuid_fields: Optional edge identity fields (``Graph.uuid_fields``).
        on_collision: Collision policy for divergent same-id edges
            (``Graph.uuid_on_collision``).
    """
    # Phase: write-nodes. Collection point: appending to output files.
    if on_phase is not None:
        on_phase("write-nodes")
    with nodes_tmp.open("a", encoding="utf-8") as f:
        for subnode in subnodes:
            eagernode: pl.DataFrame = subnode.collect().unique(maintain_order=True)
            eagernode.write_ndjson(f)

    # Phase: write-edges.
    if on_phase is not None:
        on_phase("write-edges")
    with edges_tmp.open("a", encoding="utf-8") as f:
        for subedge in subedges:
            eageredge: pl.DataFrame = subedge.collect().unique(maintain_order=True)
            eageredge.write_ndjson(f)

    # Phase: dedup.
    if on_phase is not None:
        on_phase("dedup")
    dedup_stream(edges_tmp, is_edges=True, domain=domain, uuid_fields=uuid_fields, on_collision=on_collision)
    # The deduper hashes the record WITH the literal `{edge_id}` placeholder still
    # in place, so edge ids stay deterministic regardless of this resolution pass.
    _resolve_edge_id_placeholders(edges_tmp.with_suffix(""))
    dedup_stream(nodes_tmp, is_edges=False)

    # Phase: rig. Summaries come from the FINAL deduplicated KGX files, and the
    # assembled document is audited before anything is written. RIG-less builds
    # skip this phase entirely (#274): only the KGX artifacts are emitted.
    if rig is not None:
        if on_phase is not None:
            on_phase("rig")
        compile_rig(name, version, rig, section_sources, nodes_tmp.with_suffix(""), edges_tmp.with_suffix(""))


def compile_graph(
    subgraphs: list[Path],
    name: str,
    version: str,
    rig: RIGConfig | dict[str, Any] | None,
    section_sources: list[dict[str, object]] | None = None,
    on_phase: Callable[[str], None] | None = None,
    on_subgraph: Callable[[], None] | None = None,
    uuid_fields: list[str] | None = None,
    uuid_domain: str | None = None,
    uuid_on_collision: str = "error",
    output_dir: Path | None = None,
    infores: str | None = None,
) -> None:
    """Aggregate subgraph parquets for NDJSON KGX export using a lazy scan.

    Args:
        subgraphs: List of section parquet paths to merge.
        name: Graph name (used for output file stems and the RIG).
        version: Graph version string.
        rig: The ``rig:`` graph-config section driving the generated
            ``.RIG.yaml`` (source metadata, artifact bases, provenance).
            A plain dict is validated as :class:`RIGConfig` first, so
            programmatic callers get the same config-time errors as YAML.
            ``None`` builds KGX only: no ``.RIG.yaml`` is emitted and the
            ``rig`` phase is skipped.
        section_sources: Per-section source descriptors (``local``, ``urls``)
            used to cross-check configured RIG relevant-file entries.
        on_phase: Optional callback fired with the current phase label
            (``scan`` / ``normalize`` per subgraph, then ``write-nodes`` /
            ``write-edges`` / ``dedup`` / ``rig``), used to drive progress UX.
        on_subgraph: Optional callback fired once per processed subgraph,
            used to tick the progress bar.
        uuid_fields: Optional edge fields that constitute edge identity
            (``Graph.uuid_fields``). ``None`` hashes the whole edge record, so any
            change to any field re-mints the id.
        uuid_domain: Optional explicit UUID namespace. Defaults to the graph's
            infores when ``uuid_fields`` is set -- narrowing the hash inputs
            removes the accidental cross-graph uniqueness that full-record hashing
            provided -- and to ``TABLASSERT`` otherwise.
        uuid_on_collision: ``error`` aborts when two different edges derive one id;
            ``merge`` folds them into one edge instead (``Graph.uuid_on_collision``).
        output_dir: RIG-less output directory for the KGX artifacts (``Graph.output_dir``);
            ignored when ``rig`` is set.
        infores: RIG-less graph-level infores recorded as ``provided_by``
            (``Graph.infores_id``); ignored when ``rig`` is set.

    Returns:
        ``None``; writes ``<name>_<version>.nodes.ndjson`` and
        ``<name>_<version>.edges.ndjson`` into the output directory
        (``rig.artifact_base_path``, else ``output_dir``, else the current
        directory), plus ``<name>_<version>.RIG.yaml`` when ``rig`` is set.

    Raises:
        TablassertError: With code ``rig-validation-failed`` when the
            generated RIG fails its built-in audit (nothing is then written).
        RuntimeError: Tagged ``uuid-fields-not-a-key`` when two genuinely
            different edges derive one id under the declared ``uuid_fields``
            and ``uuid_on_collision`` is ``error``.
    """
    rig_cfg: RIGConfig | None = None if rig is None else (rig if isinstance(rig, RIGConfig) else RIGConfig.model_validate(rig))
    out_dir: Path = Path(rig_cfg.artifact_base_path) if rig_cfg is not None else (output_dir or Path("."))
    out_dir.mkdir(parents=True, exist_ok=True)
    p: Path = out_dir / f"{name}_{version}.tmp"

    e: Path = p.with_suffix(".edges.ndjson.tmp")  # For labeling.
    if e.exists():
        e.unlink()

    n: Path = p.with_suffix(".nodes.ndjson.tmp")
    if n.exists():
        n.unlink()

    graph_infores: str = rig_cfg.source_info.infores_id if rig_cfg is not None else (infores or "infores:tablassert")
    domain: str = uuid_domain or (graph_infores if uuid_fields else "TABLASSERT")

    subnodes: list[pl.LazyFrame]
    subedges: list[pl.LazyFrame]
    subnodes, subedges = _collect_subframes(subgraphs, on_phase, on_subgraph, graph_infores)
    _write_ndjson(subnodes, subedges, n, e, name, version, rig_cfg, section_sources, on_phase, domain, uuid_fields, uuid_on_collision)


def resolve_many(
    col: str,
    entities: Iterable[str],
    fullmap: Path,
    taxon: str | None = None,
    prioritize: list[Categories] | None = None,
    avoid: list[Categories] | None = None,
    qc: bool = False,
    column_context: bool = True,
) -> list[dict[str, Any]]:
    """Resolve a batch of raw entity strings to Biolink-normalized records.

    Args:
        col: Source column name to normalize.
        entities: Raw entity strings to resolve.
        fullmap: Path to ``fullmap.redb`` (or its parent directory).
        taxon: Optional NCBITaxon constraint applied to taxon-bearing matches while retaining rows with no taxon metadata.
        prioritize: Optional Biolink categories preferred on ties.
        avoid: Optional Biolink categories deprioritized on ties.
        qc: When True, attach fullmap audit metadata to the result.
        column_context: Forwarded to ``resolve``.

    Returns:
        List of dicts mirroring a one-row-per-entity resolved frame, with
        internal pre-resolution snapshot columns dropped to match edge output.
    """
    series: pl.Series = pl.Series(col, entities)
    lf: pl.LazyFrame = series.to_frame().lazy()

    lf = column(lf, f"original_{col}", col)
    lf = column(lf, f"{col}_pre_resolution", col)
    lf = level_one(lf, col)
    lf = level_two(lf, col)

    lf = resolve(lf, col, fullmap_db_path(fullmap), taxon=taxon, prioritize=prioritize, avoid=avoid, column_context=column_context)
    if qc:
        lf = fullmap_audit(lf, col, "", "", log=qc)

    df: pl.DataFrame = lf.collect()
    # Drop internal pre-resolution snapshot columns to mirror edge output.
    df = df.drop([c for c in df.columns if c.endswith("_pre_resolution")])
    return df.to_dicts()
