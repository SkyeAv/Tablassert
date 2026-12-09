from __future__ import annotations

import re
import time
from collections import OrderedDict
from collections.abc import Callable
from enum import Enum
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, cast

from tablassert import rs
from tablassert._lazy import LazyModule
from tablassert.biolink import Categories
from tablassert.errors import TablassertError
from tablassert.log import cat
from tablassert.nlp import _normalize_terms_series, level_one, level_two

logger = cat("FULLMAP")

_TERM_CACHE: OrderedDict[tuple[Path, float, str], list[tuple[int, int]] | None] = OrderedDict()
_TERM_CACHE_MAX: int = 100_000
_SOURCE_CACHE: dict[tuple[Path, float], tuple[list[str], list[str], list[str], str]] = {}

# One-time-per-process flag: set when a legacy-compat fallback first fires so the
# degraded-mode warning is logged once, not on every lookup against a stale extension.
_LEGACY_COMPAT_WARNED: bool = False

# Fullmap readers open the redb DB with a SHARED lock (redb >= 3 ``ReadOnlyDatabase``), so concurrent
# lookups -- even across processes -- never contend with each other. Only a WRITER (a ``build-fullmap``
# rebuild, exclusive lock) conflicts with readers; a lookup that lands in that brief rebuild window would
# otherwise raise ``Database already open`` and surface as a false 0.0 coverage. Retry briefly on that
# contention so a transient reader-vs-writer overlap does not corrupt a build/coverage result.
# Each lookup pins one primary-plus-shards file generation (cached handles are validated against the
# file's (dev, ino) on every use); a reader follows a rebuild on the NEXT lookup. "changing generation"
# is the Rust-side exhaustion token raised when no consistent bundle can be pinned mid-rebuild.
_LOCK_RETRY_TOKENS: tuple[str, ...] = ("already open", "acquire lock", "cannot acquire", "changing generation")
_LOCK_ATTEMPTS: int = 10
_LOCK_DELAY: float = 0.5


def is_lock_contention(error: BaseException) -> bool:
    """Whether ``error`` is transient fullmap contention (a redb lock error or the mid-rebuild
    "changing generation" bundle-pinning exhaustion), safe to retry via :func:`_call_with_lock_retry`.

    Callers that wrap a lookup in their OWN retry loop (e.g. ``build_and_audit``'s coverage
    retry) must NOT retry on this error: :func:`_call_with_lock_retry` already exhausted its
    backoff budget before the error escaped, so re-running it only multiplies the wait while
    holding the process-wide build lock.
    """
    msg = str(error).lower()
    return any(token in msg for token in _LOCK_RETRY_TOKENS)


def _call_with_lock_retry(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call a redb-backed ``rs`` function, retrying transient lock or ``changing generation`` contention."""
    for attempt in range(_LOCK_ATTEMPTS):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # redb raises a generic error carrying the lock message; match on text
            if attempt < _LOCK_ATTEMPTS - 1 and is_lock_contention(exc):
                time.sleep(_LOCK_DELAY * (attempt + 1))  # linear backoff: 0.5s, 1.0s, 1.5s, ...
                continue
            raise
    return fn(*args, **kwargs)  # unreachable: the final loop iteration returns or raises above


def _warn_legacy_compat(reason: str) -> None:
    """Log once per process that a stale fullmap extension forced the slow path.

    Args:
        reason: Short description of which legacy fallback triggered.

    WHY: the legacy-compat fallbacks re-query the FULL term set on every call
    (bypassing ``_TERM_CACHE``) — correct but slow. A single warning surfaces that
    the running Rust extension is older than the Python package (a mismatched
    wheel) so operators can rebuild it, without spamming the log on every lookup.
    """
    global _LEGACY_COMPAT_WARNED
    if _LEGACY_COMPAT_WARNED:
        return
    logger.warning(
        "Legacy fullmap extension detected ({reason}); falling back to a full term re-query on every "
        "lookup. Rebuild the Rust extension (maturin develop) to restore the optimized pairs path.",
        reason=reason,
    )
    _LEGACY_COMPAT_WARNED = True


if TYPE_CHECKING:
    import polars as pl
else:
    pl = LazyModule("polars")


def empty_matches(column_context: bool, stereo_key: str | None = None) -> pl.DataFrame:
    """Build an empty fullmap matches DataFrame using the canonical query schema.

    Args:
        column_context: When ``True``, add the ``FREQUENCY`` column used by
            column-context ranking.
        stereo_key: Optional stereo partition key column to include for callers that
            join empty results back by that key.

    Returns:
        Zero-row DataFrame with the fullmap matches schema.
    """
    schema: dict[str, object] = {
        "term": pl.String,
        "CURIE": pl.String,
        "PREFERRED_NAME": pl.String,
        "CATEGORY_NAME": pl.String,
        "TAXON_ID": pl.Int64,
        "SOURCE_NAME": pl.String,
        "SOURCE_VERSION": pl.String,
        "NLP_LEVEL": pl.Int64,
        "PR": pl.Int64,
    }

    if column_context:
        schema["FREQUENCY"] = pl.Int64
    if stereo_key:
        schema[stereo_key] = pl.String

    return pl.DataFrame(schema=schema)  # pyright: ignore


def _db_cache_key(db: Path) -> tuple[Path, float]:
    """Build a cache key for a fullmap DB that invalidates on rebuild.

    Args:
        db: Path to the fullmap redb file.

    Returns:
        Canonical path and mtime seconds.

    Note:
        Since fullmap readers open read-only (shared lock, no file writes), only
        a ``build-fullmap`` rebuild touches the mtime -- so this key is stable
        across lookups and flips exactly when the DB is rebuilt. This mirrors
        the Rust-side generation boundary: a lookup pins one primary-plus-shards
        generation, and readers follow a rebuild on the next lookup.
    """
    resolved: Path = db.resolve()
    try:
        return resolved, resolved.stat().st_mtime
    except FileNotFoundError:
        return resolved, -1.0


def _remember_term(key: tuple[Path, float, str], value: list[tuple[int, int]] | None) -> None:
    """Store one term lookup in the bounded FIFO cache.

    Args:
        key: Cache key including database path, mtime, and term.
        value: Raw ``(curie_id, source_id)`` records, or ``None`` for misses.
    """
    _TERM_CACHE[key] = value
    while len(_TERM_CACHE) > _TERM_CACHE_MAX:
        _TERM_CACHE.popitem(last=False)


def _dimension_maps(db: Path, cache_key: tuple[Path, float]) -> tuple[list[str], list[str], list[str], str]:
    """Load cached prefix/category/source dimensions for a fullmap DB.

    Args:
        db: Path to the fullmap redb file.
        cache_key: Cache key from ``_db_cache_key``.

    Returns:
        Prefix, category, source, and source-version maps.
    """
    cached: tuple[list[str], list[str], list[str], str] | None = _SOURCE_CACHE.get(cache_key)
    if cached is not None:
        return cached
    source_version: str = rs.fullmap_source_version()
    prefixes: list[str] = list(_call_with_lock_retry(rs.hydrate_prefixes, db))
    categories: list[str] = list(_call_with_lock_retry(rs.hydrate_categories, db))
    # A fullmap category the ``Categories`` enum cannot name is a silent hole in every
    # category-keyed guard (see ``biolink.CATEGORY_OVERRIDES``): ``filter_and_rank`` drops
    # those rows when a column sets ``avoid``, and they fall through to pair-derived classes
    # otherwise. Fail loudly ONCE per db (the cache above makes this fire per process) so a
    # vocabulary drift surfaces as an actionable warning instead of quietly degrading.
    unnameable: list[str] = sorted(set(categories) - set(_KNOWN_CATEGORIES))
    if unnameable:
        logger.warning(
            "fullmap {db} emits categories the config vocabulary cannot name: {cats} -- rows carrying them are dropped when a column sets `avoid` and fall through to pair-derived classes otherwise; widen biolink.CATEGORY_OVERRIDES to make them first-class",
            db=db,
            cats=unnameable,
        )
    value: tuple[list[str], list[str], list[str], str] = (prefixes, categories, list(_call_with_lock_retry(rs.hydrate_sources, db)), source_version)
    _SOURCE_CACHE.clear()
    _SOURCE_CACHE[cache_key] = value
    return value


def lookup_rows(db: Path, terms: list[str]) -> list[dict[str, object]]:
    """Lookup terms using the v2 raw-pair path and hydrate rows once per batch.

    Args:
        db: Path to the fullmap redb file.
        terms: Terms to query.

    Returns:
        Hydrated rows matching the legacy ``lookup_fullmap_terms`` shape.
    """
    if not terms:
        return []
    cache_key: tuple[Path, float] = _db_cache_key(db)
    pairs_by_term: dict[str, list[tuple[int, int]] | None] = {}
    misses: list[str] = []
    for term in terms:
        term_key: tuple[Path, float, str] = (cache_key[0], cache_key[1], term)
        if term_key in _TERM_CACHE:
            pairs_by_term[term] = _TERM_CACHE[term_key]
        else:
            misses.append(term)

    if misses:
        try:
            pair_rows: list[dict[str, object]] = _call_with_lock_retry(rs.lookup_fullmap_terms, db, misses, return_format="pairs")
        except TypeError as exc:
            # Only swallow the signature-mismatch TypeError from an old extension that
            # lacks return_format; any other TypeError is a real bug and must propagate.
            if "return_format" not in str(exc):
                raise
            # Legacy extension without return_format: re-query the FULL term set so
            # already-cached terms are not dropped from the returned rows.
            _warn_legacy_compat("no return_format support")
            return _call_with_lock_retry(rs.lookup_fullmap_terms, db, terms)
        if pair_rows and "records" not in pair_rows[0]:
            # Legacy row shape covers only `misses`; re-query the FULL term set so
            # already-cached terms are not dropped when _TERM_CACHE is partially warm.
            _warn_legacy_compat("legacy row shape")
            return _call_with_lock_retry(rs.lookup_fullmap_terms, db, terms)
        seen: set[str] = set()
        for row in pair_rows:
            term = str(row["term"])
            records_raw: list[tuple[int, int]] = cast(list[tuple[int, int]], row["records"])
            records: list[tuple[int, int]] = [(int(curie_id), int(source_id)) for curie_id, source_id in records_raw]
            pairs_by_term[term] = records
            _remember_term((cache_key[0], cache_key[1], term), records)
            seen.add(term)
        for term in misses:
            if term not in seen:
                pairs_by_term[term] = None
                _remember_term((cache_key[0], cache_key[1], term), None)

    curie_ids: list[int] = sorted({curie_id for pairs in pairs_by_term.values() if pairs for curie_id, _source_id in pairs})
    if not curie_ids:
        return []
    hydrated: list[dict[str, Any]] = _call_with_lock_retry(rs.hydrate_curies, db, curie_ids)
    curie_map: dict[int, dict[str, Any]] = dict(zip(curie_ids, hydrated, strict=True))
    prefixes, categories, sources, source_version = _dimension_maps(db, cache_key)
    rows: list[dict[str, object]] = []
    for term in terms:
        pairs: list[tuple[int, int]] | None = pairs_by_term.get(term)
        if not pairs:
            continue
        for curie_id, source_id in pairs:
            curie: dict[str, Any] = curie_map[curie_id]
            prefix: str = prefixes[int(curie["prefix_id"])]
            category: str = categories[int(curie["category_id"])]
            rows.append(
                {
                    "term": term,
                    "CURIE": f"{prefix}:{curie['local_id']}",
                    "PREFERRED_NAME": str(curie["preferred_name"]),
                    "CATEGORY_NAME": category,
                    "TAXON_ID": int(curie["taxon_id"]),
                    "SOURCE_NAME": sources[source_id],
                    "SOURCE_VERSION": source_version,
                }
            )
    return rows


@cache
def _generic_probe_keys() -> frozenset[str]:
    """Apply the real lookup normalizers to the existing excluded generic labels."""
    labels = [
        "none",
        "nan",
        "na",
        "null",
        "unknown",
        "not applicable",
        "p_value",
        "p value",
        "variable",
        "result",
        "exposure",
        "expression",
        "symbol",
    ]
    normalized = level_two(level_one(pl.LazyFrame({"term": labels}), "term"), "term").collect()
    return frozenset(labels) | frozenset(normalized["term"]) | frozenset(normalized["term_two"])


_STEREO_TRANSLATION: dict[int, str] = str.maketrans(
    {
        "\u2212": "-",
        "\u2010": "-",
        "\u2011": "-",
        "\u2013": "-",
        "\u2014": "-",
        "\u2015": "-",
        "\ufe58": "-",
        "\ufe63": "-",
        "\uff0d": "-",
        "\u1d05": "D",
        "\u029f": "L",
    }
)
_STEREO_GROUP: re.Pattern[str] = re.compile(r"\(([^()]*)\)")
_STEREO_ENTRY: re.Pattern[str] = re.compile(r"^(?:(\d+[A-Za-z]?)?)(R\*|S\*|RS|SR|R|S|r|s|E|Z)$")
_STEREO_WORD_PREFIX: re.Pattern[str] = re.compile(
    r"(?<![A-Za-z0-9])(?P<descriptor>racem|rac|rel|cis|trans|erythro|threo|meso|endo|exo|syn|anti)-", re.IGNORECASE
)
_STEREO_FISCHER: re.Pattern[str] = re.compile(r"(?<![A-Za-z0-9])(?P<descriptor>DL|D|L)-")
_STEREO_ANOMER: re.Pattern[str] = re.compile(r"(?<![A-Za-z0-9])(?P<descriptor>alpha|beta|\u03b1|\u03b2)-", re.IGNORECASE)
_STEREO_RACEMIC_WORD: re.Pattern[str] = re.compile(r"(?<![A-Za-z0-9])racemic(?![A-Za-z0-9])", re.IGNORECASE)
_STEREO_FAMILY: dict[str, str] = {
    "R": "cip",
    "S": "cip",
    "r": "pseudo",
    "s": "pseudo",
    "R*": "relative",
    "S*": "relative",
    "E": "alkene",
    "Z": "alkene",
    "RS": "cip-racemic",
    "SR": "cip-racemic",
}


def _stereo_group_signature(group: str) -> str | None:
    """Return one typed signature for a fully valid parenthesized descriptor group."""
    compact: str = re.sub(r"\s+", "", group)
    if compact in {"+", "-"}:
        return f"rotation:{compact}"
    if compact in {"±", "+-", "-+", "+/-", "-/+", "+-/", "-+/"}:
        return "racemate"
    if compact in {"RS", "SR"}:
        return "racemate"

    entries: list[tuple[str, str]] = []
    for item in compact.split(","):
        match: re.Match[str] | None = _STEREO_ENTRY.fullmatch(item)
        if not match:
            return None
        entries.append((_STEREO_FAMILY[match.group(2)], item))

    families: set[str] = {family for family, _ in entries}
    if len(families) == 1:
        return f"{families.pop()}:{','.join(sorted(item for _, item in entries))}"
    # IUPAC groups may combine systems, e.g. (3S,5Z,7E). Tag every entry with its own
    # family so descriptors from different systems never compare as interchangeable.
    return "mixed:" + ",".join(sorted(f"{family}/{item}" for family, item in entries))


def _stereo_signature(value: str | None) -> str:
    """Extract a complete, typed stereodescriptor signature from a chemical name.

    Only nomenclature-equivalent spellings are canonicalized. In particular, no
    structure-free inference is made between Fischer D/L, CIP R/S, optical rotation,
    E/Z, and cis/trans descriptors.

    Args:
        value: Raw query or candidate preferred name; null has no stereo evidence.

    Returns:
        A deterministic signature, or an empty string when no complete valid
        stereodescriptor is present.
    """
    if not value:
        return ""
    text: str = value.translate(_STEREO_TRANSLATION)
    signatures: set[str] = set()
    for group_match in _STEREO_GROUP.finditer(text):
        signature: str | None = _stereo_group_signature(group_match.group(1))
        if signature:
            signatures.add(signature)

    for match in _STEREO_WORD_PREFIX.finditer(text):
        descriptor: str = match.group("descriptor").lower()
        signatures.add("racemate" if descriptor in {"rac", "racem"} else f"prefix:{descriptor}")
    if _STEREO_RACEMIC_WORD.search(text):
        signatures.add("racemate")
    for match in _STEREO_FISCHER.finditer(text):
        descriptor = match.group("descriptor")
        signatures.add("racemate" if descriptor == "DL" else f"fischer:{descriptor}")
    for match in _STEREO_ANOMER.finditer(text):
        descriptor = match.group("descriptor").lower().replace("\u03b1", "alpha").replace("\u03b2", "beta")
        signatures.add(f"anomer:{descriptor}")
    return "|".join(sorted(signatures))


def _stereo_signature_series(text: pl.Series) -> pl.Series:
    """Map raw names to stereo signatures in one Polars batch, preserving nulls."""
    non_null: pl.Series = text.drop_nulls()
    signatures: pl.Series = pl.Series([_stereo_signature(value) for value in non_null.to_list()], dtype=pl.String)
    return text.scatter(text.is_not_null().arg_true(), signatures)


def distinct(lf: pl.LazyFrame, l1: str, l2: str, col: str = "term", stereo_key: str | None = None) -> pl.LazyFrame:
    """Extract unique terms from two text-normalization columns as a LazyFrame.

    Each input column is de-duplicated independently and tagged with its NLP
    level (1 for ``l1``, 2 for ``l2``), then concatenated and de-duplicated
    again keeping the first (lowest-level) occurrence. Purely numeric values,
    common null sentinels, and a fixed list of generic labels are dropped.

    Args:
        lf: Source LazyFrame.
        l1: Level-one (lightly normalized) column name.
        l2: Level-two (heavily normalized) column name.
        col: Output column name for the unified term.
        stereo_key: Optional raw-stereo signature column retained as a partition key.

    Returns:
        LazyFrame with one ``col`` column plus ``nlp_level`` and, when requested,
        the stereo partition key.
    """
    partition_columns: list[str] = [col] + ([stereo_key] if stereo_key else [])
    selected: list[pl.Expr] = [pl.col(stereo_key)] if stereo_key else []
    t1: pl.LazyFrame = lf.select(pl.col(l1).alias(col), *selected).unique()
    t1 = t1.with_columns(pl.lit(1).alias("nlp_level"))

    t2: pl.LazyFrame = lf.select(pl.col(l2).alias(col), *selected).unique()
    t2 = t2.with_columns(pl.lit(2).alias("nlp_level"))

    # Level-1 wins per partition. Group-by min instead of concat + unique(keep="first"):
    # the streaming engine (polars 2.0 default) does not preserve row order for
    # concat/unique, so first-seen tier selection would be scheduling-dependent.
    terms: pl.LazyFrame = pl.concat([t1, t2]).group_by(partition_columns).agg(pl.col("nlp_level").min())

    # Probe keys are stemmed/sorted at level one, then stripped at level two.
    # Filtering only the original spellings lets headers such as "Expression"
    # ("express") and "Not applicable" ("applic not") resolve as entities.
    return terms.filter(~pl.col(col).str.contains(r"^\d+$|^$") & ~pl.col(col).is_in(_generic_probe_keys()))


def deduplicate_result(result: pl.DataFrame, column_context: bool, stereo_key: str | None = None) -> pl.DataFrame:
    """Sort and de-duplicate fullmap matches while retaining tied best candidates.

    When ``column_context`` is set, a per-category ``FREQUENCY`` column is
    attached and used as a high-priority tiebreaker (more common categories
    first). Lower-ranked rows are removed, but every distinct CURIE sharing a
    term's complete best ranking tuple is retained. Repeated rows for the same
    ``(term, CURIE)`` pair collapse to one row.

    Args:
        result: Joined matches with a ``CATEGORY_NAME`` column.
        column_context: Whether to compute/use the frequency tiebreaker.
        stereo_key: Optional per-row stereo partition and its private ranking tier.

    Returns:
        DataFrame with one or more best-ranked rows per partition, unique by
        ``(term, stereo key, CURIE)``.

    Note:
        With ``stereo_key``, the same fetched row repeats once per stereo partition
        of its term. ``FREQUENCY`` then counts distinct ``_RAW_ROW`` ids, so stereo
        partitioning never inflates category evidence.
    """
    partition_columns: list[str] = ["term"] + ([stereo_key] if stereo_key else [])
    ranking_columns: list[str] = [*partition_columns]
    descending: list[bool] = [False] * len(partition_columns)
    if stereo_key:
        ranking_columns.append("_STEREO_RANK")
        descending.append(False)
    ranking_columns += ["PR", "NLP_LEVEL"]
    descending += [False, False]

    if column_context:
        count: pl.Expr = pl.col("_RAW_ROW").n_unique() if stereo_key else pl.len()
        frequency: pl.DataFrame = result.group_by("CATEGORY_NAME").agg(count.cast(pl.UInt32).alias("FREQUENCY"))
        result = result.join(frequency, on="CATEGORY_NAME", how="left")

        ranking_columns += ["FREQUENCY"]
        descending += [True]

    result = result.sort(ranking_columns, descending=descending)
    best_tiers: pl.DataFrame = result.select(ranking_columns).unique(subset=partition_columns, keep="first")
    result = result.join(best_tiers, on=ranking_columns, how="inner")
    result = result.unique(subset=[*partition_columns, "CURIE"], keep="first")
    return result.sort([*ranking_columns, "CURIE"], descending=[*descending, False])


#: Every category name the config vocabulary can spell, sorted. ``filter_and_rank``
#: drops rows carrying any other ``CATEGORY_NAME`` when ``avoid`` is set: an ``avoid``
#: list is an allow-list by complement, and a complement can only name categories the
#: ``Categories`` enum knows -- a fullmap category outside the enum (a Biolink mixin
#: the ``Entity`` scan misses; see ``biolink.CATEGORY_OVERRIDES``) could never appear
#: in it, so without this guard it would sail through the hard filter.
_KNOWN_CATEGORIES: tuple[str, ...] = tuple(sorted(category.value for category in Categories))


def _category_values(categories: list[Any]) -> list[str]:
    """Normalize a ``prioritize``/``avoid`` list to plain category-name strings.

    The build pipeline supplies plain strings (Pydantic ``use_enum_values=True``
    unwraps the ``Categories`` members on ``NodeEncoding``), while direct callers
    may pass ``Categories`` members; accept both.

    Args:
        categories: Category names as ``Categories`` members or plain strings.

    Returns:
        Plain category-name strings.
    """
    return [c.value if isinstance(c, Enum) else c for c in categories]


def filter_and_rank(
    raw: pl.DataFrame,
    terms: pl.DataFrame,
    taxon: str | None,
    prioritize: list[Categories] | None,
    avoid: list[Categories] | None,
    column_context: bool,
    exclude_prefixes: list[str] | None = None,
    exclude_regex: list[str] | None = None,
    stereo_key: str | None = None,
) -> pl.DataFrame:
    """Join already-fetched redb rows against one column's own terms, then filter, rank, and dedup.

    Called by ``resolve_batch`` so it can reuse one shared redb fetch per column.

    Args:
        raw: Rows looked up from the fullmap redb.
        terms: Distinct terms for the column being resolved (from ``distinct``).
        taxon: Optional taxon filter applied to taxon-bearing matches; rows with TAXON_ID 0 are retained.
        prioritize: Categories to boost in ranking.
        avoid: Categories to drop entirely. When set, rows whose ``CATEGORY_NAME`` is
            not a ``Categories`` member are dropped as well -- an allow-list cannot
            name what the enum does not know (see :data:`_KNOWN_CATEGORIES`).
        column_context: Whether to compute/use category frequency as a tiebreaker.
        exclude_prefixes: CURIE namespace prefixes (text before the first ':') to drop.
        exclude_regex: Regex patterns; any CURIE matching one is dropped.
        stereo_key: Optional terms column carrying per-row stereo signatures. When
            omitted, a ``_STEREO_KEY`` terms column is detected for legacy callers.

    Returns:
        Ranked matches DataFrame with one or more best-ranked rows per term,
        retaining distinct tied CURIEs and collapsing duplicate ``(term, CURIE)``
        rows.
    """
    if stereo_key is None:
        stereo_key = "_STEREO_KEY" if "_STEREO_KEY" in terms.columns else None
    # Resolve_batch reuses one shared redb fetch per column.
    if raw.height == 0:
        return empty_matches(column_context, stereo_key)

    if stereo_key:
        # Stereo partitions repeat each fetched row; keep its identity for FREQUENCY.
        raw = raw.with_row_index("_RAW_ROW")
    result: pl.DataFrame = raw.join(terms, on="term", how="inner").rename({"nlp_level": "NLP_LEVEL"})
    if avoid:
        avoid_values: list[str] = _category_values(avoid)
        result = result.filter(~pl.col("CATEGORY_NAME").is_in(avoid_values))
        result = result.filter(pl.col("CATEGORY_NAME").is_in(_KNOWN_CATEGORIES))
    if taxon:
        taxon_id: int = int(taxon)
        result = result.filter((pl.col("TAXON_ID") == taxon_id) | (pl.col("TAXON_ID") == 0))
    if exclude_prefixes:
        curie_prefix: pl.Expr = pl.col("CURIE").str.split(":").list.first()
        result = result.filter(~curie_prefix.is_in(exclude_prefixes))
    if exclude_regex:
        for pattern in exclude_regex:
            result = result.filter(~pl.col("CURIE").str.contains(pattern))
    if result.height == 0:
        return empty_matches(column_context, stereo_key)

    if prioritize:
        priority_values: list[str] = _category_values(prioritize)
        priority: pl.Expr = pl.when(pl.col("CATEGORY_NAME").is_in(priority_values)).then(pl.lit(1)).otherwise(pl.lit(50))
    else:
        priority = pl.lit(50)
    # ``term`` is normally already level-one normalized, but normalize both sides
    # here so this ranking remains correct for direct callers and for every v6 key
    # shape (token order, casing, and Porter2-stemmed inflections). Keep the raw
    # equality branch first: it is the stronger historical exact-name boost.
    normalized_columns: list[pl.Expr] = [
        pl.col("PREFERRED_NAME").cast(pl.String).map_batches(_normalize_terms_series, return_dtype=pl.String).alias("_preferred_name_l1"),
        pl.col("term").cast(pl.String).map_batches(_normalize_terms_series, return_dtype=pl.String).alias("_term_l1"),
    ]
    result = result.with_columns(normalized_columns)
    pr_base: pl.Expr = (
        pl.when(pl.col("PREFERRED_NAME") == pl.col("term"))
        .then(pl.lit(1))
        .when((pl.col("_preferred_name_l1") == pl.col("_term_l1")) & (pl.col("NLP_LEVEL") == 1))
        .then(pl.lit(5))
        .otherwise(pl.lit(10))
    )
    result = result.with_columns((priority * pr_base).alias("PR")).drop(["_preferred_name_l1", "_term_l1"])
    if not stereo_key:
        return deduplicate_result(result, column_context)

    result = result.with_columns(
        pl.col("PREFERRED_NAME").cast(pl.String).map_batches(_stereo_signature_series, return_dtype=pl.String).alias("_PREFERRED_STEREO")
    )
    stereo_rank: pl.Expr = (
        pl.when(pl.col(stereo_key).fill_null("") == "")
        .then(pl.lit(0))
        .when(pl.col(stereo_key).fill_null("") == pl.col("_PREFERRED_STEREO").fill_null(""))
        .then(pl.lit(0))
        .when(pl.col("_PREFERRED_STEREO").fill_null("") == "")
        .then(pl.lit(1))
        .otherwise(pl.lit(2))
    )
    ranked: pl.DataFrame = deduplicate_result(result.with_columns(stereo_rank.alias("_STEREO_RANK")), column_context, stereo_key)
    return ranked.drop(["_PREFERRED_STEREO", "_STEREO_RANK", "_RAW_ROW"])


def fullmap_db_path(fullmap: Path) -> Path:
    """Resolve a ``fullmap`` model field to the embedded redb file path.

    Accepts either the redb file directly or a base directory. When given a
    directory, checks for ``<dir>/fullmap.redb`` first, then falls back to
    ``<dir>/data/fullmap.redb``.

    Args:
        fullmap: File path or base directory from the ``Graph.fullmap`` field.

    Returns:
        Resolved path to ``fullmap.redb``.
    """
    if fullmap.is_file() or fullmap.suffix == ".redb":
        return fullmap
    direct: Path = fullmap / "fullmap.redb"
    if direct.is_file():
        return direct
    return fullmap / "data" / "fullmap.redb"


def log_unmatched(col: str, terms: pl.LazyFrame, matches: pl.DataFrame, section_hash: str | None, config_file: str | None) -> None:
    """Log level-one terms that did not resolve to any CURIE.

    Args:
        col: Column being resolved (for log context).
        terms: Distinct terms with their NLP level.
        matches: Matches actually resolved for this column.
        section_hash: Short section hash (for log context).
        config_file: Originating config file (for log context).
    """
    # Log unmatched entities.
    level_one: pl.LazyFrame = terms.filter(pl.col("nlp_level") == 1)
    antimatches: pl.LazyFrame = level_one.join(matches.lazy().select("term"), left_on="term", right_on="term", how="anti")

    # Collection point: requires eager.
    unnmatched: pl.DataFrame = antimatches.select("term").unique().collect()
    if unnmatched.height > 0:
        for term in unnmatched.get_column("term").to_list():
            logger.info("Unresolved term in {config} ({hash}) col {col}: {term!r}", config=config_file, hash=section_hash, col=col, term=term)


# (out_suffix, base_col, prefix, cast) coalesce specs for ``join_matches``: the
# level-one column wins over its ``_l2`` counterpart. Suffix "" aliases back to
# ``col`` itself; category/taxon carry biolink:/NCBITaxon: prefixes and taxon is
# cast to String.
_JOIN_COALESCE_SPECS: list[tuple[str, str, str, bool]] = [
    ("", "CURIE", "", False),
    ("_name", "PREFERRED_NAME", "", False),
    ("_category", "CATEGORY_NAME", "biolink:", False),
    ("_taxon", "TAXON_ID", "NCBITaxon:", True),
    ("_source", "SOURCE_NAME", "", False),
    ("_source_version", "SOURCE_VERSION", "", False),
    ("_nlp_level", "NLP_LEVEL", "", False),
]


def _coalesce_expr(col: str, suffix: str, base: str, prefix: str, cast_str: bool) -> pl.Expr:
    """Build one level-one-wins-over-level-two coalesce expression for ``join_matches``.

    Args:
        col: Base node column name the derived column hangs off.
        suffix: Output column suffix ("" aliases back to ``col`` itself).
        base: Level-one fullmap column name (level-two is ``f"{base}_l2"``).
        prefix: Literal prefix prepended to both branches ("" for none).
        cast_str: When True, cast both branches to String before prefixing.

    Returns:
        Coalesce expression aliased to ``col + suffix``.
    """
    l1: pl.Expr = pl.col(base).cast(pl.String) if cast_str else pl.col(base)
    l2: pl.Expr = pl.col(f"{base}_l2").cast(pl.String) if cast_str else pl.col(f"{base}_l2")
    if prefix:
        l1 = pl.lit(prefix) + l1
        l2 = pl.lit(prefix) + l2
    return pl.when(pl.col(base).is_not_null()).then(l1).otherwise(l2).alias(col + suffix)


def join_matches(lf: pl.LazyFrame, col: str, matches: pl.DataFrame, tag: str = "_two", drop_unresolved: bool = True) -> pl.LazyFrame:
    """Join ranked fullmap matches back into ``lf`` for one column.

    A source row may expand to one output row per distinct best-ranked CURIE
    when the fullmap ranking heuristics tie. Coalesces level-one and level-two
    hits per row (level one wins when present) and emits derived
    ``<col>_name``, ``<col>_category``,
    ``<col>_taxon``, ``<col>_source``, ``<col>_source_version`` and
    ``<col>_nlp_level`` columns.

    Args:
        lf: Source LazyFrame (will be collected eagerly for the join).
        col: Column being resolved.
        matches: Ranked matches for this column from ``filter_and_rank``.
        tag: Suffix used to derive the level-two column name.
        drop_unresolved: When True (default) rows whose ``col`` did not match are
            dropped — the behavior subject/object require. When False the row is
            kept and the column (plus its derived ``<col>_*`` columns) stays null;
            used by ``nullable`` qualifiers so a blank/unresolvable cell keeps the
            edge and the null-stripper omits the qualifier key.

    Returns:
        New LazyFrame with resolved columns. Tied best-ranked CURIEs are
        returned as separate rows; rows whose ``col`` did not match are dropped
        unless ``drop_unresolved`` is False.

    Notes:
        Split out of ``resolve`` so ``resolve_batch`` can apply per-column
        matches from one shared redb fetch. ``resolve_batch`` calls the eager
        twin directly so the whole batch materializes the frame only once.
    """
    # Collection point: join after redb query, then re-lazy.
    return _join_matches_eager(lf.collect(), col, matches, tag, drop_unresolved).lazy()


def _join_matches_eager(
    df: pl.DataFrame,
    col: str,
    matches: pl.DataFrame,
    tag: str = "_two",
    drop_unresolved: bool = True,
    taxon_key: str | None = None,
    stereo_key: str | None = None,
) -> pl.DataFrame:
    """Eager core of ``join_matches``: join ranked matches into an in-memory frame.

    Args:
        df: Source DataFrame, already materialized.
        col: Column being resolved.
        matches: Ranked matches for this column from ``filter_and_rank``.
        tag: Suffix used to derive the level-two column name.
        drop_unresolved: When True rows whose ``col`` did not match are dropped;
            when False the row is kept and the resolved columns stay null.
        taxon_key: Optional join-key column present on BOTH sides (``df`` and
            ``matches``) that must match in addition to the term, used by per-row
            taxon scoping (``ResolveSpec.taxon_from``) so one term's matches from
            different taxon scopes never leak across rows. Dropped from the output.
        stereo_key: Optional join-key column present on BOTH sides that must match
            in addition to the term, used by per-row stereo signatures so one
            level-two key's matches never leak across differently signed rows.
            Dropped from the output.

    Returns:
        DataFrame with resolved columns. Tied best-ranked CURIEs are returned as
        separate rows; rows whose ``col`` did not match are dropped unless
        ``drop_unresolved`` is False.
    """
    l1: str = col

    left_keys: list[str] = [l1]
    right_keys: list[str] = ["term"]
    if stereo_key is not None:
        left_keys.append(stereo_key)
        right_keys.append(stereo_key)
    if taxon_key is not None:
        left_keys.append(taxon_key)
        right_keys.append(taxon_key)
    result: pl.DataFrame = df.join(matches.filter(pl.col("NLP_LEVEL").eq(1)), left_on=left_keys, right_on=right_keys, how="left", suffix="_l1")
    l2_matches: pl.DataFrame = matches.filter(pl.col("NLP_LEVEL").eq(2))
    result = result.join(l2_matches, left_on=[l1 + tag, *left_keys[1:]], right_on=right_keys, how="left", suffix="_l2")

    result = result.with_columns([_coalesce_expr(col, suffix, base, prefix, cast_str) for suffix, base, prefix, cast_str in _JOIN_COALESCE_SPECS])

    # Left joins coalesce the helper keys, so each exists once under its exact name.
    # Exclude them by name only: a suffix pattern would also remove another column's
    # helper key (``__stereo_subject_l1``) or a user-owned column of that name.
    helper_keys: list[str] = [key for key in (taxon_key, stereo_key) if key]
    exclude: str = r"^(CURIE|PREFERRED_NAME|CATEGORY_NAME|TAXON_ID|SOURCE_NAME|SOURCE_VERSION|NLP_LEVEL|PR|FREQUENCY)(?:_l1|_l2)?$"
    result = result.select(pl.exclude(exclude, *helper_keys))
    result = result.select(pl.exclude(col + tag))
    result = result.with_columns(pl.col(f"{col}_taxon").replace("NCBITaxon:0", None))
    if drop_unresolved:
        # Subject/object (and strict qualifiers) drop rows that failed resolution; a
        # nullable qualifier keeps the edge and leaves the column null for the null-stripper.
        result = result.filter(pl.col(col).is_not_null())

    return result


class ResolveSpec(NamedTuple):
    """One node column's resolution settings for ``resolve_batch``."""

    col: str
    taxon: str | None = None
    prioritize: list[Categories] | None = None
    avoid: list[Categories] | None = None
    exclude_prefixes: list[str] | None = None
    exclude_regex: list[str] | None = None
    nullable: bool = False
    """When True, an unresolved/blank cell keeps its row instead of dropping the edge.

    Set only for ``nullable`` qualifiers; subject/object always resolve strict so an
    edge with a missing node is dropped, never emitted.
    """
    taxon_from: str | None = None
    """When set, per-row taxon scoping from another resolved column of the same frame.

    Names a node column that an earlier ``resolve_batch`` pass already resolved: its
    ``<col>_taxon`` metadata (an ``NCBITaxon:<id>`` string) scopes this column's
    ``filter_and_rank`` taxon filter row by row instead of the static ``taxon``.
    Rows whose taxon cell is blank fall back to the 9606 default; a non-null cell
    whose resolved taxon is not an NCBITaxon id fails loudly rather than silently
    resolving everything under one species.
    """


_TAXON_SCOPE: str = "__taxon_scope"
"""Helper column carrying each row's per-row taxon scope during ``resolve_batch``.

Filled by :func:`_per_row_taxon_matches` from the ``taxon_from`` column's resolved
metadata (an NCBITaxon id string, or the ``9606`` fallback for blank taxon cells),
used as the second join key so one term's matches from different taxon scopes never
leak across rows, and dropped before the frame leaves the op.
"""


def _per_row_taxon_matches(
    result: pl.DataFrame, spec: ResolveSpec, raw: pl.DataFrame, tag: str, column_context: bool, stereo_key: str | None = None
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Scope this spec's matches per row by the ``taxon_from`` column's resolved taxon.

    The ``taxon_from`` column was resolved by an earlier ``resolve_batch`` pass, so
    ``result`` already carries its resolved CURIE (``<col>``) and its taxon metadata
    (``<col>_taxon``, ``NCBITaxon:<id>`` or null for a non-taxon-bearing concept).
    Rows are bucketed by that scope; each bucket's terms go through the same
    ``filter_and_rank`` a static-taxon spec uses, keyed by the scope so the join back
    picks each row's own bucket. Blank taxon cells fall back to the 9606 default; a
    non-null cell whose taxon is not an NCBITaxon id fails the build instead of
    silently resolving everything under one species.

    Returns:
        The frame with ``_TAXON_SCOPE`` appended (join key; the caller drops it after
        the join) and the concatenated per-scope matches carrying the same key.

    Raises:
        TablassertError: ``taxon-from-unresolved-column`` when the taxon source's
            resolved or metadata column is absent (the earlier pass never ran);
            ``taxon-from-not-ncbitaxon`` when a non-null taxon cell resolves without
            an NCBITaxon taxon id.
    """
    source: str = spec.taxon_from or ""
    meta_col: str = f"{source}_taxon"
    missing: list[str] = [c for c in (source, meta_col) if c not in result.columns]
    if missing:
        raise TablassertError(
            f"ResolveSpec for {spec.col!r} sets taxon_from={source!r} but the frame lacks {', '.join(repr(c) for c in missing)}; "
            "the named column must be resolved by an earlier resolve_batch pass in the same pipeline.",
            code="taxon-from-unresolved-column",
        )
    value: pl.Series = result.select(pl.col(source).cast(pl.String).str.strip_chars().alias("v"))["v"]
    meta: pl.Series = result.select(pl.col(meta_col).cast(pl.String).str.strip_chars().alias("m"))["m"]
    has_value: pl.Series = value.is_not_null() & (value != "")
    is_ncbitaxon: pl.Series = meta.str.contains(r"^NCBITaxon:\d+$").fill_null(False)
    bad: pl.Series = has_value & ~is_ncbitaxon
    if bad.any():
        offenders: list[str] = sorted({f"{v!r} -> {m!r}" for v, m in zip(value.filter(bad).to_list(), meta.filter(bad).to_list(), strict=True)})[:5]
        raise TablassertError(
            f"taxon_from column {source!r} carries value(s) that did not resolve to an NCBITaxon taxon: "
            f"{', '.join(offenders)}. Fix the source table so every non-blank taxon cell names a species, "
            "or the row's entity resolution cannot be scoped.",
            code="taxon-from-not-ncbitaxon",
        )
    scope: pl.Expr = (
        pl.when(has_value & is_ncbitaxon)
        .then(pl.col(meta_col).cast(pl.String).str.strip_chars().str.replace("NCBITaxon:", ""))
        .otherwise(pl.lit("9606"))
    )
    result = result.with_columns(scope.alias(_TAXON_SCOPE))
    parts: list[pl.DataFrame] = []
    for taxon in sorted(set(result[_TAXON_SCOPE].to_list())):
        bucket: pl.DataFrame = result.filter(pl.col(_TAXON_SCOPE) == taxon)
        bucket_terms: pl.DataFrame = distinct(bucket.lazy(), spec.col, spec.col + tag, stereo_key=stereo_key).collect()
        bucket_matches: pl.DataFrame = filter_and_rank(
            raw, bucket_terms, taxon, spec.prioritize, spec.avoid, column_context, spec.exclude_prefixes, spec.exclude_regex, stereo_key
        )
        parts.append(bucket_matches.with_columns(pl.lit(taxon).alias(_TAXON_SCOPE)))
    if not parts:
        empty: pl.DataFrame = empty_matches(column_context, stereo_key)
        return result, empty.with_columns(pl.Series(_TAXON_SCOPE, [], dtype=pl.String))
    return result, pl.concat(parts)


def resolve_batch(
    lf: pl.LazyFrame,
    specs: list[ResolveSpec],
    db: Path,
    log: bool = True,
    section_hash: str | None = None,
    config_file: str | None = None,
    column_context: bool = True,
    tag: str = "_two",
    on_phase: Callable[[str], None] | None = None,
) -> pl.LazyFrame:
    """Resolve multiple node columns against one shared redb fetch.

    Each column still gets its own taxon/prioritize/avoid filtering and its own
    join back into ``lf``. Taxon constraints apply to every taxon-bearing
    match while retaining rows with no taxon metadata (TAXON_ID 0); distinct
    best-ranked CURIEs tied by all heuristics are retained as separate output
    rows. Only the redb round trip itself (``rs.lookup_fullmap_terms``) is pooled
    across columns.

    Args:
        lf: Source LazyFrame.
        specs: One ``ResolveSpec`` per column to resolve.
        db: Path to the fullmap redb file.
        log: When ``True``, log unmatched level-one terms.
        section_hash: Short section hash (for log context).
        config_file: Originating config file (for log context).
        column_context: Whether to compute/use category frequency as a tiebreaker.
        tag: Suffix used to derive level-two column names.
        on_phase: Optional callback fired with ``"resolve:<col>"`` before each
            column is processed, used to drive fine-grained progress UX.

    Returns:
        LazyFrame with resolved columns added. A source row may produce one row
        per distinct CURIE when the best ranking tier is tied.

    Raises:
        TablassertError: ``resolve-bad-specs`` when two specs share a column, or a
            spec's column or its ``<col> + tag`` normalization column is absent from
            the input schema. Checked schema-only (no ``collect``) before any term
            extraction or redb access, so bad specs never surface mid-build as a raw
            polars ``ColumnNotFoundError``.
    """
    # Each column still gets its own taxon/prioritize/avoid filtering and its own join back into lf;
    # only the redb round trip itself (rs.lookup_fullmap_terms) is pooled across columns.
    if not specs:
        return lf

    # Fail loudly on malformed specs BEFORE term collection or any redb access. A duplicated
    # spec would otherwise die mid-build in its second join_matches pass (the first pass drops
    # <col> + tag, so the second spec's level-two join hits a raw polars ColumnNotFoundError),
    # and a spec whose normalization columns were never produced would crash distinct().
    seen: set[str] = set()
    duplicates: list[str] = []
    for spec in specs:
        if spec.col in seen and spec.col not in duplicates:
            duplicates.append(spec.col)
        seen.add(spec.col)
    if duplicates:
        raise TablassertError(
            f"resolve_batch received more than one ResolveSpec for column(s) {', '.join(repr(col) for col in duplicates)}; "
            "each node column may be resolved at most once per batch.",
            code="resolve-bad-specs",
        )

    schema: pl.Schema = lf.collect_schema()
    missing: list[tuple[str, str]] = [(name, spec.col) for spec in specs for name in (spec.col, spec.col + tag) if name not in schema]
    if missing:
        detail: str = ", ".join(f"{name!r} (needed by the spec for {col!r})" for name, col in missing)
        raise TablassertError(
            f"resolve_batch specs reference column(s) absent from the input schema: {detail}. This usually means a node "
            "encoding was declared twice or against the wrong column, so its normalization columns were never produced.",
            code="resolve-bad-specs",
        )

    # Single collection point: the upstream plan (scan, encodings, NLP normalization)
    # executes exactly once here. Per-column term extraction, unmatched logging, and
    # the join backs all run against this in-memory frame, instead of re-executing
    # the whole lazy plan once per column as separate collects.
    df: pl.DataFrame = lf.collect()

    stereo_keys: dict[str, str] = {}
    for spec in specs:
        raw_col: str = f"{spec.col}_pre_resolution"
        if raw_col not in df.columns:
            continue
        stereo_key: str = f"__stereo_{spec.col}"
        if stereo_key in df.columns:
            raise TablassertError(
                f"Cannot derive stereo evidence for column {spec.col!r}: private column {stereo_key!r} already exists in the input frame. "
                "Rename the source column so resolution can add its per-row stereo key safely.",
                code="resolve-stereo-key-collision",
            )
        df = df.with_columns(
            pl.col(raw_col).cast(pl.String).map_batches(_stereo_signature_series, return_dtype=pl.String).fill_null("").alias(stereo_key)
        )
        stereo_keys[spec.col] = stereo_key

    terms_by_col: dict[str, pl.DataFrame] = {
        spec.col: distinct(df.lazy(), spec.col, spec.col + tag, stereo_key=stereo_keys.get(spec.col)).collect() for spec in specs
    }

    union_terms: list[str] = pl.concat([t.select("term") for t in terms_by_col.values()]).unique().get_column("term").to_list()

    rows: list[dict[str, object]] = lookup_rows(db, union_terms) if union_terms else []
    raw: pl.DataFrame = pl.DataFrame(rows)

    result: pl.DataFrame = df
    for spec in specs:
        if on_phase is not None:
            on_phase(f"resolve:{spec.col}")
        if spec.taxon_from is not None:
            scoped_result, matches = _per_row_taxon_matches(result, spec, raw, tag, column_context, stereo_keys.get(spec.col))
            if log:
                log_unmatched(spec.col, terms_by_col[spec.col].lazy(), matches, section_hash, config_file)
            result = _join_matches_eager(
                scoped_result, spec.col, matches, tag, drop_unresolved=not spec.nullable, taxon_key=_TAXON_SCOPE, stereo_key=stereo_keys.get(spec.col)
            )
            continue
        terms_df: pl.DataFrame = terms_by_col[spec.col]
        matches: pl.DataFrame = filter_and_rank(
            raw,
            terms_df,
            spec.taxon,
            spec.prioritize,
            spec.avoid,
            column_context,
            spec.exclude_prefixes,
            spec.exclude_regex,
            stereo_keys.get(spec.col),
        )
        if log:
            log_unmatched(spec.col, terms_df.lazy(), matches, section_hash, config_file)
        result = _join_matches_eager(result, spec.col, matches, tag, drop_unresolved=not spec.nullable, stereo_key=stereo_keys.get(spec.col))

    return result.lazy()


def resolve(
    lf: pl.LazyFrame,
    col: str,
    db: Path,
    taxon: str | None = None,
    prioritize: list[Categories] | None = None,
    avoid: list[Categories] | None = None,
    exclude_prefixes: list[str] | None = None,
    exclude_regex: list[str] | None = None,
    log: bool = True,
    section_hash: str | None = None,
    config_file: str | None = None,
    column_context: bool = True,
    tag: str = "_two",
) -> pl.LazyFrame:
    """Case-dependent, provenance-rich named-entity recognition (single-column wrapper).

    Thin convenience wrapper around ``resolve_batch`` for callers resolving a
    single column. When ``lf`` carries a ``{col}_pre_resolution`` snapshot of the
    raw cell, each row's stereodescriptors are derived from it and rank candidates
    sharing a level-two key; without the snapshot, ranking ignores stereo evidence.

    Args:
        lf: Source LazyFrame.
        col: Column to resolve.
        db: Path to the fullmap redb file.
        taxon: Optional taxon filter applied to taxon-bearing matches; rows with TAXON_ID 0 are retained.
        prioritize: Categories to boost in ranking.
        avoid: Categories to drop entirely (delegates to ``filter_and_rank``, which
            also drops categories the ``Categories`` enum cannot name).
        exclude_prefixes: CURIE namespace prefixes (text before the first ':') to drop.
        exclude_regex: Regex patterns; any resolved CURIE matching one is dropped.
        log: When ``True``, log unmatched level-one terms.
        section_hash: Short section hash (for log context).
        config_file: Originating config file (for log context).
        column_context: Whether to compute/use category frequency as a tiebreaker.
        tag: Suffix used to derive the level-two column name.

    Returns:
        LazyFrame with resolved columns added. A source row may produce one row
        per distinct CURIE when the best ranking tier is tied.
    """
    return resolve_batch(
        lf,
        [ResolveSpec(col, taxon, prioritize, avoid, exclude_prefixes, exclude_regex)],
        db,
        log=log,
        section_hash=section_hash,
        config_file=config_file,
        column_context=column_context,
        tag=tag,
    )


def _probe_keys(terms: list[str]) -> pl.DataFrame:
    """Normalize raw terms through the exact level-one/level-two steps a build applies.

    This is ``Tcode.node_prep``'s normalization pair (``lib.py`` ``node_prep``) with no
    encodings in front of it: ``level_one`` then ``level_two`` on one ``term`` column.
    ``quick_map`` builds its probe frame from the result, and callers use it to show a
    user what their raw input became -- both need the SAME normalization the build ran,
    never a Python-side reimplementation, or a miss would be diagnosed against the wrong
    key.

    Args:
        terms: Raw input terms, in input order.

    Returns:
        DataFrame with ``term`` (level-one) and ``term_two`` (level-two) columns,
        position-aligned with ``terms``.
    """
    return level_two(level_one(pl.LazyFrame({"term": terms}), "term"), "term").collect()


def quick_map(
    terms: list[str],
    db: Path,
    *,
    taxon: str | None = "9606",
    prioritize: list[Categories] | None = None,
    avoid: list[Categories] | None = None,
    exclude_prefixes: list[str] | None = None,
    exclude_regex: list[str] | None = None,
) -> dict[str, pl.DataFrame]:
    """Resolve raw terms against a fullmap exactly as a build would, one entry per input.

    This is the ``tablassert quick-map`` core: it answers "what will entity resolution do
    with THIS term under THESE filters?" by running the same op chain a build runs per
    node column -- normalize (``level_one``/``level_two``) -> extract probe keys
    (``distinct``) -> fetch (``lookup_rows``) -> filter, rank, and dedup
    (``filter_and_rank``) -- over a one-column frame instead of a table. Nothing is
    reimplemented, so the returned rows are the rows a build would emit for a cell holding
    that term under a ``NodeEncoding`` carrying the same settings.

    Differences from a build, both deliberate:

    - ``column_context`` is fixed ``False``. The frequency tiebreaker counts category
      occurrences within one resolved column of a real table; a handful of probe terms is
      not that population, so enabling it would invent a ranking signal no build would
      have.
    - The whole input is ONE batch through ONE ``lookup_rows`` call (the same pooling
      ``resolve_batch`` does across columns), not one round trip per term.

    Grouping back to inputs: a ranked row's ``term`` is a normalized probe key, so each
    input is reported under every probe key it produced that survived ``distinct``'s
    junk-term filter. Two inputs that normalize to the same key both report that key's
    matches -- the fullmap genuinely cannot distinguish them. An input whose keys were
    all dropped (a purely numeric or sentinel term) maps to a zero-row frame, because a
    build would never probe it either. Repeated identical inputs collapse to one entry.

    Args:
        terms: Raw input terms, in input order (any casing/whitespace; a CURIE string
            works too, because the builder indexes CURIEs and their equivalent
            identifiers as terms).
        db: Path to the fullmap redb file (already resolved via ``fullmap_db_path``).
        taxon: Optional NCBI taxon id constraining taxon-bearing matches; rows with
            ``TAXON_ID`` 0 are retained. ``None`` disables the filter.
        prioritize: Categories to boost in ranking.
        avoid: Categories to drop entirely (see :func:`filter_and_rank`, which also drops
            categories the ``Categories`` enum cannot name).
        exclude_prefixes: CURIE namespace prefixes (text before the first ':') to drop.
        exclude_regex: Regex patterns; any CURIE matching one is dropped.

    Returns:
        Insertion-ordered mapping of each distinct input term to its ranked matches
        DataFrame (``filter_and_rank``'s schema: ``term``, ``CURIE``, ``PREFERRED_NAME``,
        ``CATEGORY_NAME``, ``TAXON_ID``, ``SOURCE_NAME``, ``SOURCE_VERSION``,
        ``NLP_LEVEL``, ``PR``). A term with no matches maps to ``empty_matches(False)``,
        never to a missing key, so callers never branch on presence.
    """
    if not terms:
        return {}
    # Position-aligned (level-one, level-two) keys per input; ALSO the display truth for
    # callers, so probe keys and titles can never drift apart.
    keys: pl.DataFrame = _probe_keys(terms).with_columns(pl.Series("_STEREO_KEY", [_stereo_signature(term) for term in terms]))
    # distinct() dedups probe keys within each raw-stereo partition, tags each with its
    # NLP level, and drops numeric/sentinel/generic junk exactly as a build does.
    terms_df: pl.DataFrame = distinct(keys.lazy(), "term", "term_two", stereo_key="_STEREO_KEY").collect()
    probe_keys: list[str] = list(dict.fromkeys(terms_df.get_column("term").to_list()))
    probed: set[str] = set(probe_keys)
    # ONE redb round trip for the whole batch (term cache, dimension maps, and lock retry
    # all live inside lookup_rows), then ONE filter/rank pass whose per-term best-tier
    # dedup already partitions results by probe key.
    rows: list[dict[str, object]] = lookup_rows(db, probe_keys) if probe_keys else []
    matches: pl.DataFrame = filter_and_rank(
        pl.DataFrame(rows), terms_df, taxon, prioritize, avoid, False, exclude_prefixes, exclude_regex, "_STEREO_KEY"
    )
    level_one_col: pl.Series = keys.get_column("term")
    level_two_col: pl.Series = keys.get_column("term_two")
    out: dict[str, pl.DataFrame] = {}
    for position, term in enumerate(terms):
        candidates: list[str] = []
        for key in (level_one_col[position], level_two_col[position]):
            if key and key in probed and key not in candidates:
                candidates.append(key)
        if not candidates:
            out[term] = empty_matches(False)
            continue
        selected: pl.DataFrame = matches.filter(pl.col("term").is_in(candidates))
        if "_STEREO_KEY" in selected.columns:
            selected = selected.filter(pl.col("_STEREO_KEY") == _stereo_signature(term)).drop("_STEREO_KEY")
        out[term] = selected
    return out
