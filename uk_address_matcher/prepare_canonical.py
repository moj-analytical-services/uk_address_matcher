from __future__ import annotations

import hashlib
import json
import logging
import shutil
import warnings
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from duckdb import Error as DuckDBError, IOException

from uk_address_matcher._typing import PrepareCanonicalInput
from uk_address_matcher.cleaning.materialisation import (
    _CanonicalIntermediates,
    _input_has_collation,
)
from uk_address_matcher.cleaning.rehydration.token_views import (
    _distinguishing_lexical_tokens_expression,
    _distinguishing_token_parts_view_expressions,
    _ensure_clean_full_address_views,
    _ensure_sub_premise_views,
)
from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _BANDS_COMPONENTS,
    _COMPONENTS as _HYBRID_COMPONENTS,
    _DICTIONARY_FILENAME,
    _HYBRID_CONFIG,
    _HYBRID_DIRNAME,
    _build_hybrid_index,
    _hybrid_fingerprint,
    _HybridConfig,
    _HybridSidecar,
    _profile_hybrid_config,
    _scratch_directory,
)
from uk_address_matcher.cleaning.steps.inverted_index import (
    BASE_INDEX_PORTFOLIO,
    TRIGRAM_SINGLETON_DISTRICT_INDEX,
    _messy_lookup_strategies,
    _physical_indexes,
)
from uk_address_matcher.cleaning.steps.minhash import (
    _WORD_MINHASH_CONFIG,
    _hash_fingerprint,
    _minhash_config,
    _WordMinHash,
    _WordMinHashConfig,
)
from uk_address_matcher.helpers.canonical_inputs import (
    normalise_and_validate_raw_canonical,
)
from uk_address_matcher.helpers.path_parsing import (
    is_path_like_input,
    is_remote_folder_reference,
    is_sequence_of_path_like_inputs,
    join_remote_path,
    read_duckdb_relation_from_path,
    relative_remote_path,
)
from uk_address_matcher.logging.progress import ShowProgress, resolve_progress_mode
from uk_address_matcher.run_modes import (
    _HYBRID_RETRIEVAL_POLICY,
    RunMode,
    _run_profile,
    _RunProfile,
)
from uk_address_matcher.sql_pipeline.helpers import _register_input_relation_once

if TYPE_CHECKING:
    import duckdb

logger = logging.getLogger("uk_address_matcher")

PREPARED_ADDRESSES_FILENAME = "ukam_canonical_addresses.parquet"
PREPARED_ADDRESSES_CHUNK_DIRNAME = "ukam_canonical_addresses_chunks"
PREPARED_TERM_FREQUENCIES_FILENAME = "ukam_term_frequencies.parquet"
PREPARED_INVERTED_INDEX_FILENAME = "ukam_inverted_index.parquet"
PREPARED_MINHASH_INDEX_FILENAME = "ukam_minhash_index.parquet"
PREPARED_MINHASH_WORDS_FILENAME = "ukam_minhash_words.parquet"
ROADLIKE_PLACES_FILENAME = "roadlike_places.parquet"
DISTRICT_ENDINGS_FILENAME = "ukam_district_endings.parquet"
MANIFEST_FILENAME = "ukam_manifest.json"
CHUNK_FILE_INDEX_DIGITS = 5
MAX_CHUNK_COUNT = (10**CHUNK_FILE_INDEX_DIGITS) - 1

REQUIRED_FILES = [
    PREPARED_TERM_FREQUENCIES_FILENAME,
    PREPARED_INVERTED_INDEX_FILENAME,
]
_MINHASH_FILES = (PREPARED_MINHASH_INDEX_FILENAME, PREPARED_MINHASH_WORDS_FILENAME)

# All files managed by the preparation step (parquets + manifest + temps)
_MANAGED_FILES = [
    PREPARED_ADDRESSES_FILENAME,
    PREPARED_ADDRESSES_CHUNK_DIRNAME,
    *REQUIRED_FILES,
    *_MINHASH_FILES,
    ROADLIKE_PLACES_FILENAME,
    DISTRICT_ENDINGS_FILENAME,
    _HYBRID_DIRNAME,
    MANIFEST_FILENAME,
    f"{MANIFEST_FILENAME}.tmp",
]


@dataclass(frozen=True)
class _ParquetArtefactSettings:
    """Parquet format, compression, and ordering settings for one artefact."""

    compression: str = "ZSTD"
    compression_level: int = 6
    version: str = "V2"
    row_group_size: int = 122_880
    sort_columns: tuple[str, ...] = ()
    order_by: tuple[str, ...] = ()
    max_threads: int | None = None


_STANDARD_PARQUET_SETTINGS = _ParquetArtefactSettings()
_CANONICAL_PARQUET_SETTINGS = _ParquetArtefactSettings(
    max_threads=4,
    sort_columns=(
        "postcode",
        "unique_id",
        "clean_full_address",
        "filename",
    ),
)
_INVERTED_INDEX_PARQUET_SETTINGS = _ParquetArtefactSettings(
    compression_level=9,
    order_by=(
        "index_strategy",
        "left(key, 1)",
        "unique_ids",
        "key",
    ),
)
_MINHASH_INDEX_PARQUET_SETTINGS = _ParquetArtefactSettings(
    compression_level=9, order_by=("key", "band_mask")
)

# Columns that are not needed after preparation and therefore not persisted.
# For canonical data ``exploding_unique_ids`` is always ``[unique_id]``.
RECOMPUTABLE_DROP_COLUMNS = (
    "address_tokens",
    "business_unit_type",
    "business_unit_id",
    "has_business_unit",
    "has_flat_indicator",
    "flat_identity",
    "flat_floor_prefixes",
    "exploding_unique_ids",
    "numeric_token_2",
    "numeric_token_3",
    "tf_numeric_token_1",
    "tf_numeric_token_2",
    "tf_numeric_token_3",
)
DEBUG_ONLY_CANONICAL_COLUMNS = (
    "original_address_concat",
    "numeric_role_keys",
    "numeric_broad_roles",
    "distinguishing_structural_tokens",
    "distinguishing_adj_start_tokens",
    "distinguishing_lexical_tokens",
)


@dataclass(frozen=True)
class _PreparedCanonical:
    """Container for artefacts loaded from a prepared folder.

    Attributes:
        addresses: Cleaned and tokenised canonical addresses.
        term_frequencies: Term frequency lookup table.
        inverted_index: Inverted index for candidate retrieval.
        roadlike_places: Optional road phrase catalogue for inferred-road scoring.
        district_endings: Optional profile of common final tokens by postcode district.
    """

    addresses: duckdb.DuckDBPyRelation
    term_frequencies: duckdb.DuckDBPyRelation
    inverted_index: duckdb.DuckDBPyRelation
    # TODO(ThomasHepworth): remove in 2.0; support old bundles without the catalogue.
    roadlike_places: duckdb.DuckDBPyRelation | None = None
    district_endings: duckdb.DuckDBPyRelation | None = None


@dataclass(frozen=True)
class _PreparedFolderLayout:
    """Resolved prepared-data layout information for a folder."""

    folder: Path
    canonical_paths: list[Path]


def _escape_sql_string(value: str) -> str:
    """Escape a Python string for embedding in a DuckDB SQL string literal."""
    return value.replace("'", "''")


def _write_parquet_artefact(
    con: duckdb.DuckDBPyConnection,
    relation: duckdb.DuckDBPyRelation,
    path: str | Path,
    *,
    settings: _ParquetArtefactSettings = _STANDARD_PARQUET_SETTINGS,
    drop_columns: tuple[str, ...] = (),
) -> None:
    """Write a relation to a Parquet file using the prepared-data settings.

    Optionally sorts rows by ``sort_columns`` (to maximise compression locality)
    or explicit SQL ``order_by`` terms, and excludes ``drop_columns`` that are
    recomputed at load time. Works for both local paths and remote object-store
    URIs.
    """
    columns = relation.columns
    existing_drops = [c for c in drop_columns if c in columns]
    drop_clause = f" EXCLUDE ({', '.join(existing_drops)})" if existing_drops else ""
    order_terms = settings.order_by or tuple(
        c for c in settings.sort_columns if c in columns
    )
    order_clause = (" ORDER BY " + ", ".join(order_terms)) if order_terms else ""
    escaped_path = _escape_sql_string(str(path))
    original_threads = None
    if settings.max_threads is not None:
        original_threads = int(
            con.execute("SELECT current_setting('threads')").fetchall()[0][0]
        )
        con.execute(
            "SET threads = ?", [min(original_threads, settings.max_threads)]
        ).fetchall()
    try:
        con.execute(
            f"COPY (SELECT *{drop_clause} "
            f"FROM ({relation.sql_query()}) AS _ukam_src{order_clause}) "
            f"TO '{escaped_path}' "
            f"(FORMAT PARQUET, PARQUET_VERSION {settings.version}, "
            f"COMPRESSION {settings.compression}, "
            f"COMPRESSION_LEVEL {settings.compression_level}, "
            f"ROW_GROUP_SIZE {settings.row_group_size})"
        ).fetchall()
    finally:
        if original_threads is not None:
            con.execute("SET threads = ?", [original_threads]).fetchall()


def _describe_prepare_input(data: PrepareCanonicalInput) -> str:
    """Return a concise description of the canonical input source."""
    if is_path_like_input(data):
        return str(data)
    if is_sequence_of_path_like_inputs(data):
        return f"{len(data)} path(s): {', '.join(str(item) for item in data)}"
    return "DuckDB relation"


def _coerce_prepare_input_to_relation(
    data: PrepareCanonicalInput,
    *,
    con: duckdb.DuckDBPyConnection,
) -> duckdb.DuckDBPyRelation:
    """Coerce supported canonical input types into a DuckDB relation."""
    import duckdb as _duckdb

    if isinstance(data, _duckdb.DuckDBPyRelation):
        rel = _register_input_relation_once(data, con=con, role="prepare_canonical")
        return normalise_and_validate_raw_canonical(rel)

    if is_path_like_input(data) or is_sequence_of_path_like_inputs(data):
        rel = read_duckdb_relation_from_path(data, con=con)
        return normalise_and_validate_raw_canonical(rel)

    raise TypeError(
        "prepare_canonical_folder expected a DuckDB relation, a CSV/Parquet path, "
        "or a non-empty list of CSV/Parquet paths."
    )


def _remote_output_exists(
    folder_uri: str,
    *,
    con: duckdb.DuckDBPyConnection,
) -> bool:
    """Best-effort check for existing remote prepared artefacts."""
    candidate_paths = [
        join_remote_path(folder_uri, PREPARED_TERM_FREQUENCIES_FILENAME),
        join_remote_path(folder_uri, PREPARED_INVERTED_INDEX_FILENAME),
        join_remote_path(folder_uri, PREPARED_ADDRESSES_FILENAME),
        join_remote_path(folder_uri, f"{PREPARED_ADDRESSES_CHUNK_DIRNAME}/*.parquet"),
        join_remote_path(folder_uri, DISTRICT_ENDINGS_FILENAME),
        *(join_remote_path(folder_uri, name) for name in _MINHASH_FILES),
    ]

    for candidate_path in candidate_paths:
        try:
            con.read_parquet(candidate_path).limit(1).fetchall()
            return True
        except Exception as exc:
            _rollback_if_needed(con)
            if _is_permission_error(exc):
                raise PermissionError(
                    f"Cannot inspect remote output folder '{folder_uri}'. "
                    "Check object-store credentials and permissions. "
                    f"Underlying error: {exc}"
                ) from exc

    return False


def _is_permission_error(exc: Exception) -> bool:
    """Best-effort check for credential/permission access failures."""
    message = str(exc).lower()
    markers = [
        "access denied",
        "accessdenied",
        "forbidden",
        "http 403",
        "credential",
        "expiredtoken",
        "signaturedoesnotmatch",
        "permission",
        "unauthor",
        "unauthorizedssotoken",
        "sso session",
    ]
    return any(marker in message for marker in markers)


def _rollback_if_needed(con: duckdb.DuckDBPyConnection) -> None:
    """Best-effort rollback to clear aborted transaction state."""
    try:
        con.execute("ROLLBACK").fetchall()
    except Exception:
        # Ignore when there is no active transaction.
        pass


def _rehydrate_canonical_addresses(
    addresses: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Restore logical address columns from compact or legacy canonical Parquet."""
    addresses = _ensure_sub_premise_views(_ensure_clean_full_address_views(addresses))
    addresses = _rehydrate_compact_canonical_features(addresses)
    columns = addresses.columns
    if "address_tokens" in columns:
        addresses = addresses.select("* EXCLUDE (address_tokens)")
    if "exploding_unique_ids" not in columns and "unique_id" in columns:
        addresses = addresses.select("*, list_value(unique_id) AS exploding_unique_ids")
    columns = addresses.columns
    if isinstance(columns, list) and "sub_premise_location" not in columns:
        addresses = addresses.select("*, CAST(NULL AS VARCHAR) AS sub_premise_location")
        columns = addresses.columns
    numeric_token_views = [
        "list_extract(regexp_extract_all(array_to_string(numeric_tokens, ' '), "
        f"'\\d+'), {position}) AS numeric_token_{position}"
        for position in (2, 3)
        if f"numeric_token_{position}" not in columns
    ]
    if numeric_token_views and "numeric_tokens" in columns:
        addresses = addresses.select("*, " + ", ".join(numeric_token_views))
        columns = addresses.columns
    if "distinguishing_token_parts" in columns:
        view_expressions = _distinguishing_token_parts_view_expressions()
        missing_views = [
            expression
            for column, expression in view_expressions.items()
            if column not in columns
        ]
        projection = "* EXCLUDE (distinguishing_token_parts)"
        if missing_views:
            projection += ", " + ", ".join(missing_views)
        addresses = addresses.select(projection)
        columns = addresses.columns
    if (
        "distinguishing_lexical_tokens" not in columns
        and "distinguishing_adj_start_tokens" in columns
    ):
        addresses = addresses.select(f"*, {_distinguishing_lexical_tokens_expression()}")
    return addresses


def _rehydrate_compact_canonical_features(
    addresses: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    columns = set(addresses.columns)
    if "ukam_distinguishing_prefix_length" in columns:
        views = {
            "distinguishing_adj_start_tokens": (
                "list_slice(clean_full_address_tokens, 1, "
                "ukam_distinguishing_prefix_length)"
            ),
            "common_adj_start_tokens": (
                "list_slice(clean_full_address_tokens, "
                "ukam_distinguishing_prefix_length + 1, "
                "len(clean_full_address_tokens))"
            ),
        }
        projection = ["* EXCLUDE (ukam_distinguishing_prefix_length)"]
        projection.extend(
            f"{expr} AS {name}" for name, expr in views.items() if name not in columns
        )
        addresses = addresses.project(", ".join(projection))
    if "ukam_local_key_parts" in columns:
        addresses = addresses.project("""
            * EXCLUDE (ukam_local_key_parts),
            list_transform(ukam_local_key_parts, lambda part: struct_pack(
                pos := part.pos, kind := part.kind,
                key := CASE part.kind
                    WHEN 'word' THEN clean_full_address_tokens[part.pos]
                    WHEN 'phrase' THEN clean_full_address_tokens[part.pos] || ' '
                        || clean_full_address_tokens[part.pos + 1]
                    ELSE error('Invalid compact canonical local key kind')
                END,
                df_uprns := part.df_uprns, n_uprns := part.n_uprns
            )) AS local_key_index
        """)
    return addresses


def _canonical_storage_relation(
    addresses: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Store cleaned token text once, together with the metadata needed to reuse it."""
    columns = set(addresses.columns)
    if "clean_full_address_tokens" not in columns:
        raise ValueError("Canonical output must contain clean_full_address_tokens.")
    reserved = columns & {"ukam_distinguishing_prefix_length", "ukam_local_key_parts"}
    if reserved:
        raise ValueError(
            f"Canonical input contains reserved columns: {sorted(reserved)}."
        )

    excluded = ["clean_full_address"] if "clean_full_address" in columns else []
    compact = []
    if {"distinguishing_token_parts", "common_adj_start_tokens"} <= columns:
        excluded.extend(("distinguishing_token_parts", "common_adj_start_tokens"))
        compact.append(
            "len(distinguishing_token_parts)::UINTEGER "
            "AS ukam_distinguishing_prefix_length"
        )
    if "local_key_index" in columns:
        excluded.append("local_key_index")
        compact.append("""
            list_transform(local_key_index, lambda part: struct_pack(
                pos := part.pos, kind := part.kind,
                df_uprns := part.df_uprns, n_uprns := part.n_uprns
            )) AS ukam_local_key_parts
        """)
    if not excluded:
        return addresses
    return addresses.project(", ".join([f"* EXCLUDE ({', '.join(excluded)})", *compact]))


def _load_prepared_canonical_data_remote(
    folder_uri: str,
    con: duckdb.DuckDBPyConnection,
    canonical_address_filter: str | None,
    *,
    include_postcode_features: bool = True,
) -> _PreparedCanonical:
    """Load prepared canonical artefacts from a remote folder URI via DuckDB."""
    # A previous failed read on the same connection can leave DuckDB in an aborted
    # transaction state. Clear it before attempting fallback reads.
    _rollback_if_needed(con)

    tf_uri = join_remote_path(folder_uri, PREPARED_TERM_FREQUENCIES_FILENAME)
    idx_uri = join_remote_path(folder_uri, PREPARED_INVERTED_INDEX_FILENAME)
    roadlike_places_uri = join_remote_path(folder_uri, ROADLIKE_PLACES_FILENAME)
    district_endings_uri = join_remote_path(folder_uri, DISTRICT_ENDINGS_FILENAME)
    single_canonical_uri = join_remote_path(folder_uri, PREPARED_ADDRESSES_FILENAME)
    chunk_glob_uri = join_remote_path(
        folder_uri,
        f"{PREPARED_ADDRESSES_CHUNK_DIRNAME}/*.parquet",
    )
    single_dataset_glob_uri = join_remote_path(
        folder_uri,
        f"{PREPARED_ADDRESSES_FILENAME}/*.parquet",
    )

    try:
        term_frequencies = con.read_parquet(tf_uri)
        term_frequencies.limit(1).fetchall()
        inverted_index = con.read_parquet(idx_uri)
        inverted_index.limit(1).fetchall()
    except Exception as exc:
        _rollback_if_needed(con)
        if _is_permission_error(exc):
            raise PermissionError(
                f"Cannot access prepared canonical data at '{folder_uri}'. "
                "Check object-store credentials and permissions. "
                f"Underlying error: {exc}"
            ) from exc
        raise FileNotFoundError(
            f"Prepared canonical remote folder '{folder_uri}' is missing required "
            "files or is inaccessible. Expected: "
            f"{PREPARED_TERM_FREQUENCIES_FILENAME}, "
            f"{PREPARED_INVERTED_INDEX_FILENAME}. "
            f"Underlying error: {exc}"
        ) from exc

    addresses: duckdb.DuckDBPyRelation
    address_candidates = [
        chunk_glob_uri,
        single_canonical_uri,
        single_dataset_glob_uri,
    ]
    read_errors: list[Exception] = []
    for candidate_uri in address_candidates:
        try:
            addresses = con.read_parquet(candidate_uri)
            addresses.limit(1).fetchall()
            break
        except Exception as exc:
            read_errors.append(exc)
            _rollback_if_needed(con)
    else:
        permission_exc = next((e for e in read_errors if _is_permission_error(e)), None)
        if permission_exc is not None:
            raise PermissionError(
                f"Cannot access canonical addresses in '{folder_uri}'. "
                "Check object-store credentials and permissions. "
                f"Underlying error: {permission_exc}"
            ) from permission_exc

        last_error = read_errors[-1] if read_errors else RuntimeError("Unknown error")
        raise FileNotFoundError(
            f"Prepared canonical remote folder '{folder_uri}' is missing "
            "canonical addresses artefacts. Expected one of: "
            f"{PREPARED_ADDRESSES_FILENAME}, "
            f"{PREPARED_ADDRESSES_CHUNK_DIRNAME}/*.parquet, or "
            f"{PREPARED_ADDRESSES_FILENAME}/*.parquet. "
            f"Underlying error: {last_error}"
        ) from last_error

    addresses = _rehydrate_canonical_addresses(addresses)

    if canonical_address_filter is not None:
        addresses = addresses.filter(canonical_address_filter)

    if not include_postcode_features:
        return _PreparedCanonical(addresses, term_frequencies, inverted_index)

    roadlike_places: duckdb.DuckDBPyRelation | None = None
    try:
        roadlike_places = con.read_parquet(roadlike_places_uri)
        roadlike_places.limit(1).fetchall()
    except Exception as exc:
        _rollback_if_needed(con)
        if _is_permission_error(exc):
            raise PermissionError(
                f"Cannot access optional road catalogue at '{roadlike_places_uri}'. "
                "Check object-store credentials and permissions. "
                f"Underlying error: {exc}"
            ) from exc
        logger.debug(
            "Optional road catalogue not found at remote '%s'; road parsing disabled",
            folder_uri,
        )

    district_endings: duckdb.DuckDBPyRelation | None = None
    try:
        profile = con.read_parquet(district_endings_uri)
        profile.limit(1).fetchall()
        district_endings = profile
    except (FileNotFoundError, IOException) as exc:
        _rollback_if_needed(con)
        if _is_permission_error(exc):
            raise PermissionError(
                f"Cannot access optional district endings at '{district_endings_uri}'. "
                f"Check object-store credentials and permissions. Underlying error: {exc}"
            ) from exc
        if not isinstance(exc, FileNotFoundError) and not any(
            marker in str(exc).lower()
            for marker in ("no files found", "http 404", "nosuchkey")
        ):
            raise
        logger.debug("Optional district endings not found at '%s'", district_endings_uri)

    logger.debug("Loaded prepared canonical data from remote '%s'", folder_uri)

    return _PreparedCanonical(
        addresses=addresses,
        term_frequencies=term_frequencies,
        inverted_index=inverted_index,
        roadlike_places=roadlike_places,
        district_endings=district_endings,
    )


def _sha256_file(path: Path) -> str:
    """Return the hex SHA-256 digest of a file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()


def _clear_stale_artefacts(folder: Path) -> None:
    """Remove all known artefacts and temp files from a previous run."""
    for name in _MANAGED_FILES:
        p = folder / name
        if p.exists():
            if p.is_dir():
                shutil.rmtree(p)
            else:
                p.unlink()


def _chunk_file_name(chunk_index: int, total_chunks: int) -> str:
    return (
        "canonical_addresses_chunk_"
        f"{chunk_index + 1:0{CHUNK_FILE_INDEX_DIGITS}d}_"
        f"of_{total_chunks:0{CHUNK_FILE_INDEX_DIGITS}d}.parquet"
    )


def _validate_chunk_count(value: int, *, name: str) -> None:
    if value < 1:
        raise ValueError(f"{name} must be at least 1")
    if value > MAX_CHUNK_COUNT:
        raise ValueError(
            f"{name} must be at most {MAX_CHUNK_COUNT} "
            f"(supports {CHUNK_FILE_INDEX_DIGITS}-digit chunk numbering)."
        )


def _resolve_canonical_parquet_paths(folder: Path) -> list[Path]:
    """Resolve canonical addresses parquet paths for single-file or chunked layouts."""
    chunk_dir = folder / PREPARED_ADDRESSES_CHUNK_DIRNAME
    if chunk_dir.is_dir():
        chunk_paths = sorted(chunk_dir.glob("*.parquet"))
        if chunk_paths:
            return chunk_paths

    single_path = folder / PREPARED_ADDRESSES_FILENAME
    if single_path.exists():
        return [single_path]

    return []


def _build_manifest(
    *,
    created_with_duckdb_version: str,
    files_meta: dict[str, dict[str, object]],
    row_counts: dict[str, int],
    preparation_options: dict[str, object],
    minhash: dict[str, object],
    hybrid: dict[str, object] | None = None,
) -> dict[str, object]:
    """Build the manifest payload shared by local and remote writers."""
    from uk_address_matcher import __version__

    profile = _run_profile(preparation_options.get("preparation_mode", "medium"))
    indexes = _physical_indexes(profile)
    if profile.postcode_features:
        indexes.append(TRIGRAM_SINGLETON_DISTRICT_INDEX)
    physical_indexes = [
        {
            "name": strategy.name,
            "maximum_posting_size": strategy.maximum_posting_size,
            "key_generator": strategy.key_generator.name,
            "keys_sql_expr": strategy.keys_sql_expr,
        }
        for strategy in indexes
    ]
    return {
        "ukam_version": __version__,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "created_with_duckdb_version": created_with_duckdb_version,
        "row_counts": row_counts,
        "preparation_options": preparation_options,
        "inverted_index_portfolio": {
            "name": BASE_INDEX_PORTFOLIO.name,
            "physical_indexes": physical_indexes,
            "token_column": "clean_full_address_tokens",
            "posting_unit": "distinct_canonical_ids",
            "oversized_postings": "discard",
            "messy_lookup_strategies": [
                {
                    "name": strategy.name,
                    "source_key_generator": strategy.source_key_generator.name,
                    "source_keys_sql_expr": strategy.source_key_generator.keys_sql_expr,
                    "target_index": strategy.target_index.name,
                    "maximum_posting_size": strategy.maximum_posting_size,
                    "contributes_signature_evidence": (
                        strategy.contributes_signature_evidence
                    ),
                    "transformation_cost": strategy.transformation_cost,
                    "lookup_precedence": strategy.lookup_precedence,
                }
                for strategy in _messy_lookup_strategies(profile)
            ],
        },
        "minhash": minhash,
        "hybrid": hybrid,
        "files": files_meta,
    }


def prepare_canonical_folder(
    data: PrepareCanonicalInput,
    output_folder: str | Path,
    *,
    con: duckdb.DuckDBPyConnection,
    cleaning_num_chunks: int = 10,
    preparation_mode: RunMode = "medium",
    output_chunk_count: int = 1,
    derive_distinguishing_wrt_adjacent_records: bool = True,
    overwrite: bool = False,
    add_debug_features: bool = False,
    show_progress: ShowProgress = "auto",
) -> None:
    """Prepare canonical data and persist to a folder for later use.

    Performs address cleaning and tokenisation, term frequency computation,
    postcode-distinguishing name statistics, and index generation.
    Writes the following artefacts to `output_folder`:

    - `ukam_canonical_addresses.parquet` — cleaned and tokenised addresses,
      or `ukam_canonical_addresses_chunks/` containing globally ordered chunks.
    - `ukam_term_frequencies.parquet` — term frequency lookup table
    - `ukam_inverted_index.parquet` — inverted index for candidate retrieval
    - `roadlike_places.parquet` — catalogue of road phrases (medium and high)
    - `ukam_district_endings.parquet` — common ending tokens by postcode district
      (medium and high)
    - `ukam_minhash_index.parquet` and `ukam_minhash_words.parquet` — compact
      weighted MinHash and rare-word postings with their shared dictionary
      (medium and high)
    - `ukam_manifest.json` — provenance metadata (version, row counts, hashes)

    The prepared-data loader reconstructs adjacent tokens and local-key text
    from the compact canonical Parquet.

    Args:
        data: Raw canonical address data as a DuckDB relation, a CSV/Parquet
            path, or a non-empty list of CSV/Parquet paths.
        output_folder: Folder to write prepared artefacts to.
        con: DuckDB connection.
        preparation_mode: Feature and retrieval profile used to build the folder.
            Defaults to ``"medium"``, which builds character-band MinHash and a
            prefix index capped at 24 postings. ``"high"`` builds word MinHash
            and the full prefix index.
        cleaning_num_chunks: Number of processing chunks for cleaning and term
            frequency derivation, also used to batch postcode-local keys and road
            parsing. Postcode batches retain whole districts and road fallback
            groups, so small inputs can use fewer batches. Set to 1 for no chunking.
        output_chunk_count: Number of output chunks to write for canonical
            addresses. Set to 1 to write `ukam_canonical_addresses.parquet`.
            Set above 1 to write contiguous globally ordered chunks under
            `ukam_canonical_addresses_chunks/`.
        derive_distinguishing_wrt_adjacent_records: Whether to derive canonical
            leading tokens that distinguish suffix-similar nearby records.
        overwrite: Whether to overwrite existing files in the folder. When
            `True`, all known artefacts are removed before writing to ensure
            the folder ends up in a consistent state.
        add_debug_features: Retain additional canonical fields used for
            enriched result inspection and debugging, including the original
            uncleaned canonical address. Enabling this produces a larger
            prepared canonical addresses file and may increase preparation,
            loading and matching I/O; the exact increase depends on the
            canonical data and compression ratio.
        show_progress: ``"auto"`` renders live updates in a supported
            interactive terminal and otherwise logs stage boundaries.
            ``"stages"`` logs only stage boundaries; ``"off"`` suppresses
            progress output.

    Raises:
        FileExistsError: If the output folder already contains prepared files
            and `overwrite` is `False`.
    """
    _validate_chunk_count(cleaning_num_chunks, name="cleaning_num_chunks")
    profile = _run_profile(preparation_mode)
    with _CanonicalIntermediates(con) as storage:
        _prepare_canonical_folder(
            data,
            output_folder,
            con=con,
            num_of_chunks=cleaning_num_chunks,
            output_chunk_count=output_chunk_count,
            derive_distinguishing_wrt_adjacent_records=(
                derive_distinguishing_wrt_adjacent_records
            ),
            overwrite=overwrite,
            add_debug_features=add_debug_features,
            show_progress=show_progress,
            _storage=storage,
            profile=profile,
        )


def _prepare_canonical_folder(
    data: PrepareCanonicalInput,
    output_folder: str | Path,
    *,
    con: duckdb.DuckDBPyConnection,
    num_of_chunks: int,
    output_chunk_count: int,
    derive_distinguishing_wrt_adjacent_records: bool,
    overwrite: bool,
    add_debug_features: bool,
    show_progress: ShowProgress,
    _storage: _CanonicalIntermediates | None,
    profile: _RunProfile,
) -> None:
    from uk_address_matcher.cleaning.chunking_strategies import (
        _add_canonical_road_blocking_keys,
        _attach_canonical_features,
        _derive_postcode_features,
        _derive_term_frequencies_from_precleaned,
        _derive_word_minhash,
        clean_data_pre_term_frequencies,
        derive_inverted_index,
        prepare_data_for_matching,
    )

    output_is_remote = is_remote_folder_reference(output_folder)
    output_folder_uri = str(output_folder) if output_is_remote else None
    output_folder_path = None if output_is_remote else Path(output_folder)

    def artefact_path(name: str) -> str | Path:
        if output_folder_uri is not None:
            return join_remote_path(output_folder_uri, name)
        return Path(output_folder) / name

    progress_mode = resolve_progress_mode(show_progress)
    data = _coerce_prepare_input_to_relation(data, con=con)
    if _input_has_collation(con, data):
        _storage = None

    logger.info("Preparing canonical data from '%s'", _describe_prepare_input(data))
    logger.info("Writing prepared canonical artefacts to '%s'", output_folder)

    _validate_chunk_count(num_of_chunks, name="num_of_chunks")
    _validate_chunk_count(output_chunk_count, name="output_chunk_count")

    canonical_drop_columns = list(RECOMPUTABLE_DROP_COLUMNS)
    if not add_debug_features:
        canonical_drop_columns.extend(DEBUG_ONLY_CANONICAL_COLUMNS)
    canonical_drop_columns = tuple(canonical_drop_columns)

    if output_is_remote:
        assert output_folder_uri is not None
        if not overwrite and _remote_output_exists(output_folder_uri, con=con):
            raise FileExistsError(
                f"Output folder '{output_folder_uri}' already contains prepared "
                "files. Set overwrite=True to replace the managed artefacts."
            )
    else:
        assert output_folder_path is not None
        if output_folder_path.exists() and not overwrite:
            existing = [
                f
                for f in (
                    *REQUIRED_FILES,
                    DISTRICT_ENDINGS_FILENAME,
                    *_MINHASH_FILES,
                    _HYBRID_DIRNAME,
                )
                if (output_folder_path / f).exists()
            ]
            if _resolve_canonical_parquet_paths(output_folder_path):
                existing.append("canonical_addresses")
            if existing:
                raise FileExistsError(
                    f"Output folder '{output_folder_path}' already contains prepared "
                    f"files: {existing}. Set overwrite=True to replace them."
                )

        output_folder_path.mkdir(parents=True, exist_ok=True)

        if overwrite:
            _clear_stale_artefacts(output_folder_path)

    # Derive artefacts / cleaned canonical data for export
    logger.debug("Cleaning canonical addresses before term-frequency derivation")
    owned_chunks: dict[str, int] = {}
    preclean_drop_columns = (
        (
            "original_address_concat",
            "numeric_role_keys",
            "numeric_broad_roles",
            "address_tokens",
        )
        if not add_debug_features
        else ()
    )
    precleaned = clean_data_pre_term_frequencies(
        data,
        con=con,
        num_of_chunks=num_of_chunks,
        _drop_columns=preclean_drop_columns,
        _owned_chunks=owned_chunks,
        show_progress=progress_mode,
        _storage=_storage,
    )
    logger.debug("Deriving term frequencies from pre-cleaned canonical data")
    tf_table = _derive_term_frequencies_from_precleaned(precleaned, con)

    logger.debug("Applying term frequencies to canonical addresses")
    df_clean = prepare_data_for_matching(
        precleaned,
        con=con,
        num_of_chunks=num_of_chunks,
        term_frequency_lookup=tf_table,
        derive_distinguishing_wrt_adjacent_records=(
            derive_distinguishing_wrt_adjacent_records
        ),
        dataset_role="canonical",
        _precleaned_addresses=True,
        _drop_columns=canonical_drop_columns,
        _owned_chunks=owned_chunks,
        _profile=profile,
        show_progress=progress_mode,
        _storage=_storage,
    )
    pre_artefact_drop_columns = tuple(
        column for column in canonical_drop_columns if column in df_clean.columns
    )
    if pre_artefact_drop_columns:
        df_clean = df_clean.select(f"* EXCLUDE ({', '.join(pre_artefact_drop_columns)})")
    logger.debug("Building inverted index")
    inverted_index = derive_inverted_index(
        df_clean,
        con=con,
        num_of_chunks=num_of_chunks,
        strategies=_physical_indexes(profile),
        show_progress=progress_mode,
        _storage=_storage,
    )
    base_inverted_index_rows = inverted_index.count("*").fetchall()[0][0]
    minhash_files: list[tuple[str, str | Path, list[str], int]] = []
    minhash = {}
    if profile.minhash_bands:
        logger.info("Building canonical R07+R15 MinHash sidecar")
        with _derive_word_minhash(
            df_clean,
            con,
            num_of_chunks=num_of_chunks,
            native_storage=_storage is None,
            config=_minhash_config(profile),
        ) as (words, postings, minhash):
            minhash = minhash | {
                "dictionary_file": PREPARED_MINHASH_WORDS_FILENAME,
                "index_file": PREPARED_MINHASH_INDEX_FILENAME,
            }
            for name, relation, settings in (
                (
                    PREPARED_MINHASH_WORDS_FILENAME,
                    words,
                    _ParquetArtefactSettings(compression_level=9, order_by=("word_id",)),
                ),
                (
                    PREPARED_MINHASH_INDEX_FILENAME,
                    postings,
                    _MINHASH_INDEX_PARQUET_SETTINGS,
                ),
            ):
                path = artefact_path(name)
                _write_parquet_artefact(con, relation, path, settings=settings)
                minhash_files.append(
                    (name, path, relation.columns, relation.count("*").fetchall()[0][0])
                )
    roadlike_places = district_endings = None
    if profile.postcode_features:
        (
            roadlike_places,
            local_features,
            updated_inverted_index,
            district_endings,
        ) = _derive_postcode_features(
            df_clean,
            con,
            include_local_keys=True,
            singleton_trigram_index=inverted_index,
            num_of_chunks=num_of_chunks,
            show_progress=progress_mode,
            _storage=_storage,
        )
        if updated_inverted_index is not None:
            inverted_index = updated_inverted_index
        road_features = _add_canonical_road_blocking_keys(
            df_clean,
            con,
            num_of_chunks=num_of_chunks,
            roadlike_places=roadlike_places,
            _stored_unique_address_ids=True,
            _storage=_storage,
        )
        df_clean = _attach_canonical_features(
            df_clean,
            con,
            local_features.alias,
            road_features=road_features,
            _storage=_storage,
        )
    canonical_output_relation = df_clean
    canonical_storage_relation = _canonical_storage_relation(canonical_output_relation)
    canonical_storage_columns = [
        column
        for column in canonical_storage_relation.columns
        if column not in canonical_drop_columns
    ]
    addr_count = df_clean.count("*").fetchall()[0][0]

    # Write parquet files
    tf_path = artefact_path(PREPARED_TERM_FREQUENCIES_FILENAME)
    idx_path = artefact_path(PREPARED_INVERTED_INDEX_FILENAME)
    roadlike_places_path = artefact_path(ROADLIKE_PLACES_FILENAME)
    district_endings_path = artefact_path(DISTRICT_ENDINGS_FILENAME)

    _write_parquet_artefact(con, tf_table, tf_path)
    _write_parquet_artefact(
        con,
        inverted_index,
        idx_path,
        settings=_INVERTED_INDEX_PARQUET_SETTINGS,
    )
    if roadlike_places is not None:
        _write_parquet_artefact(con, roadlike_places, roadlike_places_path)
    if district_endings is not None:
        _write_parquet_artefact(con, district_endings, district_endings_path)

    canonical_paths: list[str | Path]
    chunk_output_location: str | Path | None = None
    if output_chunk_count == 1:
        addr_path = artefact_path(PREPARED_ADDRESSES_FILENAME)
        _write_parquet_artefact(
            con,
            canonical_storage_relation,
            addr_path,
            settings=_CANONICAL_PARQUET_SETTINGS,
            drop_columns=canonical_drop_columns,
        )
        canonical_paths = [addr_path]
    else:
        chunk_dir = artefact_path(PREPARED_ADDRESSES_CHUNK_DIRNAME)
        chunk_output_location = chunk_dir
        if not output_is_remote:
            Path(chunk_dir).mkdir(parents=True, exist_ok=True)

        output_chunk_size = (addr_count + output_chunk_count - 1) // output_chunk_count
        canonical_paths = []
        for chunk_index in range(output_chunk_count):
            first_id = chunk_index * output_chunk_size + 1
            last_id = min(
                (chunk_index + 1) * output_chunk_size,
                addr_count,
            )
            chunk_query = con.sql(f"""
                SELECT *
                FROM ({canonical_storage_relation.sql_query()}) AS canonical
                WHERE canonical.ukam_address_id BETWEEN {first_id} AND {last_id}
            """)
            filename = _chunk_file_name(chunk_index, output_chunk_count)
            chunk_path = artefact_path(f"{PREPARED_ADDRESSES_CHUNK_DIRNAME}/{filename}")
            _write_parquet_artefact(
                con,
                chunk_query,
                chunk_path,
                settings=_CANONICAL_PARQUET_SETTINGS,
                drop_columns=canonical_drop_columns,
            )
            chunk_count = last_id - first_id + 1
            canonical_paths.append(chunk_path)
            logger.debug(
                "Wrote canonical output chunk %d/%d to '%s' (%d rows)",
                chunk_index + 1,
                output_chunk_count,
                chunk_path,
                chunk_count,
            )

    # Compute row counts once (avoids repeated full scans)
    tf_count = tf_table.count("*").fetchall()[0][0]
    idx_count = inverted_index.count("*").fetchall()[0][0]

    logger.debug(
        "Wrote artefacts to '%s': %d addresses, %d term frequencies, %d index rows",
        output_folder,
        addr_count,
        tf_count,
        idx_count,
    )

    if output_chunk_count > 1:
        logger.debug(
            "Wrote %d canonical output chunks to '%s'",
            output_chunk_count,
            chunk_output_location,
        )

    artefact_columns: dict[str, list[str]] = {
        PREPARED_TERM_FREQUENCIES_FILENAME: tf_table.columns,
        PREPARED_INVERTED_INDEX_FILENAME: inverted_index.columns,
    }
    if roadlike_places is not None:
        artefact_columns[ROADLIKE_PLACES_FILENAME] = roadlike_places.columns
    for canonical_path in canonical_paths:
        relative_name = (
            relative_remote_path(output_folder_uri, str(canonical_path))
            if output_is_remote
            else str(Path(canonical_path).relative_to(output_folder_path))
        )
        artefact_columns[relative_name] = [
            c for c in canonical_storage_columns if c not in canonical_drop_columns
        ]

    manifest_row_counts = {
        "canonical_addresses": addr_count,
        "term_frequencies": tf_count,
        "inverted_index": idx_count,
        "canonical_output_chunks": output_chunk_count,
    }
    preparation_options = {"add_debug_features": add_debug_features, **profile.manifest}
    artefact_paths: list[str | Path] = [
        *canonical_paths,
        tf_path,
        idx_path,
    ]
    if district_endings is not None:
        artefact_paths.append(district_endings_path)
        artefact_columns[DISTRICT_ENDINGS_FILENAME] = district_endings.columns
        manifest_row_counts["district_endings"] = district_endings.count("*").fetchall()[
            0
        ][0]
        manifest_row_counts[TRIGRAM_SINGLETON_DISTRICT_INDEX.name] = (
            idx_count - base_inverted_index_rows
        )
    for (name, path, columns, count), metric in zip(
        minhash_files, ("minhash_words", "minhash_index")
    ):
        artefact_paths.append(path)
        artefact_columns[name] = columns
        manifest_row_counts[metric] = count
    if roadlike_places is not None:
        roadlike_count = roadlike_places.count("*").fetchall()[0][0]
        manifest_row_counts["roadlike_places"] = roadlike_count
        artefact_paths.append(roadlike_places_path)
    hybrid = None
    if profile.hybrid_retrieval:
        logger.info("Building canonical character retrieval indexes (%s)", profile.mode)
        hybrid, hybrid_paths = _write_hybrid_components(
            con,
            [str(path) for path in canonical_paths],
            output_folder_uri if output_is_remote else output_folder_path,
            include_prefix=profile.hybrid_prefix,
            config=_profile_hybrid_config(profile),
        )
        artefact_paths.extend(hybrid_paths)

    if output_is_remote:
        _write_manifest_remote(
            output_folder_uri,
            con=con,
            artefact_paths=[str(path) for path in artefact_paths],
            artefact_columns=artefact_columns,
            row_counts=manifest_row_counts,
            preparation_options=preparation_options,
            minhash=minhash,
            hybrid=hybrid,
        )
    else:
        _write_manifest_local(
            output_folder_path,
            con=con,
            artefact_paths=[Path(path) for path in artefact_paths],
            artefact_columns=artefact_columns,
            row_counts=manifest_row_counts,
            preparation_options=preparation_options,
            minhash=minhash,
            hybrid=hybrid,
        )

    logger.info("Prepared canonical artefacts written to '%s'", output_folder)


def _write_manifest_local(
    folder: Path,
    *,
    con: duckdb.DuckDBPyConnection,
    artefact_paths: list[Path],
    artefact_columns: dict[str, list[str]],
    row_counts: dict[str, int],
    preparation_options: dict[str, object],
    minhash: dict[str, object],
    hybrid: dict[str, object] | None = None,
) -> None:
    """Write a JSON manifest recording provenance information.

    The manifest is written atomically via a temp file to guard against
    truncation if the process is interrupted.
    """
    import duckdb as _duckdb

    files_meta = {}
    for p in artefact_paths:
        name = str(p.relative_to(folder))
        stat = p.stat()
        files_meta[name] = {
            "size_bytes": stat.st_size,
            "sha256": _sha256_file(p),
            "columns": artefact_columns.get(name, []),
        }

    manifest = _build_manifest(
        created_with_duckdb_version=_duckdb.__version__,
        files_meta=files_meta,
        row_counts=row_counts,
        preparation_options=preparation_options,
        minhash=minhash,
        hybrid=hybrid,
    )

    # Atomic write: write to a temp file then replace
    tmp = folder / f"{MANIFEST_FILENAME}.tmp"
    tmp.write_text(json.dumps(manifest, indent=2))
    tmp.replace(folder / MANIFEST_FILENAME)

    logger.debug("Manifest written to '%s'", folder / MANIFEST_FILENAME)


def _write_manifest_remote(
    folder_uri: str,
    *,
    con: duckdb.DuckDBPyConnection,
    artefact_paths: list[str],
    artefact_columns: dict[str, list[str]],
    row_counts: dict[str, int],
    preparation_options: dict[str, object],
    minhash: dict[str, object],
    hybrid: dict[str, object] | None = None,
) -> None:
    """Write a JSON manifest to a remote folder via DuckDB COPY."""
    import duckdb as _duckdb

    files_meta = {}
    for path in artefact_paths:
        name = relative_remote_path(folder_uri, path)
        files_meta[name] = {
            "size_bytes": None,
            "sha256": None,
            "columns": artefact_columns.get(name, []),
        }

    manifest = _build_manifest(
        created_with_duckdb_version=_duckdb.__version__,
        files_meta=files_meta,
        row_counts=row_counts,
        preparation_options=preparation_options,
        minhash=minhash,
        hybrid=hybrid,
    )

    manifest_table = f"__ukam_manifest_{uuid4().hex}"
    manifest_uri = join_remote_path(folder_uri, MANIFEST_FILENAME)
    escaped_manifest_uri = _escape_sql_string(manifest_uri)
    con.execute(
        (
            f"CREATE TEMP TABLE {manifest_table} AS "
            "SELECT ? AS ukam_version, ? AS created_at, "
            "? AS created_with_duckdb_version, "
            "?::JSON AS row_counts, ?::JSON AS preparation_options, "
            "?::JSON AS inverted_index_portfolio, ?::JSON AS files, ?::JSON AS minhash, "
            "?::JSON AS hybrid"
        ),
        [
            manifest["ukam_version"],
            manifest["created_at"],
            manifest["created_with_duckdb_version"],
            json.dumps(manifest["row_counts"]),
            json.dumps(manifest["preparation_options"]),
            json.dumps(manifest["inverted_index_portfolio"]),
            json.dumps(manifest["files"]),
            json.dumps(manifest["minhash"]),
            json.dumps(manifest["hybrid"]),
        ],
    ).fetchall()
    try:
        con.execute(
            f"COPY {manifest_table} TO '{escaped_manifest_uri}' "
            "(FORMAT JSON, ARRAY false)"
        ).fetchall()
    finally:
        con.execute(f"DROP TABLE IF EXISTS {manifest_table}").fetchall()

    logger.debug("Manifest written to '%s'", manifest_uri)


def _check_manifest(folder: Path) -> None:
    """Check manifest for version mismatches and file integrity.

    Warns if:
    - The manifest file is missing entirely.
    - The recorded `ukam_version` differs from the running package.
    - Any artefact file size does not match the manifest.
    """
    manifest_path = folder / MANIFEST_FILENAME
    if not manifest_path.exists():
        warnings.warn(
            f"No manifest file found in '{folder}'. The prepared data may "
            f"be incomplete or was created by an older version of "
            f"uk_address_matcher. Consider re-running "
            f"prepare_canonical_folder() to regenerate.",
            stacklevel=3,
        )
        return

    from uk_address_matcher import __version__

    try:
        manifest = json.loads(manifest_path.read_text())
    except (json.JSONDecodeError, OSError):
        warnings.warn(
            f"Could not read manifest in '{folder}'. "
            f"Consider re-running prepare_canonical_folder().",
            stacklevel=3,
        )
        return

    prepared_version = manifest.get("ukam_version")
    if prepared_version and prepared_version != __version__:
        warnings.warn(
            f"Prepared canonical data was created with uk_address_matcher "
            f"v{prepared_version}, but you are running v{__version__}. "
            f"Consider re-running prepare_canonical_folder() "
            f"if you encounter unexpected results.",
            stacklevel=3,
        )

    # Check file sizes match recorded values
    files_meta = manifest.get("files", {})
    for name, meta in files_meta.items():
        p = folder / name
        if p.exists() and "size_bytes" in meta:
            actual_size = p.stat().st_size
            if actual_size != meta["size_bytes"]:
                warnings.warn(
                    f"Artefact '{name}' has size {actual_size} bytes but the "
                    f"manifest records {meta['size_bytes']} bytes. The file "
                    f"may have been modified. Consider re-running "
                    f"prepare_canonical_folder().",
                    stacklevel=3,
                )


def _validate_prepared_folder(
    folder: str | Path,
    con: duckdb.DuckDBPyConnection,
) -> _PreparedFolderLayout:
    """Validate that a folder contains readable prepared Parquet files."""
    folder = Path(folder)

    if not folder.is_dir():
        raise FileNotFoundError(
            f"Canonical data folder not found: '{folder}'. "
            "Ensure the path points to a folder created by "
            "prepare_canonical_folder()."
        )

    missing = [f for f in REQUIRED_FILES if not (folder / f).exists()]
    if missing:
        raise FileNotFoundError(
            f"Prepared canonical folder '{folder}' is missing required files: "
            f"{missing}. Expected: ukam_canonical_addresses.parquet, "
            "ukam_term_frequencies.parquet, ukam_inverted_index.parquet. "
            "Re-run prepare_canonical_folder() to regenerate."
        )

    canonical_paths = _resolve_canonical_parquet_paths(folder)
    if not canonical_paths:
        raise FileNotFoundError(
            f"Prepared canonical folder '{folder}' is missing canonical addresses "
            "artefacts. Expected either ukam_canonical_addresses.parquet or "
            "parquet chunks in ukam_canonical_addresses_chunks/. Re-run "
            "prepare_canonical_folder() to regenerate."
        )

    # Verify each file is a readable Parquet file
    required_paths = [folder / f for f in REQUIRED_FILES]
    optional_paths = [
        folder / f
        for f in (ROADLIKE_PLACES_FILENAME, DISTRICT_ENDINGS_FILENAME)
        if (folder / f).exists()
    ]
    for path in [*canonical_paths, *required_paths, *optional_paths]:
        relative_name = str(path.relative_to(folder))
        try:
            con.read_parquet(str(path)).limit(1).fetchall()
        except Exception as exc:
            raise FileNotFoundError(
                f"Artefact '{relative_name}' in '{folder}' exists but is not a valid "
                f"Parquet file: {exc}. Re-run prepare_canonical_folder() "
                f"to regenerate."
            ) from exc

    return _PreparedFolderLayout(folder=folder, canonical_paths=canonical_paths)


def load_prepared_canonical_data(
    folder: str | Path,
    con: duckdb.DuckDBPyConnection,
    canonical_address_filter: str | None = None,
    *,
    _include_postcode_features: bool = True,
) -> _PreparedCanonical:
    """Load prepared canonical artefacts from a folder.

    Args:
        folder: Path to the prepared canonical data folder.
        con: DuckDB connection.
        canonical_address_filter: Optional DuckDB SQL filter expression
            applied to the loaded canonical addresses relation.

    Returns:
        A `_PreparedCanonical` containing `addresses`, `term_frequencies`,
        and `inverted_index` relations, plus optional road and district profiles.
    """
    if is_remote_folder_reference(folder):
        return _load_prepared_canonical_data_remote(
            folder,
            con=con,
            canonical_address_filter=canonical_address_filter,
            include_postcode_features=_include_postcode_features,
        )

    layout = _validate_prepared_folder(folder, con=con)
    _check_manifest(layout.folder)

    addresses = con.read_parquet([str(path) for path in layout.canonical_paths])
    term_frequencies = con.read_parquet(
        str(layout.folder / PREPARED_TERM_FREQUENCIES_FILENAME)
    )
    inverted_index = con.read_parquet(
        str(layout.folder / PREPARED_INVERTED_INDEX_FILENAME)
    )
    # TODO(ThomasHepworth): remove in 2.0; support old bundles without the catalogue.
    roadlike_places_path = layout.folder / ROADLIKE_PLACES_FILENAME
    roadlike_places = (
        con.read_parquet(str(roadlike_places_path))
        if _include_postcode_features and roadlike_places_path.exists()
        else None
    )
    district_endings_path = layout.folder / DISTRICT_ENDINGS_FILENAME
    district_endings = (
        con.read_parquet(str(district_endings_path))
        if _include_postcode_features and district_endings_path.exists()
        else None
    )

    addresses = _rehydrate_canonical_addresses(addresses)

    if canonical_address_filter is not None:
        addresses = addresses.filter(canonical_address_filter)

    logger.debug("Loaded prepared canonical data from '%s'", layout.folder)

    return _PreparedCanonical(
        addresses=addresses,
        term_frequencies=term_frequencies,
        inverted_index=inverted_index,
        roadlike_places=roadlike_places,
        district_endings=district_endings,
    )


def _read_preparation_options(
    folder: str | Path, con: duckdb.DuckDBPyConnection
) -> dict[str, object]:
    if is_remote_folder_reference(folder):
        path = join_remote_path(str(folder), MANIFEST_FILENAME)
        try:
            manifest = con.read_json(path)
            if "preparation_options" not in manifest.columns:
                return {}
            options = json.loads(
                manifest.select(
                    "coalesce(to_json(preparation_options), '{}')"
                ).fetchall()[0][0]
            )
        except (FileNotFoundError, IOException) as exc:
            _rollback_if_needed(con)
            if not isinstance(exc, FileNotFoundError) and not any(
                marker in str(exc).lower()
                for marker in ("no files found", "http 404", "nosuchkey")
            ):
                raise
            return {}
    else:
        path = Path(folder) / MANIFEST_FILENAME
        if not path.exists():
            return {}
        options = json.loads(path.read_text()).get("preparation_options", {})
    if not isinstance(options, dict):
        raise ValueError("Invalid canonical preparation options; rebuild the folder.")
    return options


def _load_word_minhash_sidecar(
    folder: str | Path,
    con: duckdb.DuckDBPyConnection,
    *,
    config: _WordMinHashConfig = _WORD_MINHASH_CONFIG,
    validate_snapshot: bool = False,
) -> _WordMinHash:
    """Load and validate the optional v2 MinHash sidecar for a prepared folder."""
    if is_remote_folder_reference(folder):
        manifest_path = join_remote_path(str(folder), MANIFEST_FILENAME)
        # The remote manifest writer emits a single JSON record.
        manifest = json.loads(
            con.read_json(manifest_path).select("to_json(minhash)").fetchall()[0][0]
        )
        word_path = join_remote_path(str(folder), PREPARED_MINHASH_WORDS_FILENAME)
        index_path = join_remote_path(str(folder), PREPARED_MINHASH_INDEX_FILENAME)
    else:
        folder = Path(folder)
        prepared_manifest = json.loads((folder / MANIFEST_FILENAME).read_text())
        if not isinstance(prepared_manifest, dict):
            raise ValueError("Invalid prepared manifest; rebuild the prepared folder.")
        manifest = prepared_manifest.get("minhash", {})
        word_path = str(folder / PREPARED_MINHASH_WORDS_FILENAME)
        index_path = str(folder / PREPARED_MINHASH_INDEX_FILENAME)
        row_counts = prepared_manifest.get("row_counts")
        artefacts = prepared_manifest.get("files")
        if validate_snapshot and (
            not isinstance(manifest, dict)
            or not isinstance(row_counts, dict)
            or not isinstance(artefacts, dict)
            or manifest.get("canonical_aliases") != row_counts.get("canonical_addresses")
            or any(
                not isinstance(artefacts.get(name), dict)
                or artefacts[name].get("sha256") != _sha256_file(folder / name)
                for name in _MINHASH_FILES
            )
        ):
            raise ValueError("The v2 word files do not match the prepared snapshot.")

    if not isinstance(manifest, dict):
        raise ValueError("Invalid MinHash manifest; rebuild the prepared folder.")
    expected = config.manifest
    compatibility_fields = (
        "format_version",
        "representation",
        "hash",
        "seed",
        "weighted_bands",
        "rows_per_band",
        "weighting",
        "weight_document_frequency",
        "rare_band",
        "rare_document_frequency",
        "rare_min_document_frequency",
        "maximum_posting_size",
    )
    bits = manifest.get("word_id_bits")
    if (
        any(manifest.get(key) != expected[key] for key in compatibility_fields)
        or manifest.get("hash_fingerprint") != _hash_fingerprint(con, config)
        or not isinstance(bits, int)
        or not 1 <= bits <= 32
    ):
        raise ValueError(
            "Incompatible MinHash sidecar; re-run prepare_canonical_folder() "
            "with the current UKAM and DuckDB versions."
        )
    try:
        words = con.read_parquet(word_path)
        postings = con.read_parquet(index_path)
    except DuckDBError as exc:
        raise ValueError(
            "MinHash files are missing; re-run prepare_canonical_folder(..., "
            "preparation_mode='medium', overwrite=True) or use run_mode='low'."
        ) from exc
    if not {"word", "word_id", "df", "uprn_df"}.issubset(words.columns) or not {
        "key",
        "band_mask",
        "unique_ids",
    }.issubset(postings.columns):
        raise ValueError("Invalid MinHash sidecar schema; rebuild the prepared folder.")
    return _WordMinHash(words, postings, bits, config)


_HYBRID_PROPERTY_COLUMNS = {"dictionary": ["g", "v"], "prefix": ["ids", "ks"]}


def _read_manifest(folder: str | Path, con: duckdb.DuckDBPyConnection) -> dict:
    if is_remote_folder_reference(folder):
        path = join_remote_path(str(folder), MANIFEST_FILENAME)
        text = con.sql(
            f"SELECT content FROM read_text('{_escape_sql_string(path)}')"
        ).fetchall()[0][0]
    else:
        text = (Path(folder) / MANIFEST_FILENAME).read_text(encoding="utf-8")
    manifest = json.loads(text)
    if not isinstance(manifest, dict):
        raise ValueError("Invalid prepared manifest; rebuild the prepared folder.")
    return manifest


def _hybrid_identity(con: duckdb.DuckDBPyConnection, property_type: str) -> dict:
    config = _HYBRID_CONFIG
    return {
        "policy_id": _HYBRID_RETRIEVAL_POLICY,
        "property_type": property_type,
        "hash_fingerprint": _hybrid_fingerprint(con, config),
        "query_policy": config.query_policy,
    }


def _reusable_hybrid_components(
    con: duckdb.DuckDBPyConnection,
    block: object,
    property_type: str,
    config: _HybridConfig = _HYBRID_CONFIG,
) -> set[str]:
    """Return stored components whose semantic policy still matches."""
    if not isinstance(block, dict):
        return set()
    identity = _hybrid_identity(con, property_type)
    if any(
        block.get(key) != identity[key] for key in ("property_type", "hash_fingerprint")
    ):
        return set()
    stored = block.get("components")
    if not isinstance(stored, dict):
        return set()

    def covers(name: str, policy: dict[str, object]) -> bool:
        found = stored.get(name)
        found = found.get("policy") if isinstance(found, dict) else None
        if not isinstance(found, dict):
            return False
        # Lookups cap a larger stored prefix to reproduce a tighter build exactly.
        if name == "prefix" and isinstance(found.get("cap"), int):
            return (
                found["cap"] >= policy["cap"] and found | {"cap": policy["cap"]} == policy
            )
        return found == policy

    reusable = {
        name for name, policy in config.components.items() if covers(name, policy)
    }
    # A new dictionary changes every band key, so bands cannot outlive it.
    if "dictionary" not in reusable:
        reusable.discard("bands")
    return reusable


def _hybrid_paths(folder: str | Path, block: dict, component: str) -> list[str]:
    directory = block["directory"]
    names = sorted(block["components"][component]["files"])
    if is_remote_folder_reference(folder):
        return [join_remote_path(str(folder), f"{directory}/{name}") for name in names]
    return [str(Path(folder) / directory / name) for name in names]


def _write_hybrid_components(
    con: duckdb.DuckDBPyConnection,
    canonical: duckdb.DuckDBPyRelation | list[str],
    folder: str | Path,
    *,
    include_prefix: bool = True,
    config: _HybridConfig = _HYBRID_CONFIG,
    existing: dict | None = None,
    batch_size: int | None = None,
    shard_size: int | None = None,
) -> tuple[dict[str, object], list[str | Path]]:
    """Stage hybrid components in a new versioned directory, reusing valid ones.

    The caller publishes the returned manifest block after every file is in place.
    """
    remote = is_remote_folder_reference(folder)
    if isinstance(canonical, list):
        canonical = con.read_parquet(canonical)
    property_type = str(canonical.select("unique_id").types[0])
    required = _HYBRID_COMPONENTS if include_prefix else _BANDS_COMPONENTS
    reusable = set()
    if existing is not None and not remote:
        reusable = _reusable_hybrid_components(
            con, existing, property_type, config
        ).intersection(required)
    missing = tuple(name for name in required if name not in reusable)
    directory = (
        f"{_HYBRID_DIRNAME}/{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid4().hex[:8]}"
    )
    components: dict[str, dict[str, object]] = {}
    with _scratch_directory() as staging:
        built = staging / "built"
        scratch = staging / "scratch"
        built.mkdir()
        scratch.mkdir()
        old_files = {}
        if reusable:
            assert existing is not None
            for name in reusable:
                components[name] = existing["components"][name]
                old_files |= {
                    file: Path(path)
                    for file, path in zip(
                        sorted(existing["components"][name]["files"]),
                        _hybrid_paths(folder, existing, name),
                    )
                }
        dictionary = old_files.get(_DICTIONARY_FILENAME)
        build = {}
        if missing:
            build = _build_hybrid_index(
                con,
                canonical,
                built,
                scratch,
                config=config,
                components=missing,
                dictionary=dictionary,
                batch_size=batch_size,
                shard_size=shard_size,
            )
            policies = config.components
            for name, report in build.pop("components").items():
                components[name] = report | {"policy": policies[name]}
        aliases, properties = canonical.aggregate(
            "count(*), count(DISTINCT unique_id)"
        ).fetchall()[0]
        block = _hybrid_identity(con, property_type) | {
            "directory": directory,
            "aliases": aliases,
            "properties": properties,
            "reused_components": sorted(reusable),
            "build": build.get("build", {}),
            "components": components,
        }
        paths: list[str | Path] = []
        if remote:
            for path in sorted(built.glob("*.parquet")):
                target = join_remote_path(str(folder), f"{directory}/{path.name}")
                level = 9 if path.name == _DICTIONARY_FILENAME else 3
                con.execute(
                    f"COPY (FROM read_parquet('{_escape_sql_string(str(path))}')) "
                    f"TO '{_escape_sql_string(target)}' (FORMAT PARQUET, "
                    f"COMPRESSION ZSTD, COMPRESSION_LEVEL {level})"
                ).fetchall()
                paths.append(target)
        else:
            target = Path(folder) / directory
            target.mkdir(parents=True)
            try:
                for name, source in old_files.items():
                    shutil.copyfile(source, target / name)
                for path in built.glob("*.parquet"):
                    shutil.move(path, target / path.name)
            except BaseException:
                shutil.rmtree(target, ignore_errors=True)
                raise
            paths = sorted(target.glob("*.parquet"))
    return block, paths


def _add_hybrid_components(
    folder: str | Path,
    con: duckdb.DuckDBPyConnection,
    *,
    batch_size: int | None = None,
    shard_size: int | None = None,
) -> dict[str, object]:
    """Add or refresh hybrid components in an existing local prepared folder.

    Compatible components are reused, the manifest is published last and the
    previous component version is kept for rollback.
    """
    if is_remote_folder_reference(folder):
        raise ValueError("Re-run prepare_canonical_folder() for remote folders.")
    folder = Path(folder)
    manifest = _read_manifest(folder, con)
    existing = manifest.get("hybrid")
    canonical = load_prepared_canonical_data(folder, con).addresses
    property_type = str(canonical.select("unique_id").types[0])
    if isinstance(existing, dict) and set(_HYBRID_COMPONENTS) <= (
        _reusable_hybrid_components(con, existing, property_type)
    ):
        _load_hybrid_sidecar(folder, con)
        return existing
    block, paths = _write_hybrid_components(
        con,
        canonical,
        folder,
        existing=existing if isinstance(existing, dict) else None,
        batch_size=batch_size,
        shard_size=shard_size,
    )
    tmp = folder / f"{MANIFEST_FILENAME}.tmp"
    try:
        canonical_files = {}
        for path in _resolve_canonical_parquet_paths(folder):
            name = str(path.relative_to(folder))
            meta = manifest.get("files", {}).get(name)
            canonical_files[name] = (
                meta.get("sha256") if isinstance(meta, dict) else None
            ) or _sha256_file(path)
        files = {
            name: meta
            for name, meta in manifest.get("files", {}).items()
            if not name.startswith(f"{_HYBRID_DIRNAME}/")
        }
        for path in paths:
            path = Path(path)
            files[str(path.relative_to(folder))] = {
                "size_bytes": path.stat().st_size,
                "sha256": _sha256_file(path),
                "columns": [],
            }
        for name, sha in canonical_files.items():
            meta = files.get(name) if isinstance(files.get(name), dict) else {}
            files[name] = meta | {
                "size_bytes": (folder / name).stat().st_size,
                "sha256": sha,
            }
        block["snapshot_sha256"] = canonical_files
        manifest |= {"hybrid": block, "files": files}
        tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        tmp.replace(folder / MANIFEST_FILENAME)
    except BaseException:
        # Unpublished versions are unreachable, so remove them with the temp manifest.
        tmp.unlink(missing_ok=True)
        shutil.rmtree(folder / str(block["directory"]), ignore_errors=True)
        raise
    keep = {block["directory"]}
    if isinstance(existing, dict) and isinstance(existing.get("directory"), str):
        keep.add(existing["directory"])
    for version in (folder / _HYBRID_DIRNAME).iterdir():
        if f"{_HYBRID_DIRNAME}/{version.name}" not in keep:
            shutil.rmtree(version)
    _load_hybrid_sidecar(folder, con)
    return block


def _missing_hybrid(
    folder: str | Path, detail: str, *, include_prefix: bool, config: _HybridConfig
) -> ValueError:
    full = include_prefix and config.prefix_cap >= _HYBRID_CONFIG.prefix_cap
    mode = "high" if full else "medium"
    return ValueError(
        f"Character retrieval needs prepared components in '{folder}', but they are "
        f"{detail}. Re-run prepare_canonical_folder(..., preparation_mode='{mode}', "
        "overwrite=True), "
        "or use run_mode='low'."
    )


def _load_hybrid_sidecar(
    folder: str | Path,
    con: duckdb.DuckDBPyConnection,
    *,
    include_prefix: bool = True,
    config: _HybridConfig = _HYBRID_CONFIG,
) -> _HybridSidecar:
    """Load and validate the hybrid components recorded in a prepared manifest."""
    try:
        manifest = _read_manifest(folder, con)
    except (OSError, DuckDBError, ValueError) as exc:
        raise _missing_hybrid(
            folder, "unreadable", include_prefix=include_prefix, config=config
        ) from exc
    block = manifest.get("hybrid")
    if not isinstance(block, dict):
        raise _missing_hybrid(
            folder, "missing", include_prefix=include_prefix, config=config
        )
    property_type = block.get("property_type")
    identity = _hybrid_identity(con, str(property_type))
    if any(block.get(key) != value for key, value in identity.items()):
        raise _missing_hybrid(
            folder,
            "incompatible with this UKAM or DuckDB version",
            include_prefix=include_prefix,
            config=config,
        )
    required = _HYBRID_COMPONENTS if include_prefix else _BANDS_COMPONENTS
    stale = sorted(
        set(required)
        - _reusable_hybrid_components(con, block, str(property_type), config)
    )
    if stale:
        raise _missing_hybrid(
            folder,
            f"missing or stale: {', '.join(stale)}",
            include_prefix=include_prefix,
            config=config,
        )
    row_counts = manifest.get("row_counts", {})
    files_meta = manifest.get("files", {})
    snapshot = block.get("snapshot_sha256", {})
    if block.get("aliases") != row_counts.get("canonical_addresses") or any(
        files_meta.get(name, {}).get("sha256") != sha
        for name, sha in snapshot.items()
        if sha is not None
    ):
        raise _missing_hybrid(
            folder,
            "built for a different canonical snapshot",
            include_prefix=include_prefix,
            config=config,
        )
    expected_types = {
        "dictionary": ["UINTEGER", "USMALLINT"],
        "prefix": [f"{property_type}[]", "UINTEGER[]"],
    }
    relations = {}
    try:
        for component in required:
            stored = block["components"][component]["files"]
            paths = _hybrid_paths(folder, block, component)
            if not paths:
                raise ValueError(f"{component} has no files")
            columns = _HYBRID_PROPERTY_COLUMNS.get(component, ["ids", "ks"])
            types = expected_types.get(component, expected_types["prefix"])
            for name, path in zip(sorted(stored), paths):
                if not is_remote_folder_reference(folder) and (
                    Path(path).stat().st_size != stored[name]["size_bytes"]
                ):
                    raise ValueError(f"{name} size mismatch")
                relation = con.read_parquet(path)
                if (
                    relation.columns != columns
                    or list(map(str, relation.types)) != types
                    or relation.count("*").fetchall()[0][0] != stored[name]["rows"]
                ):
                    raise ValueError(f"{name} schema or row count mismatch")
            relations[component] = con.read_parquet(paths)
    except (OSError, DuckDBError, KeyError, TypeError, ValueError) as exc:
        raise _missing_hybrid(
            folder, f"invalid ({exc})", include_prefix=include_prefix, config=config
        ) from exc
    return _HybridSidecar(
        relations["dictionary"], relations.get("prefix"), relations["bands"], config
    )
