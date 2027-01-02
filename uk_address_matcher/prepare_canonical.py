from __future__ import annotations

import hashlib
import json
import logging
import shutil
import warnings
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from duckdb import IOException

from uk_address_matcher._typing import PrepareCanonicalInput
from uk_address_matcher.analysis.sql_helpers import sql_literal
from uk_address_matcher.cleaning.materialisation import (
    _EXPORT_SETTINGS,
    _CanonicalIntermediates,
    _input_has_collation,
    _write_parquet_artefact,
)
from uk_address_matcher.cleaning.rehydration.token_views import (
    _distinguishing_lexical_tokens_expression,
    _distinguishing_token_parts_view_expressions,
    _ensure_clean_full_address_views,
    _ensure_sub_premise_views,
)
from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _HYBRID_FILES,
    _load_hybrid_sidecar,
    _profile_hybrid_config,
    _write_hybrid_sidecar,
)
from uk_address_matcher.cleaning.steps.inverted_index import (
    BASE_INDEX_PORTFOLIO,
    TRIGRAM_SINGLETON_DISTRICT_INDEX,
    _messy_lookup_strategies,
    _physical_indexes,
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
)
from uk_address_matcher.logging.progress import ShowProgress, resolve_progress_mode
from uk_address_matcher.memory_profiles import (
    MemoryProfile,
    _MemoryProfileSettings,
    _resolve_memory_profile,
)
from uk_address_matcher.run_modes import (
    _PREPARATION_TIERS,
    RunMode,
    _run_profile,
    _RunProfile,
)
from uk_address_matcher.sql_pipeline.helpers import _register_input_relation_once

logger = logging.getLogger("uk_address_matcher")

PREPARED_ADDRESSES_FILENAME = "ukam_canonical_addresses.parquet"
PREPARED_ADDRESSES_CHUNK_DIRNAME = "ukam_canonical_addresses_chunks"
MANIFEST_FILENAME = "ukam_manifest.json"
CHUNK_FILE_INDEX_DIGITS = 5
MAX_CHUNK_COUNT = (10**CHUNK_FILE_INDEX_DIGITS) - 1
_FORMAT_VERSION = 2
_CORE = {
    "term_frequencies": "_ukam/lookups/term_frequencies.parquet",
    "inverted_index": "_ukam/indexes/inverted_index.parquet",
}
DISTRICT_ENDINGS_FILENAME = "_ukam/lookups/district_endings.parquet"
_POSTCODE = {
    "roadlike_places": "_ukam/lookups/roadlike_places.parquet",
    "district_endings": DISTRICT_ENDINGS_FILENAME,
}
_LEGACY = {
    "term_frequencies": "ukam_term_frequencies.parquet",
    "inverted_index": "ukam_inverted_index.parquet",
    "roadlike_places": "roadlike_places.parquet",
    "district_endings": "ukam_district_endings.parquet",
}
_MANAGED_FILES = (
    PREPARED_ADDRESSES_FILENAME,
    PREPARED_ADDRESSES_CHUNK_DIRNAME,
    *_CORE.values(),
    *_POSTCODE.values(),
    *_HYBRID_FILES.values(),
    *_LEGACY.values(),
    "ukam_hybrid",
    "ukam_minhash_index.parquet",
    "ukam_minhash_words.parquet",
    MANIFEST_FILENAME,
    f"{MANIFEST_FILENAME}.tmp",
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
    roadlike_places: duckdb.DuckDBPyRelation | None = None
    district_endings: duckdb.DuckDBPyRelation | None = None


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
    if isinstance(data, duckdb.DuckDBPyRelation):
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
    if _read_manifest(folder_uri, con):
        return True
    for name in (
        *_CORE.values(),
        *_LEGACY.values(),
        PREPARED_ADDRESSES_FILENAME,
        f"{PREPARED_ADDRESSES_CHUNK_DIRNAME}/*.parquet",
    ):
        candidate_path = join_remote_path(folder_uri, name)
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


def _file_metadata(con: duckdb.DuckDBPyConnection, path: str | Path) -> dict:
    relation = con.read_parquet(str(path), hive_partitioning=False)
    rows, size = con.execute(
        "SELECT num_rows, file_size_bytes FROM parquet_file_metadata(?)", [str(path)]
    ).fetchall()[0]
    checksum = None
    if isinstance(path, Path):
        with path.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    return {
        "rows": rows,
        "size_bytes": size,
        "sha256": checksum,
        "columns": relation.columns,
        "types": list(map(str, relation.types)),
    }


def _publish_manifest(
    folder: str | Path, con: duckdb.DuckDBPyConnection, manifest: dict
) -> None:
    if is_remote_folder_reference(folder):
        path = sql_literal(join_remote_path(str(folder), MANIFEST_FILENAME))
        fields = ", ".join(f'?::JSON AS "{key}"' for key in manifest)
        con.execute(
            f"COPY (SELECT {fields}) TO '{path}' (FORMAT JSON, ARRAY false)",
            [json.dumps(value) for value in manifest.values()],
        ).fetchall()
    else:
        temp = Path(folder) / f"{MANIFEST_FILENAME}.tmp"
        temp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        temp.replace(Path(folder) / MANIFEST_FILENAME)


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


def _canonical_files(count: int) -> list[str]:
    if not isinstance(count, int) or not 1 <= count <= MAX_CHUNK_COUNT:
        raise ValueError("Invalid canonical chunk count. Rebuild the prepared folder.")
    if count == 1:
        return [PREPARED_ADDRESSES_FILENAME]
    return [
        f"{PREPARED_ADDRESSES_CHUNK_DIRNAME}/{_chunk_file_name(i, count)}"
        for i in range(count)
    ]


def _inventory(mode: RunMode, chunks: int) -> dict[str, str]:
    files = dict.fromkeys(_canonical_files(chunks), "canonical_addresses")
    roles = _CORE if mode == "low" else _CORE | _POSTCODE | _HYBRID_FILES
    return files | {name: role for role, name in roles.items()}


def _build_manifest(
    *,
    files_meta: dict[str, dict[str, object]],
    row_counts: dict[str, int],
    preparation_options: dict[str, object],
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
        "format_version": _FORMAT_VERSION,
        "ukam_version": __version__,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "created_with_duckdb_version": duckdb.__version__,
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
        "hybrid": hybrid,
        "files": files_meta,
    }


def prepare_canonical_folder(
    data: PrepareCanonicalInput,
    output_folder: str | Path,
    *,
    con: duckdb.DuckDBPyConnection,
    cleaning_num_chunks: int | None = None,
    memory_profile: MemoryProfile = "auto",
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
    - `_ukam/lookups/` for term frequencies and, in medium and high modes,
      road phrases, district endings and character gram frequencies
    - `_ukam/indexes/` for the inverted index and, in medium and high modes,
      separate prefix postings and weighted MinHash bands
    - `ukam_manifest.json` — provenance metadata (version, row counts, hashes)

    The prepared-data loader reconstructs adjacent tokens and local-key text
    from the compact canonical Parquet.

    Args:
        data: Raw canonical address data as a DuckDB relation, a CSV/Parquet
            path, or a non-empty list of CSV/Parquet paths.
        output_folder: Folder to write prepared artefacts to.
        con: DuckDB connection.
        cleaning_num_chunks: Optional override for the number of processing
            chunks used for cleaning, term frequency derivation, postcode-local
            keys, and road parsing. When ``None`` (the default), uses the chunk
            count from ``memory_profile`` (10 for ``"16gb"``/``"32gb"``/``"64gb"``,
            1 for ``"uncapped"``). Postcode batches retain whole districts and road
            fallback groups, so small inputs can use fewer batches. Set to 1
            for no chunking.
        memory_profile: Resource profile controlling cleaning chunk count,
            feature-attachment batch size, and sorted canonical Parquet export
            thread cap. ``"auto"`` (the default) selects a profile from DuckDB's
            ``memory_limit`` (``<= 20 GiB`` → ``"16gb"``, ``<= 40 GiB`` → ``"32gb"``,
            ``<= 90 GiB`` → ``"64gb"``, ``> 90 GiB`` → ``"uncapped"``; falls back to
            ``"16gb"`` if unlimited/unrecognised). Pass ``"16gb"``, ``"32gb"``,
            ``"64gb"``, or ``"uncapped"`` to choose a profile explicitly.
        preparation_mode: Feature and retrieval profile used to build the folder.
            Defaults to ``"medium"``, which builds a prefix index capped at
            24 postings and 3 bands of weighted character MinHash postings.
            ``"high"`` writes 4 bands and caps both prefix and MinHash postings
            at 96. High-prepared folders also serve Medium, which uses 3 bands
            and caps prefix and MinHash postings at 24 and 48 respectively.
            Keys whose postings exceed the cap are discarded, not truncated.
        output_chunk_count: Number of output chunks to write for canonical
            addresses. Set to 1 to write `ukam_canonical_addresses.parquet`.
            Set above 1 to write contiguous globally ordered chunks under
            `ukam_canonical_addresses_chunks/`.
        derive_distinguishing_wrt_adjacent_records: Whether to derive canonical
            leading tokens that distinguish suffix-similar nearby records.
        overwrite: Whether to overwrite existing files in the folder. Local
            writes remove known artefacts first. Remote writes replace the
            objects being published and do not delete other objects. Do not
            match against a folder while it is being overwritten.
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
    resolved_profile = _resolve_memory_profile(con, memory_profile)
    resolved_chunks = (
        resolved_profile.cleaning_num_chunks
        if cleaning_num_chunks is None
        else cleaning_num_chunks
    )
    _validate_chunk_count(resolved_chunks, name="cleaning_num_chunks")
    profile = _run_profile(preparation_mode)
    with _CanonicalIntermediates(con) as storage:
        _prepare_canonical_folder(
            data,
            output_folder,
            con=con,
            num_of_chunks=resolved_chunks,
            memory_profile_settings=resolved_profile,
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
    memory_profile_settings: _MemoryProfileSettings,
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
        clean_data_pre_term_frequencies,
        derive_inverted_index,
        prepare_data_for_matching,
    )

    remote = is_remote_folder_reference(output_folder)

    def artefact_path(name: str) -> str | Path:
        if remote:
            return join_remote_path(str(output_folder), name)
        return Path(output_folder) / name

    progress_mode = resolve_progress_mode(show_progress)
    data = _coerce_prepare_input_to_relation(data, con=con)
    if _input_has_collation(con, data):
        _storage = None

    logger.info("Preparing canonical data from '%s'", _describe_prepare_input(data))
    logger.info("Writing prepared canonical artefacts to '%s'", output_folder)
    logger.info(
        "Using memory profile '%s' "
        "(cleaning_num_chunks=%d, export_max_threads=%s, attach_batch_rows=%s)",
        memory_profile_settings.name,
        num_of_chunks,
        memory_profile_settings.export_max_threads,
        memory_profile_settings.attach_batch_rows,
    )

    _validate_chunk_count(num_of_chunks, name="num_of_chunks")
    _validate_chunk_count(output_chunk_count, name="output_chunk_count")

    canonical_drop_columns = list(RECOMPUTABLE_DROP_COLUMNS)
    if not add_debug_features:
        canonical_drop_columns.extend(DEBUG_ONLY_CANONICAL_COLUMNS)
    canonical_drop_columns = tuple(canonical_drop_columns)

    if not overwrite:
        exists = (
            _remote_output_exists(str(output_folder), con=con)
            if remote
            else any((Path(output_folder) / name).exists() for name in _MANAGED_FILES)
        )
        if exists:
            raise FileExistsError(
                f"Output folder '{output_folder}' already contains prepared files. "
                "Set overwrite=True to replace them."
            )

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
            batch_rows=memory_profile_settings.attach_batch_rows,
            _storage=_storage,
        )
    if not remote:
        folder = Path(output_folder)
        if overwrite:
            _clear_stale_artefacts(folder)
        for name in _CORE.values():
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
        if output_chunk_count > 1:
            (folder / PREPARED_ADDRESSES_CHUNK_DIRNAME).mkdir(exist_ok=True)
    # A failed overwrite must never leave the previous manifest pointing at new data.
    _publish_manifest(output_folder, con, {"incomplete": True})
    tables = {
        "term_frequencies": tf_table,
        "inverted_index": inverted_index,
        "roadlike_places": roadlike_places,
        "district_endings": district_endings,
    }
    for role, name in (_CORE | _POSTCODE).items():
        if tables[role] is not None:
            _write_parquet_artefact(
                con,
                tables[role],
                artefact_path(name),
                settings=_EXPORT_SETTINGS[role],
            )

    addresses = _canonical_storage_relation(df_clean)
    addr_count = df_clean.count("*").fetchall()[0][0]
    chunk_size = (addr_count + output_chunk_count - 1) // output_chunk_count
    settings = replace(
        _EXPORT_SETTINGS["canonical_addresses"],
        max_threads=memory_profile_settings.export_max_threads,
    )
    canonical_paths = []
    for i, name in enumerate(_canonical_files(output_chunk_count)):
        chunk = addresses
        if output_chunk_count > 1:
            chunk = addresses.filter(
                f"ukam_address_id BETWEEN {i * chunk_size + 1} AND {(i + 1) * chunk_size}"
            )
        path = artefact_path(name)
        _write_parquet_artefact(
            con, chunk, path, settings=settings, drop_columns=canonical_drop_columns
        )
        canonical_paths.append(str(path))

    hybrid = None
    if profile.hybrid_retrieval:
        hybrid = _write_hybrid_sidecar(
            con, canonical_paths, output_folder, config=_profile_hybrid_config(profile)
        )

    files = {}
    counts = {"canonical_output_chunks": output_chunk_count}
    for name, role in _inventory(profile.mode, output_chunk_count).items():
        entry = _file_metadata(con, artefact_path(name))
        entry.update(
            role=role,
            minimum_mode="low"
            if role in _CORE or role == "canonical_addresses"
            else "medium",
        )
        files[name] = entry
        counts[role] = counts.get(role, 0) + entry["rows"]
    if hybrid:
        hybrid["snapshot_sha256"] = {
            name: files[name]["sha256"] for name in _canonical_files(output_chunk_count)
        }
        counts["properties"] = hybrid["properties"]
    else:
        counts["properties"] = df_clean.aggregate("count(distinct unique_id)").fetchall()[
            0
        ][0]
    if district_endings is not None:
        counts[TRIGRAM_SINGLETON_DISTRICT_INDEX.name] = (
            counts["inverted_index"] - base_inverted_index_rows
        )

    manifest = _build_manifest(
        files_meta=files,
        row_counts=counts,
        preparation_options={
            "add_debug_features": add_debug_features,
            **profile.manifest,
        },
        hybrid=hybrid,
    )
    _publish_manifest(output_folder, con, manifest)
    logger.info("Prepared canonical artefacts written to '%s'", output_folder)


def _parse_manifest(text: str) -> dict[str, object]:
    manifest = json.loads(text)
    if not isinstance(manifest, dict):
        raise ValueError("Invalid prepared manifest; rebuild the prepared folder.")
    return manifest


def _read_manifest(
    folder: str | Path, con: duckdb.DuckDBPyConnection
) -> dict[str, object]:
    if is_remote_folder_reference(folder):
        path = join_remote_path(str(folder), MANIFEST_FILENAME)
        try:
            rows = con.sql(
                f"SELECT content FROM read_text('{sql_literal(path)}')"
            ).fetchall()
        except (FileNotFoundError, IOException) as exc:
            _rollback_if_needed(con)
            if not isinstance(exc, FileNotFoundError) and not any(
                marker in str(exc).lower()
                for marker in ("no files found", "http 404", "nosuchkey")
            ):
                raise
            return {}
        return _parse_manifest(rows[0][0]) if rows else {}
    try:
        text = (Path(folder) / MANIFEST_FILENAME).read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}
    return _parse_manifest(text)


def _read_preparation_options(manifest: dict[str, object]) -> dict[str, object]:
    options = manifest.get("preparation_options", {})
    if not isinstance(options, dict):
        raise ValueError("Invalid canonical preparation options; rebuild the folder.")
    return options


def _layout(manifest: dict) -> dict[str, str]:
    if manifest.get("incomplete"):
        raise ValueError("Incomplete canonical preparation. Rebuild the prepared folder.")
    if "format_version" not in manifest:
        return {}
    if manifest["format_version"] != _FORMAT_VERSION:
        raise ValueError("Unsupported prepared folder format. Rebuild the folder.")
    mode = _run_profile(
        _read_preparation_options(manifest).get("preparation_mode", "medium")
    ).mode
    files = manifest.get("files", {})
    counts = manifest.get("row_counts", {})
    if not isinstance(counts, dict) or not isinstance(files, dict):
        raise ValueError("Invalid prepared manifest. Rebuild the folder.")
    layout = _inventory(mode, counts.get("canonical_output_chunks", 0))
    if layout.keys() != files.keys() or any(
        not isinstance(files[name], dict) or files[name].get("role") != role
        for name, role in layout.items()
    ):
        raise ValueError("Invalid prepared file inventory. Rebuild the folder.")
    return layout


def load_prepared_canonical_data(
    folder: str | Path,
    con: duckdb.DuckDBPyConnection,
    canonical_address_filter: str | None = None,
    *,
    _include_postcode_features: bool = True,
    _manifest: dict[str, object] | None = None,
) -> _PreparedCanonical:
    """Read the selected canonical files and lookups, including legacy flat folders."""
    from uk_address_matcher import __version__

    remote = is_remote_folder_reference(folder)
    if not remote and not Path(folder).is_dir():
        raise FileNotFoundError(f"Canonical data folder not found: {folder}")
    manifest = _read_manifest(folder, con) if _manifest is None else _manifest
    layout = _layout(manifest)
    if not manifest:
        warnings.warn(
            f"No manifest file found in '{folder}'. Consider rebuilding the folder.",
            stacklevel=2,
        )
    version = manifest.get("ukam_version")
    if version and version != __version__:
        warnings.warn(
            f"Prepared with uk_address_matcher v{version}, running v{__version__}.",
            stacklevel=2,
        )

    def read(
        names: list[str], *, optional: bool = False
    ) -> duckdb.DuckDBPyRelation | None:
        paths = []
        for name in names:
            if remote:
                paths.append(join_remote_path(str(folder), name))
            else:
                path = Path(folder) / name
                if optional and not path.is_file() and not name.endswith("/*.parquet"):
                    return None
                size = manifest.get("files", {}).get(name, {}).get("size_bytes")
                if size is not None and path.exists() and path.stat().st_size != size:
                    warnings.warn(
                        f"File size differs from {size} bytes recorded for {name}.",
                        stacklevel=3,
                    )
                paths.append(str(path))
        try:
            relation = con.read_parquet(paths[0] if len(paths) == 1 else paths)
            relation.limit(1).fetchall()
            return relation
        except (duckdb.Error, OSError, RuntimeError) as exc:
            if remote:
                _rollback_if_needed(con)
            if _is_permission_error(exc):
                raise PermissionError(
                    f"Cannot access prepared canonical data at '{folder}': {exc}"
                ) from exc
            if optional and (
                isinstance(exc, FileNotFoundError)
                or any(
                    marker in str(exc).lower()
                    for marker in ("no files found", "http 404", "nosuchkey")
                )
            ):
                return None
            raise FileNotFoundError(
                f"Prepared folder '{folder}' is missing required files or contains "
                f"a file that is not a valid Parquet file: {exc}. "
                "Re-run prepare_canonical_folder()."
            ) from exc

    if layout:
        names = {role: name for name, role in layout.items()}
        canonical = [
            name for name, role in layout.items() if role == "canonical_addresses"
        ]
    else:
        names = (
            _CORE | _POSTCODE
            if not manifest and not remote and (Path(folder) / "_ukam").exists()
            else _LEGACY
        )
        canonical = [f"{PREPARED_ADDRESSES_CHUNK_DIRNAME}/*.parquet"]
    tf = read([names["term_frequencies"]])
    index = read([names["inverted_index"]])
    addresses = read(canonical, optional=not layout)
    if addresses is None:
        addresses = read([PREPARED_ADDRESSES_FILENAME], optional=remote)
    if addresses is None:
        addresses = read([f"{PREPARED_ADDRESSES_FILENAME}/*.parquet"])
    addresses = _rehydrate_canonical_addresses(addresses)
    if canonical_address_filter is not None:
        addresses = addresses.filter(canonical_address_filter)
    profiles = {
        role: read([names[role]], optional=not layout)
        for role in _POSTCODE
        if _include_postcode_features and role in names
    }
    return _PreparedCanonical(addresses, tf, index, **profiles)


@dataclass(frozen=True)
class CanonicalFolderInfo:
    """Manifest data and the checks performed by inspect_canonical_folder."""

    manifest: dict
    integrity: str

    @property
    def size_bytes(self) -> int | None:
        sizes = [entry.get("size_bytes") for entry in self.manifest["files"].values()]
        return sum(sizes) if None not in sizes else None

    @property
    def supported_modes(self) -> tuple[str, ...]:
        mode = _read_preparation_options(self.manifest).get("preparation_mode", "medium")
        return tuple(
            name
            for name, tier in _PREPARATION_TIERS.items()
            if tier <= _PREPARATION_TIERS[mode]
        )

    def __str__(self) -> str:
        hybrid = self.manifest.get("hybrid") or {}
        counts = hybrid | self.manifest["row_counts"]

        def count(key: str) -> str:
            return f"{counts[key]:,}" if key in counts else "unavailable"

        size = self.size_bytes
        lines = [
            f"UK Address Matcher {self.manifest['ukam_version']}",
            f"Preparation mode    {self.supported_modes[-1]}",
            f"Supported modes     {', '.join(self.supported_modes)}",
            f"Properties          {count('properties')}",
            f"Address variants    {count('canonical_addresses')}",
            f"Parquet size        {size / 1e6:.2f} MB"
            if size is not None
            else "Parquet size        unavailable",
            "\nLookups",
            f"  Term frequencies  {count('term_frequencies')} tokens",
        ]
        if "district_endings" in counts:
            lines.append(f"  District endings  {count('district_endings')} districts")
        if "roadlike_places" in counts:
            lines.append(f"  Roadlike places   {count('roadlike_places')} phrases")
        if hybrid:
            components = hybrid["components"]
            lines.append(
                f"  Character grams   {components['dictionary']['grams']:,} grams"
            )
        lines.extend(["\nIndexes", f"  Inverted index    {count('inverted_index')} keys"])
        if hybrid:
            prefix = components["prefix"]
            bands = components["bands"]
            policy = bands["policy"]
            lines.extend(
                [
                    f"  Prefix            {prefix['keys']:,} keys",
                    f"  Weighted MinHash  {bands['keys']:,} keys",
                    "\nHybrid retrieval",
                    f"  Gram length       {policy['gram_length']} characters",
                    f"  Span              {policy['span']} characters",
                    f"  MinHash bands     {policy['bands']}",
                    f"  Rows per band     {policy['rows_per_band']}",
                    f"  MinHash cap       {policy['cap']} properties",
                    f"  Prefix cap        {prefix['policy']['cap']} properties",
                ]
            )
        return "\n".join([*lines, f"\nIntegrity           {self.integrity}"])


def inspect_canonical_folder(
    folder: str | Path,
    *,
    verify: bool = False,
    con: duckdb.DuckDBPyConnection | None = None,
) -> CanonicalFolderInfo:
    """Summarise a folder and optionally check Parquet metadata and local hashes."""
    if con is None:
        with duckdb.connect() as connection:
            return inspect_canonical_folder(folder, verify=verify, con=connection)
    manifest = _read_manifest(folder, con)
    if not manifest:
        raise FileNotFoundError(
            f"No manifest file found in '{folder}'. Rebuild the folder."
        )
    layout = _layout(manifest)
    if not verify:
        return CanonicalFolderInfo(manifest, "Not checked")
    if not layout:
        raise ValueError(
            "Verification requires a versioned inventory. Rebuild the folder."
        )
    remote = is_remote_folder_reference(folder)
    skipped = set()
    totals = {}
    for name, role in layout.items():
        path = join_remote_path(str(folder), name) if remote else Path(folder) / name
        expected = manifest["files"][name]
        metadata = _file_metadata(con, path)
        totals[role] = totals.get(role, 0) + metadata["rows"]
        for field, actual in metadata.items():
            if expected.get(field) is None or actual is None:
                skipped.add(field)
            elif expected[field] != actual:
                raise ValueError(f"{name}: {field} mismatch. Rebuild the folder.")
    if any(manifest["row_counts"].get(role) != rows for role, rows in totals.items()):
        raise ValueError("Manifest row counts differ from files. Rebuild the folder.")
    if "bands" in totals:
        profile = _run_profile(_read_preparation_options(manifest)["preparation_mode"])
        _load_hybrid_sidecar(
            folder, con, manifest=manifest, config=_profile_hybrid_config(profile)
        )
    status = (
        "Verified" if not skipped else f"Partial (skipped {', '.join(sorted(skipped))})"
    )
    return CanonicalFolderInfo(manifest, status)
