from __future__ import annotations

import importlib.resources as pkg_resources
import json
from pathlib import Path

from duckdb import (
    ColumnExpression,
    ConstantExpression,
    DuckDBPyConnection,
    DuckDBPyRelation,
    FunctionExpression,
    SQLExpression,
    StarExpression,
)
from splink import DuckDBAPI, Linker, SettingsCreator, block_on
from sqlglot import exp, parse_one

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.local_keys import _ensure_local_key_evidence
from uk_address_matcher.cleaning.materialisation import _parquet_preserves_type
from uk_address_matcher.cleaning.pipelines import _classify_numericless
from uk_address_matcher.cleaning.rehydration.token_views import (
    _distinguishing_lexical_tokens_expression,
    _distinguishing_token_parts_view_expressions,
    _ensure_premise_aliases,
    _ensure_sub_premise_views,
)
from uk_address_matcher.post_linkage.distinguishing_features.numeric_range import (
    ensure_numeric_range_struct,
)
from uk_address_matcher.sql_pipeline.helpers import (
    _quote_identifier,
    _uid,
    package_resource_read_sql,
)


def _get_model_settings_dict(
    *,
    include_directional_premise_roles: bool = False,
):
    """Load Splink settings, keeping the directional experiment opt-in."""
    with (
        pkg_resources.files("uk_address_matcher.data")
        .joinpath("splink_model.json")
        .open("r") as f
    ):
        settings = json.load(f)
    if not include_directional_premise_roles:
        directional_labels = {
            "Explicit premise role identifiers conflict",
            "Canonical premise identifiers over-cover source",
            "Complete premise role sets agree",
            "Eligible premise role evidence is incomplete or uncertain",
        }
        for comparison in settings["comparisons"]:
            comparison["comparison_levels"] = [
                level
                for level in comparison["comparison_levels"]
                if level.get("label_for_charts") not in directional_labels
            ]
    return settings


def _get_production_model_settings_dict() -> dict:
    return _get_model_settings_dict()


def _get_production_model_settings() -> SettingsCreator:
    return SettingsCreator.from_path_or_dict(_get_production_model_settings_dict())


def _get_missing_marker_recovery_settings() -> SettingsCreator:
    """Return an ablation that keeps only novel sub-premise recovery evidence."""
    settings = _get_model_settings_dict()
    comparison = next(
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] == "sub_premise_identifier"
    )
    comparison["comparison_levels"] = [
        level
        for level in comparison["comparison_levels"]
        if level.get("label_for_charts") != "Exact known sub-premise identifier"
    ]
    return SettingsCreator.from_path_or_dict(settings)


def _get_directional_premise_role_settings() -> SettingsCreator:
    """Return the opt-in model with directional premise-role evidence."""
    return SettingsCreator.from_path_or_dict(
        _get_model_settings_dict(include_directional_premise_roles=True)
    )


def _sanitise_null_comparison_levels(settings_as_dict: dict) -> dict:
    """Normalise null comparison levels for Splink compatibility.

    Some Splink versions raise when serialising comparison levels flagged with
    `is_null_level` because null levels have no m-probability.

    Our bundled JSON settings include explicit "... IS NULL" levels. Some of
    those have `is_null_level: true` but also include `m_probability`/`u_probability`.

    In Splink, null levels must not have m/u probabilities (their weight is
    defined as neutral for that comparison). If m/u values are present, Splink
    can raise during settings normalisation.

    We keep `is_null_level` (to avoid Splink "No null level found" warnings),
    but strip any m/u probabilities from null levels.
    """

    comparisons = settings_as_dict.get("comparisons", [])
    if not isinstance(comparisons, list):
        return settings_as_dict

    for comparison in comparisons:
        if not isinstance(comparison, dict):
            continue
        levels = comparison.get("comparison_levels")
        if not isinstance(levels, list):
            continue
        for level in levels:
            if not isinstance(level, dict):
                continue
            if not level.get("is_null_level"):
                continue
            level.pop("m_probability", None)
            level.pop("u_probability", None)

    return settings_as_dict


def _get_precomputed_numeric_tf_table(con: DuckDBPyConnection):
    read_tf_sql = package_resource_read_sql(
        "uk_address_matcher.data", "numeric_token_frequencies.parquet"
    )
    return con.sql(read_tf_sql)


def _align_distinguishing_token_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Add a neutral typed token array where either Splink input lacks it."""
    column_name = "distinguishing_adj_start_tokens"
    empty_tokens = ConstantExpression([]).cast("VARCHAR[]").alias(column_name)
    if column_name not in df_addresses_to_match.columns:
        df_addresses_to_match = df_addresses_to_match.select(
            StarExpression(), empty_tokens
        )
    if column_name not in df_addresses_to_search_within.columns:
        df_addresses_to_search_within = df_addresses_to_search_within.select(
            StarExpression(), empty_tokens
        )
    return df_addresses_to_match, df_addresses_to_search_within


def _align_clean_address_token_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Reuse canonical semantic types computed by the prepared writer."""
    required_columns = {"clean_full_address", "clean_full_address_tokens"}
    for relation_name, relation in (
        ("addresses_to_match", df_addresses_to_match),
        ("addresses_to_search_within", df_addresses_to_search_within),
    ):
        missing_columns = sorted(required_columns - set(relation.columns))
        if missing_columns:
            raise ValueError(
                f"{relation_name} is missing required cleaned address columns: "
                f"{', '.join(missing_columns)}"
            )
    semantic_types = SQLExpression(
        vocab.semantic_types_sql("clean_full_address_tokens")
    ).alias("address_semantic_types")
    if "ukam_semantic_types" in df_addresses_to_search_within.columns:
        canonical = df_addresses_to_search_within.project(
            "* RENAME (ukam_semantic_types AS address_semantic_types)"
        )
    else:
        canonical = df_addresses_to_search_within.select(StarExpression(), semantic_types)
    return df_addresses_to_match.select(StarExpression(), semantic_types), canonical


def _align_name_words_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Project the existing name prefix and a role-normalised lexical prefix."""

    def add_name_words(relation: DuckDBPyRelation) -> DuckDBPyRelation:
        if "name_words" not in relation.columns:
            relation = relation.select(
                "*, list_slice(clean_full_address_tokens, 1, 6) AS name_words"
            )
        if "role_name_words" not in relation.columns:
            tokens = (
                "string_split(clean_full_address, ' ')"
                if "clean_full_address" in relation.columns
                else "clean_full_address_tokens"
            )
            relation = relation.select(f"""
                *, list_slice(list_filter(
                    {tokens},
                    lambda w: regexp_full_match(w, '[A-Z]{{2,}}')
                        AND w NOT IN (
                            'THE', 'FLAT', 'UNIT', 'APARTMENT', 'ROOM', 'FLOOR',
                            'FIRST', 'SECOND', 'THIRD', 'GROUND', 'UPPER',
                            'LOWER', 'BASEMENT'
                        )
                ), 1, 3) AS role_name_words
            """)
        return relation

    return add_name_words(df_addresses_to_match), add_name_words(
        df_addresses_to_search_within
    )


def _align_sub_premise_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Restore sub-premise fields for older prepared address data."""
    columns = (
        "sub_premise_marker_token",
        "sub_premise_role",
        "sub_premise_identifier",
        "sub_premise_building_number",
        "sub_premise_explicit_identifier",
    )
    for column in columns:
        expression = ConstantExpression(None).cast("VARCHAR").alias(column)
        if column not in df_addresses_to_match.columns:
            df_addresses_to_match = df_addresses_to_match.select(
                StarExpression(), expression
            )
        if column not in df_addresses_to_search_within.columns:
            df_addresses_to_search_within = df_addresses_to_search_within.select(
                StarExpression(), expression
            )
    return (
        _ensure_sub_premise_views(df_addresses_to_match),
        _ensure_sub_premise_views(df_addresses_to_search_within),
    )


def _align_address_structure_feature_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Add neutral arrays for address-structure features absent from older data."""
    for relation_name, relation in (
        ("match", df_addresses_to_match),
        ("search", df_addresses_to_search_within),
    ):
        if "distinguishing_token_parts" in relation.columns:
            view_expressions = _distinguishing_token_parts_view_expressions()
            columns_to_replace = [
                "distinguishing_token_parts",
                *(column for column in view_expressions if column in relation.columns),
            ]
            relation = relation.select(
                StarExpression(exclude=columns_to_replace),
                *(SQLExpression(expression) for expression in view_expressions.values()),
            )
        if (
            "distinguishing_lexical_tokens" not in relation.columns
            and "distinguishing_adj_start_tokens" in relation.columns
        ):
            relation = relation.select(
                StarExpression(),
                SQLExpression(_distinguishing_lexical_tokens_expression()),
            )
        if relation_name == "match":
            df_addresses_to_match = relation
        else:
            df_addresses_to_search_within = relation

    array_columns = (
        "distinguishing_adj_start_tokens",
        "common_adj_start_tokens",
        "distinguishing_lexical_tokens",
        "distinguishing_structural_tokens",
        "numeric_tokens",
        "numeric_specific_markers",
    )
    for column in array_columns:
        expression = ConstantExpression([]).cast("VARCHAR[]").alias(column)
        if column not in df_addresses_to_match.columns:
            df_addresses_to_match = df_addresses_to_match.select(
                StarExpression(), expression
            )
        if column not in df_addresses_to_search_within.columns:
            df_addresses_to_search_within = df_addresses_to_search_within.select(
                StarExpression(), expression
            )

    df_addresses_to_match = _ensure_premise_aliases(df_addresses_to_match)
    df_addresses_to_search_within = _ensure_premise_aliases(df_addresses_to_search_within)
    return df_addresses_to_match, df_addresses_to_search_within


def _align_commercial_feature_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Compatibility wrapper for the address-structure feature alignment."""
    return _align_address_structure_feature_columns(
        df_addresses_to_match,
        df_addresses_to_search_within,
    )


def _align_numeric_range_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Normalise both inputs to one nullable numeric-range struct."""

    def align_relation(relation: DuckDBPyRelation) -> DuckDBPyRelation:
        relation = ensure_numeric_range_struct(relation)
        aliases = [
            ColumnExpression("numeric_range", field).alias(f"numeric_range_{field}")
            for field in ("lower", "upper")
            if f"numeric_range_{field}" not in relation.columns
        ]
        return relation.select(StarExpression(), *aliases) if aliases else relation

    return align_relation(df_addresses_to_match), align_relation(
        df_addresses_to_search_within
    )


def _align_numeric_tf_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
    *,
    numeric_tf_table: DuckDBPyRelation,
    con: DuckDBPyConnection,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Lazily restore numeric TF columns omitted from prepared canonical data."""

    def add_missing_columns(relation: DuckDBPyRelation) -> DuckDBPyRelation:
        missing = [
            index
            for index in range(1, 4)
            if f"tf_numeric_token_{index}" not in relation.columns
        ]
        if not missing:
            return relation

        numeric_columns = set(relation.columns)
        for index in missing:
            tf_column = f"tf_numeric_token_{index}"
            numeric_column = f"numeric_token_{index}"
            if numeric_column not in numeric_columns:
                relation = relation.select(
                    StarExpression(),
                    ConstantExpression(None).cast("DOUBLE").alias(tf_column),
                )
                continue
            base = relation.set_alias("base")
            lookup = numeric_tf_table.set_alias("numeric_tf")
            relation = base.join(
                lookup,
                ColumnExpression("base", numeric_column)
                == ColumnExpression("numeric_tf", "numeric_token"),
                how="left",
            ).select(
                *(ColumnExpression("base", column) for column in base.columns),
                ColumnExpression("numeric_tf", "tf_numeric_token").alias(tf_column),
            )

        return relation

    return add_missing_columns(df_addresses_to_match), add_missing_columns(
        df_addresses_to_search_within
    )


def _align_road_key_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    """Add the nullable road key required by the packaged blocking rule."""
    column_name = "road_1_norm"
    if column_name not in df_addresses_to_match.columns:
        df_addresses_to_match = df_addresses_to_match.select(
            StarExpression(), ConstantExpression(None).cast("VARCHAR").alias(column_name)
        )
    if column_name not in df_addresses_to_search_within.columns:
        df_addresses_to_search_within = df_addresses_to_search_within.select(
            StarExpression(), ConstantExpression(None).cast("VARCHAR").alias(column_name)
        )
    return df_addresses_to_match, df_addresses_to_search_within


def _align_postcode_name_columns(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
) -> tuple[DuckDBPyRelation, DuckDBPyRelation]:
    return (
        _ensure_local_key_evidence(df_addresses_to_match),
        _ensure_local_key_evidence(df_addresses_to_search_within),
    )


def _ensure_unseen_evidence(relation: DuckDBPyRelation) -> DuckDBPyRelation:
    if "_unseen" in relation.columns:
        return relation
    return relation.project("*, NULL::STRUCT(keys VARCHAR[], raw VARCHAR) AS _unseen")


def _uses_unseen_evidence(settings: dict) -> bool:
    return any(
        comparison.get("output_column_name") == "unseen_token_evidence"
        for comparison in settings["comparisons"]
    )


def _use_prepared_token_counts(settings: dict) -> None:
    """Iterate the same sorted intersection from the incoming frequency map."""
    histogram = next(
        c
        for c in settings["comparisons"]
        if c["output_column_name"] == "token_rel_freq_arr_hist"
    )
    levels = histogram["comparison_levels"]
    # All thresholds in the packaged model share one struct. Bind only the
    # product and null test, leaving its guards, cut-offs and weights untouched.
    _, start, suffix = levels[0]["sql_condition"].partition("product := ")
    original, end, _ = suffix.partition(", local_evidence :=")
    missing = "token_rel_freq_arr_hist_l IS NULL"
    product = """
        coalesce(list_product(list_transform(
            map_entries(token_rel_freq_arr_hist_r),
            lambda entry: power(entry.key.rel_freq, least(entry.value, coalesce(
                ukam_token_counts_l[
                    list_position(clean_full_address_tokens_l, entry.key.tok)
                ],
                token_rel_freq_arr_hist_l[entry.key], 0
            )))
        )), 1.0)
    """
    for level in levels[:-1]:
        sql = level["sql_condition"]
        if not start or not end or original not in sql or missing not in sql:
            raise ValueError("Unexpected token histogram in bundled settings.")
        level["sql_condition"] = sql.replace(original, product).replace(
            missing, f"(ukam_token_counts_l IS NULL AND {missing})"
        )


class _PreparedDuckDBAPI(DuckDBAPI):
    """Prune each side of UKAM's two-source link without copying canonical rows."""

    def _setup_for_execute_sql(self, sql: str, physical_name: str) -> str:
        # Splink 5 uses a union of the two inputs on each side. Filter after
        # the union to preserve its type coercions. The left side is read once.
        if physical_name.startswith("__splink__df_pruned_predict_input_l_"):
            return (
                f'CREATE TEMP VIEW "{physical_name}" AS '
                f"SELECT * FROM ({sql}) WHERE source_dataset = 'c_'"
            )
        if physical_name.startswith("__splink__df_pruned_predict_input_r_"):
            sql = f"SELECT * FROM ({sql}) WHERE source_dataset = 'm_'"
        return super()._setup_for_execute_sql(sql, physical_name)


def _get_linker(
    df_addresses_to_match: DuckDBPyRelation,
    df_addresses_to_search_within: DuckDBPyRelation,
    *,
    con: DuckDBPyConnection,
    additional_columns_to_retain: list[str] | None = None,
    include_full_postcode_block=False,
    include_outside_postcode_block=True,
    precomputed_numeric_tf_table: DuckDBPyRelation | None = None,
    retain_intermediate_calculation_columns=False,
    retain_signature_map_columns: bool | None = None,
    retain_matching_columns=True,
    settings: SettingsCreator | None = None,
    owned_splink_frames: list | None = None,
    additional_blocking_rules: list[str] | None = None,
    canonical_cache_path: str | None = None,
    project_input_columns: bool = False,
) -> Linker:
    """Build a configured Splink linker for the given relations.

    If ``owned_splink_frames`` is provided, every ``SplinkDataFrame`` this
    function registers on the connection (the three numeric-token term
    frequency lookups and the concat-with-tf input) is appended to it so the
    caller can later drop them via Splink's public
    ``drop_table_from_database_and_remove_from_cache`` API.
    """
    # Check if either input dataset contains a source_dataset column
    if (
        "source_dataset" in df_addresses_to_match.columns
        or "source_dataset" in df_addresses_to_search_within.columns
    ):
        raise ValueError(
            "Input datasets contain a 'source_dataset' column. "
            "This column should be removed "
            "before calling _get_linker as it will be overwritten by the linker."
        )

    # Skim off any matches that we have already labelled as exact matches
    # Neither match_reason or resolved_canonical_id are needed for Splink processing
    if "resolved_canonical_id" in df_addresses_to_match.columns:
        excluded_columns = [
            col
            for col in [
                "match_reason",
                "resolved_canonical_id",
                "canonical_ukam_address_id",
                "original_address_concat_canonical",
                "postcode_canonical",
            ]
            if col in df_addresses_to_match.columns
        ]
        df_addresses_to_match = df_addresses_to_match.filter(
            ColumnExpression("resolved_canonical_id").isnull()
        ).select(StarExpression(exclude=excluded_columns))

    if "original_address_concat" in df_addresses_to_search_within.columns:
        df_addresses_to_search_within = df_addresses_to_search_within.select(
            StarExpression(exclude=["original_address_concat"])
        )

    if not df_addresses_to_match.select("1").limit(1).fetchall():
        raise ValueError(
            "No unresolved records remain after deterministic matching. Either "
            "skip Splink or provide rows with unresolved matches."
        )

    if not df_addresses_to_search_within.select("1").limit(1).fetchall():
        raise ValueError(
            "Canonical relation is empty - Splink requires at least one search record."
        )

    # TODO(ThomasHepworth): these can all be removed in a 2.0 release
    (
        df_addresses_to_match,
        df_addresses_to_search_within,
    ) = _align_distinguishing_token_columns(
        df_addresses_to_match,
        df_addresses_to_search_within,
    )
    (
        df_addresses_to_match,
        df_addresses_to_search_within,
    ) = _align_clean_address_token_columns(
        df_addresses_to_match,
        df_addresses_to_search_within,
    )
    (
        df_addresses_to_match,
        df_addresses_to_search_within,
    ) = _align_name_words_columns(
        df_addresses_to_match,
        df_addresses_to_search_within,
    )
    (
        df_addresses_to_match,
        df_addresses_to_search_within,
    ) = _align_sub_premise_columns(
        df_addresses_to_match,
        df_addresses_to_search_within,
    )
    (
        df_addresses_to_match,
        df_addresses_to_search_within,
    ) = _align_address_structure_feature_columns(
        df_addresses_to_match,
        df_addresses_to_search_within,
    )
    (
        df_addresses_to_match,
        df_addresses_to_search_within,
    ) = _align_numeric_range_columns(
        df_addresses_to_match,
        df_addresses_to_search_within,
    )
    (
        df_addresses_to_match,
        df_addresses_to_search_within,
    ) = _align_road_key_columns(df_addresses_to_match, df_addresses_to_search_within)

    if precomputed_numeric_tf_table is None:
        precomputed_numeric_tf_table = _get_precomputed_numeric_tf_table(con)
    compact = (
        settings is None and "ukam_token_counts" in df_addresses_to_search_within.columns
    )
    if compact:
        # Only the incoming floor prefix is read by the bundled comparison.
        # Keep the public and custom-settings projections intact.
        df_addresses_to_search_within = df_addresses_to_search_within.project(
            "* REPLACE (NULL::VARCHAR[] AS flat_floor_prefixes)"
        )
        # Splink joins the registered numeric lookups after pruning candidates.
        df_addresses_to_match = df_addresses_to_match.project(
            "*, NULL::UTINYINT[] AS ukam_token_counts"
        )
    else:
        df_addresses_to_match, df_addresses_to_search_within = _align_numeric_tf_columns(
            df_addresses_to_match,
            df_addresses_to_search_within,
            numeric_tf_table=precomputed_numeric_tf_table,
            con=con,
        )

    if retain_signature_map_columns is None:
        retain_signature_map_columns = retain_intermediate_calculation_columns

    using_bundled_settings = settings is None
    if using_bundled_settings:
        settings_as_dict = _get_model_settings_dict()
        if compact:
            _use_prepared_token_counts(settings_as_dict)
    else:
        settings_as_dict = settings.create_settings_dict("duckdb")
        requires_premise_role_fields = any(
            "premise_keys" in str(level.get("sql_condition", ""))
            for comparison in settings_as_dict.get("comparisons", [])
            for level in comparison.get("comparison_levels", [])
        )
        if requires_premise_role_fields:
            missing_fields = [
                f"{side}.{column}"
                for side, relation in (
                    ("incoming", df_addresses_to_match),
                    ("prepared canonical", df_addresses_to_search_within),
                )
                for column in ("premise_keys", "premise_scope_uncertain")
                if column not in relation.columns
            ]
            if missing_fields:
                raise ValueError(
                    "Directional premise-role settings require premise_keys and "
                    "premise_scope_uncertain on both Splink inputs; missing "
                    f"{', '.join(missing_fields)}. Rebuild the prepared canonical "
                    "snapshot with the current cleaning pipeline before enabling "
                    "this model."
                )

    if "is_numericless" not in df_addresses_to_match.columns:
        df_addresses_to_match = _classify_numericless(con, df_addresses_to_match)
    if "is_numericless" not in df_addresses_to_search_within.columns:
        # Splink needs a shared schema; only the incoming side is classified.
        df_addresses_to_search_within = df_addresses_to_search_within.project(
            "*, FALSE AS is_numericless"
        )

    df_addresses_to_match, df_addresses_to_search_within = _align_postcode_name_columns(
        df_addresses_to_match, df_addresses_to_search_within
    )
    if (
        "ukam_address_id" not in df_addresses_to_match.columns
        and "unique_id" in df_addresses_to_match.columns
    ):
        df_addresses_to_match = df_addresses_to_match.select(
            StarExpression(),
            ColumnExpression("unique_id").cast("VARCHAR").alias("ukam_address_id"),
        )
    if (
        "ukam_address_id" not in df_addresses_to_search_within.columns
        and "unique_id" in df_addresses_to_search_within.columns
    ):
        df_addresses_to_search_within = df_addresses_to_search_within.select(
            StarExpression(),
            ColumnExpression("unique_id").cast("VARCHAR").alias("ukam_address_id"),
        )

    settings_as_dict["linker_uid"] = None
    settings_as_dict = _sanitise_null_comparison_levels(settings_as_dict)

    explicitly_retained_columns = set(additional_columns_to_retain or [])
    available_columns = set(df_addresses_to_match.columns).intersection(
        df_addresses_to_search_within.columns
    )
    retained_columns = [
        column
        for column in settings_as_dict.get("additional_columns_to_retain", [])
        if column not in {"original_address_concat", "original_address_concat_canonical"}
        and column in available_columns
    ]
    if additional_columns_to_retain:
        retained_columns.extend(
            column
            for column in additional_columns_to_retain
            if column
            not in {"original_address_concat", "original_address_concat_canonical"}
            and column in available_columns
        )
    settings_as_dict["additional_columns_to_retain"] = list(
        dict.fromkeys(retained_columns)
    )

    # Use ukam_address_id as unique_id column name
    # (created as part of our cleaning process).
    settings_as_dict["unique_id_column_name"] = "ukam_address_id"
    # Also make sure we now retain unique_id from both datasets...

    settings_as_dict["additional_columns_to_retain"] = list(
        dict.fromkeys(settings_as_dict["additional_columns_to_retain"] + ["unique_id"])
    )

    # Align the signature evidence score map across both inputs. Live messy
    # cleaning always emits `signature_score_map`, but a prepared canonical
    # built before this column existed will not have it. The linker concat
    # selects the messy column set from BOTH frames, so add an empty,
    # type-compatible map to whichever side is missing it to avoid binder
    # errors. Keep the model input without retaining it in every scored pair
    # unless requested for diagnostics, explicitly retained, or using custom
    # settings that rely on the previous behaviour.
    _empty_score_map = (
        FunctionExpression("map")
        .cast("MAP(VARCHAR, DOUBLE)")
        .alias("signature_score_map")
    )
    messy_has_score_map = "signature_score_map" in df_addresses_to_match.columns
    canonical_has_score_map = (
        "signature_score_map" in df_addresses_to_search_within.columns
    )
    if messy_has_score_map and not canonical_has_score_map:
        df_addresses_to_search_within = df_addresses_to_search_within.select(
            StarExpression(), _empty_score_map
        )
    elif canonical_has_score_map and not messy_has_score_map:
        df_addresses_to_match = df_addresses_to_match.select(
            StarExpression(), _empty_score_map
        )
    if (messy_has_score_map or canonical_has_score_map) and (
        not using_bundled_settings
        or retain_signature_map_columns
        or "signature_score_map" in explicitly_retained_columns
    ):
        settings_as_dict["additional_columns_to_retain"] = list(
            dict.fromkeys(
                settings_as_dict["additional_columns_to_retain"] + ["signature_score_map"]
            )
        )

    # Align the parallel unique-hit count map the same way. It carries, per
    # candidate canonical id, the number of shared inverted-index keys whose
    # posting list has size 1 (i.e. a key unique to that canonical) so the
    # signature comparison can reward unique rare-span hits.
    _empty_hits_map = (
        FunctionExpression("map")
        .cast("MAP(VARCHAR, BIGINT)")
        .alias("signature_unique_hits_map")
    )
    messy_has_hits_map = "signature_unique_hits_map" in df_addresses_to_match.columns
    canonical_has_hits_map = (
        "signature_unique_hits_map" in df_addresses_to_search_within.columns
    )
    if messy_has_hits_map and not canonical_has_hits_map:
        df_addresses_to_search_within = df_addresses_to_search_within.select(
            StarExpression(), _empty_hits_map
        )
    elif canonical_has_hits_map and not messy_has_hits_map:
        df_addresses_to_match = df_addresses_to_match.select(
            StarExpression(), _empty_hits_map
        )
    if (messy_has_hits_map or canonical_has_hits_map) and (
        not using_bundled_settings
        or retain_signature_map_columns
        or "signature_unique_hits_map" in explicitly_retained_columns
    ):
        settings_as_dict["additional_columns_to_retain"] = list(
            dict.fromkeys(
                settings_as_dict["additional_columns_to_retain"]
                + ["signature_unique_hits_map"]
            )
        )

    # Auto-detect ukam_label: if present in messy data, retain it for accuracy testing.
    if "ukam_label" in df_addresses_to_match.columns:
        settings_as_dict["additional_columns_to_retain"] = list(
            dict.fromkeys(
                settings_as_dict["additional_columns_to_retain"] + ["ukam_label"]
            )
        )
        if "ukam_label" not in df_addresses_to_search_within.columns:
            df_addresses_to_search_within = df_addresses_to_search_within.select(
                StarExpression(),
                ConstantExpression(None).cast("VARCHAR").alias("ukam_label"),
            )

    settings_as_dict["retain_intermediate_calculation_columns"] = (
        retain_intermediate_calculation_columns
    )
    settings_as_dict["retain_matching_columns"] = retain_matching_columns
    brs = settings_as_dict["blocking_rules_to_generate_predictions"]

    # Check if both blocking rule settings are False
    if not include_full_postcode_block and not include_outside_postcode_block:
        raise ValueError(
            "At least one of 'include_full_postcode_block' or "
            "'include_outside_postcode_block' "
            "must be True. Cannot proceed without any blocking rules."
        )

    if not include_full_postcode_block:
        postcode_rule_sql = (
            block_on("postcode").get_blocking_rule("duckdb").blocking_rule_sql
        )
        filtered_rules = [br for br in brs if br["blocking_rule"] != postcode_rule_sql]
        # An empty rule list would make Splink compare every pair.
        if filtered_rules or additional_blocking_rules or using_bundled_settings:
            brs = filtered_rules

    if not include_outside_postcode_block:
        brs = [block_on("postcode").get_blocking_rule("duckdb").as_dict()]

    if additional_blocking_rules:
        brs.extend(
            {"blocking_rule": rule, "sql_dialect": "duckdb"}
            for rule in additional_blocking_rules
        )

    settings_as_dict["blocking_rules_to_generate_predictions"] = brs

    if _uses_unseen_evidence(settings_as_dict):
        df_addresses_to_match = _ensure_unseen_evidence(df_addresses_to_match)
        df_addresses_to_search_within = _ensure_unseen_evidence(
            df_addresses_to_search_within
        )

    settings = SettingsCreator.from_path_or_dict(settings_as_dict)

    shared_columns = ", ".join(
        column
        for column in df_addresses_to_match.columns
        if column != "original_address_concat"
        and column in df_addresses_to_search_within.columns
    )
    df_addresses_to_match_fix = df_addresses_to_match.select(shared_columns)

    df_addresses_to_search_within_fix = df_addresses_to_search_within.select(
        shared_columns
    )

    if project_input_columns or canonical_cache_path is not None:
        model_settings = settings.get_settings("duckdb")
        queries = ["SELECT " + ", ".join(model_settings._columns_to_select_for_blocking)]
        for rule in model_settings._blocking_rules_to_generate_predictions:
            definition = rule.as_dict()
            queries.append("SELECT 1 WHERE " + definition["blocking_rule"])
            queries.extend(
                "SELECT " + column for column in definition.get("arrays_to_explode", [])
            )
        required_columns = {
            column.name
            for query in queries
            for column in parse_one(query, read="duckdb").find_all(exp.Column)
        }
        columns = [
            column
            for column in df_addresses_to_search_within_fix.columns
            if column in required_columns
        ]
        projection = ", ".join(_quote_identifier(column) for column in columns)
        df_addresses_to_match_fix = df_addresses_to_match_fix.project(projection)
        df_addresses_to_search_within_fix = df_addresses_to_search_within_fix.project(
            projection
        )

    if canonical_cache_path is not None:
        encoded_types = {
            column: kind
            for column, kind in zip(
                df_addresses_to_search_within_fix.columns,
                df_addresses_to_search_within_fix.types,
                strict=True,
            )
            if column in columns and not _parquet_preserves_type(kind)
        }
        cache_path = Path(canonical_cache_path)
        if not cache_path.exists():
            cache_projection = ", ".join(
                f"to_json({_quote_identifier(column)})::VARCHAR "
                f"AS {_quote_identifier(column)}"
                if column in encoded_types
                else _quote_identifier(column)
                for column in columns
            )
            df_addresses_to_search_within_fix.project(cache_projection).write_parquet(
                str(cache_path), compression="zstd"
            )
        cached_canonical = con.read_parquet(str(cache_path))
        if cached_canonical.columns != columns:
            raise ValueError("Canonical matching cache schema changed between chunks.")
        if encoded_types:
            restored = []
            for column, kind in encoded_types.items():
                quoted = _quote_identifier(column)
                expression = f"{quoted}::JSON"
                if kind.id == "enum":
                    expression = f"json_extract_string({expression}, '$')"
                restored.append(f"CAST({expression} AS {kind}) AS {quoted}")
            cached_canonical = cached_canonical.project(
                f"* REPLACE ({', '.join(restored)})"
            )
        df_addresses_to_search_within_fix = cached_canonical

    api = _PreparedDuckDBAPI if compact and project_input_columns else DuckDBAPI
    db_api = api(connection=con)
    input_frames = []
    for table_name, relation in (
        ("m_", df_addresses_to_match_fix),
        ("c_", df_addresses_to_search_within_fix),
    ):
        frame = db_api.register(
            relation,
            dataset_display_name=table_name,
            table_name=f"__splink__input_{table_name}{_uid()}",
        )
        input_frames.append(frame)
        if owned_splink_frames is not None:
            owned_splink_frames.append(frame)

    linker = Linker(
        input_frames,
        settings=settings,
        log_level=None,
    )

    for i in range(1, 4):
        df = precomputed_numeric_tf_table.select(
            ColumnExpression("numeric_token").alias(f"numeric_token_{i}"),
            ColumnExpression("tf_numeric_token").alias(f"tf_numeric_token_{i}"),
        )
        tf_frame = linker.table_management.register_term_frequency_lookup(
            db_api.register(df, table_name=f"__splink__numeric_tf_{i}_{_uid()}"),
            f"numeric_token_{i}",
        )
        if owned_splink_frames is not None:
            owned_splink_frames.append(tf_frame)

    return linker
