from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from duckdb import InvalidInputException

from uk_address_matcher.cleaning.local_keys import add_local_key_features
from uk_address_matcher.cleaning.steps.roadlike_places import (
    add_road_blocking_features,
)
from uk_address_matcher.linking_model.matching.stages.base_stage import MatchingStage
from uk_address_matcher.post_linkage.distinguishing_features.numeric_range import (
    NumericRangeRerankerConfig,
    ensure_numeric_range_struct,
    project_splink_predictions,
)
from uk_address_matcher.sql_pipeline.helpers import _uid
from uk_address_matcher.sql_pipeline.runner import InputBinding, create_sql_pipeline
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage

if TYPE_CHECKING:
    import duckdb
    from splink import SettingsCreator

    from uk_address_matcher.sql_pipeline.runner import DebugOptions


def _local_key_input_aliases(con: duckdb.DuckDBPyConnection) -> set[str]:
    return {
        row[0]
        for row in con.sql("""
            SELECT view_name FROM duckdb_views()
            WHERE view_name LIKE 'local_key_source%'
                OR view_name LIKE 'local_key_canonical%'
            UNION ALL
            SELECT table_name FROM duckdb_tables()
            WHERE table_name LIKE '__ukam__name_%'
        """).fetchall()
    }


@pipeline_stage(name="preserve_anchored_name_aliases", materialized=True)
def _anchored_name_aliases() -> list[CTEStep]:
    return [
        CTEStep(
            "spacing_predictions",
            """
            SELECT predictions.ukam_address_id_l, predictions.ukam_address_id_r,
                predictions.unique_id_l, predictions.unique_id_r,
                predictions.match_weight, predictions.__spacing_name_factor
            FROM {local_key_source_predictions} predictions
            JOIN {local_key_source_names} source
                ON predictions.ukam_address_id_r::VARCHAR = source.ukam_address_id
            WHERE predictions.__spacing_name_factor > 1
                AND len(source.lk_anchor_uprns) = 1
                AND list_contains(source.lk_anchor_uprns,
                    predictions.unique_id_l::VARCHAR)
                AND map_extract_value(source.lk_level_by_alias,
                    predictions.ukam_address_id_l::VARCHAR) = 2
            """,
        ),
        CTEStep(
            "excluded_aliases",
            """
            SELECT spacing.ukam_address_id_l, spacing.ukam_address_id_r
            FROM {spacing_predictions} spacing
            JOIN {local_key_source_predictions} predictions
                USING (unique_id_l, unique_id_r)
            LEFT JOIN {local_key_source_names} source
                ON predictions.ukam_address_id_r::VARCHAR = source.ukam_address_id
            WHERE coalesce(map_extract_value(source.lk_level_by_alias,
                predictions.ukam_address_id_l::VARCHAR), 0) <> 2
            GROUP BY spacing.ukam_address_id_l, spacing.ukam_address_id_r,
                spacing.match_weight, spacing.__spacing_name_factor
            HAVING spacing.match_weight >= max(predictions.match_weight)
                AND spacing.match_weight - log2(spacing.__spacing_name_factor)
                    < max(predictions.match_weight)
            """,
        ),
    ]


def _preserve_anchored_name_aliases(
    con: duckdb.DuckDBPyConnection,
    predictions: duckdb.DuckDBPyRelation,
    source: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    if "mw_postcode_distinguishing_name" not in predictions.columns:
        return predictions
    contribution = "mw_postcode_distinguishing_name"
    if "mw_tf_adj_postcode_distinguishing_name" in predictions.columns:
        contribution += " + coalesce(mw_tf_adj_postcode_distinguishing_name, 0.0)"
    factor = f"pow(2.0, ({contribution}))"
    if (
        next(
            iter(
                source.filter("""
        len(lk_anchor_uprns) = 1 AND list_contains(map_values(lk_level_by_alias), 2)
    """)
                .limit(1)
                .fetchall()
            ),
            None,
        )
        is None
    ):
        return predictions
    excluded = create_sql_pipeline(
        con,
        [
            InputBinding(
                "local_key_source_predictions",
                predictions.select(
                    "ukam_address_id_l, ukam_address_id_r, unique_id_l, unique_id_r, "
                    f"match_weight, ({factor}) AS __spacing_name_factor"
                ),
            ),
            InputBinding(
                "local_key_source_names",
                source.select(
                    "ukam_address_id::VARCHAR AS ukam_address_id, "
                    "lk_level_by_alias, lk_anchor_uprns"
                ),
            ),
        ],
        stage_specs=[_anchored_name_aliases],
        pipeline_name="Preserve exact anchored name aliases",
    ).run()
    excluded_name = f"__ukam__name_alias_exclusions_{_uid()}"
    con.execute(
        f'CREATE TEMP TABLE "{excluded_name}" AS {excluded.sql_query()}'
    ).fetchall()
    excluded = con.table(excluded_name)
    prediction_alias = f"local_key_source_unfiltered_predictions_{_uid()}"
    return predictions.query(
        prediction_alias,
        f"""
        SELECT predictions.* FROM "{prediction_alias}" predictions
        ANTI JOIN ({excluded.sql_query()}) excluded
            USING (ukam_address_id_l, ukam_address_id_r)
    """,
    )


def _prepare_inferred_road_scoring_features(
    con: duckdb.DuckDBPyConnection,
    df_unmatched: duckdb.DuckDBPyRelation,
    df_canonical: duckdb.DuckDBPyRelation,
    canonical_road_keys_path: str | None = None,
    roadlike_places: duckdb.DuckDBPyRelation | None = None,
) -> tuple[duckdb.DuckDBPyRelation, duckdb.DuckDBPyRelation]:
    # TODO(ThomasHepworth): remove in 2.0; support the legacy explicit road-key file.
    if "road_1_norm" not in df_canonical.columns and canonical_road_keys_path:
        escaped_path = canonical_road_keys_path.replace("'", "''")
        df_canonical = con.sql(
            "SELECT canonical.*, road.road_1_norm "
            f"FROM ({df_canonical.sql_query()}) AS canonical "
            f"LEFT JOIN read_parquet('{escaped_path}') AS road "
            "USING (ukam_address_id)"
        )
    elif "road_1_norm" not in df_canonical.columns and roadlike_places is not None:
        df_canonical = add_road_blocking_features(
            con,
            df_canonical,
            roadlike_places=roadlike_places,
        )

    if "road_1_norm" in df_canonical.columns:
        if "road_1_norm" not in df_unmatched.columns:
            if roadlike_places is not None:
                df_unmatched = add_road_blocking_features(
                    con,
                    df_unmatched,
                    roadlike_places=roadlike_places,
                )
            else:
                # TODO(ThomasHepworth): remove in 2.0; keep legacy callers neutral.
                df_unmatched = df_unmatched.select("*, NULL::VARCHAR AS road_1_norm")
    else:
        if "road_1_norm" not in df_unmatched.columns:
            # TODO(ThomasHepworth): remove in 2.0; keep legacy callers neutral.
            df_unmatched = df_unmatched.select("*, NULL::VARCHAR AS road_1_norm")
        # TODO(ThomasHepworth): remove in 2.0; keep legacy callers neutral.
        df_canonical = df_canonical.select("*, NULL::VARCHAR AS road_1_norm")

    return df_unmatched, df_canonical


_ROAD_TAIL_WORDS = (
    "AVENUE",
    "CLOSE",
    "COURT",
    "CRESCENT",
    "DRIVE",
    "GARDENS",
    "GREEN",
    "GROVE",
    "HILL",
    "LANE",
    "MEWS",
    "PARADE",
    "PLACE",
    "ROAD",
    "ROW",
    "SQUARE",
    "STREET",
    "TERRACE",
    "VIEW",
    "WALK",
    "WAY",
    "WYND",
)
_GENERIC_PREMISE_WORDS = (
    "A",
    "AN",
    "AND",
    "AT",
    "BUILDING",
    "COTTAGE",
    "GREAT",
    "HIGH",
    "HOUSE",
    "LITTLE",
    "MAIN",
    "NEW",
    "OF",
    "OLD",
    "PROPERTY",
    "THE",
    "TO",
    "UNIT",
    "VIA",
)


def _sql_strings(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def _premise_conflict_sql() -> str:
    road_words = _sql_strings(_ROAD_TAIL_WORDS)
    generic_words = _sql_strings(
        _GENERIC_PREMISE_WORDS
        + (
            "ANNEX",
            "ANNEXE",
            "CABIN",
            "CABINS",
            "CARAVAN",
            "CARAVANS",
            "CHALET",
            "CHALETS",
            "EAST",
            "FFLAT",
            "FLAT",
            "HIGHER",
            "LOWER",
            "NORTH",
            "SOUTH",
            "STEADING",
            "STEADINGS",
            "STUDIO",
            "STUDIOS",
            "UPPER",
            "WEST",
        )
    )
    return f"""
        premise_inputs AS (
            SELECT
                winner.ukam_address_id_r,
                CASE
                    WHEN LENGTH(REGEXP_EXTRACT_ALL(
                        SPLIT_PART(
                            UPPER(COALESCE(winner.address_concat_r, '')),
                            ',',
                            1
                        ),
                        '[A-Z]+',
                        0
                    )) >= 2
                        THEN REGEXP_EXTRACT_ALL(
                            SPLIT_PART(
                                UPPER(COALESCE(winner.address_concat_r, '')),
                                ',',
                                1
                            ),
                            '[A-Z]+',
                            0
                        )
                    ELSE REGEXP_EXTRACT_ALL(
                        UPPER(COALESCE(winner.clean_full_address_r, '')),
                        '[A-Z]+',
                        0
                    )
                END AS source_raw_words,
                REGEXP_EXTRACT_ALL(
                    UPPER(COALESCE(winner.clean_full_address_l, '')),
                    '[A-Z]+',
                    0
                ) AS winner_raw_words,
                REGEXP_EXTRACT_ALL(
                    UPPER(COALESCE(rival.clean_full_address_l, '')),
                    '[A-Z]+',
                    0
                ) AS rival_raw_words
            FROM ordinary_winners AS winner
            JOIN ranked_shortlist AS rival
              ON rival.ukam_address_id_r = winner.ukam_address_id_r
             AND rival.unique_id_l <> winner.unique_id_l
            WHERE winner.is_numericless
              AND COALESCE(winner.source_postcode, '') <> ''
              AND COALESCE(winner.postcode_l, '') <> ''
              AND COALESCE(rival.postcode_l, '') <> ''
              AND UPPER(REPLACE(winner.source_postcode, ' ', ''))
                  = UPPER(REPLACE(winner.postcode_l, ' ', ''))
              AND UPPER(REPLACE(winner.postcode_l, ' ', ''))
                  = UPPER(REPLACE(rival.postcode_l, ' ', ''))
        ),
        premise_road_positions AS (
            SELECT
                *,
                LIST_MIN(LIST_FILTER(
                    RANGE(1, LENGTH(source_raw_words) + 1),
                    lambda position: LIST_EXTRACT(source_raw_words, position)
                        IN ({road_words})
                )) AS source_road_position,
                LIST_MIN(LIST_FILTER(
                    RANGE(1, LENGTH(winner_raw_words) + 1),
                    lambda position: LIST_EXTRACT(winner_raw_words, position)
                        IN ({road_words})
                )) AS winner_road_position,
                LIST_MIN(LIST_FILTER(
                    RANGE(1, LENGTH(rival_raw_words) + 1),
                    lambda position: LIST_EXTRACT(rival_raw_words, position)
                        IN ({road_words})
                )) AS rival_road_position
            FROM premise_inputs
        ),
        premise_words AS (
            SELECT
                ukam_address_id_r,
                LIST_SLICE(
                    source_raw_words,
                    1,
                    LEAST(6, COALESCE(source_road_position - 1, 6))
                ) AS source_premise_words,
                LIST_SLICE(
                    winner_raw_words,
                    1,
                    LEAST(6, COALESCE(winner_road_position - 1, 6))
                ) AS winner_premise_words,
                LIST_SLICE(
                    rival_raw_words,
                    1,
                    LEAST(6, COALESCE(rival_road_position - 1, 6))
                ) AS rival_premise_words
            FROM premise_road_positions
        ),
        premise_features AS (
            SELECT
                *,
                LIST_DISTINCT(LIST_FILTER(
                    LIST_TRANSFORM(
                        LIST_SLICE(source_premise_words, 1, 5),
                        lambda word: CASE
                            WHEN word IN ('ANNEX', 'ANNEXE') THEN 'ANNEXE'
                            WHEN word IN ('FFLAT', 'FLAT') THEN 'FLAT'
                            WHEN word IN ('STEADING', 'STEADINGS') THEN 'STEADING'
                            WHEN word IN ('CABIN', 'CABINS') THEN 'CABIN'
                            WHEN word IN ('CHALET', 'CHALETS') THEN 'CHALET'
                            WHEN word IN ('CARAVAN', 'CARAVANS') THEN 'CARAVAN'
                            WHEN word IN ('STUDIO', 'STUDIOS') THEN 'STUDIO'
                        END
                    ),
                    lambda word_type: word_type IS NOT NULL
                )) AS source_types,
                LIST_DISTINCT(LIST_FILTER(
                    LIST_TRANSFORM(
                        LIST_SLICE(winner_premise_words, 1, 5),
                        lambda word: CASE
                            WHEN word IN ('ANNEX', 'ANNEXE') THEN 'ANNEXE'
                            WHEN word IN ('FFLAT', 'FLAT') THEN 'FLAT'
                            WHEN word IN ('STEADING', 'STEADINGS') THEN 'STEADING'
                            WHEN word IN ('CABIN', 'CABINS') THEN 'CABIN'
                            WHEN word IN ('CHALET', 'CHALETS') THEN 'CHALET'
                            WHEN word IN ('CARAVAN', 'CARAVANS') THEN 'CARAVAN'
                            WHEN word IN ('STUDIO', 'STUDIOS') THEN 'STUDIO'
                        END
                    ),
                    lambda word_type: word_type IS NOT NULL
                )) AS winner_types,
                LIST_DISTINCT(LIST_FILTER(
                    LIST_TRANSFORM(
                        LIST_SLICE(rival_premise_words, 1, 5),
                        lambda word: CASE
                            WHEN word IN ('ANNEX', 'ANNEXE') THEN 'ANNEXE'
                            WHEN word IN ('FFLAT', 'FLAT') THEN 'FLAT'
                            WHEN word IN ('STEADING', 'STEADINGS') THEN 'STEADING'
                            WHEN word IN ('CABIN', 'CABINS') THEN 'CABIN'
                            WHEN word IN ('CHALET', 'CHALETS') THEN 'CHALET'
                            WHEN word IN ('CARAVAN', 'CARAVANS') THEN 'CARAVAN'
                            WHEN word IN ('STUDIO', 'STUDIOS') THEN 'STUDIO'
                        END
                    ),
                    lambda word_type: word_type IS NOT NULL
                )) AS rival_types,
                LIST_FILTER(
                    LIST_SLICE(source_premise_words, 1, 4),
                    lambda word: word IN (
                        'NORTH', 'SOUTH', 'EAST', 'WEST',
                        'UPPER', 'LOWER', 'HIGHER'
                    )
                ) AS source_directions,
                LIST_FILTER(
                    LIST_SLICE(winner_premise_words, 1, 4),
                    lambda word: word IN (
                        'NORTH', 'SOUTH', 'EAST', 'WEST',
                        'UPPER', 'LOWER', 'HIGHER'
                    )
                ) AS winner_directions,
                LIST_FILTER(
                    LIST_SLICE(rival_premise_words, 1, 4),
                    lambda word: word IN (
                        'NORTH', 'SOUTH', 'EAST', 'WEST',
                        'UPPER', 'LOWER', 'HIGHER'
                    )
                ) AS rival_directions,
                LIST_FILTER(
                    source_premise_words,
                    lambda word: word NOT IN ({generic_words})
                ) AS source_site_words,
                LIST_FILTER(
                    winner_premise_words,
                    lambda word: word NOT IN ({generic_words})
                ) AS winner_site_words,
                LIST_FILTER(
                    rival_premise_words,
                    lambda word: word NOT IN ({generic_words})
                ) AS rival_site_words
            FROM premise_words
        ),
        premise_conflicts AS (
            SELECT DISTINCT ukam_address_id_r
            FROM premise_features
            WHERE LENGTH(LIST_INTERSECT(
                LIST_INTERSECT(source_site_words, winner_site_words),
                rival_site_words
            )) > 0
              AND (
                (
                    LENGTH(source_types) = 1
                    AND NOT LIST_HAS_ANY(winner_types, source_types)
                    AND LIST_HAS_ALL(rival_types, source_types)
                )
                OR (
                    LENGTH(LIST_INTERSECT(
                        source_directions,
                        rival_directions
                    )) > 0
                    AND LENGTH(LIST_INTERSECT(
                        winner_directions,
                        FLATTEN(LIST_TRANSFORM(
                            LIST_INTERSECT(
                                source_directions,
                                rival_directions
                            ),
                            lambda direction: CASE
                                WHEN direction = 'NORTH' THEN ['SOUTH']
                                WHEN direction = 'SOUTH' THEN ['NORTH']
                                WHEN direction = 'EAST' THEN ['WEST']
                                WHEN direction = 'WEST' THEN ['EAST']
                                WHEN direction = 'UPPER' THEN ['LOWER']
                                WHEN direction = 'HIGHER' THEN ['LOWER']
                                WHEN direction = 'LOWER'
                                    THEN ['UPPER', 'HIGHER']
                                ELSE []::VARCHAR[]
                            END
                        ))
                    )) > 0
                )
              )
        )
    """


def _numericless_source_context(
    df_unmatched: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    numericless = (
        "COALESCE(LENGTH(numeric_tokens) = 0, FALSE)"
        if "numeric_tokens" in df_unmatched.columns
        else "FALSE"
    )
    original_address = (
        "original_address_concat"
        if "original_address_concat" in df_unmatched.columns
        else "NULL::VARCHAR"
    )
    clean_address = (
        "clean_full_address"
        if "clean_full_address" in df_unmatched.columns
        else "NULL::VARCHAR"
    )
    return df_unmatched.select(
        "ukam_address_id, "
        f"{original_address} AS original_address_concat, "
        f"{clean_address} AS clean_full_address, "
        f"postcode, {numericless} AS is_numericless"
    )


def _apply_final_acceptance(
    con: duckdb.DuckDBPyConnection,
    df_best: duckdb.DuckDBPyRelation,
    source_context: duckdb.DuckDBPyRelation,
    stage: SplinkStage,
) -> duckdb.DuckDBPyRelation:
    ordinary_filter = stage._final_acceptance_filter_sql()
    premise_ctes = _premise_conflict_sql()
    return con.sql(
        f"""
        WITH
            ranked_shortlist AS (
                SELECT
                    best.*,
                    source.is_numericless,
                    source.clean_full_address AS clean_full_address_r,
                    source.postcode AS source_postcode
                FROM ({df_best.sql_query()}) AS best
                JOIN ({source_context.sql_query()}) AS source
                  ON source.ukam_address_id = best.ukam_address_id_r
            ),
            ordinary_winners AS (
                SELECT *
                FROM ranked_shortlist
                WHERE candidate_rank = 1
                  AND {ordinary_filter}
                  AND unique_id_l IS NOT NULL
            ),
            {premise_ctes}
        SELECT winner.* EXCLUDE (
            is_numericless,
            clean_full_address_r,
            source_postcode
        )
        FROM ordinary_winners AS winner
        WHERE TRUE
          AND NOT EXISTS (
              SELECT 1
              FROM premise_conflicts AS conflict
              WHERE conflict.ukam_address_id_r = winner.ukam_address_id_r
          )
        """
    )


@dataclass(repr=False)
class SplinkStage(MatchingStage):
    """Probabilistic matching stage built on Splink.

    This stage is usually placed last because it is the only stage that emits a
    score and therefore requires threshold tuning. Earlier deterministic stages
    should remove the obvious high-precision matches first, leaving Splink to
    handle the harder residual cases.

    The stage returns the standard match columns plus two key diagnostics:

    - ``match_weight``: the strength of evidence for the selected canonical
      candidate. Higher is better.
    - ``distinguishability``: the gap in ``match_weight`` between the best
      candidate and the next best candidate for the same messy record. Higher
      means the winner is clearer. ``NULL`` usually means there was only one
      candidate left after blocking.

    ``acceptance_profile`` controls how sensitive the final decision is to
    false positives. ``"balanced"`` targets the pooled F1 optimum, while
    ``"precision"`` applies a stricter post-reranking boundary.

    Args:
        predict_threshold_match_weight: Initial minimum score passed to
            ``linker.inference.predict()``. Lower values retain more candidate
            pairs for later refinement.
        improve_threshold_match_weight: Minimum score considered when applying
            the token-based score adjustment step.
        improve_top_n_matches: Number of top candidate pairs per messy address
            to retain for the token-based score adjustment step.
        improve_use_bigrams: Whether the token-based improvement step should
            use bigrams as well as single tokens.
        use_relation_marker_reranker: Whether to apply the optional relation-
            marker score adjustment after token-based reranking.
        reranker_token_reward_multiplier: Multiplier for distinctive token
            agreement in the local reranker.
        reranker_bigram_reward_multiplier: Multiplier for distinctive bigram
            agreement in the local reranker.
        acceptance_profile: Final acceptance formula. ``"balanced"`` requires
            ``MW + 2.5 * gap >= 11.35``. ``"precision"`` requires
            ``gap >= max(0, 12.85 - 0.12 * MW)``.
        minimum_match_weight: Minimum ``match_weight`` required after reranking.
        minimum_distinguishability: Minimum distinguishability required after
            reranking. ``NULL`` distinguishability is accepted as a
            single-candidate result.
        final_match_weight_threshold: Deprecated alias for
            ``minimum_match_weight``.
        final_distinguishability_threshold: Deprecated alias for
            ``minimum_distinguishability``. ``None`` disables that minimum.
        include_full_postcode_block: Whether to include a strict full-postcode
            blocking rule when generating Splink candidate pairs.
        include_outside_postcode_block: Whether to include broader blocking
            rules that can generate candidate pairs across postcode boundaries.
        additional_columns_to_retain: Extra columns to keep in the Splink
            predictions and downstream inspection output.
        settings: Optional custom Splink settings object. Leave as ``None`` to
            use the library defaults.
        retain_intermediate_calculation_columns: Retain Splink comparison
            columns needed for debugging and waterfall charts.
    """

    # Prediction threshold for initial Splink predict() call
    predict_threshold_match_weight: float = -20

    # Threshold for improve_predictions_using_distinguishing_tokens
    improve_threshold_match_weight: float = -20
    improve_top_n_matches: int = 5
    improve_use_bigrams: bool = True
    use_relation_marker_reranker: bool = False
    reranker_token_reward_multiplier: float = 3.0
    reranker_bigram_reward_multiplier: float = 2.2

    acceptance_profile: Literal["balanced", "precision"] = "balanced"
    minimum_match_weight: float = -20.0
    minimum_distinguishability: float | None = 0.1

    # Deprecated aliases retained for compatibility during the API transition.
    final_match_weight_threshold: float = field(default=-20.0, repr=False)
    final_distinguishability_threshold: float | None = field(default=0.1, repr=False)

    # Blocking configuration
    include_full_postcode_block: bool = False
    include_outside_postcode_block: bool = True

    # Additional columns to retain through Splink
    additional_columns_to_retain: list[str] | None = field(default=None)

    # Advanced: supply custom Splink settings
    settings: SettingsCreator | None = field(default=None, repr=False)

    # Whether to retain intermediate calculation columns (for debugging)
    retain_intermediate_calculation_columns: bool = False

    canonical_road_keys_path: str | None = None
    roadlike_places: duckdb.DuckDBPyRelation | None = field(
        default=None,
        init=False,
        repr=False,
        compare=False,
    )

    # Populated after find_matches runs — used by MatchResult for inspection
    linker: Any = field(default=None, init=False, repr=False)
    predictions_table: str | None = field(default=None, init=False, repr=False)
    improved_predictions_table: str | None = field(default=None, init=False, repr=False)
    best_matches_table: str | None = field(default=None, init=False, repr=False)

    _owned_splink_frames: tuple = field(default=(), init=False, repr=False)
    _canonical_cache_path: str | None = field(
        default=None, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if self.acceptance_profile not in {"balanced", "precision"}:
            raise ValueError("acceptance_profile must be 'balanced' or 'precision'.")

        if self.final_match_weight_threshold != -20.0:
            if (
                self.minimum_match_weight != -20.0
                and self.minimum_match_weight != self.final_match_weight_threshold
            ):
                raise ValueError(
                    "Set minimum_match_weight or final_match_weight_threshold, not both."
                )
            self.minimum_match_weight = self.final_match_weight_threshold
        self.final_match_weight_threshold = self.minimum_match_weight

        if self.final_distinguishability_threshold != 0.1:
            if (
                self.minimum_distinguishability != 0.1
                and self.minimum_distinguishability
                != self.final_distinguishability_threshold
            ):
                raise ValueError(
                    "Set minimum_distinguishability or "
                    "final_distinguishability_threshold, not both."
                )
            self.minimum_distinguishability = self.final_distinguishability_threshold
        self.final_distinguishability_threshold = self.minimum_distinguishability

    def _final_acceptance_filter_sql(self) -> str:
        """Build the post-reranking acceptance filter."""
        filters = [f"match_weight >= {self.minimum_match_weight}"]
        if self.minimum_distinguishability is not None:
            filters.append(
                "(distinguishability IS NULL "
                f"OR distinguishability >= {self.minimum_distinguishability})"
            )
        filters.append(
            "(NOT COALESCE(is_numericless, FALSE) "
            "OR distinguishability IS NULL "
            "OR distinguishability >= "
            "GREATEST(0.0, 0.55 - 0.45 * "
            "GREATEST(match_weight - 10.0, 0.0)))"
        )
        if self.acceptance_profile == "balanced":
            filters.append(
                "(distinguishability IS NULL "
                "OR match_weight + 2.5 * distinguishability >= 11.35)"
            )
        elif self.acceptance_profile == "precision":
            filters.append(
                "(distinguishability IS NULL "
                "OR distinguishability >= "
                "GREATEST(0.0, 12.85 - 0.12 * match_weight))"
            )
        return " AND ".join(filters)

    def _release_splink_tables(self) -> None:
        """Drop this run's Splink tables via Splink's public API."""
        for frame in self._owned_splink_frames:
            frame.drop_table_from_database_and_remove_from_cache(
                force_non_splink_table=True
            )
        self._owned_splink_frames = ()

    def find_matches(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        debug_options: DebugOptions | None = None,
        explain: bool = False,
    ) -> duckdb.DuckDBPyRelation | None:
        from uk_address_matcher.linking_model.splink_model import _get_linker
        from uk_address_matcher.post_linkage.analyse_results import (
            best_matches_with_distinguishability,
        )
        from uk_address_matcher.post_linkage.distinguishing_features import (
            learned_reranking,
            relation_markers,
        )
        from uk_address_matcher.post_linkage.identify_distinguishing_tokens import (
            _improve_predictions_using_distinguishing_tokens,
        )
        from uk_address_matcher.sql_pipeline.helpers import (
            _drop_table_and_registered_aliases,
            _uid,
        )
        from uk_address_matcher.sql_pipeline.match_reasons import MatchReason

        if explain:
            return None

        unmatched_count = df_unmatched.count("*").fetchall()[0][0]
        if unmatched_count == 0:
            return None

        local_key_aliases_before = _local_key_input_aliases(con)
        owned_frames: list = []
        reranker_matches_table: str | None = None
        self.linker = None
        self.predictions_table = None
        self.improved_predictions_table = None
        self.best_matches_table = None
        self._owned_splink_frames = ()
        completed = False
        try:
            source_context = _numericless_source_context(df_unmatched)
            df_unmatched, df_canonical = _prepare_inferred_road_scoring_features(
                con,
                df_unmatched,
                df_canonical,
                canonical_road_keys_path=self.canonical_road_keys_path,
                roadlike_places=self.roadlike_places,
            )

            df_unmatched, df_canonical = add_local_key_features(
                con, df_unmatched, df_canonical
            )

            numeric_range_reranker = NumericRangeRerankerConfig()
            range_metadata_available = (
                "numeric_range" in df_canonical.columns
                and "numeric_range" in df_unmatched.columns
                and "numeric_tokens" in df_canonical.columns
                and "numeric_tokens" in df_unmatched.columns
                and "flat_identity" in df_canonical.columns
                and "flat_identity" in df_unmatched.columns
            )
            if range_metadata_available:
                df_unmatched = ensure_numeric_range_struct(df_unmatched)
                df_canonical = ensure_numeric_range_struct(df_canonical)
                range_input_columns = [
                    "numeric_range",
                    "numeric_tokens",
                    "flat_identity",
                ]
            else:
                numeric_range_reranker = None
                range_input_columns = []
            linker_columns = [
                "common_end_tokens_hist",
                "clean_full_address",
                "postcode",
            ]
            if (
                "road_1_norm" in df_canonical.columns
                and "road_1_norm" in df_unmatched.columns
            ):
                linker_columns.append("road_1_norm")
            linker_columns.extend(
                column
                for column in self.additional_columns_to_retain or []
                if column != "is_numericless"
            )
            linker_columns.extend(range_input_columns)
            linker_columns = list(dict.fromkeys(linker_columns))

            # Step 1: Build linker
            linker = _get_linker(
                df_addresses_to_match=df_unmatched,
                df_addresses_to_search_within=df_canonical,
                con=con,
                include_full_postcode_block=self.include_full_postcode_block,
                include_outside_postcode_block=self.include_outside_postcode_block,
                additional_columns_to_retain=linker_columns or None,
                retain_intermediate_calculation_columns=True,
                retain_signature_map_columns=(
                    self.retain_intermediate_calculation_columns
                ),
                settings=self.settings,
                owned_splink_frames=owned_frames,
                retain_matching_columns=False,
                canonical_cache_path=self._canonical_cache_path,
                project_input_columns=True,
            )

            self.linker = linker

            # Step 2: Predict
            blocked_pairs = linker.inference.compute_blocked_pairs_for_predict_chunk()
            owned_frames.append(blocked_pairs)
            linker.table_management.register_blocked_pairs_for_predict(blocked_pairs)
            df_predict = linker.inference.predict(
                threshold_match_weight=self.predict_threshold_match_weight
            )
            owned_frames.append(df_predict)
            raw_prediction_ddb = df_predict.as_duckdbpyrelation()

            prediction_output = project_splink_predictions(
                con,
                raw_prediction_ddb,
                retain_intermediate_calculation_columns=(
                    self.retain_intermediate_calculation_columns
                ),
            )
            table_name = f"__ukam__splink__predictions__{_uid()}"
            con.execute(
                "CREATE OR REPLACE TEMP TABLE "
                + table_name
                + " AS SELECT * FROM ("
                + prediction_output.sql_query()
                + ")"
            ).fetchall()
            self.predictions_table = table_name
            df_predict_ddb = con.table(table_name)
            df_predict_for_improvement = _preserve_anchored_name_aliases(
                con, raw_prediction_ddb, df_unmatched
            )
            if numeric_range_reranker is None:
                df_predict_for_improvement = project_splink_predictions(
                    con,
                    df_predict_for_improvement,
                    retain_intermediate_calculation_columns=(
                        self.retain_intermediate_calculation_columns
                    ),
                )
            df_improved = _improve_predictions_using_distinguishing_tokens(
                df_predict=df_predict_for_improvement,
                con=con,
                match_weight_threshold=self.improve_threshold_match_weight,
                top_n_matches=self.improve_top_n_matches,
                use_bigrams=self.improve_use_bigrams,
                REWARD_MULTIPLIER=self.reranker_token_reward_multiplier,
                BIGRAM_REWARD_MULTIPLIER=self.reranker_bigram_reward_multiplier,
                additional_columns_to_retain=[
                    column
                    for column in linker_columns
                    if column not in range_input_columns
                    if f"{column}_l" in df_predict_ddb.columns
                    and f"{column}_r" in df_predict_ddb.columns
                ]
                or None,
                numeric_range_reranker=numeric_range_reranker,
                df_addresses_to_match=df_unmatched,
                df_addresses_to_search_within=df_canonical,
                _projection=(
                    "full" if self.retain_intermediate_calculation_columns else "lean"
                ),
            )
            reranker_matches_table = df_improved.alias
            df_improved = learned_reranking.learned_reranker_relation(con, df_improved)
            if self.use_relation_marker_reranker:
                df_improved = relation_markers.improve_predictions_using_relation_markers(
                    df_predict=df_improved,
                    con=con,
                )
            improved_table_name = f"__ukam__splink__improved_predictions__{_uid()}"
            con.execute(
                "CREATE OR REPLACE TEMP TABLE "
                + improved_table_name
                + " AS SELECT * FROM ("
                + df_improved.sql_query()
                + ")"
            ).fetchall()
            self.improved_predictions_table = improved_table_name
            df_improved = con.table(improved_table_name)

            # Step 4: Compute distinguishability and select best match per record
            # This returns an unmaterialised relation
            df_best = best_matches_with_distinguishability(
                df_predict=df_improved,
                df_addresses_to_match=df_unmatched,
                con=con,
                best_match_only=False,
            )

            df_best_name = f"__ukam__splink__best_matches__{_uid()}"
            con.execute(
                "CREATE OR REPLACE TEMP TABLE "
                + df_best_name
                + " AS SELECT * FROM ("
                + df_best.sql_query()
                + ")"
            ).fetchall()
            self.best_matches_table = df_best_name

            # Step 5: Apply thresholds and project to standard columns
            splink_label = MatchReason.SPLINK.value

            range_audit_projection = ""
            range_audit_projection = "".join(
                f", best_match.{column}"
                for column in (
                    "legacy_numeric_bits",
                    "numeric_range_relationship",
                    "numeric_range_guard_passed",
                    "numeric_range_guard_reason",
                    "numeric_range_base_bits",
                    "numeric_range_tf_bits",
                    "numeric_range_adjustment",
                )
                if column in df_best.columns
            )

            accepted = _apply_final_acceptance(
                con,
                con.table(df_best_name),
                source_context,
                self,
            )
            result = con.sql(f"""
                SELECT
                    best_match.ukam_address_id_r AS ukam_address_id,
                    best_match.unique_id_l AS resolved_canonical_id,
                    best_match.ukam_address_id_l AS canonical_ukam_address_id,
                    '{splink_label}' AS match_reason,
                    best_match.match_weight,
                    best_match.distinguishability
                    {range_audit_projection}
                FROM (
                    SELECT *
                    FROM ({accepted.sql_query()}) AS accepted
                ) AS best_match
            """)
            completed = True
            return result
        finally:
            for input_name in _local_key_input_aliases(con) - local_key_aliases_before:
                if input_name.startswith("__ukam__name_"):
                    con.execute(f'DROP TABLE "{input_name}"').fetchall()
                    continue
                with suppress(InvalidInputException):
                    con.unregister(input_name)
            self._owned_splink_frames = tuple(owned_frames)
            if reranker_matches_table is not None:
                _drop_table_and_registered_aliases(con, reranker_matches_table)
            if not completed:
                self._release_splink_tables()
                for table_name in (
                    self.predictions_table,
                    self.improved_predictions_table,
                    self.best_matches_table,
                ):
                    if table_name is not None:
                        _drop_table_and_registered_aliases(con, table_name)
                self.linker = None
                self.predictions_table = None
                self.improved_predictions_table = None
                self.best_matches_table = None
