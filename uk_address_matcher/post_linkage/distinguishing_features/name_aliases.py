from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.sql_pipeline.helpers import _uid
from uk_address_matcher.sql_pipeline.runner import InputBinding, create_sql_pipeline
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage

if TYPE_CHECKING:
    import duckdb


@pipeline_stage(name="preserve_anchored_name_aliases", materialized=True)
def _anchored_name_aliases() -> list[CTEStep]:
    return [
        CTEStep(
            "spacing_predictions",
            """
            SELECT predictions.ukam_address_id_l, predictions.ukam_address_id_r,
                predictions.unique_id_l, predictions.unique_id_r,
                predictions.match_weight, predictions.__spacing_name_factor
            FROM {predictions} predictions
            JOIN {source_names} source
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
            JOIN {predictions} predictions USING (unique_id_l, unique_id_r)
            LEFT JOIN {source_names} source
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


def _has_anchored_name_aliases(source: duckdb.DuckDBPyRelation) -> bool:
    return bool(
        source.filter(
            "len(lk_anchor_uprns) = 1 AND list_contains(map_values(lk_level_by_alias), 2)"
        )
        .limit(1)
        .fetchall()
    )


def _preserve_anchored_name_aliases(
    con: duckdb.DuckDBPyConnection,
    predictions: duckdb.DuckDBPyRelation,
    source: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Exclude aliases that only win within their anchored UPRN on spacing evidence."""
    if (
        "mw_postcode_distinguishing_name" not in predictions.columns
        or not _has_anchored_name_aliases(source)
    ):
        return predictions

    contribution = "mw_postcode_distinguishing_name"
    if "mw_tf_adj_postcode_distinguishing_name" in predictions.columns:
        contribution += " + coalesce(mw_tf_adj_postcode_distinguishing_name, 0.0)"
    uid = _uid()
    excluded = create_sql_pipeline(
        con,
        [
            InputBinding(
                "predictions",
                predictions.select(
                    "ukam_address_id_l, ukam_address_id_r, unique_id_l, unique_id_r, "
                    f"match_weight, pow(2.0, ({contribution})) AS __spacing_name_factor"
                ).set_alias(f"__ukam__name_predictions_{uid}"),
            ),
            InputBinding(
                "source_names",
                source.select(
                    "ukam_address_id::VARCHAR AS ukam_address_id, "
                    "lk_level_by_alias, lk_anchor_uprns"
                ).set_alias(f"__ukam__name_source_names_{uid}"),
            ),
        ],
        stage_specs=[_anchored_name_aliases],
        pipeline_name="Preserve exact anchored name aliases",
    ).run()
    excluded_name = f"__ukam__name_alias_exclusions_{uid}"
    con.execute(
        f'CREATE TEMP TABLE "{excluded_name}" AS {excluded.sql_query()}'
    ).fetchall()
    prediction_alias = f"__ukam__name_unfiltered_predictions_{uid}"
    return predictions.query(
        prediction_alias,
        f"""
        SELECT predictions.* FROM "{prediction_alias}" predictions
        ANTI JOIN "{excluded_name}" USING (ukam_address_id_l, ukam_address_id_r)
        """,
    )
