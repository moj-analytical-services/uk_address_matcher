"""Optional deterministic business-rates stage for explicit sub-premises."""

from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.commercial import _commercial_reference
from uk_address_matcher.linking_model.matching.stages._sql_helpers import run_sql_pipeline
from uk_address_matcher.linking_model.matching.stages.base_stage import MatchingStage
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage

if TYPE_CHECKING:
    import duckdb

    from uk_address_matcher.sql_pipeline.runner import DebugOptions


class _RatesPremiseStage(MatchingStage):
    """Retrieve a unique commercial alias containing the entire sub-premise."""

    def find_matches(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        debug_options: DebugOptions | None = None,
        explain: bool = False,
    ) -> duckdb.DuckDBPyRelation | None:
        return run_sql_pipeline(
            con=con,
            pipeline_stages=[_rates_premises()],
            stage_name=stage_name,
            df_unmatched=df_unmatched,
            df_canonical=_commercial_reference(df_canonical),
            debug_options=debug_options,
            explain=explain,
        )


@pipeline_stage(
    name="rates_premises",
    description="Require a complete, unambiguous commercial sub-premise phrase.",
    tags=["matching"],
)
def _rates_premises() -> list[CTEStep]:
    levels = vocab.alternation("floor_prefixes")
    positions = vocab.alternation(["commercial_positions", "depth_positions"])
    direction = rf"\b({levels}) FLOOR ({positions})\b"
    unit = r"\b(UNIT|SUITE|OFFICE|ROOM|SHOP) ([A-Z]|[A-Z]?[0-9]+[A-Z]?)\b"
    return [
        CTEStep(
            "rates_inputs",
            rf"""
            SELECT ukam_address_id AS id, clean_full_address AS phrase, postcode,
                split_part(postcode, ' ', 1) AS district,
                regexp_matches(clean_full_address, '{direction}') AS positioned
            FROM {{__ukam__tmp_messy_addresses}}
            WHERE regexp_full_match(postcode,
                    '[A-Z]{{1,2}}[0-9][A-Z0-9]? [0-9][A-Z]{{2}}')
                AND len(string_split(clean_full_address, ' ')) >= 5
                AND (positioned OR len(list_distinct(regexp_extract_all(
                    clean_full_address, '{unit}', 1))) >= 2)
                AND NOT regexp_matches(clean_full_address, '\b(AND|TO|EXCLUDING)\b|[-/&]')
        """,
        ),
        CTEStep(
            "rates_unique",
            rf"""
            SELECT i.id AS ukam_address_id,
                min(c.ukam_address_id) AS canonical_ukam_address_id,
                min(c.unique_id) AS resolved_canonical_id,
                '{MatchReason.RATES_PREMISE.value}' AS match_reason
            FROM {{rates_inputs}} i
            JOIN {{__ukam__tmp_canonical_addresses}} c
                ON i.district = split_part(c.postcode, ' ', 1)
            WHERE c.classificationcode LIKE 'C%' AND c.unique_id IS NOT NULL
                AND (i.positioned OR i.postcode = c.postcode)
                AND contains(' ' || c.clean_full_address || ' ', ' ' || i.phrase || ' ')
                AND regexp_extract_all(c.clean_full_address, '{unit}')
                    = regexp_extract_all(i.phrase, '{unit}')
                AND regexp_extract_all(c.clean_full_address, '{direction}')
                    = regexp_extract_all(i.phrase, '{direction}')
                AND NOT regexp_matches(c.clean_full_address,
                    '\b(FLOORS|EXCLUDING)\b|\bAND (UNIT|SUITE|ROOM|OFFICE|SHOP)\b')
            GROUP BY i.id HAVING count(DISTINCT c.unique_id) = 1
        """,
        ),
    ]
