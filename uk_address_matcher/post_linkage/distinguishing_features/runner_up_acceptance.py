from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.pipelines import _classify_numericless
from uk_address_matcher.post_linkage.distinguishing_features.premise_guard import (
    _premise_conflicts_sql,
)

if TYPE_CHECKING:
    import duckdb


_BALANCED_NUMERICLESS_LEAD = 0.1
_BOUNDARIES = {
    "balanced": (
        "IF(is_numericless, distinguishability + 0.06 * match_weight >= 0.75, "
        "match_weight + 2.5 * distinguishability >= 11.35)"
    ),
    "precision": "distinguishability >= GREATEST(0.0, 12.85 - 0.12 * match_weight)",
}


def _numericless_policy(
    profile: str, weight: float, lead: float | None
) -> dict[str, float | bool | None]:
    return {
        "minimum_match_weight": weight,
        "minimum_distinguishability": (
            max(lead or 0, _BALANCED_NUMERICLESS_LEAD) if profile == "balanced" else lead
        ),
        "premise_conflict_abstention": True,
    }


def _acceptance_conditions(
    profile: str, weight: float, lead: float | None
) -> list[tuple[str, str]]:
    conditions = [("minimum_match_weight", f"match_weight >= {weight}")]
    if lead is not None:
        conditions.append(
            (
                "minimum_distinguishability",
                f"distinguishability IS NULL OR distinguishability >= {lead}",
            )
        )
    if profile == "balanced" and (lead is None or lead < _BALANCED_NUMERICLESS_LEAD):
        conditions.append(
            (
                "minimum_numericless_distinguishability",
                "NOT is_numericless OR distinguishability IS NULL "
                f"OR distinguishability >= {_BALANCED_NUMERICLESS_LEAD}",
            )
        )
    conditions.append(
        (
            f"{profile}_acceptance_boundary",
            f"distinguishability IS NULL OR {_BOUNDARIES[profile]}",
        )
    )
    return conditions


def _acceptance_filter_sql(conditions: list[tuple[str, str]]) -> str:
    return " AND ".join(f"({condition})" for _, condition in conditions)


def _source_context(
    con: duckdb.DuckDBPyConnection, source: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    numericless = "FALSE"
    if "numeric_tokens" in source.columns:
        if "is_numericless" not in source.columns:
            source = _classify_numericless(con, source)
        numericless = "is_numericless"
    address = (
        "clean_full_address"
        if "clean_full_address" in source.columns
        else "NULL::VARCHAR"
    )
    return source.select(
        f"ukam_address_id, {address} AS clean_full_address, "
        f"postcode, {numericless} AS is_numericless"
    )


def _accept_shortlist(
    con: duckdb.DuckDBPyConnection,
    shortlist: duckdb.DuckDBPyRelation,
    source: duckdb.DuckDBPyRelation,
    conditions: list[tuple[str, str]],
    *,
    third_contender_floor: float | None = None,
) -> duckdb.DuckDBPyRelation:
    ordinary_filter = _acceptance_filter_sql(conditions)
    lead_projection = ""
    raw_lead_projection = ""
    if third_contender_floor is not None:
        # The shortlist already ranks distinct UPRNs. Keep the public gap unadjusted.
        lead_projection = f""",
            best.distinguishability AS raw_distinguishability,
            MAX(best.match_weight) FILTER (best.candidate_rank = 3)
                OVER (PARTITION BY best.ukam_address_id_r) AS third_weight,
            CASE WHEN source.is_numericless AND best.candidate_rank = 1
                      AND third_weight >= {third_contender_floor}
                 THEN best.distinguishability - 0.5 * LOG2(
                     1 + POW(2, third_weight -
                         (best.match_weight - best.distinguishability))
                 )
                 ELSE best.distinguishability END AS distinguishability"""
        raw_lead_projection = (
            ", third_weight, raw_distinguishability) "
            "REPLACE (winner.raw_distinguishability AS distinguishability"
        )
    best_columns = "best.* EXCLUDE (distinguishability)" if lead_projection else "best.*"
    return con.sql(f"""
        WITH shortlist AS (
            SELECT {best_columns}, source.is_numericless, source.clean_full_address
                    AS clean_full_address_r,
                UPPER(REPLACE(NULLIF(source.postcode, ''), ' ', '')) AS source_key,
                UPPER(REPLACE(NULLIF(best.postcode_l, ''), ' ', '')) AS candidate_key
                {lead_projection}
            FROM ({shortlist.sql_query()}) AS best
            JOIN ({source.sql_query()}) AS source
              ON source.ukam_address_id = best.ukam_address_id_r
        ),
        ordinary_winners AS (
            SELECT * FROM shortlist
            WHERE candidate_rank = 1 AND unique_id_l IS NOT NULL AND {ordinary_filter}
        ),
        {_premise_conflicts_sql()}
        SELECT winner.* EXCLUDE (is_numericless, clean_full_address_r,
                                 source_key, candidate_key{raw_lead_projection})
        FROM ordinary_winners AS winner
        LEFT JOIN premise_conflicts AS conflict USING (ukam_address_id_r)
        WHERE conflict.ukam_address_id_r IS NULL
    """)
