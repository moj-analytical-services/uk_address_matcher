from __future__ import annotations

from functools import lru_cache
from importlib.resources import files
from typing import TYPE_CHECKING, Literal

from uk_address_matcher.cleaning.local_keys import _premises_suffix_sql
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


def _caller_limits(weight: float, lead: float | None) -> list[tuple[str, str]]:
    conditions = [("minimum_match_weight", f"match_weight >= {weight}")]
    if lead is not None:
        conditions.append(
            (
                "minimum_distinguishability",
                f"distinguishability IS NULL OR distinguishability >= {lead}",
            )
        )
    return conditions


def _acceptance_conditions(
    profile: str, weight: float, lead: float | None | Literal["auto"]
) -> list[tuple[str, str]]:
    if lead == "auto":
        lead = 0.1
    conditions = _caller_limits(weight, lead)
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


@lru_cache(maxsize=None)
def _acceptance_sql(name: str) -> str:
    return (
        files("uk_address_matcher.data")
        .joinpath("learned_acceptance")
        .joinpath(f"{name}.sql")
        .read_text(encoding="utf-8")
        .strip()
        .removesuffix(";")
    )


def _apply_learned_acceptance(
    con: duckdb.DuckDBPyConnection,
    accepted: duckdb.DuckDBPyRelation,
    best: duckdb.DuckDBPyRelation,
    adjusted: duckdb.DuckDBPyRelation,
    raw: duckdb.DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
    *,
    canonical: duckdb.DuckDBPyRelation | None = None,
) -> duckdb.DuckDBPyRelation:
    reports = _learned_reports_with_support(
        con, accepted, best, adjusted, raw, profile, canonical=canonical
    )
    return reports.project("* EXCLUDE (first_pass_support)")


def _learned_reports_with_support(
    con: duckdb.DuckDBPyConnection,
    accepted: duckdb.DuckDBPyRelation,
    best: duckdb.DuckDBPyRelation,
    adjusted: duckdb.DuckDBPyRelation,
    raw: duckdb.DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
    *,
    canonical: duckdb.DuckDBPyRelation | None = None,
) -> duckdb.DuckDBPyRelation:
    """Retain support only on reports that survived the full first pass."""
    recovery = ""
    if (
        profile == "balanced"
        and canonical is not None
        and "classificationcode" in canonical.columns
    ):
        recovery = f"""
            OR proposals.id IN (
                WITH premises_inputs AS (
                    SELECT p.id, a.postcode_r AS postcode, a.clean_full_address_r
                        AS clean_full_address
                    FROM proposals p
                    JOIN accepted w ON w.ukam_address_id_r = p.id
                    JOIN adjusted a ON a.ukam_address_id_r = p.id
                        AND a.ukam_address_id_l = w.ukam_address_id_l
                    WHERE p.status = 'scored' AND p.balanced_uprn IS NULL
                        AND p.weight >= 8 AND w.distinguishability >= 8
                        AND a.postcode_l = a.postcode_r AND a.postcode_r <> ''
                ), support AS ({_premises_suffix_sql(canonical)})
                SELECT s.id FROM support s
                JOIN accepted w ON w.ukam_address_id_r = s.id AND w.unique_id_l = s.uprn
                WHERE s.is_venue
            )
        """
    return con.sql(f"""
        WITH accepted AS MATERIALIZED ({accepted.sql_query()}),
        cases AS (
            SELECT ukam_address_id_r AS id, ukam_address_id_r AS i,
                unique_id_l AS emitted, match_weight AS weight
            FROM accepted
        ),
        best AS ({best.sql_query()}),
        adjusted AS ({adjusted.sql_query()}),
        raw AS ({raw.sql_query()}),
        ukam_features AS MATERIALIZED ({_acceptance_sql("features")}),
        ukam_scores AS MATERIALIZED ({_acceptance_sql("model")}),
        proposals AS ({_acceptance_sql("decide")})
        SELECT accepted.*, proposals.support AS first_pass_support
        FROM accepted
        JOIN proposals ON proposals.id = accepted.ukam_address_id_r
        WHERE CASE
            WHEN proposals.status = 'missing or invalid score'
            THEN error('Missing model evidence for eligible reports')
            ELSE proposals.{profile}_uprn IS NOT NULL {recovery}
        END
    """)


def _contextual_eligibility(
    con: duckdb.DuckDBPyConnection,
    shortlist: duckdb.DuckDBPyRelation,
    source: duckdb.DuckDBPyRelation,
    minimum_match_weight: float,
    minimum_distinguishability: float | None,
) -> duckdb.DuckDBPyRelation:
    """Check each property against caller limits and all rival premises."""
    limits = _caller_limits(minimum_match_weight, minimum_distinguishability)
    # Compare the runner-up with the leader, preserving its published gap to third.
    alternate = shortlist.project("""
        * REPLACE (IF(candidate_rank = 2, 1, 2) AS candidate_rank,
            match_weight - max(match_weight) OVER (PARTITION BY ukam_address_id_r)
                AS distinguishability)
    """)
    allowed = _accept_shortlist(con, shortlist, source, limits).union(
        _accept_shortlist(con, alternate, source, limits)
    )
    return con.sql(f"""
        SELECT b.ukam_address_id_r AS input_id, b.candidate_rank AS original_rank,
            a.unique_id_l IS NOT NULL AS allowed
        FROM ({shortlist.sql_query()}) b
        LEFT JOIN ({allowed.sql_query()}) a USING (ukam_address_id_r, unique_id_l)
        WHERE b.candidate_rank <= 2
    """)
