from __future__ import annotations

import json
from functools import lru_cache
from importlib.resources import files
from typing import TYPE_CHECKING, Literal

from uk_address_matcher.cleaning.local_keys import _premises_suffix_sql
from uk_address_matcher.cleaning.pipelines import _classify_numericless
from uk_address_matcher.post_linkage.distinguishing_features.context import (
    _contextual_reranking_features,
)
from uk_address_matcher.post_linkage.distinguishing_features.premise_guard import (
    _premise_conflicts_sql,
)
from uk_address_matcher.sql_pipeline.helpers import _uid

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
    profile: str, weight: float, lead: float | None
) -> list[tuple[str, str]]:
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
    max_rank: int = 1,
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
            WHERE candidate_rank <= {max_rank} AND unique_id_l IS NOT NULL
                AND {ordinary_filter}
        ),
        {_premise_conflicts_sql()}
        SELECT winner.* EXCLUDE (is_numericless, clean_full_address_r,
                                 source_key, candidate_key{raw_lead_projection})
        FROM ordinary_winners AS winner
        ANTI JOIN premise_conflicts USING (ukam_address_id_r, candidate_rank)
    """)


@lru_cache(maxsize=None)
def _calibration(name: str) -> tuple[float, float]:
    path = files("uk_address_matcher.data").joinpath(
        "learned_acceptance/calibration.json"
    )
    fitted = json.loads(path.read_text(encoding="utf-8"))[name]
    return float(fitted["intercept"]), float(fitted["slope"])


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


def _learned_reports_with_support(
    con: duckdb.DuckDBPyConnection,
    accepted: duckdb.DuckDBPyRelation,
    best: duckdb.DuckDBPyRelation,
    adjusted: duckdb.DuckDBPyRelation,
    raw: duckdb.DuckDBPyRelation,
    *,
    canonical: duckdb.DuckDBPyRelation | None = None,
) -> duckdb.DuckDBPyRelation:
    """Retain support only on reports that survived the full first pass."""
    recovery = ""
    if canonical is not None and "classificationcode" in canonical.columns:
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
        ukam_scores AS MATERIALIZED ({_acceptance_sql("candidate_support")}),
        proposals AS ({_acceptance_sql("decide")})
        SELECT accepted.*, proposals.support AS first_pass_support
        FROM accepted
        JOIN proposals ON proposals.id = accepted.ukam_address_id_r
        WHERE CASE
            WHEN proposals.status = 'missing or invalid score'
            THEN error('Missing model evidence for eligible reports')
            ELSE proposals.balanced_uprn IS NOT NULL {recovery}
        END
    """)


def _contextual_eligibility(
    con: duckdb.DuckDBPyConnection,
    shortlist: duckdb.DuckDBPyRelation,
    source: duckdb.DuckDBPyRelation,
    minimum_match_weight: float,
) -> duckdb.DuckDBPyRelation:
    """Apply the weight floor and premise checks to both candidates."""
    limits = _caller_limits(minimum_match_weight, None)
    allowed = _accept_shortlist(con, shortlist, source, limits, max_rank=2)
    return con.sql(f"""
        SELECT b.ukam_address_id_r AS input_id, b.candidate_rank AS original_rank,
            a.unique_id_l IS NOT NULL AS allowed
        FROM ({shortlist.sql_query()}) b
        LEFT JOIN ({allowed.sql_query()}) a USING (ukam_address_id_r, unique_id_l)
        WHERE b.candidate_rank <= 2
    """)


def _apply_contextual_acceptance(
    con: duckdb.DuckDBPyConnection,
    shortlist: duckdb.DuckDBPyRelation,
    reports: duckdb.DuckDBPyRelation,
    eligibility: duckdb.DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
    prediction_floor: float,
) -> duckdb.DuckDBPyRelation:
    evidence = _contextual_reranking_features(
        con,
        shortlist,
        reports.project(
            "ukam_address_id_r AS id, unique_id_l AS emitted, "
            "first_pass_support AS support"
        ),
        prediction_floor=prediction_floor,
    )
    # Bind the exported model once, before ranking and returning the winning rows.
    scored = f"__ukam__tmp_context_{_uid()}"
    con.execute(f"""
        CREATE TEMP TABLE "{scored}" AS
        SELECT input_id, original_rank, weight, support, rival_count, allowed,
            ({_acceptance_sql("contextual_selection")}) AS selection_score
        FROM ({evidence.sql_query()}) features
        JOIN ({eligibility.sql_query()}) gates USING (input_id, original_rank)
    """).fetchall()
    decisions = _contextual_decisions(con, con.table(scored))
    return _contextual_reports(con, shortlist, reports, decisions, profile)


def _contextual_decisions(
    con: duckdb.DuckDBPyConnection, scored: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    """Keep one decision per reviewed input, even if both candidates fail."""
    intercept, slope = _calibration("contextual_selection")
    return con.sql(f"""
        WITH checked AS (
            SELECT input_id, original_rank, weight, support, rival_count,
                allowed AND isfinite(weight) AND weight >= -3 AS eligible,
                CASE WHEN isfinite(selection_score) AND selection_score BETWEEN 0 AND 1
                     THEN selection_score
                     ELSE error('Missing or invalid contextual score') END AS score
            FROM ({scored.sql_query()})
        ),
        strengths AS (
            SELECT *, greatest(0.000001, least(0.999999, score)) AS p,
                IF(eligible, exp({intercept} + {slope} * ln(p / (1 - p))), 0)
                    AS strength
            FROM checked
        ),
        winners AS (
            SELECT *, lead(strength, 1, 0) OVER ranked AS rival
            FROM strengths
            WINDOW ranked AS (
                PARTITION BY input_id
                ORDER BY eligible DESC NULLS LAST, score DESC, original_rank
            )
            QUALIFY row_number() OVER ranked = 1
        )
        SELECT input_id, IF(strength > rival, original_rank, NULL) AS winning_rank,
            IF(eligible, score, NULL) AS selection_score,
            -- One unit of evidence allows for neither candidate being correct.
            strength / (1 + strength + rival) AS match_confidence,
            winning_rank IS NOT NULL AND match_confidence >= 0.50 AS report_balanced,
            report_balanced AND (match_confidence >= 0.94 OR (
                original_rank = 1 AND score >= 0.50 AND weight >= 8
                AND support >= 0.95 AND rival_count = 0
            )) IS TRUE AS report_precision
        FROM winners
    """)


def _contextual_reports(
    con: duckdb.DuckDBPyConnection,
    shortlist: duckdb.DuckDBPyRelation,
    reports: duckdb.DuckDBPyRelation,
    decisions: duckdb.DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
) -> duckdb.DuckDBPyRelation:
    """Keep bypassed reports and return the winning alias for reviewed inputs."""
    intercept, slope = _calibration("candidate_support")
    report_column = {"balanced": "report_balanced", "precision": "report_precision"}[
        profile
    ]
    return con.sql(f"""
        WITH reviewed AS MATERIALIZED ({decisions.sql_query()}),
        retained AS (
            SELECT r.* EXCLUDE (first_pass_support),
                least(0.999999, first_pass_support) AS p
            FROM ({reports.sql_query()}) r
            ANTI JOIN reviewed d ON r.ukam_address_id_r = d.input_id
        )
        SELECT * EXCLUDE (p),
            1 / (1 + exp({-intercept} - {slope} * ln(p / (1 - p))))
                AS match_confidence
        FROM retained
        UNION ALL BY NAME
        SELECT b.*, d.match_confidence FROM ({shortlist.sql_query()}) b
        JOIN reviewed d ON b.ukam_address_id_r = d.input_id
            AND b.candidate_rank = d.winning_rank
        WHERE d.{report_column}
    """)
