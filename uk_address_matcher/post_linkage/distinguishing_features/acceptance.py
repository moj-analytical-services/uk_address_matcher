from __future__ import annotations

import json
import math
from functools import lru_cache
from importlib.resources import files
from typing import TYPE_CHECKING, Literal

from uk_address_matcher.cleaning.local_keys import _premises_suffix_sql
from uk_address_matcher.cleaning.pipelines import _classify_numericless
from uk_address_matcher.post_linkage.distinguishing_features.context import (
    _contextual_reranking_features,
    _postcode_coverage_sql,
)
from uk_address_matcher.post_linkage.distinguishing_features.premise_guard import (
    _premise_conflicts_sql,
)
from uk_address_matcher.post_linkage.distinguishing_features.rates import (
    _rates_evidence,
    _rates_postcode_review,
    _rates_scores,
)
from uk_address_matcher.sql_pipeline.helpers import _uid

if TYPE_CHECKING:
    import duckdb


def _acceptance_filter_sql(profile: str | None, weight: float) -> str:
    floor = f"match_weight >= {weight}"
    if profile is None:
        # Contextual review checks both candidates before comparing their scores.
        return floor

    if profile == "balanced":
        boundary = (
            "IF(is_numericless, acceptance_gap + 0.06 * match_weight >= 0.75, "
            "match_weight + 2.5 * acceptance_gap >= 11.35)"
        )
    else:
        boundary = "acceptance_gap >= GREATEST(0.0, 12.85 - 0.12 * match_weight)"

    # The first-pass model was trained with a minimum lead of 0.1.
    return (
        f"{floor} AND (acceptance_gap IS NULL OR (acceptance_gap >= 0.1 AND {boundary}))"
    )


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
    weight_floor: float,
    *,
    profile: str | None,
    max_rank: int = 1,
) -> duckdb.DuckDBPyRelation:
    ordinary_filter = _acceptance_filter_sql(profile, weight_floor)
    third_weight = "NULL"
    if profile == "balanced":
        third_weight = """
            MAX(best.match_weight) FILTER (best.candidate_rank = 3)
                OVER (PARTITION BY best.ukam_address_id_r)
        """
    return con.sql(f"""
        WITH shortlist AS (
            SELECT best.*, source.is_numericless,
                source.clean_full_address AS clean_full_address_r,
                UPPER(REPLACE(NULLIF(source.postcode, ''), ' ', '')) AS source_key,
                UPPER(REPLACE(NULLIF(best.postcode_l, ''), ' ', '')) AS candidate_key,
                {third_weight} AS third_weight,
                CASE WHEN source.is_numericless AND best.candidate_rank = 1
                          AND third_weight >= {weight_floor}
                     THEN best.distinguishability - 0.5 * LOG2(
                         1 + POW(2, third_weight -
                             (best.match_weight - best.distinguishability))
                     )
                     ELSE best.distinguishability END AS acceptance_gap
            FROM ({shortlist.sql_query()}) AS best
            JOIN ({source.sql_query()}) AS source
              ON source.ukam_address_id = best.ukam_address_id_r
            WHERE best.candidate_rank <= {max_rank} OR source.is_numericless
        ),
        ordinary_winners AS (
            SELECT * FROM shortlist
            WHERE candidate_rank <= {max_rank} AND unique_id_l IS NOT NULL
                AND {ordinary_filter}
        ),
        {_premise_conflicts_sql()}
        SELECT winner.* EXCLUDE (is_numericless, clean_full_address_r,
                                 source_key, candidate_key, third_weight, acceptance_gap)
        FROM ordinary_winners AS winner
        ANTI JOIN premise_conflicts USING (ukam_address_id_r, candidate_rank)
    """)


@lru_cache(maxsize=None)
def _fitted_calibration(name: str) -> dict:
    path = files("uk_address_matcher.data").joinpath(
        "learned_acceptance/calibration.json"
    )
    return json.loads(path.read_text(encoding="utf-8"))[name]


def _calibration(name: str) -> tuple[float, float]:
    fitted = _fitted_calibration(name)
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
    weight_floor: float,
) -> duckdb.DuckDBPyRelation:
    """Apply the weight floor and premise checks to both candidates."""
    allowed = _accept_shortlist(
        con, shortlist, source, weight_floor, profile=None, max_rank=2
    )
    return con.sql(f"""
        SELECT b.ukam_address_id_r AS input_id, b.candidate_rank AS original_rank,
            a.unique_id_l IS NOT NULL AS allowed
        FROM ({shortlist.sql_query()}) b
        LEFT JOIN ({allowed.sql_query()}) a USING (ukam_address_id_r, unique_id_l)
        WHERE b.candidate_rank <= 2
    """)


def _neither_terms() -> dict[str, str]:
    """Winner-level covariates for the existing confidence denominator."""
    deficit = "((20 - least(weight, 40)) / 10)"
    return {
        "intercept": "1.0",
        "weight_deficit": deficit,
        "no_alternative": "(other_weight IS NULL)::INT",
        "rival_support": "coalesce(rival_support, 0)",
        "source_has_number": "source_has_number",
        "promotion": "(original_rank - 1)",
        "digits_differ": "(1 - same_digits)",
        "first_number_differs": "(1 - first_number_equal)",
        "single_number_conflict": "single_number_conflict::INT",
        "tail_by_weight": f"tail_conflict::INT * {deficit}",
        "initial_differs": "(NOT initial_agreement)::INT",
        "role_conflict": "role_conflict::INT",
        "first_distance": "(1 - coalesce(first_similarity, 0))",
        "different_first_word": "(1 - same_first_word)",
        "uncovered_candidate": "(1 - coalesce(candidate_coverage, 0))",
        "text_distance": "(1 - coalesce(text_similarity, 0))",
    }


def _neither_strength_sql() -> str:
    fitted = _fitted_calibration("contextual_selection")
    # The original two-parameter export fixes the neither outcome at unit strength.
    if "neither_weights" not in fitted:
        return "1.0"
    weights = fitted["neither_weights"]
    terms = _neither_terms()
    if not isinstance(weights, dict) or weights.keys() != terms.keys():
        raise ValueError("Unexpected contextual calibration features")
    if not all(math.isfinite(value) for value in weights.values()):
        raise ValueError("Non-finite contextual calibration coefficient")
    linear = " + ".join(
        f"{float(weights[name])!r}::DOUBLE * ({expr})" for name, expr in terms.items()
    )
    return f"exp({linear})"


def _apply_contextual_acceptance(
    con: duckdb.DuckDBPyConnection,
    shortlist: duckdb.DuckDBPyRelation,
    reports: duckdb.DuckDBPyRelation,
    eligibility: duckdb.DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
    prediction_floor: float,
    *,
    canonical: duckdb.DuckDBPyRelation,
    flat_aliases: duckdb.DuckDBPyRelation | None = None,
    rates_codes: duckdb.DuckDBPyRelation | None = None,
    source: duckdb.DuckDBPyRelation | None = None,
) -> duckdb.DuckDBPyRelation:
    candidates = shortlist
    if flat_aliases is not None:
        candidates = con.sql(f"""
            SELECT b.* REPLACE (
                coalesce(f.flat_text, b.address_concat_r) AS address_concat_r
            )
            FROM ({shortlist.sql_query()}) b
            LEFT JOIN ({flat_aliases.sql_query()}) f
                ON b.ukam_address_id_r = f.ukam_address_id
        """)
    evidence = _contextual_reranking_features(
        con,
        candidates,
        reports.project(
            "ukam_address_id_r AS id, unique_id_l AS emitted, "
            "first_pass_support AS support"
        ),
        prediction_floor=prediction_floor,
    )
    pairs = con.sql(f"""
        SELECT features.*, gates.allowed,
            ({_neither_strength_sql()}) * coalesce(neither_multiplier, 1)
                AS neither_strength
        FROM ({evidence.sql_query()}) features
        JOIN ({eligibility.sql_query()}) gates USING (input_id, original_rank)
        LEFT JOIN ({_postcode_coverage_sql(shortlist, canonical)}) pc USING (input_id)
    """)
    scores = _score_contextual_pairs(con, pairs, keep_features=rates_codes is not None)
    if rates_codes is None:
        decisions = _contextual_decisions(con, scores)
        return _contextual_reports(con, shortlist, reports, decisions, profile)

    if source is None:
        raise ValueError("Business-rates reranking needs source metadata")
    preference = _rates_evidence(con, scores, shortlist, canonical, rates_codes)
    decisions = _contextual_decisions(con, _rates_scores(con, scores, preference))
    issued = _contextual_reports(con, shortlist, reports, decisions, profile)
    review = _rates_postcode_review(
        con, issued, shortlist, canonical, source, rates_codes
    )
    return _recheck_rates_units(con, review, scores, shortlist, profile)


def _score_contextual_pairs(
    con: duckdb.DuckDBPyConnection,
    pairs: duckdb.DuckDBPyRelation,
    *,
    keep_features: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Bind the model once per pass. Only rates review needs the frozen features."""
    columns = (
        "*"
        if keep_features
        else "input_id, original_rank, weight, allowed, neither_strength"
    )
    scored = f"__ukam__tmp_context_{_uid()}"
    con.execute(f"""
        CREATE TEMP TABLE "{scored}" AS
        SELECT {columns}, ({_acceptance_sql("contextual_selection")}) AS selection_score
        FROM ({pairs.sql_query()})
    """).fetchall()
    return con.table(scored)


def _recheck_rates_units(
    con: duckdb.DuckDBPyConnection,
    review: duckdb.DuckDBPyRelation,
    scores: duckdb.DuckDBPyRelation,
    shortlist: duckdb.DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
) -> duckdb.DuckDBPyRelation:
    """Rescore both rivals with observed postcodes, keeping the original gates."""
    frozen = f"__ukam__tmp_rates_{_uid()}"
    con.execute(f'CREATE TEMP TABLE "{frozen}" AS {review.sql_query()}').fetchall()
    # Only a verified local leader against an out-of-postcode runner-up gets here.
    pairs = con.sql(f"""
        SELECT * EXCLUDE (selection_score) REPLACE (
            (original_rank = 1)::INTEGER AS postcode_agrees,
            IF(original_rank = 1, 1, -1) AS postcode_advantage
        )
        FROM ({scores.sql_query()}) s
        SEMI JOIN "{frozen}" r ON r.ukam_address_id_r = s.input_id AND r.rescore
    """)
    rescored = _score_contextual_pairs(con, pairs)
    restored = _contextual_decisions(con, rescored).filter("winning_rank = 1")
    return con.sql(f"""
        WITH reviewed AS ({restored.sql_query()})
        SELECT * EXCLUDE (rescore) FROM "{frozen}" WHERE rescore IS NULL
        UNION ALL BY NAME
        {_contextual_winners_sql(shortlist, profile)}
    """)


def _contextual_decisions(
    con: duckdb.DuckDBPyConnection, scored: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    """Keep one decision per reviewed input, even if both candidates fail."""
    intercept, slope = _calibration("contextual_selection")
    return con.sql(f"""
        WITH checked AS (
            SELECT input_id, original_rank, neither_strength,
                allowed AND isfinite(weight) AND weight >= -3 AS eligible,
                CASE WHEN isfinite(selection_score) AND selection_score BETWEEN 0 AND 1
                          AND isfinite(neither_strength) AND neither_strength > 0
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
            -- Calibrate rejection only after selecting a unique eligible winner.
            strength / (neither_strength + strength + rival) AS match_confidence,
            winning_rank IS NOT NULL AND match_confidence >= 0.475 AS report_balanced,
            report_balanced AND match_confidence >= 0.93 AS report_precision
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
        {_contextual_winners_sql(shortlist, profile)}
    """)


def _contextual_winners_sql(
    shortlist: duckdb.DuckDBPyRelation, profile: Literal["balanced", "precision"]
) -> str:
    report_column = {"balanced": "report_balanced", "precision": "report_precision"}[
        profile
    ]
    return f"""
        SELECT b.*, d.match_confidence FROM ({shortlist.sql_query()}) b
        JOIN reviewed d ON b.ukam_address_id_r = d.input_id
            AND b.candidate_rank = d.winning_rank
        WHERE d.{report_column}
    """
