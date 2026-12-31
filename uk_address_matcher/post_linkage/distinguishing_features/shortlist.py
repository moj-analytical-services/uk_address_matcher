"""Experimental all-property review on frozen, distinct-property shortlists."""

from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.shortlist import _comparison_sql, _components_sql

if TYPE_CHECKING:
    import duckdb


def shortlist_features(
    con: duckdb.DuckDBPyConnection, pairs: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    """Keep one row per shortlisted property, even for a bypassed first pass."""
    return con.sql(f"""
        WITH pairs AS MATERIALIZED ({pairs.sql_query()}),
        texts AS (
            SELECT uid,pid,0 AS side,input_text AS txt FROM pairs
            UNION ALL
            SELECT uid,pid,1 AS side,candidate_text AS txt FROM pairs
        ), parts AS MATERIALIZED ({_components_sql()}),
        components AS ({_comparison_sql()}),
        evidence AS (
            SELECT b.uid,b.pid,b.rk,b.wt,b.support,b.allowed, c.* EXCLUDE(uid,pid),
                nullif(upper(replace(b.input_pc,' ','')),'') =
                    nullif(upper(replace(b.candidate_pc,' ','')),'') AS postcode_match,
                nullif(trim(b.candidate_pc),'') IS NULL AS missing_postcode,
                b.allowed AND isfinite(b.wt) AND b.wt>=-3 AS eligible,
                (numbers_agreement=-3 AND NOT in_range) OR units_agreement=-3
                    OR levels_agreement=-3 OR positions_agreement=-3
                    OR orientations_agreement=-3 OR roads_agreement=-3
                    OR extra_asset AS conflict,
                input_coverage + property_coverage AS coverage
            FROM pairs b JOIN components c USING(uid,pid)
        ), rivals AS (
            SELECT a.uid,a.pid,count(*) AS competitors,max(b.wt) AS rival_weight,
                max(b.coverage) AS rival_coverage,max(b.common_names) AS rival_names,
                max(b.text_similarity) AS rival_similarity,
                countif(b.postcode_match) AS same_postcode_rivals,
                countif(b.eligible) AS eligible_rivals
            FROM evidence a JOIN evidence b ON a.uid=b.uid AND a.pid<>b.pid
            GROUP BY a.uid,a.pid
        )
        SELECT e.*,coalesce(r.competitors,0) AS competitors,
            coalesce(r.same_postcode_rivals,0) AS same_postcode_rivals,
            coalesce(r.eligible_rivals,0) AS eligible_rivals,
            wt - rival_weight AS weight_advantage,
            coverage - rival_coverage AS coverage_advantage,
            common_names - rival_names AS name_advantage,
            text_similarity - rival_similarity AS similarity_advantage
        FROM evidence e LEFT JOIN rivals r USING(uid,pid)
    """)


def set_features(
    con: duckdb.DuckDBPyConnection, evidence: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    """Estimate target presence before the eligibility and reporting cut-offs."""
    return con.sql(f"""
        SELECT uid,count(*) AS properties,max(support) AS leader_support,
            max(wt) AS strongest,max(weight_advantage) AS weight_gap,
            countif(eligible) AS eligible_count,countif(postcode_match) AS local_count,
            bool_and(missing_postcode) AS no_postcode,
            countif(NOT conflict) AS consistent_count,
            max(wt) FILTER (NOT conflict) AS consistent_weight,
            max(coverage) FILTER (NOT conflict) AS consistent_coverage,
            max(input_coverage) AS max_input_coverage,
            max(property_coverage) AS max_property_coverage,
            max(coverage) AS max_coverage, max(coverage_advantage) AS coverage_gap,
            max(text_similarity) AS max_similarity,
            max(similarity_advantage) AS similarity_gap,
            min(first_distance) AS closest_head,
            max(shared_words) AS max_shared,max(common_names) AS max_names,
            min(missing_names) AS least_missing,min(extra_names) AS least_extra,
            max(early_overlap) AS max_early, max(input_words) AS query_length,
            bool_or(contains_query OR contains_candidate) AS containment,
            max(numbers_agreement) AS number_evidence,
            max(units_agreement) AS unit_evidence,max(levels_agreement) AS level_evidence,
            max(roads_agreement) AS road_evidence,
            bool_or(in_range) AS covers_range
        FROM ({evidence.sql_query()}) GROUP BY uid
    """)


def shortlist_probabilities(
    con: duckdb.DuckDBPyConnection,
    logits: duckdb.DuckDBPyRelation,
    presence: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Split the probability of target presence across every distinct property."""
    return con.sql(_probability_sql(logits.sql_query(), presence.sql_query()))


def _probability_sql(logits: str, presence: str, *, prefix: str = "WITH") -> str:
    return f"""
        {prefix} raw AS MATERIALIZED ({logits}),
        presence AS ({presence}),
        checked AS (
            SELECT r.uid,r.pid,
                CASE WHEN count(*) OVER (PARTITION BY r.uid,r.pid)=1
                      AND r.uid IS NOT NULL AND r.pid IS NOT NULL AND isfinite(r.logit)
                      AND p.p_present BETWEEN 0 AND 1
                    THEN r.logit::DOUBLE
                    ELSE error('Invalid or duplicated shortlist score')
                END AS value_logit, p.p_present
            FROM raw r LEFT JOIN presence p USING(uid)
        ), strengths AS (
            SELECT *, exp(value_logit - max(value_logit) OVER (PARTITION BY uid))
                AS strength FROM checked
        )
        SELECT uid,pid,1/(1+exp(-value_logit)) AS pair_support,
            1-p_present AS p_none,
            p_present*strength/sum(strength) OVER (PARTITION BY uid) AS p_property
        FROM strengths
    """


def score_shortlist(
    con: duckdb.DuckDBPyConnection,
    evidence: duckdb.DuckDBPyRelation,
    groups: duckdb.DuckDBPyRelation,
    candidate_sql: str,
    presence_sql: str,
) -> duckdb.DuckDBPyRelation:
    """Apply two trusted, fitted logit expressions to a frozen batch."""
    # Cast indicators explicitly to match the numerical training matrix.
    logits = evidence.project("uid,pid, COLUMNS(* EXCLUDE(uid,pid,rk))::DOUBLE")
    groups = groups.project("uid, COLUMNS(* EXCLUDE(uid))::DOUBLE")
    normalise = _probability_sql("FROM raw_logits", "FROM raw_presence", prefix=",")
    return con.sql(f"""
        WITH model_pairs AS ({logits.sql_query()}),
        model_groups AS ({groups.sql_query()}),
        raw_logits AS MATERIALIZED (
            SELECT uid,pid,({candidate_sql}) AS logit FROM model_pairs
        ),
        raw_presence AS MATERIALIZED (
            SELECT uid,1/(1+exp(-({presence_sql}))) AS p_present FROM model_groups
        )
        {normalise}
    """)


def shortlist_decisions(
    con: duckdb.DuckDBPyConnection,
    scored: duckdb.DuckDBPyRelation,
    inputs: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Compare a new selection with a check on the incumbent at the reporting boundary."""
    return con.sql(f"""
        WITH scored AS MATERIALIZED ({scored.sql_query()}),
        inputs AS ({inputs.sql_query()}),
        ranked AS (
            SELECT s.*, lead(p_property,1,0) OVER w AS next_score,
                count(*) OVER (PARTITION BY s.uid) AS n
            FROM scored s
            WINDOW w AS (PARTITION BY uid ORDER BY p_property DESC,rk)
            QUALIFY row_number() OVER w=1
        ), choices AS (
            SELECT i.uid,i.winner AS incumbent,i.confidence AS old_confidence,
                cast_to_type(r.pid, i.winner) AS leading_id,
                r.rk AS leading_rank, coalesce(r.n,0) AS n,
                CASE WHEN r.n IS NULL AND i.winner IS NULL THEN 1.0
                    ELSE r.p_none END AS p_none,
                r.p_property AS leading_score,
                r.next_score, r.pair_support AS leading_support,
                o.pair_support AS incumbent_support,o.p_property AS incumbent_score,
                r.eligible AND r.p_property>r.next_score AND r.p_property>r.p_none
                    AS selectable,
                i.winner IS NOT NULL AND r.n IS NULL AND i.confidence IS NULL
                    AS deterministic,
                CASE WHEN deterministic OR i.winner IS NULL THEN NULL
                    WHEN o.pid IS NULL
                    THEN error('Incumbent outside frozen shortlist')
                    ELSE least(1.0 - r.p_none,o.pair_support) END AS support_floor
            FROM inputs i LEFT JOIN ranked r USING(uid)
            LEFT JOIN scored o ON o.uid=i.uid AND o.pid=i.winner
        )
        SELECT *,
            CASE WHEN deterministic THEN incumbent
                WHEN selectable AND leading_score>=0.50 THEN leading_id END AS direct
        FROM choices
    """)


def contextual_review(
    con: duckdb.DuckDBPyConnection,
    decisions: duckdb.DuckDBPyRelation,
    text_decisions: duckdb.DuckDBPyRelation,
    scored: duckdb.DuckDBPyRelation,
    *,
    threshold: float,
) -> duckdb.DuckDBPyRelation:
    """Review retained, newly issued and changed answers with the same presence check."""
    if not 0 <= threshold <= 1:
        raise ValueError("The support threshold must be in [0, 1]")
    return con.sql(f"""
        WITH original AS ({decisions.sql_query()}),
        lexical AS ({text_decisions.sql_query()}),
        scores AS MATERIALIZED ({scored.sql_query()}),
        proposals AS (
            SELECT d.uid, d.incumbent, d.deterministic, d.n, t.leading_id AS suggestion,
                CASE WHEN o.missing_postcode THEN t.support_floor
                     ELSE d.support_floor END AS retain_support,
                CASE WHEN alt.missing_postcode THEN least(1-t.p_none,t.leading_support)
                     ELSE least(1-d.p_none,alt.pair_support) END AS proposal_support,
                alt.allowed AND NOT alt.conflict AND t.leading_score>t.next_score
                    AND t.leading_score>t.p_none AS consistent,
                t.leading_id=d.leading_id AND d.leading_score>d.next_score
                    AND (alt.missing_postcode OR alt.eligible)
                    AND t.leading_score>=0.65 AND t.leading_support>=0.65 AS recovery,
                o.conflict AND alt.eligible AND t.leading_support>=0.50
                    AND t.leading_score>0.50 AS correction,
                CASE WHEN alt.missing_postcode THEN t.p_none ELSE d.p_none END
                    AS proposal_none,
                CASE WHEN o.missing_postcode THEN t.p_none ELSE d.p_none END
                    AS incumbent_none,
                t.leading_score AS suggested_text_score
            FROM original d
            JOIN lexical t USING(uid)
            LEFT JOIN scores o ON o.uid=d.uid AND o.pid=d.incumbent
            LEFT JOIN scores alt ON alt.uid=d.uid AND alt.pid=t.leading_id
        ), reviewed AS (
            SELECT *, CASE
                WHEN deterministic THEN 'deterministic'
                WHEN n=0 THEN 'empty'
                WHEN incumbent IS NULL AND consistent AND recovery
                    AND proposal_support>={threshold} THEN 'recover'
                WHEN incumbent IS NOT NULL AND consistent AND correction
                    AND proposal_support>={threshold} THEN 'switch'
                WHEN incumbent IS NULL THEN 'unresolved'
                WHEN retain_support>={threshold} THEN 'retain'
                ELSE 'withhold' END AS action
            FROM proposals
        )
        SELECT uid, action, retain_support, proposal_support,
            incumbent_none, proposal_none, suggested_text_score,
            CASE WHEN action IN ('deterministic','retain') THEN incumbent
                 WHEN action IN ('switch','recover') THEN suggestion END AS selected
        FROM reviewed
    """)
