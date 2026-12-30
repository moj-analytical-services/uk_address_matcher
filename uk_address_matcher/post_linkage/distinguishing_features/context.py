"""Evidence for comparing two properties against a frozen shortlist."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.context_fields import (
    _context_parts_sql,
    _initial_agreement_sql,
)
from uk_address_matcher.cleaning.steps.normalisation import _UK_POSTCODE_REGEX

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation


@dataclass(frozen=True)
class _ContextPolicy:
    anchor_support: float = 0.97
    trusted_support: float = 0.90
    minimum_other_anchors: int = 50
    maximum_conflict_rate: float = 0.02
    missing_postcode_multiplier: float = 10.0


def _postcode_coverage_sql(
    shortlist: DuckDBPyRelation, canonical: DuckDBPyRelation
) -> str:
    """Look up a complete, standardised postcode against all eligible aliases."""
    policy = _ContextPolicy()
    return f"""
        SELECT b.ukam_address_id_r AS input_id,
            {policy.missing_postcode_multiplier} AS neither_multiplier
        FROM ({shortlist.sql_query()}) b
        ANTI JOIN ({canonical.sql_query()}) c ON b.postcode_r = c.postcode
        WHERE b.candidate_rank = 1
            AND b.postcode_r <> nullif(b.postcode_l, '')
            AND regexp_full_match(b.postcode_r, '{_UK_POSTCODE_REGEX}')
    """


def contextual_evidence(
    con: DuckDBPyConnection, candidates: DuckDBPyRelation, prediction_floor: float
) -> DuckDBPyRelation:
    """Use one row per input and distinct property, ranked before any promotion."""
    policy = _ContextPolicy()
    return con.sql(f"""
        WITH shortlist AS MATERIALIZED ({candidates.sql_query()}),
        leaders AS MATERIALIZED (
            SELECT input_id, property_id, weight, support, district, postcode_match,
                regexp_replace(upper(source_text), '[^A-Z0-9]', '', 'g') AS source_key,
                support >= {policy.anchor_support} AS confident
            FROM shortlist WHERE original_rank = 1
        ),
        anchors AS MATERIALIZED (
            SELECT district, property_id, min(postcode_match)::INTEGER AS agrees
            FROM leaders
            WHERE confident AND postcode_match IS NOT NULL
            GROUP BY district, property_id
            HAVING min(postcode_match) = max(postcode_match)
        ),
        districts AS (
            SELECT district, count(*) AS observations, sum(1 - agrees) AS disagreements
            FROM anchors GROUP BY district
        ),
        disputed AS (
            SELECT property_id FROM leaders GROUP BY property_id HAVING count(*) > 1
        ),
        review AS (
            SELECT l.input_id, l.source_key, l.support,
                observations - (a.agrees IS NOT NULL)::INTEGER AS other_anchors,
                other_anchors >= {policy.minimum_other_anchors}
                    AND disagreements - coalesce(1 - a.agrees, 0)
                        <= {policy.maximum_conflict_rate} * other_anchors AS use_postcode
            FROM leaders l
            LEFT JOIN districts USING (district)
            LEFT JOIN anchors a USING (district, property_id)
            LEFT JOIN disputed d USING (property_id)
            WHERE l.confident IS NOT TRUE
                OR d.property_id IS NOT NULL
        ),
        pairs AS MATERIALIZED (
            SELECT s.input_id, property_id, original_rank, weight, r.support,
                CASE WHEN use_postcode THEN postcode_match::INTEGER END
                    AS postcode_agrees,
                r.source_key,
                regexp_replace(upper(candidate_text), '[^A-Z0-9]', '', 'g')
                    AS candidate_key,
                greatest(len(r.source_key), len(candidate_key)) AS longest,
                regexp_split_to_array(upper(source_text), '[^A-Z0-9]+') AS source_words,
                string_split(candidate_text, ' ') AS candidate_words,
                {_context_parts_sql("source")},
                {_context_parts_sql("candidate")}
            FROM shortlist s JOIN review r USING (input_id)
            WHERE original_rank <= 2
        ),
        alternatives AS (
            SELECT input_id, max(weight) FILTER (original_rank = 2) AS second_weight,
                max(weight) FILTER (original_rank = 3) AS third_weight
            FROM shortlist WHERE original_rank IN (2, 3) GROUP BY input_id
        ),
        competition AS (
            SELECT p.input_id, p.original_rank, count(*) AS claims,
                max(l.weight) AS rival_weight, max(l.support) AS rival_support,
                max(l.weight - coalesce(a.second_weight, {prediction_floor}))
                    AS rival_lead,
                max(jaro_winkler_similarity(left(p.source_key, 20),
                                            left(l.source_key, 20))) AS rival_similarity,
                min(abs(len(p.source_key) - len(l.source_key))) AS rival_length_gap,
                max(l.weight) FILTER (l.support >= {policy.trusted_support})
                    AS trusted_weight
            FROM pairs p JOIN leaders l
                ON p.property_id = l.property_id AND p.source_key <> l.source_key
            LEFT JOIN alternatives a ON l.input_id = a.input_id
            GROUP BY p.input_id, p.original_rank
        ),
        evidence AS MATERIALIZED (
            SELECT p.input_id, p.original_rank, weight, support, postcode_agrees,
                rival_weight, rival_support, coalesce(claims, 0) AS rival_count,
                weight - rival_weight AS weight_advantage, rival_lead,
                rival_similarity, rival_length_gap, weight - third_weight AS third_gap,
                weight - trusted_weight AS trusted_advantage,
                levenshtein(left(source_key, 8), left(candidate_key, 8)) AS head_distance,
                (right(source_key, 6) = right(candidate_key, 6))::INTEGER AS same_tail,
                jaro_winkler_similarity(source_words[1], candidate_words[1])
                    AS first_similarity,
                len(list_intersect(source_words[1:3], candidate_words[1:3]))
                    AS early_hits,
                starts_with(source_key, candidate_key)::INTEGER AS starts_with_candidate,
                (source_number = candidate_number)::INTEGER AS first_number_equal,
                len(source_numbers) > 0 AND len(candidate_numbers) > 0
                    AND source_numbers[-1] <> candidate_numbers[-1] AS tail_conflict,
                len(source_numbers) = 1 AND len(candidate_numbers) = 1
                    AND tail_conflict AS single_number_conflict,
                source_roles <> candidate_roles AS role_conflict,
                {_initial_agreement_sql()} AS initial_agreement,
                1 - levenshtein(left(source_key, 12), left(candidate_key, 12))
                    / greatest(1, least(12, longest))
                    AS prefix_similarity,
                len(list_intersect(source_words, candidate_words)) AS common_words,
                common_words / greatest(1, len(list_distinct(candidate_words)))
                    AS candidate_coverage,
                common_words / greatest(1, len(list_distinct(source_words)))
                    AS source_coverage,
                (source_words[1] = candidate_words[1])::INTEGER AS same_first_word,
                (regexp_extract_all(source_key, '[0-9]+')
                    = regexp_extract_all(candidate_key, '[0-9]+'))::INTEGER
                    AS same_digits,
                1 - levenshtein(left(source_key, 32), left(candidate_key, 32))
                    / greatest(1, least(32, longest))
                    AS text_similarity,
                jaro_winkler_similarity(left(source_key, 16), left(candidate_key, 16))
                    AS start_similarity,
                jaro_winkler_similarity(right(source_key, 16), right(candidate_key, 16))
                    AS end_similarity,
                (head_distance = 0)::INTEGER AS same_head,
                (contains(source_key, candidate_key)
                    OR contains(candidate_key, source_key))::INTEGER AS contained,
                least(len(source_key), len(candidate_key))
                    / greatest(1, longest) AS length_ratio,
                len(source_key) AS source_length,
                (source_key = candidate_key)::INTEGER AS same_text,
                (source_number <> '')::INTEGER AS source_has_number,
                abs(len(source_key) - len(candidate_key)) AS length_difference
            FROM pairs p
            LEFT JOIN competition USING (input_id, original_rank)
            LEFT JOIN alternatives USING (input_id)
        )
        SELECT a.* EXCLUDE (postcode_agrees),
            -- Withhold both comparisons if either postcode is unknown.
            CASE WHEN b.original_rank IS NULL OR b.postcode_agrees IS NOT NULL
                 THEN a.postcode_agrees END AS postcode_agrees,
            CASE WHEN b.original_rank IS NULL AND a.postcode_agrees IS NOT NULL
                 THEN 0 ELSE a.postcode_agrees - b.postcode_agrees END
                AS postcode_advantage,
            b.weight AS other_weight, a.weight - b.weight AS margin,
            b.rival_support AS other_rival_support,
            b.weight_advantage AS other_advantage, b.rival_count AS other_rival_count,
            b.text_similarity AS other_similarity,
            a.text_similarity - b.text_similarity AS similarity_gap,
            a.start_similarity - b.start_similarity AS start_gap,
            a.end_similarity - b.end_similarity AS end_gap,
            a.candidate_coverage - b.candidate_coverage AS coverage_gap,
            a.common_words - b.common_words AS words_gap,
            a.prefix_similarity - b.prefix_similarity AS prefix_gap,
            b.trusted_advantage AS other_trusted_advantage,
            b.rival_lead AS other_rival_lead,
            b.rival_similarity AS other_rival_similarity,
            a.early_hits - b.early_hits AS early_gap,
            a.head_distance - b.head_distance AS distance_gap
        FROM evidence a LEFT JOIN evidence b
            ON a.input_id = b.input_id AND a.original_rank <> b.original_rank
    """)


def _contextual_reranking_features(
    con: DuckDBPyConnection,
    shortlist: DuckDBPyRelation,
    first_pass: DuckDBPyRelation,
    *,
    prediction_floor: float,
) -> DuckDBPyRelation:
    """Use frozen first-pass support, leaving unreported rows without support."""
    candidates = con.sql(f"""
        SELECT b.ukam_address_id_r AS input_id, b.unique_id_l AS property_id,
            b.candidate_rank AS original_rank, b.match_weight AS weight,
            b.address_concat_r AS source_text, b.clean_full_address_l AS candidate_text,
            split_part(b.postcode_r, ' ', 1) AS district,
            nullif(b.postcode_r, '') = nullif(b.postcode_l, '') AS postcode_match,
            p.support
        FROM ({shortlist.sql_query()}) b
        LEFT JOIN ({first_pass.sql_query()}) p
            ON b.ukam_address_id_r = p.id AND b.unique_id_l = p.emitted
        WHERE b.candidate_rank <= 3
    """)
    return contextual_evidence(con, candidates, prediction_floor)
