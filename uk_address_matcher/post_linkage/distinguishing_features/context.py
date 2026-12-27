"""Evidence for comparing two properties against a frozen shortlist."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation


@dataclass(frozen=True)
class _ContextPolicy:
    anchor_support: float = 0.97
    trusted_support: float = 0.90


def contextual_evidence(
    con: DuckDBPyConnection, candidates: DuckDBPyRelation, prediction_floor: float
) -> DuckDBPyRelation:
    """Use one row per input and distinct property, ranked before any promotion."""
    policy = _ContextPolicy()
    return con.sql(f"""
        WITH shortlist AS MATERIALIZED ({candidates.sql_query()}),
        leaders AS MATERIALIZED (
            SELECT input_id, property_id, weight, support,
                regexp_replace(upper(source_text), '[^A-Z0-9]', '', 'g') AS source_key,
                support >= {policy.anchor_support} AS confident
            FROM shortlist WHERE original_rank = 1
        ),
        disputed AS (
            SELECT property_id FROM leaders GROUP BY property_id HAVING count(*) > 1
        ),
        review AS (
            SELECT l.input_id, l.source_key, l.support
            FROM leaders l
            LEFT JOIN disputed d USING (property_id)
            WHERE l.confident IS NOT TRUE
                OR d.property_id IS NOT NULL
        ),
        pairs AS MATERIALIZED (
            SELECT s.input_id, property_id, original_rank, weight, r.support,
                r.source_key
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
            SELECT p.input_id, p.original_rank, weight, support,
                rival_weight, rival_support, coalesce(claims, 0) AS rival_count,
                weight - rival_weight AS weight_advantage, rival_lead,
                rival_similarity, rival_length_gap, weight - third_weight AS third_gap,
                weight - trusted_weight AS trusted_advantage
            FROM pairs p
            LEFT JOIN competition USING (input_id, original_rank)
            LEFT JOIN alternatives USING (input_id)
        )
        SELECT a.*,
            b.weight AS other_weight, a.weight - b.weight AS margin,
            b.rival_support AS other_rival_support,
            b.weight_advantage AS other_advantage, b.rival_count AS other_rival_count,
            b.trusted_advantage AS other_trusted_advantage,
            b.rival_lead AS other_rival_lead,
            b.rival_similarity AS other_rival_similarity
        FROM evidence a LEFT JOIN evidence b
            ON a.input_id = b.input_id AND a.original_rank <> b.original_rank
    """)
