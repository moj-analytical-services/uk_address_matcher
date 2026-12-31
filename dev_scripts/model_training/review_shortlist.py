"""Apply both versions of the fitted classifier to a batch, with no label dependency."""

from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.post_linkage.distinguishing_features.acceptance import (
    _accept_shortlist,
    _source_context,
)
from uk_address_matcher.post_linkage.distinguishing_features.shortlist import (
    contextual_review,
    score_shortlist,
    set_features,
    shortlist_decisions,
    shortlist_features,
)
from uk_address_matcher.sql_pipeline.helpers import _uid

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb

    from uk_address_matcher.post_linkage.match_result.result import MatchResult


def review_frozen(
    con: duckdb.DuckDBPyConnection,
    pairs: duckdb.DuckDBPyRelation,
    winners: duckdb.DuckDBPyRelation,
    fitted: Path,
    *,
    threshold: float = 0.25,
) -> duckdb.DuckDBPyRelation:
    """Use trusted local model exports only. Materialise each stage once per call."""
    temp: list[str] = []

    def save(rows: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
        name = "__ukam__tmp_shortlist_" + _uid()
        con.execute(f'CREATE TEMP TABLE "{name}" AS {rows.sql_query()}')
        temp.append(name)
        return con.table(name)

    try:
        evidence = save(shortlist_features(con, pairs))
        groups = save(set_features(con, evidence))
        decisions = []
        scores = []
        for key in ("shortlist", "lexical_shortlist"):
            candidate_sql = (fitted / f"{key}.pair.sql").read_text(encoding="utf-8")
            presence_sql = (fitted / f"{key}.presence.sql").read_text(encoding="utf-8")
            pred = save(
                score_shortlist(con, evidence, groups, candidate_sql, presence_sql)
            )
            data = save(
                con.sql(f"""SELECT * FROM ({pred.sql_query()})
                JOIN ({evidence.sql_query()}) USING(uid,pid)""")
            )
            scores.append(data)
            decisions.append(save(shortlist_decisions(con, data, winners)))
        result = contextual_review(con, *decisions, scores[0], threshold=threshold)
        return con.from_arrow(result.to_arrow_table())
    finally:
        for name in reversed(temp):
            con.execute(f'DROP TABLE "{name}"')


def review_match_result(
    con: duckdb.DuckDBPyConnection,
    result: MatchResult,
    first_pass: duckdb.DuckDBPyRelation,
    fitted: Path,
    *,
    threshold: float = 0.25,
) -> duckdb.DuckDBPyRelation:
    """Review one completed balanced run with its own frozen first-pass reports."""
    stage = result._splink_stage
    best = con.table(stage.best_matches_table)
    source = _source_context(con, result._messy_relation)
    allowed = _accept_shortlist(
        con,
        best,
        source,
        stage._improve_threshold_match_weight,
        profile=None,
        max_rank=stage._improve_top_n_matches,
    )
    pairs = con.sql(f"""
        SELECT b.unique_id_r AS uid, b.unique_id_l AS pid,
            m.clean_full_address AS input_text,b.clean_full_address_l AS candidate_text,
            b.postcode_r AS input_pc, b.postcode_l AS candidate_pc,
            b.candidate_rank AS rk, b.match_weight AS wt,
            a.unique_id_l IS NOT NULL AS allowed,l.first_pass_support AS support
        FROM ({best.sql_query()}) b
        JOIN ({source.sql_query()}) m ON b.ukam_address_id_r=m.ukam_address_id
        LEFT JOIN ({first_pass.sql_query()}) l
            ON b.ukam_address_id_r=l.ukam_address_id_r
        LEFT JOIN ({allowed.sql_query()}) a
            ON a.ukam_address_id_r=b.ukam_address_id_r AND a.unique_id_l=b.unique_id_l
        WHERE b.candidate_rank IS NOT NULL
    """)
    winners = result.matches().project(
        "address_id AS uid,canonical_address_id AS winner,match_confidence AS confidence"
    )
    return review_frozen(con, pairs, winners, fitted, threshold=threshold)
