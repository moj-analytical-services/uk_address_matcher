"""Compare duplicate scoring and precision policies on frozen, labelled replays."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

from dev_scripts.model_training.train_context import FEATURES
from uk_address_matcher.analysis.accuracy_sql import f1_from_counts_sql
from uk_address_matcher.post_linkage.distinguishing_features.acceptance import (
    _acceptance_sql,
)


def compare_scores(
    con: duckdb.DuckDBPyConnection, evidence: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    """Check exact score parity within one batch, including missing feature values."""
    model = _acceptance_sql("contextual_selection")
    return con.sql(f"""
        WITH candidates AS MATERIALIZED (
            SELECT input_id, allowed, {", ".join(FEATURES)}
            FROM ({evidence.sql_query()})
        ), direct AS MATERIALIZED (
            SELECT input_id, original_rank, ({model}) AS score FROM candidates
        ), grouped AS (
            SELECT * EXCLUDE (input_id), list(input_id) AS ids
            FROM candidates GROUP BY ALL
        ), scored AS MATERIALIZED (
            SELECT ids, original_rank, ({model}) AS score FROM grouped
        ), restored AS (
            SELECT unnest(ids) AS input_id, original_rank, score FROM scored
        )
        SELECT (SELECT count(*) FROM direct) AS candidates,
               (SELECT count(*) FROM scored) AS evaluations,
               (SELECT count(*) FROM (
                   (FROM direct EXCEPT ALL FROM restored)
                   UNION ALL
                   (FROM restored EXCEPT ALL FROM direct)
               )) AS differences
    """)


def compare_policies(
    con: duckdb.DuckDBPyConnection,
    cases: duckdb.DuckDBPyRelation,
    thresholds: list[float],
) -> duckdb.DuckDBPyRelation:
    """Include every labelled input, even when the shortlist had no winner."""
    if not all(0 <= value <= 1 for value in thresholds):
        raise ValueError("Confidence thresholds must be between 0 and 1.")
    invalid = cases.filter("""
        (report_precision AND report_balanced IS NOT TRUE) OR
        (report_balanced AND (target IN (0, 1)
            AND match_confidence BETWEEN 0 AND 1) IS NOT TRUE)
    """)
    if invalid.limit(1).fetchall():
        raise ValueError("Expected labelled, scored winners and nested profiles.")
    f1 = f1_from_counts_sql(tp_sql="tp", fp_sql="fp", fn_sql="(total - tp)")
    return con.sql(
        f"""
        WITH decisions AS (
            SELECT threshold, target,
                CASE WHEN threshold IS NULL THEN report_precision
                     ELSE report_balanced AND match_confidence >= threshold END AS keep
            FROM ({cases.sql_query()})
            CROSS JOIN (SELECT DISTINCT unnest(?::DOUBLE[]) AS threshold)
        ), counts AS (
            SELECT threshold, count(*) AS total, countif(keep AND target = 1) AS tp,
                   countif(keep AND target = 0) AS fp
            FROM decisions GROUP BY threshold
        )
        SELECT *, tp / nullif(tp + fp, 0) AS "precision", tp / total AS recall, {f1} AS f1
        FROM counts ORDER BY threshold NULLS FIRST
    """,
        params=[[None, *thresholds]],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path, help="Held-out winners and unmatched inputs")
    parser.add_argument("--thresholds", nargs="+", type=float, required=True)
    parser.add_argument("--evidence", type=Path, help="One batch of reviewed candidates")
    args = parser.parse_args()
    with duckdb.connect() as connection:
        compare_policies(
            connection, connection.read_parquet(args.cases), args.thresholds
        ).show()
        if args.evidence:
            compare_scores(connection, connection.read_parquet(args.evidence)).show()
