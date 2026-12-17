"""Export labelled shortlist features for offline acceptance training."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

from uk_address_matcher import (
    AddressMatcher,
    ExactMatchStage,
    PeeledAddressStage,
    SplinkStage,
)
from uk_address_matcher.post_linkage.distinguishing_features.runner_up_acceptance import (
    _accept_shortlist,
    _acceptance_conditions,
    _acceptance_sql,
    _source_context,
)


def export_features(
    canonical: Path,
    cohort: Path,
    output: Path,
    *,
    cases_output: Path | None = None,
    canonical_filter: str | None = None,
) -> None:
    paths = [output] if cases_output is None else [output, cases_output]
    if len({path.resolve() for path in paths}) != len(paths):
        raise ValueError("Feature and case output paths must be distinct.")
    for path in paths:
        if path.exists() or path.is_symlink():
            raise FileExistsError(path)
        if not path.parent.is_dir():
            raise FileNotFoundError(path.parent)

    with duckdb.connect() as con:
        cohort_rows = con.read_parquet(str(cohort))
        columns = {"id", "src", "expected", "address_concat", "postcode"}
        missing = columns.difference(cohort_rows.columns)
        if missing:
            raise ValueError(f"Missing cohort columns: {', '.join(sorted(missing))}")
        cohort_rows = cohort_rows.project("""
            id::VARCHAR AS id, src::VARCHAR AS src, expected::VARCHAR AS expected,
            address_concat::VARCHAR AS address_concat, postcode::VARCHAR AS postcode
        """)
        valid = cohort_rows.aggregate("""
            count(*) > 0 AND count(*) = count(DISTINCT nullif(trim(id), ''))
                AND count(*) = count(nullif(trim(src), ''))
                AND count(*) = count(nullif(trim(expected), '')) AS valid
        """).fetchall()
        if valid != [(True,)]:
            raise ValueError("Expected non-empty labels, councils and unique case IDs.")

        stage = SplinkStage(retain_intermediate_calculation_columns=True)
        inputs = cohort_rows.project("id AS unique_id, address_concat, postcode")
        with AddressMatcher(
            canonical_addresses=str(canonical),
            addresses_to_match=inputs,
            con=con,
            stages=[ExactMatchStage(True), PeeledAddressStage(), stage],
            canonical_address_filter=canonical_filter,
            show_progress="off",
        ).match() as result:
            if (
                stage.best_matches_table is None
                or stage.improved_predictions_table is None
                or result._messy_relation is None
            ):
                raise ValueError("No residual inputs reached Splink.")

            best = con.table(stage.best_matches_table)
            if not best.filter("candidate_rank = 1").select("1").limit(1).fetchall():
                raise ValueError("No scored shortlist winners to export.")
            adjusted = con.table(stage.improved_predictions_table)
            raw = result._splink_predictions()
            source = _source_context(con, result._messy_relation)
            accepted = _accept_shortlist(
                con,
                best,
                source,
                _acceptance_conditions(
                    "balanced",
                    stage.minimum_match_weight,
                    stage.minimum_distinguishability,
                ),
                third_contender_floor=stage.minimum_match_weight,
            )
            cases = con.sql(f"""
                SELECT best.unique_id_r AS id, best.ukam_address_id_r AS i,
                    labels.src, labels.expected,
                    accepted.unique_id_l::VARCHAR AS emitted, best.match_weight AS weight,
                    best.unique_id_l::VARCHAR AS winner
                FROM ({best.sql_query()}) AS best
                JOIN ({cohort_rows.sql_query()}) AS labels ON labels.id = best.unique_id_r
                LEFT JOIN ({accepted.sql_query()}) AS accepted USING (ukam_address_id_r)
                WHERE best.candidate_rank = 1 OR best.candidate_rank IS NULL
            """)
            features = con.sql(f"""
                WITH cases AS MATERIALIZED ({cases.sql_query()}),
                best AS ({best.sql_query()}),
                adjusted AS ({adjusted.sql_query()}),
                raw AS ({raw.sql_query()}),
                features AS ({_acceptance_sql("features")})
                SELECT features.id, cases.src, (winner = expected)::INTEGER AS target,
                    features.* EXCLUDE (id)
                FROM features JOIN cases USING (id)
                ORDER BY features.id
            """)
            features.write_parquet(str(output))
            if cases_output is not None:
                cases.project("id, expected, emitted, weight").order("id").write_parquet(
                    str(cases_output)
                )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("canonical", type=Path, help="Prepared canonical folder")
    parser.add_argument("cohort", type=Path, help="Private labelled input Parquet")
    parser.add_argument("output", type=Path, help="New feature Parquet path")
    parser.add_argument(
        "--cases-output", type=Path, help="New original-case Parquet path"
    )
    parser.add_argument("--canonical-filter", help="Optional DuckDB canonical filter")
    args = parser.parse_args()
    export_features(
        args.canonical,
        args.cohort,
        args.output,
        cases_output=args.cases_output,
        canonical_filter=args.canonical_filter,
    )


if __name__ == "__main__":
    main()
