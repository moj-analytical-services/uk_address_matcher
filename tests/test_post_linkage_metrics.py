import duckdb
import pytest

from uk_address_matcher.post_linkage.analyse_results import (
    _calculate_match_metrics,
    best_matches_with_distinguishability,
)
from uk_address_matcher.post_linkage.identify_distinguishing_tokens import (
    _rerank_guarded_premise_names,
)


def test_calculate_exact_match_metrics_basic_counts():
    con = duckdb.connect(database=":memory:")
    relation = con.sql(
        """
        SELECT *
        FROM (VALUES
            ('method_a'),
            ('method_b'),
            ('method_b')
        ) AS t(match_reason)
        """
    )

    result_df = _calculate_match_metrics(relation).df()

    assert set(result_df.columns) == {
        "match_reason",
        "match_count",
        "match_percentage",
    }
    assert list(result_df["match_reason"]) == ["method_b", "method_a"]
    counts = dict(zip(result_df["match_reason"], result_df["match_count"]))
    assert counts == {"method_b": 2, "method_a": 1}

    percentages = dict(zip(result_df["match_reason"], result_df["match_percentage"]))
    assert pytest.approx(percentages["method_b"], rel=1e-6) == "66.67%"
    assert pytest.approx(percentages["method_a"], rel=1e-6) == "33.33%"


def test_calculate_exact_match_metrics_supports_ascending_order():
    con = duckdb.connect(database=":memory:")
    relation = con.sql(
        """
        SELECT *
        FROM (VALUES
            ('method_a'),
            ('method_b'),
            ('method_b')
        ) AS t(match_reason)
        """
    )

    result_df = _calculate_match_metrics(relation, order="ascending").df()

    assert list(result_df["match_reason"]) == ["method_a", "method_b"]


def test_calculate_exact_match_metrics_accepts_match_reason_column():
    con = duckdb.connect(database=":memory:")
    relation = con.sql(
        """
        SELECT *
        FROM (VALUES
            ('exact: postcode'),
            ('splink: probabilistic'),
            ('exact: postcode')
        ) AS t(match_reason)
        """
    )

    result_df = _calculate_match_metrics(relation).df()

    assert set(result_df["match_reason"]) == {
        "exact: postcode",
        "splink: probabilistic",
    }
    counts = dict(zip(result_df["match_reason"], result_df["match_count"]))
    assert counts == {"exact: postcode": 2, "splink: probabilistic": 1}


def test_calculate_exact_match_metrics_requires_column():
    con = duckdb.connect(database=":memory:")
    relation = con.sql("SELECT 1 AS different_column")

    with pytest.raises(ValueError):
        _calculate_match_metrics(relation)


def test_best_matches_with_distinguishability_uses_distinct_canonical_candidates():
    con = duckdb.connect(database=":memory:")
    df_predict = con.sql(
        """
        SELECT *
        FROM (
            VALUES
                (
                    'U1', 'M1', 101, 1,
                    '10 HIGH STREET', 'AA1 1AA',
                    10.0, 0.0
                ),
                (
                    'U1', 'M1', 102, 1,
                    '10 HIGH STREET ANNEX', 'AA1 1AA',
                    9.8, 0.0
                ),
                (
                    'U2', 'M1', 201, 1,
                    '12 HIGH STREET', 'AA1 1AA',
                    8.0, 0.0
                )
        ) AS t(
            unique_id_l,
            unique_id_r,
            ukam_address_id_l,
            ukam_address_id_r,
            original_address_concat_l,
            postcode_l,
            match_weight,
            mw_adjustment
        )
        """
    )
    df_addresses_to_match = con.sql(
        """
        SELECT *
        FROM (
            VALUES
                ('M1', 1, '10 High Street, Sampletown AA1 1AA', 'AA1 1AA')
        ) AS t(
            unique_id,
            ukam_address_id,
            original_address_concat,
            postcode
        )
        """
    )

    result = best_matches_with_distinguishability(
        df_predict=df_predict,
        df_addresses_to_match=df_addresses_to_match,
        con=con,
    ).df()

    assert len(result) == 1
    assert result.loc[0, "unique_id_l"] == "U1"
    assert result.loc[0, "ukam_address_id_l"] == 101
    assert result.loc[0, "match_weight"] == pytest.approx(10.0)
    assert result.loc[0, "distinguishability"] == pytest.approx(2.0)
    assert result.loc[0, "candidate_rank"] == 1


def test_best_matches_with_distinguishability_uses_consistent_top_row_when_tied():
    con = duckdb.connect(database=":memory:")
    df_predict = con.sql(
        """
        SELECT *
        FROM (
            VALUES
                (
                    'U2', 'M1', 201, 1,
                    'FIRST FLOOR FRONT FLAT', 'AA1 1AA',
                    13.91, 0.0
                ),
                (
                    'U3', 'M1', 301, 1,
                    'FIRST FLOOR REAR FLAT', 'AA1 1AA',
                    13.91, 0.0
                ),
                (
                    'U1', 'M1', 101, 1,
                    'GROUND FLOOR FLAT', 'AA1 1AA',
                    -2.56, 0.0
                )
        ) AS t(
            unique_id_l,
            unique_id_r,
            ukam_address_id_l,
            ukam_address_id_r,
            original_address_concat_l,
            postcode_l,
            match_weight,
            mw_adjustment
        )
        """
    )
    df_addresses_to_match = con.sql(
        """
        SELECT *
        FROM (
            VALUES
                ('M1', 1, 'Flat 1st Flr RR 81 Mount Pleasant Lane', 'AA1 1AA')
        ) AS t(
            unique_id,
            ukam_address_id,
            original_address_concat,
            postcode
        )
        """
    )

    best_only = best_matches_with_distinguishability(
        df_predict=df_predict,
        df_addresses_to_match=df_addresses_to_match,
        con=con,
        best_match_only=True,
    ).df()
    all_candidates = best_matches_with_distinguishability(
        df_predict=df_predict,
        df_addresses_to_match=df_addresses_to_match,
        con=con,
        best_match_only=False,
    ).df()

    top_from_all = all_candidates.loc[all_candidates["candidate_rank"] == 1].reset_index(
        drop=True
    )

    assert len(best_only) == 1
    assert len(top_from_all) == 1
    assert best_only.loc[0, "unique_id_l"] == top_from_all.loc[0, "unique_id_l"]
    assert (
        best_only.loc[0, "ukam_address_id_l"] == top_from_all.loc[0, "ukam_address_id_l"]
    )
    assert best_only.loc[0, "candidate_rank"] == 1
    assert top_from_all.loc[0, "candidate_rank"] == 1
    assert best_only.loc[0, "distinguishability"] == pytest.approx(0.0)
    assert top_from_all.loc[0, "distinguishability"] == pytest.approx(0.0)


def test_guarded_premise_reranking_respects_aliases_roles_and_context() -> None:
    with duckdb.connect() as con:
        predictions = con.sql("""
            SELECT *, 'ZZ9 1AA' AS postcode_l, 0.0 AS mw_adjustment
            FROM (VALUES
                (1, 101, 'exact', 'SILVERWOOD FARM ASHBY', 10.0),
                (1, 201, 'typo', 'SILVRWOOD FARM ASHBY', 10.0),
                (1, 301, 'road', 'SILVERWOOD FARM ROAD ASHBY', 10.0),
                (1, 401, 'barns', 'SILVERWOOD FARM BARNS ASHBY', 10.0),
                (1, 501, 'other_place', 'SILVERWOOD FARM BIRCHAM', 10.0),
                (1, 601, 'alias', 'SILVERWOOD FARM BIRCHAM', 11.5),
                (1, 602, 'alias', 'SILVERWOOD FARM ASHBY', 11.0),
                (2, 101, 'exact', 'SILVERWOOD FARM ASHBY', 10.0)
            ) AS pairs(ukam_address_id_r, ukam_address_id_l, unique_id_l,
                       clean_full_address_l, match_weight)
        """)
        source = con.sql("""
            SELECT *, clean_full_address AS original_address_concat, 'AB1 2CD' AS postcode
            FROM (VALUES
                (1, 'm1', 'SILVER WOOD FARM ASHBY', true),
                (2, 'm2', 'SILVER WOOD FARM ASHBY 12', false)
            ) AS addresses(ukam_address_id, unique_id, clean_full_address, is_numericless)
        """)

        reranked = _rerank_guarded_premise_names(con, predictions, source)
        best = best_matches_with_distinguishability(reranked, source, con)

        assert best.filter("ukam_address_id_r = 1").select(
            "unique_id_l, match_weight, distinguishability"
        ).fetchall() == [("exact", 12.0, 0.5)]
        assert reranked.select(
            "ukam_address_id_r, ukam_address_id_l, match_weight"
        ).order("ukam_address_id_r, ukam_address_id_l").fetchall() == [
            (1, 101, 12.0),
            (1, 201, 11.0),
            (1, 301, 10.0),
            (1, 401, 10.0),
            (1, 501, 10.0),
            (1, 601, 11.5),
            (1, 602, 11.0),
            (2, 101, 10.0),
        ]
