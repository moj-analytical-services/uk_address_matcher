from __future__ import annotations

from inspect import Parameter, signature
from pathlib import Path

import duckdb
import pytest

from uk_address_matcher import AddressMatcher, SplinkStage, prepare_canonical_folder
from uk_address_matcher.post_linkage.distinguishing_features.runner_up_acceptance import (
    _accept_shortlist,
    _acceptance_conditions,
    _acceptance_filter_sql,
    _acceptance_sql,
    _apply_learned_acceptance,
    _learned_reports_with_support,
    _source_context,
)


def test_public_api_is_focused_and_keyword_only() -> None:
    parameters = signature(SplinkStage).parameters

    assert list(parameters) == [
        "acceptance_profile",
        "minimum_match_weight",
        "minimum_distinguishability",
        "minimum_match_confidence",
        "custom_splink_settings",
        "retain_intermediate_calculation_columns",
        "rerank_candidates",
    ]
    assert all(
        parameter.kind is Parameter.KEYWORD_ONLY for parameter in parameters.values()
    )


@pytest.mark.parametrize(
    ("profile", "weight", "lead", "expected"),
    [
        ("balanced", 8, None, [1, 2, 4, 5, 6, 7, 8, 9, 10, 11]),
        ("balanced", 8, 1, [1, 5, 6, 7, 8, 9, 10, 11]),
        ("precision", 8, 0.1, [5, 6, 7, 9, 10, 11]),
        ("precision", 10, 12, [5]),
    ],
)
def test_acceptance_boundaries(
    profile: str, weight: float, lead: float | None, expected: list[int]
) -> None:
    condition = _acceptance_filter_sql(_acceptance_conditions(profile, weight, lead))
    with duckdb.connect() as con:
        rows = con.sql(
            f"""
            SELECT case_id
            FROM (
                VALUES
                    (1, 8.0, 1.0, TRUE),
                    (2, 12.0, 0.2, TRUE),
                    (3, 12.0, 0.0, TRUE),
                    (4, 12.0, 0.0, FALSE),
                    (5, 10.0, NULL, TRUE),
                    (6, 9.9, 20.0, TRUE),
                    (7, 9.9, 20.0, FALSE),
                    (8, 20.0, 10.0, FALSE),
                    (9, 20.0, 11.0, FALSE),
                    (10, 10.0, 11.65, TRUE),
                    (11, 8.0, NULL, TRUE),
                    (12, 7.9, NULL, TRUE)
            ) AS candidates(case_id, match_weight, distinguishability, is_numericless)
            WHERE {condition}
            ORDER BY case_id
            """
        ).fetchall()

    assert [case_id for (case_id,) in rows] == expected


def test_numericless_source_context_requires_cleaned_numeric_tokens() -> None:
    with duckdb.connect() as con:
        missing = con.sql(
            """
            SELECT 1::BIGINT AS ukam_address_id,
                   'SW1A 1AA' AS postcode,
                   TRUE AS is_numericless
            """
        )
        derived = con.sql(
            """
            SELECT ukam_address_id, 'SW1A 1AA' AS postcode, numeric_tokens
            FROM (VALUES (1, []::VARCHAR[]), (2, NULL), (3, ['12']))
                 AS inputs(ukam_address_id, numeric_tokens)
            """
        )

        assert _source_context(con, missing).project("is_numericless").fetchall() == [
            (False,)
        ]
        assert _source_context(con, derived).order("ukam_address_id").project(
            "is_numericless"
        ).fetchall() == [(True,), (False,), (False,)]


@pytest.mark.parametrize(
    ("weight_floor", "lead", "expected_ids"),
    [(10, None, [2, 3, 4]), (10.7, None, [1, 2, 3, 4]), (10, 0.25, [4])],
)
def test_balanced_third_contender_uses_caller_thresholds(
    weight_floor: float, lead: float | None, expected_ids: list[int]
) -> None:
    with duckdb.connect() as con:
        source = con.sql("""
            SELECT ukam_address_id, 'SW1A 1AA' AS postcode,
                   IF(ukam_address_id = 3, ['12'], []) AS numeric_tokens
            FROM range(1, 5) AS addresses(ukam_address_id)
        """)
        shortlist = con.sql("""
            SELECT ukam_address_id AS ukam_address_id_r, candidate_rank AS unique_id_l,
                   candidate_rank, match_weight,
                   distinguishability::DOUBLE AS distinguishability,
                   'SW1A 1AA' AS postcode_l, 'WILLOW FARM' AS address_concat_r,
                   'WILLOW FARM' AS clean_full_address_l
            FROM range(1, 5) AS addresses(ukam_address_id)
            CROSS JOIN LATERAL (VALUES
                (1, 11.0, IF(ukam_address_id = 4, NULL, 0.2)),
                (2, 10.8, 0.2),
                (3, IF(ukam_address_id = 2, 9.9, 10.6), NULL)
            ) AS candidates(candidate_rank, match_weight, distinguishability)
            WHERE ukam_address_id <> 4 OR candidate_rank = 1
        """)
        winners = _accept_shortlist(
            con,
            shortlist,
            _source_context(con, source),
            _acceptance_conditions("balanced", weight_floor, lead),
            third_contender_floor=weight_floor,
        )

        assert winners.order("ukam_address_id_r").project(
            "ukam_address_id_r, distinguishability"
        ).fetchall() == [(uid, None if uid == 4 else 0.2) for uid in expected_ids]


@pytest.mark.parametrize(
    ("source_address", "winner", "rival", "rival_id", "rival_postcode", "accepted"),
    [
        (
            "ANNEXE WILLOW FARM, 12 HIGH ROAD",
            "WILLOW FARM",
            "ANNEXE WILLOW FARM",
            2,
            "SW1A 1AA",
            [],
        ),
        (
            "NORTH WILLOW COTTAGE HIGH ROAD",
            "SOUTH WILLOW COTTAGE",
            "NORTH WILLOW COTTAGE",
            2,
            "SW1A 1AA",
            [],
        ),
        (
            "LOWER WILLOW COTTAGE",
            "HIGHER WILLOW COTTAGE",
            "LOWER WILLOW",
            2,
            "SW1A 1AA",
            [],
        ),
        ("WILLOW CHALETS", "WILLOW FARM", "WILLOW CHALET", 2, "SW1A 1AA", []),
        ("SPARNON FARM COTTAGE", "SPARNON FARM", "SPARNON COTTAGE", 2, "SW1A 1AA", []),
        ("SPARNON FARM COTTAGE", "SPARNON FARM", "SPARNON COTTAGE", 1, "SW1A 1AA", [1]),
        ("SPARNON FARM COTTAGE", "SPARNON FARM", "SPARNON COTTAGE", 2, "SW1A 1AB", [1]),
        ("WOOD FARM COTTAGE", "WOOD FARM", "WOOD COTTAGE", 2, "SW1A 1AA", [1]),
    ],
)
def test_premise_conflict_vetoes_winner_without_promoting_rival(
    source_address: str,
    winner: str,
    rival: str,
    rival_id: int,
    rival_postcode: str,
    accepted: list[int],
) -> None:
    with duckdb.connect() as con:
        con.execute(
            """
            CREATE TEMP TABLE shortlist AS
            SELECT 1 AS ukam_address_id_r, ? AS address_concat_r, *
            FROM (VALUES (1, ?, 'SW1A 1AA', 20.0, 2.0, 1), (?, ?, ?, 18.0, NULL, 2))
                AS candidates(unique_id_l, clean_full_address_l, postcode_l,
                              match_weight, distinguishability, candidate_rank)
            """,
            [
                source_address,
                f"{winner} HIGH ROAD",
                rival_id,
                f"{rival} HIGH ROAD",
                rival_postcode,
            ],
        ).fetchall()
        source = con.sql("""
            SELECT 1 AS ukam_address_id, 'SW1A 1AA' AS postcode,
                   []::VARCHAR[] AS numeric_tokens
        """)
        winners = _accept_shortlist(
            con,
            con.table("shortlist"),
            _source_context(con, source),
            _acceptance_conditions("balanced", 8, 0.1),
        )

        assert winners.project("unique_id_l").fetchall() == [(uid,) for uid in accepted]


@pytest.mark.parametrize("profile", ["coverage", "strict"])
def test_acceptance_profile_is_validated(profile: str) -> None:
    with pytest.raises(ValueError, match="acceptance_profile"):
        SplinkStage(acceptance_profile=profile)  # type: ignore[arg-type]


@pytest.mark.parametrize("value", [-0.01, 1.01, float("nan"), float("inf"), True])
def test_invalid_confidence_minimum(value: float) -> None:
    with pytest.raises(ValueError, match="minimum_match_confidence"):
        SplinkStage(minimum_match_confidence=value)


def test_confidence_needs_a_calibrated_model() -> None:
    with pytest.raises(ValueError, match="minimum_match_confidence"):
        SplinkStage(rerank_candidates=False, minimum_match_confidence=0.8)


def test_learned_acceptance_support_and_pair_integrity() -> None:
    with duckdb.connect() as con:
        best = con.sql("""
            SELECT * FROM (VALUES
                (1, 11, '100', 1, 14.0), (1, 12, '101', 2, 9.0),
                (2, 21, '200', 1, 10.0),
                (3, 31, '300', 1, 18.0), (3, 32, '301', 2, 10.0),
                (4, 41, '400', 1, 18.0), (4, 42, '401', 2, 17.0)
            ) AS rows(ukam_address_id_r, ukam_address_id_l, unique_id_l,
                       candidate_rank, match_weight)
        """)
        rank_one = best.filter("candidate_rank = 1")
        adjusted = best.project("""
            ukam_address_id_r, ukam_address_id_l, match_weight - 1
                AS match_weight_original,
            1.0 AS token_reward, 0 AS token_absence_penalty,
            0 AS bigram_reward, 0 AS bigram_absence_penalty, 0 AS missing_token_penalty,
            0 AS positional_conflict_penalty, 0 AS promotion_delta,
            0 AS learned_reranker_adjustment, 0 AS property_role_adjustment,
            0 AS property_bonus, 0 AS property_penalty, 0 AS numeric_range_adjustment,
            false AS alias_selected,
            IF(ukam_address_id_r = 1, '2 THE STABLE', '17 ROSE ROAD')
                AS clean_full_address_r,
            CASE WHEN ukam_address_id_l = 11 THEN 'FLAT 2 THE STABLE'
                WHEN ukam_address_id_l = 12 THEN 'FLAT 2'
                WHEN ukam_address_id_l IN (32, 42) THEN '18 ROSE ROAD'
                ELSE '17 ROSE ROAD' END AS clean_full_address_l,
            IF(ukam_address_id_r = 2, NULL, 'AB1 2CD') AS postcode_r,
            'AB1 2CD' AS postcode_l
        """)
        factors = """
            distinguishing_ordered_signature distinguishing_lexical_tokens
            address_structure_numeric_context address_without_numbers inferred_road
            flat_identity sub_premise_identifier numeric_token_1 tf_adj_numeric_token_1
            numeric_token_2 tf_adj_numeric_token_2 numeric_token_3 tf_adj_numeric_token_3
            token_rel_freq_arr_hist postcode signature_evidence
            commercial_same_role_numeric_contradiction joint_local_evidence
            local_name_already_in_joint postcode_distinguishing_name name_agreement
        """.split()
        raw = best.project(
            "ukam_address_id_r, ukam_address_id_l, "
            + ", ".join(f"0.0::DOUBLE AS mw_{factor}" for factor in factors)
        )
        scores = con.sql(f"""
            WITH cases AS (
                SELECT ukam_address_id_r AS i, i AS id FROM ({rank_one.sql_query()})
            ),
            ukam_features AS ({_acceptance_sql("features")}),
            ukam_scores AS ({_acceptance_sql("model")})
            SELECT support FROM ukam_scores ORDER BY id
        """).fetchall()
        assert [score for (score,) in scores[:2]] == pytest.approx(
            [0.8012908304529857, 0.9681154242011207], abs=1e-12, rel=0
        )
        assert all(score >= 0.90 for (score,) in scores[2:])

        shortlist = con.sql("""
            SELECT best.*, adjusted.clean_full_address_l, adjusted.postcode_l,
                adjusted.clean_full_address_r AS address_concat_r,
                best.match_weight - lead(best.match_weight) OVER (
                    PARTITION BY ukam_address_id_r ORDER BY candidate_rank
                ) AS distinguishability
            FROM best JOIN adjusted USING (ukam_address_id_r, ukam_address_id_l)
        """)
        source = adjusted.project("""
            ukam_address_id_r AS ukam_address_id, postcode_r AS postcode,
            clean_full_address_r AS clean_full_address, false AS is_numericless
        """).distinct()
        accepted = _accept_shortlist(
            con,
            shortlist,
            source,
            _acceptance_conditions("balanced", -20, 1.5),
            third_contender_floor=-20,
        )
        legacy_precision = _accept_shortlist(
            con, shortlist, source, _acceptance_conditions("precision", -20, 0.1)
        )
        assert legacy_precision.project("ukam_address_id_l").fetchall() == [(21,)]
        for profile, expected in (
            ("balanced", [(11,), (21,), (31,)]),
            ("precision", [(21,), (31,)]),
        ):
            reports = _learned_reports_with_support(
                con, accepted, best, adjusted, raw, profile
            ).order("ukam_address_id_r")
            assert reports.project("ukam_address_id_l").fetchall() == expected
            assert reports.project("first_pass_support").fetchall() == [
                scores[i - 1] for (i,) in reports.project("ukam_address_id_r").fetchall()
            ]
            public = _apply_learned_acceptance(
                con, accepted, best, adjusted, raw, profile
            )
            assert public.columns == accepted.columns
            assert (
                public.order("ukam_address_id_r").fetchall()
                == reports.project("* EXCLUDE (first_pass_support)").fetchall()
            )

        for bad_raw in (
            raw.filter("ukam_address_id_l <> 12"),
            raw.union(raw.filter("ukam_address_id_l = 12")),
        ):
            with pytest.raises(duckdb.Error, match="exactly one adjusted and raw row"):
                _apply_learned_acceptance(
                    con, accepted, best, adjusted, bad_raw, "balanced"
                ).fetchall()


def test_learned_decision_uses_inclusive_unrounded_thresholds() -> None:
    with duckdb.connect() as con:
        assert con.sql(f"""
            WITH fixtures(id, emitted, weight, support) AS (
                VALUES (1, 'a', -3.0, 0.30), (2, 'b', -3.000001, 1.0),
                    (3, 'c', 8.0, 0.90), (4, 'd', 7.999999, 1.0),
                    (5, 'e', 8.0, 0.899999), (6, 'f', 8.0, 0.299999),
                    (7, NULL, 8.0, 1.0), (8, 'g', 8.0, NULL)
            ),
            cases AS (SELECT id, emitted, weight FROM fixtures),
            ukam_scores AS (SELECT id, support FROM fixtures WHERE support IS NOT NULL),
            proposals AS ({_acceptance_sql("decide")})
            SELECT balanced_uprn, precision_uprn, status FROM proposals ORDER BY id
        """).fetchall() == [
            ("a", None, "scored"),
            (None, None, "below reporting floor"),
            ("c", "c", "scored"),
            ("d", None, "scored"),
            ("e", None, "scored"),
            (None, None, "scored"),
            (None, None, "no balanced decision"),
            (None, None, "missing or invalid score"),
        ]


def test_learned_profiles_preserve_physical_winners_across_execution_modes() -> None:
    with duckdb.connect() as con:
        canonical = con.sql("""
            SELECT * FROM (VALUES
                ('1', 'FLAT 2B SILVERWOD COTTAGE PINE LANE', 'AB1 2CD'),
                ('1', 'FLAT 2B SILVER WOOD COTTAGE PINE LANE', 'AB1 2CD'),
                ('2', 'FLAT 2D SILVER WOOD COTTAGE PINE LANE', 'AB1 2CD'),
                ('3', '17 ROSE ROAD', 'AB1 1AA')
            ) AS addresses(unique_id, address_concat, postcode)
        """)
        messy = con.sql("""
            SELECT * FROM (VALUES
                ('repeated', 'FLAT 2B SILVER WOOD COTTAGE PINE LANE', 'AB1 2CD'),
                ('repeated', '17 ROSE ROAD', NULL),
                ('wrong-postcode', '17 ROSE ROAD', 'AB1 1AB')
            ) AS addresses(unique_id, address_concat, postcode)
        """)

        def run(stage: SplinkStage, chunks: int = 1):
            with AddressMatcher(
                canonical,
                messy,
                con=con,
                stages=[stage],
                matching_num_chunks=chunks,
                show_progress="off",
            ).match() as result:
                matches = result.matches(all_columns=True)
                assert "support" not in matches.columns
                assert "match_confidence" in result.matches().columns
                rows = (
                    matches.order("address_id, original_address_concat")
                    .project("""
                    address_id, original_address_concat, canonical_address_id,
                    canonical_ukam_address_id, match_weight, distinguishability,
                    match_confidence
                """)
                    .fetchall()
                )
                shortlist = (
                    con.table(stage.best_matches_table)
                    .order("unique_id_r, candidate_rank")
                    .project(
                        "unique_id_r, address_concat_r, unique_id_l, ukam_address_id_l,"
                        " candidate_rank, match_weight, distinguishability"
                    )
                    .order("unique_id_r, address_concat_r, candidate_rank")
                    .fetchall()
                    if stage.best_matches_table
                    else None
                )
                return rows, shortlist

        balanced, shortlist = run(SplinkStage())
        assert len(balanced) == 3
        assert balanced[1][2] == "1"
        threshold = balanced[1][-1]
        assert 0 < threshold < 1
        limited, _ = run(SplinkStage(minimum_match_confidence=threshold))
        assert limited[1] == balanced[1]
        assert all(row[-1] is None or row[-1] >= threshold for row in limited)
        rejected, _ = run(SplinkStage(minimum_match_confidence=1))
        assert all(row[2] is None and row[-1] is None for row in rejected)
        assert run(SplinkStage(retain_intermediate_calculation_columns=True)) == (
            balanced,
            shortlist,
        )
        chunked, _ = run(SplinkStage(), chunks=2)
        # The same properties win here, but only rows in the same chunk compete.
        assert [r[:-1] for r in chunked] == [r[:-1] for r in balanced]
        assert all(r[-1] is None or 0 <= r[-1] <= 1 for r in chunked)
        precision, precision_shortlist = run(SplinkStage(acceptance_profile="precision"))
        assert precision_shortlist == shortlist
        assert any(row[2] is not None for row in precision)
        assert [row for row in precision if row[2] is not None] == [
            row for row in balanced if row in precision and row[2] is not None
        ]
        strict, strict_shortlist = run(
            SplinkStage(minimum_match_weight=100, minimum_distinguishability=100)
        )
        assert strict_shortlist == shortlist
        assert all(row[2] is None for row in strict)


@pytest.mark.model_training
def test_training_export_keeps_unmatched_residuals_in_case_denominator(
    tmp_path: Path,
) -> None:
    from dev_scripts.model_training.export_learned_acceptance import export_features

    canonical_path = tmp_path / "canonical"
    cohort_path = tmp_path / "cohort.parquet"
    feature_path = tmp_path / "features.parquet"
    case_path = tmp_path / "cases.parquet"
    with duckdb.connect() as con:
        canonical = con.sql("""
            SELECT * FROM (VALUES
                ('1', 'FLAT 2B SILVERWOD COTTAGE PINE LANE', 'AB1 2CD'),
                ('2', 'FLAT 2D SILVER WOOD COTTAGE PINE LANE', 'AB1 2CD'),
                ('3', '17 ROSE ROAD', 'AB1 1AA')
            ) AS rows(unique_id, address_concat, postcode)
        """)
        prepare_canonical_folder(canonical, output_folder=canonical_path, con=con)
        con.sql("""
            SELECT * FROM (VALUES
                ('exact', 'A', '3', '17 ROSE ROAD', 'AB1 1AA'),
                ('fuzzy', 'B', '1', 'FLAT 2B SILVER WOOD COTTAGE PINE LANE', 'AB1 2CD'),
                ('unknown', 'C', '4', '44 ZEBRA ZONE', 'ZZ9 9ZZ')
            ) AS rows(id, src, expected, address_concat, postcode)
        """).write_parquet(str(cohort_path))

        export_features(canonical_path, cohort_path, feature_path, cases_output=case_path)

        features = con.read_parquet(str(feature_path))
        assert features.project("id, src, target").fetchall() == [("fuzzy", "B", 1)]
        assert len(features.columns) == 153
        assert "expected" not in features.columns
        assert con.read_parquet(str(case_path)).order("id").project(
            "id, expected, emitted"
        ).fetchall() == [("fuzzy", "1", "1"), ("unknown", "4", None)]
