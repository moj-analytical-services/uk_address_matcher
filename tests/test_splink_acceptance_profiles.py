from __future__ import annotations

import duckdb
import pytest

from uk_address_matcher import SplinkStage
from uk_address_matcher.labelling.manifest import _splink_configuration
from uk_address_matcher.post_linkage.distinguishing_features.runner_up_acceptance import (
    _accept_shortlist,
    _acceptance_conditions,
    _acceptance_filter_sql,
    _source_context,
)


def test_deprecated_threshold_names_remain_compatible() -> None:
    stage = SplinkStage(
        final_match_weight_threshold=12,
        final_distinguishability_threshold=2,
    )

    assert stage.minimum_match_weight == 12
    assert stage.minimum_distinguishability == 2
    assert stage.final_match_weight_threshold == 12
    assert stage.final_distinguishability_threshold == 2


def test_labelling_manifest_uses_new_acceptance_names() -> None:
    stage = SplinkStage(
        acceptance_profile="balanced",
        minimum_match_weight=10,
        minimum_distinguishability=1,
    )
    configuration = _splink_configuration(type("Result", (), {"_splink_stage": stage})())

    assert configuration["acceptance_profile"] == "balanced"
    assert configuration["minimum_match_weight"] == 10
    assert configuration["minimum_distinguishability"] == 1
    assert configuration["numericless_acceptance"] == {
        "minimum_match_weight": 10,
        "minimum_distinguishability": 1,
        "premise_conflict_abstention": True,
    }
    assert "final_match_weight_threshold" not in configuration
    assert "final_distinguishability_threshold" not in configuration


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


def test_new_and_deprecated_thresholds_cannot_both_be_set() -> None:
    with pytest.raises(ValueError, match="not both"):
        SplinkStage(
            minimum_match_weight=10,
            final_match_weight_threshold=12,
        )


@pytest.mark.parametrize("profile", ["coverage", "strict"])
def test_acceptance_profile_is_validated(profile: str) -> None:
    with pytest.raises(ValueError, match="acceptance_profile"):
        SplinkStage(acceptance_profile=profile)  # type: ignore[arg-type]
