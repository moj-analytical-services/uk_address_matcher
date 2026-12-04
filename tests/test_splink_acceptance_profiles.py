from __future__ import annotations

import duckdb
import pytest

from uk_address_matcher import SplinkStage
from uk_address_matcher.labelling.manifest import _splink_configuration
from uk_address_matcher.linking_model.matching.stages.splink import (
    _apply_final_acceptance,
    _numericless_source_context,
)


def _accepted_rows(
    con: duckdb.DuckDBPyConnection,
    stage: SplinkStage,
) -> list[tuple[float, float | None]]:
    return con.sql(
        f"""
        SELECT match_weight, distinguishability
        FROM (
            VALUES
                (9.0, 20.0, false),
                (10.0, 0.0, false),
                (10.0, 1.0, false),
                (10.0, 2.0, false),
                (13.0, 1.0, false),
                (15.0, 2.0, false),
                (20.0, 4.0, false),
                (20.0, NULL, false)
        ) AS candidates(match_weight, distinguishability, is_numericless)
        WHERE {stage._final_acceptance_filter_sql()}
        ORDER BY match_weight, distinguishability NULLS LAST
        """
    ).fetchall()


def test_default_acceptance_policy_uses_balanced_profile() -> None:
    with duckdb.connect() as con:
        stage = SplinkStage(minimum_match_weight=10)
        rows = _accepted_rows(con, stage)

    assert not hasattr(stage, "neutralise_numericless_primary_comparison")
    assert stage.acceptance_profile == "balanced"
    assert stage.minimum_distinguishability == 0.1
    assert rows == [
        (10.0, 1.0),
        (10.0, 2.0),
        (13.0, 1.0),
        (15.0, 2.0),
        (20.0, 4.0),
        (20.0, None),
    ]


def test_balanced_profile_applies_linear_mw_distinguishability_boundary() -> None:
    with duckdb.connect() as con:
        rows = _accepted_rows(
            con,
            SplinkStage(
                acceptance_profile="balanced",
                minimum_match_weight=10,
                minimum_distinguishability=0.1,
            ),
        )

    assert rows == [
        (10.0, 1.0),
        (10.0, 2.0),
        (13.0, 1.0),
        (15.0, 2.0),
        (20.0, 4.0),
        (20.0, None),
    ]


def test_precision_profile_applies_decaying_distinguishability_requirement() -> None:
    with duckdb.connect() as con:
        rows = _accepted_rows(
            con,
            SplinkStage(
                acceptance_profile="precision",
                minimum_match_weight=10,
                minimum_distinguishability=0.1,
            ),
        )

    assert rows == [(20.0, None)]


def test_precision_profile_accepts_sufficiently_distinguishable_match() -> None:
    with duckdb.connect() as con:
        rows = con.sql(
            f"""
            SELECT match_weight, distinguishability
            FROM (VALUES (20.0, 10.0, false), (20.0, 11.0, false))
                candidates(match_weight, distinguishability, is_numericless)
            WHERE {
                SplinkStage(
                    acceptance_profile="precision",
                    minimum_match_weight=10,
                )._final_acceptance_filter_sql()
            }
            """
        ).fetchall()

    assert rows == [(20.0, 11.0)]


def test_single_candidate_distinguishability_passes_profile_formula() -> None:
    with duckdb.connect() as con:
        rows = _accepted_rows(
            con,
            SplinkStage(
                acceptance_profile="precision",
                minimum_match_weight=20,
                minimum_distinguishability=10,
            ),
        )

    assert rows == [(20.0, None)]


def test_minimum_distinguishability_none_disables_the_minimum() -> None:
    stage = SplinkStage(
        minimum_match_weight=10,
        minimum_distinguishability=None,
    )

    assert (
        "(distinguishability IS NULL OR distinguishability >="
        not in stage._final_acceptance_filter_sql()
    )


def test_zero_distinguishability_is_rejected_by_default() -> None:
    stage = SplinkStage(minimum_match_weight=10)
    assert "distinguishability >= 0.1" in stage._final_acceptance_filter_sql()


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
    ("stage", "expected"),
    [
        (SplinkStage(minimum_match_weight=8), [2, 3, 4, 5, 6, 8, 9, 10, 11, 12]),
        (
            SplinkStage(minimum_match_weight=8, minimum_numericless_distinguishability=1),
            [3, 6, 8, 9, 10, 11, 12],
        ),
        (SplinkStage(acceptance_profile="precision"), [9, 11, 12]),
        (
            SplinkStage(
                acceptance_profile="precision", minimum_numericless_match_weight=12
            ),
            [12],
        ),
        (
            SplinkStage(
                acceptance_profile="precision",
                minimum_match_weight=13,
                minimum_distinguishability=2,
                minimum_numericless_distinguishability=None,
            ),
            [],
        ),
        (
            SplinkStage(
                acceptance_profile="precision",
                minimum_numericless_distinguishability=None,
            ),
            [9, 11, 12],
        ),
        (
            SplinkStage(
                acceptance_profile="precision",
                minimum_numericless_distinguishability=12,
            ),
            [9],
        ),
    ],
)
def test_numericless_acceptance_boundaries(
    stage: SplinkStage, expected: list[int]
) -> None:
    with duckdb.connect() as con:
        rows = con.sql(
            f"""
            SELECT case_id
            FROM (
                VALUES
                    (1, 8.0, 1.0, TRUE),
                    (2, 12.0, 0.2, TRUE),
                    (3, 12.0, 1.0, TRUE),
                    (4, 9.9, 0.9, TRUE),
                    (5, 10.0, 0.9, TRUE),
                    (6, 10.0, 1.0, TRUE),
                    (8, 20.0, 1.0, FALSE),
                    (9, 10.0, NULL, TRUE),
                    (10, 9.9, 20.0, TRUE),
                    (11, 10.0, 11.65, TRUE),
                    (12, 12.0, 11.5, TRUE)
            ) AS candidates(case_id, match_weight, distinguishability, is_numericless)
            WHERE {stage._final_acceptance_filter_sql()}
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
            SELECT 1::BIGINT AS ukam_address_id,
                   'SW1A 1AA' AS postcode,
                   []::VARCHAR[] AS numeric_tokens
            """
        )

        assert _numericless_source_context(missing).project(
            "is_numericless"
        ).fetchall() == [(False,)]
        assert _numericless_source_context(derived).project(
            "is_numericless"
        ).fetchall() == [(True,)]


def _synthetic_best_matches(
    con: duckdb.DuckDBPyConnection,
    *,
    source_address: str,
    winner_address: str,
    rival_address: str,
    source_postcode: str = "SW1A 1AA",
    winner_postcode: str = "SW1A 1AA",
    rival_postcode: str = "SW1A 1AA",
    rival_uprn: str = "uprn-2",
) -> duckdb.DuckDBPyRelation:
    con.execute(
        """
        CREATE TEMP TABLE synthetic_best_matches AS SELECT * FROM (VALUES
            (1, 'uprn-1', 101, ?, ?, ?, ?, 20.0, 2.0, 1),
            (1, ?, 102, ?, ?, ?, ?, 18.0, NULL, 2)
        ) AS matches(ukam_address_id_r, unique_id_l, ukam_address_id_l,
                     address_concat_r, postcode_r, clean_full_address_l,
                     postcode_l, match_weight, distinguishability, candidate_rank)
        """,
        [
            source_address,
            source_postcode,
            winner_address,
            winner_postcode,
            rival_uprn,
            source_address,
            source_postcode,
            rival_address,
            rival_postcode,
        ],
    ).fetchall()
    return con.table("synthetic_best_matches")


@pytest.mark.parametrize(
    ("source_address", "winner_address", "rival_address"),
    [
        (
            "ANNEXE WILLOW FARM, 12 HIGH ROAD",
            "WILLOW FARM HIGH ROAD",
            "ANNEXE WILLOW FARM HIGH ROAD",
        ),
        (
            "NORTH WILLOW COTTAGE HIGH ROAD",
            "SOUTH WILLOW COTTAGE HIGH ROAD",
            "NORTH WILLOW COTTAGE HIGH ROAD",
        ),
        (
            "SPARNON FARM COTTAGE HIGH ROAD",
            "SPARNON FARM HIGH ROAD",
            "SPARNON COTTAGE HIGH ROAD",
        ),
    ],
)
def test_numericless_premise_conflict_abstains_without_promoting_rival(
    source_address: str,
    winner_address: str,
    rival_address: str,
) -> None:
    with duckdb.connect() as con:
        best = _synthetic_best_matches(
            con,
            source_address=source_address,
            winner_address=winner_address,
            rival_address=rival_address,
        )
        source = con.sql(
            f"""
            SELECT
                1::BIGINT AS ukam_address_id,
                '{source_address}' AS original_address_concat,
                '{source_address.split(",", 1)[0]}' AS clean_full_address,
                'SW1A 1AA' AS postcode,
                []::VARCHAR[] AS numeric_tokens
            """
        )
        source_context = _numericless_source_context(source)

        stage = SplinkStage(
            minimum_match_weight=8,
            minimum_distinguishability=None,
        )
        accepted = _apply_final_acceptance(con, best, source_context, stage)
        assert accepted.fetchall() == []
        stage.abstain_on_numericless_premise_conflict = False
        assert _apply_final_acceptance(con, best, source_context, stage).project(
            "unique_id_l"
        ).fetchall() == [("uprn-1",)]


@pytest.mark.parametrize(
    "variant",
    ["same_uprn", "different_postcode", "generic_site"],
)
def test_numericless_premise_veto_requires_distinct_same_postcode_same_site_rival(
    variant: str,
) -> None:
    rival_options = {
        "same_uprn": {"rival_uprn": "uprn-1"},
        "different_postcode": {"rival_postcode": "SW1A 1AB"},
        "generic_site": {
            "source_address": "WOOD FARM COTTAGE HIGH ROAD",
            "winner_address": "WOOD FARM HIGH ROAD",
            "rival_address": "WOOD COTTAGE HIGH ROAD",
        },
    }
    with duckdb.connect() as con:
        options = {
            "source_address": "SPARNON FARM COTTAGE HIGH ROAD",
            "winner_address": "SPARNON FARM HIGH ROAD",
            "rival_address": "SPARNON COTTAGE HIGH ROAD",
            **rival_options[variant],
        }
        best = _synthetic_best_matches(con, **options)
        source = con.sql(
            f"""
            SELECT
                1::BIGINT AS ukam_address_id,
                '{options["source_address"]}' AS clean_full_address,
                'SW1A 1AA' AS postcode,
                []::VARCHAR[] AS numeric_tokens
            """
        )
        accepted = _apply_final_acceptance(
            con,
            best,
            _numericless_source_context(source),
            SplinkStage(
                minimum_match_weight=8,
                minimum_distinguishability=None,
            ),
        )
        accepted_rows = accepted.fetchall()

    assert accepted_rows[0][1] == "uprn-1"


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
