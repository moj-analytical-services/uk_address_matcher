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

    assert not hasattr(stage, "minimum_numericless_distinguishability")
    assert not hasattr(stage, "abstain_on_numericless_premise_conflict")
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
        "gap_curve": ("max(0, 0.55 - 0.45 * max(match_weight - 10, 0))"),
        "premise_conflict_abstention": True,
        "primary_comparison_neutralised": True,
    }
    assert "final_match_weight_threshold" not in configuration
    assert "final_distinguishability_threshold" not in configuration


def test_numericless_waning_gap_boundary() -> None:
    with duckdb.connect() as con:
        rows = con.sql(
            f"""
            SELECT match_weight, distinguishability
            FROM (
                VALUES
                    (10.0, 0.549, TRUE),
                    (10.0, 0.55, TRUE),
                    (11.0, 0.139, TRUE),
                    (11.0, 0.14, TRUE),
                    (10.0, NULL, TRUE)
            ) AS candidates(match_weight, distinguishability, is_numericless)
            WHERE {
                SplinkStage(
                    acceptance_profile="balanced",
                    minimum_match_weight=10,
                    minimum_distinguishability=None,
                )._final_acceptance_filter_sql()
            }
            ORDER BY match_weight, distinguishability NULLS LAST
            """
        ).fetchall()

    assert [
        (float(weight), None if gap is None else float(gap)) for weight, gap in rows
    ] == [(10.0, 0.55), (10.0, None), (11.0, 0.14)]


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
        CREATE OR REPLACE TEMP TABLE synthetic_best_matches (
            ukam_address_id_r BIGINT,
            unique_id_l VARCHAR,
            ukam_address_id_l BIGINT,
            address_concat_r VARCHAR,
            postcode_r VARCHAR,
            clean_full_address_l VARCHAR,
            postcode_l VARCHAR,
            match_weight DOUBLE,
            distinguishability DOUBLE,
            candidate_rank BIGINT
        )
        """
    )
    con.executemany(
        "INSERT INTO synthetic_best_matches VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                1,
                "uprn-1",
                101,
                source_address,
                source_postcode,
                winner_address,
                winner_postcode,
                20.0,
                2.0,
                1,
            ),
            (
                1,
                rival_uprn,
                102,
                source_address,
                source_postcode,
                rival_address,
                rival_postcode,
                18.0,
                None,
                2,
            ),
        ],
    )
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

        accepted = _apply_final_acceptance(
            con,
            best,
            source_context,
            SplinkStage(
                minimum_match_weight=8,
                minimum_distinguishability=None,
            ),
        )

        assert accepted.fetchall() == []


@pytest.mark.parametrize(
    "variant",
    ["same_uprn", "different_postcode", "different_site"],
)
def test_numericless_premise_veto_requires_distinct_same_postcode_same_site_rival(
    variant: str,
) -> None:
    rival_options = {
        "same_uprn": {"rival_uprn": "uprn-1"},
        "different_postcode": {"rival_postcode": "SW1A 1AB"},
        "different_site": {"rival_address": "ANNEXE OTHER COTTAGE HIGH ROAD"},
    }
    with duckdb.connect() as con:
        options = {
            "source_address": "ANNEXE WILLOW FARM HIGH ROAD",
            "winner_address": "WILLOW FARM HIGH ROAD",
            "rival_address": "ANNEXE WILLOW FARM HIGH ROAD",
            **rival_options[variant],
        }
        best = _synthetic_best_matches(con, **options)
        source = con.sql(
            """
            SELECT
                1::BIGINT AS ukam_address_id,
                'ANNEXE WILLOW FARM HIGH ROAD' AS original_address_concat,
                'ANNEXE WILLOW FARM HIGH ROAD' AS clean_full_address,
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
