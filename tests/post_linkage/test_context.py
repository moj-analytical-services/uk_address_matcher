from __future__ import annotations

import duckdb
import pytest

from uk_address_matcher.linking_model.matching.stages.splink import (
    SplinkStage,
    _materialise_splink_table,
)
from uk_address_matcher.post_linkage.analyse_results import (
    best_matches_with_distinguishability,
)
from uk_address_matcher.post_linkage.distinguishing_features.acceptance import (
    _accept_shortlist,
    _contextual_decisions,
    _contextual_eligibility,
    _contextual_reports,
    _fitted_calibration,
    _neither_strength_sql,
)
from uk_address_matcher.post_linkage.distinguishing_features.context import (
    _contextual_reranking_features,
    _postcode_coverage_sql,
)
from uk_address_matcher.post_linkage.match_result.result import MatchResult
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason


def _features(rows: str) -> list[dict[str, object]]:
    con = duckdb.connect()
    source = con.sql(f"""
        SELECT * FROM ({rows}) AS records(
            ukam_address_id_r, unique_id_l, candidate_rank, match_weight,
            address_concat_r, clean_full_address_l, postcode_r, postcode_l, support
        )
    """)
    first_pass = source.filter("candidate_rank = 1 AND support IS NOT NULL").project(
        "ukam_address_id_r AS id, unique_id_l AS emitted, support"
    )
    result = _contextual_reranking_features(
        con, source, first_pass, prediction_floor=-12
    ).order("input_id, original_rank")
    return [dict(zip(result.columns, row, strict=True)) for row in result.fetchall()]


def test_frozen_claims_exclude_repeated_text_and_use_the_actual_floor() -> None:
    candidates = """
        VALUES
          (1, 21, 1, 18, '7 Lunar Rise', '7 LUNAR RISE', NULL, NULL, 0.99),
          (1, 22, 2, 15, '7 Lunar Rise', '8 LUNAR RISE', NULL, NULL, NULL),
          (1, 23, 3,  9, '7 Lunar Rise', '9 LUNAR RISE', NULL, NULL, NULL),
          (2, 21, 1, 45, '7 Lunar-Rise', '7 LUNAR RISE', NULL, NULL, 0.99),
          (3, 21, 1, 30, 'Lodge 7 Lunar Rise', '7 LUNAR RISE', NULL, NULL, 0.89),
          (4, 21, 1, 20, 'House 7 Lunar Rise', '7 LUNAR RISE', NULL, NULL, 0.90),
          (5, 99, 1, 50, 'Quiet Lane', 'QUIET LANE', NULL, NULL, 0.97)
    """
    rows = _features(candidates)
    assert rows == _features(f"SELECT * FROM ({candidates}) ORDER BY 1 DESC, 3 DESC")
    assert [r["input_id"] for r in rows] == [1, 1, 2, 3, 4]
    first, second = rows[:2]
    assert first["rival_count"] == 2
    assert first["weight_advantage"] == -12
    assert first["trusted_advantage"] == -2
    assert first["rival_lead"] == 42
    assert first["third_gap"] == 9
    assert second["rival_count"] == 0
    assert second["other_advantage"] == -12
    assert second["margin"] == -3
    assert second["support"] == first["support"]


def test_distinguish_full_address_equality_from_partial_word_coverage() -> None:
    first, second, single = _features("""
        VALUES
          (1, 21, 1, 20, '7 Lunar-Rise', '7 LUNAR RISE', NULL, NULL, NULL),
          (1, 22, 2, 17, '7 Lunar-Rise', 'LUNAR RISE', NULL, NULL, NULL),
          (2, 23, 1, 12, 'Lunar Lodge', 'LUNAR LODGE', NULL, NULL, NULL)
    """)
    assert first["same_text"] == 1 and second["same_text"] == 0
    assert first["words_gap"] == -second["words_gap"] == 1
    assert second["candidate_coverage"] == 1
    assert second["source_coverage"] == 2 / 3
    assert second["source_has_number"] == 1
    assert second["length_difference"] == 1
    assert single["source_has_number"] == 0
    assert single["other_weight"] is None
    assert single["support"] is None


def test_postcode_requires_other_anchors_and_two_known_comparisons() -> None:
    rows = _features("""
        SELECT i, i, 1, 30, 'Orbit ' || i, 'ORBIT ' || i, 'ZZ1 1AA',
            IF(i=1, 'ZZ1 1BB', 'ZZ1 1AA'), 0.99
        FROM range(1, 51) t(i)
        UNION ALL VALUES
          (51, 102, 1, 20, 'Orbit Annex', 'ORBIT 2', 'ZZ1 1AA', 'ZZ1 1AA', NULL),
          (51, 3, 2, 18, 'Orbit Annex', 'ORBIT 3', 'ZZ1 1AA', 'ZZ1 1BB', NULL),
          (52, 104, 1, 14, 'Orbit End', 'ORBIT 4', 'ZZ1 1AA', 'ZZ1 1AA', NULL),
          (52, 5, 2, 12, 'Orbit End', 'ORBIT 5', 'ZZ1 1AA', '', NULL),
          (53, 106, 1, 10, 'Orbit Yard', 'ORBIT 6', 'ZZ2 1AA', 'ZZ2 1BB', NULL),
          (54, 2, 1, 20, 'Orbit Two', 'ORBIT 2', 'ZZ1 1AA', 'ZZ1 1AA', NULL),
          (55, 107, 1, 20, 'Orbit Barn', 'ORBIT BARN', 'ZZ1 1AA', 'ZZ1 1AA', NULL)
    """)
    assert [r["input_id"] for r in rows] == [2, 51, 51, 52, 52, 53, 54, 55]
    assert [(r["postcode_agrees"], r["postcode_advantage"]) for r in rows] == [
        (None, None),
        (1, 1),
        (0, -1),
        (None, None),
        (None, None),
        (None, None),
        (None, None),
        (1, 0),
    ]


def test_conflicting_district_does_not_confer_an_advantage() -> None:
    rows = _features("""
        SELECT i, i, 1, 30, 'Orbit ' || i, 'ORBIT ' || i, 'ZZ1 1AA',
            IF(i<=2, 'ZZ1 1BB', 'ZZ1 1AA'), 0.99
        FROM range(1, 51) t(i)
        UNION ALL VALUES
          (51, 60, 1, 20, 'Orbit Annex', 'ANNEX', 'ZZ1 1AA', 'ZZ1 1AA', NULL),
          (51, 61, 2, 18, 'Orbit Annex', 'ORBIT', 'ZZ1 1AA', 'ZZ1 1BB', NULL)
    """)
    assert len(rows) == 2
    for row in rows:
        assert row["postcode_agrees"] is None
        assert row["postcode_advantage"] is None


def test_repeated_and_contradictory_votes_do_not_supply_a_fiftieth_property() -> None:
    rows = _features("""
        SELECT i, i, 1, 22, 'Comet ' || i, 'COMET ' || i, 'ZZ9 1AA', 'ZZ9 1AA', 0.99
        FROM range(1, 50) t(i)
        UNION ALL VALUES
          (50, 49, 1, 22, 'Comet 49', 'COMET 49', 'ZZ9 1AA', 'ZZ9 1AA', 0.99),
          (51, 50, 1, 22, 'Comet 50', 'COMET 50', 'ZZ9 1AA', 'ZZ9 1AA', 0.99),
          (52, 50, 1, 22, 'Comet 50', 'COMET 50', 'ZZ9 1AA', 'ZZ9 1BB', 0.99),
          (53, 51, 1, 12, 'Comet Barn', 'COMET BARN', 'ZZ9 1AA', 'ZZ9 1AA', NULL)
    """)
    assert rows[-1]["input_id"] == 53
    assert rows[-1]["postcode_agrees"] is None
    assert rows[-1]["postcode_advantage"] is None


def test_reporting_chooses_once_then_applies_each_policy() -> None:
    with duckdb.connect() as con:
        scored = con.sql("""
            SELECT * FROM (VALUES
                (1, 1,  8, true,  0.80,    1.0),
                (1, 2,  7, true,  0.93,    1.0),
                (2, 1,  8, true,  0.50,    0.01),
                (2, 2,  7, true,  0.50,  100.0),
                (3, 1,  8, true,  0.93999, 1.0),
                (4, 1, -3, true,  0.940,   1.0),
                (4, 2, -4, true,  0.99,    1.0),
                (5, 1, 20, false, 0.99,    1.0),
                (5, 2, -4, true,  0.99,    1.0),
                (6, 1, 20, true,  0.49999, 1.0),
                -- Only the winner's rejection evidence affects confidence.
                (7, 1, 10, true,  0.40,    0.01),
                (7, 2, 10, true,  0.60,  100.0),
                (8, 1, 10, true,  0.40,  100.0),
                (8, 2, 10, true,  0.60,    0.01),
                -- Sole candidates just above the Balanced and Precision cutoffs.
                (9, 1, 20, true,  0.50,    1.8),
                (10, 1, 20, true, 0.91,    1.0)
            ) t(input_id, original_rank, weight, allowed,
                selection_score, neither_strength)
        """)
        decisions = _contextual_decisions(con, scored).order("input_id")
        assert decisions.project(
            "input_id, winning_rank, report_balanced, report_precision"
        ).fetchall() == [
            (1, 2, True, False),
            (2, None, False, False),
            (3, 1, True, True),
            (4, 1, True, True),
            (5, None, False, False),
            (6, 1, True, False),
            (7, 2, False, False),
            (8, 2, True, False),
            (9, 1, True, False),
            (10, 1, True, True),
        ]


@pytest.mark.parametrize(
    ("score", "strength"),
    [
        ("NULL", "1"),
        ("'NaN'", "1"),
        ("-0.01", "1"),
        ("1.01", "1"),
        ("0.98", "NULL"),
        ("0.98", "'inf'"),
        ("0.98", "0"),
        ("0.98", "-1"),
    ],
)
def test_invalid_context_score_cannot_trigger_fallback(score: str, strength: str) -> None:
    with duckdb.connect() as con:
        scored = con.sql(f"""
            SELECT 1 AS input_id, 1 AS original_rank, 9 AS weight, true AS allowed,
                {score}::DOUBLE AS selection_score, {strength}::DOUBLE AS neither_strength
        """)
        with pytest.raises(duckdb.Error, match="invalid contextual score"):
            _contextual_decisions(con, scored).fetchall()


def test_context_reports_keep_the_selected_alias_and_respect_abstentions() -> None:
    with duckdb.connect() as con:
        source = con.sql("""
            SELECT *, 'repeat' AS unique_id, 'ZZ1 1AA' AS postcode,
                original_address_concat AS clean_full_address
            FROM (VALUES (1, '7 LUNAR RISE', false), (2, 'LODGE 7 LUNAR RISE', false),
                (3, '8 COMET WAY', false), (4, 'NORTH ORBIT', true),
                (5, 'NORTH WILLOW COTTAGE', true), (6, 'NO MATCH', true))
                t(ukam_address_id, original_address_concat, is_numericless)
        """)
        adjusted = con.sql("""
            SELECT *, 0 AS mw_adjustment, 'ZZ1 1AA' AS postcode_l FROM (VALUES
                (1, 21, 211, 18, 'LODGE 7 LUNAR RISE'),
                (1, 22, 222, 16, '7 LUNAR RISE ANNEX'),
                (1, 22, 221, 17, '7 LUNAR RISE'),
                (2, 21, 212, 30, 'LODGE 7 LUNAR RISE'),
                (3, 33, 331, 25, '8 COMET WAY'),
                (4, 44, 441, 10, 'ORBIT'),
                (5, 55, 551, 20, 'SOUTH WILLOW COTTAGE'),
                (5, 56, 561, 18, 'NORTH WILLOW COTTAGE')
            ) t(ukam_address_id_r, unique_id_l, ukam_address_id_l, match_weight,
                clean_full_address_l)
        """)
        stage = SplinkStage()
        best = best_matches_with_distinguishability(
            adjusted, source, con, best_match_only=False
        )
        shortlist = con.table(_materialise_splink_table(con, best, "frozen"))
        reports = _accept_shortlist(
            con, shortlist, source, -20, profile="balanced"
        ).project("*, IF(ukam_address_id_r = 4, 0.60, 0.99) AS first_pass_support")
        reports = con.table(_materialise_splink_table(con, reports, "reports"))
        assert reports.order("ukam_address_id_r").project(
            "ukam_address_id_r"
        ).fetchall() == [(1,), (2,), (3,), (4,)]
        first_pass = reports.project(
            "ukam_address_id_r AS id, unique_id_l AS emitted, "
            "first_pass_support AS support"
        )
        features = _contextual_reranking_features(
            con,
            shortlist,
            first_pass,
            prediction_floor=stage._predict_threshold_match_weight,
        )
        eligibility = _contextual_eligibility(
            con, shortlist, source, stage._improve_threshold_match_weight
        )
        scored = con.sql(f"""
            SELECT f.*, g.allowed, 1.0 AS neither_strength, CASE
                WHEN input_id = 4 THEN 0.30
                WHEN input_id = 5 AND original_rank = 1 THEN 0.99
                WHEN original_rank = 2 THEN 0.82
                WHEN same_text = 1 THEN 0.96
                ELSE 0.20 END AS selection_score
            FROM ({features.sql_query()}) f
            LEFT JOIN ({eligibility.sql_query()}) g USING (input_id, original_rank)
            QUALIFY IF(count(g.input_id) OVER (PARTITION BY input_id, original_rank) = 1,
                       true, error('Missing or duplicate eligibility'))
        """)
        query = _contextual_decisions(con, scored)
        decisions = con.table(_materialise_splink_table(con, query, "choices"))
        assert decisions.order("input_id").project(
            "input_id, winning_rank, report_balanced, report_precision"
        ).fetchall() == [
            (1, 2, True, False),
            (2, 1, True, True),
            (4, 1, False, False),
            (5, 2, True, False),
        ]
        common = [(2, 21, 212, 30), (3, 33, 331, 25)]
        for profile, expected in (
            ("balanced", [(1, 22, 221, 17), *common, (5, 56, 561, 18)]),
            ("precision", common),
        ):
            result = _contextual_reports(con, shortlist, reports, decisions, profile)
            assert result.columns == [*shortlist.columns, "match_confidence"]
            assert (
                result.order("ukam_address_id_r")
                .project(
                    "ukam_address_id_r, unique_id_l, ukam_address_id_l, match_weight"
                )
                .fetchall()
                == expected
            )


def test_report_lists_the_displaced_leader_as_an_alternative() -> None:
    with duckdb.connect() as con:
        con.execute("""
            CREATE TEMP TABLE candidates AS SELECT * FROM (VALUES
                (1, 10, 101, 1, 'FLAT A', 'ZZ1 1AA', 12, 2),
                (1, 20, 201, 2, 'FLAT B', 'ZZ1 1AA', 10, NULL)
            ) t(unique_id_r, unique_id_l, ukam_address_id_l, candidate_rank,
                clean_full_address_l, postcode_l, match_weight, distinguishability)
        """)
        stage = SplinkStage()
        stage.best_matches_table = stage.improved_predictions_table = "candidates"
        emitted = con.sql(f"""
            SELECT 1 AS unique_id, 20 AS resolved_canonical_id, 20 AS ukam_label,
                '{MatchReason.SPLINK.value}' AS match_reason, 0.98 AS match_confidence
        """)
        result = MatchResult(emitted, con, _splink_stage=stage)
        report = result._messy_id_report(1, display_output=False)["report"]
        summary = report.split("## Match scores:")[0]
        assert "1st:" in summary and "FLAT A" in summary
        assert "unique_id=10, ukam_address_id=101" in summary
        assert "FLAT B" not in summary
        assert "Final confidence: 0.98" in report


def test_context_compares_numbers_roles_and_distinctive_words() -> None:
    different, equivalent, unit, absent = _features("""
        VALUES
          (1, 21, 1, 9, '17A Lunar Annex', '17B LUNAR', NULL, NULL, NULL),
          (2, 22, 1, 9, '17 Lunar Annexe', '17 LUNRA ANNEX', NULL, NULL, NULL),
          (3, 23, 1, 9, '2 17 Lunar', '2 18 LUNAR', NULL, NULL, NULL),
          (4, 24, 1, 9, 'Lunar', '1 LUNRA LUNAR', NULL, NULL, NULL)
    """)
    assert different["single_number_conflict"] and different["role_conflict"]
    assert equivalent["initial_agreement"] and not equivalent["role_conflict"]
    assert not equivalent["tail_conflict"]
    assert unit["tail_conflict"] and not unit["single_number_conflict"]
    assert not absent["tail_conflict"] and not absent["initial_agreement"]


def test_legacy_export_and_invalid_calibration(monkeypatch: pytest.MonkeyPatch) -> None:
    fitted = _fitted_calibration("contextual_selection")
    weights = fitted["neither_weights"]
    monkeypatch.delitem(fitted, "neither_weights")
    assert _neither_strength_sql() == "1.0"
    monkeypatch.setitem(fitted, "neither_weights", {"intercept": 1})
    with pytest.raises(ValueError, match="features"):
        _neither_strength_sql()
    monkeypatch.setitem(fitted, "neither_weights", dict(weights, intercept=float("nan")))
    with pytest.raises(ValueError, match="Non-finite"):
        _neither_strength_sql()


def test_coverage_checks_all_aliases_once_per_input() -> None:
    with duckdb.connect() as con:
        shortlist = con.sql("""
            SELECT * FROM (VALUES
              (1, 1, 'ZZ1 1AA', 'ZZ2 2BB'),
              (2, 1, 'ZZ1 1AB', 'ZZ2 2BB'),
              (2, 2, 'ZZ1 1AB', 'ZZ2 2BC'),
              (3, 1, NULL, 'ZZ2 2BB'),
              (4, 1, 'ZZ1', 'ZZ2 2BB'),
              (5, 1, 'ZZ1 1AB', NULL),
              (6, 1, 'ZZ2 2BC', 'ZZ2 2BC')
            ) AS s(ukam_address_id_r, candidate_rank, postcode_r, postcode_l)
        """)
        canonical = con.sql("""
            SELECT * FROM (VALUES
                (1,'ZZ2 2BB'), (1,'ZZ1 1AA'), (2,'ZZ2 2BC'), (3,'ZZ1 1AB')
            ) AS t(property_id, postcode)
        """)
        assert not con.sql(_postcode_coverage_sql(shortlist, canonical)).fetchall()
        subset = canonical.filter("property_id <> 3")
        assert con.sql(_postcode_coverage_sql(shortlist, subset)).fetchall() == [(2, 10)]
