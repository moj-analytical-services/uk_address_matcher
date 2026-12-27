from __future__ import annotations

import duckdb

from uk_address_matcher.post_linkage.identify_distinguishing_tokens import (
    _contextual_reranking_features,
)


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
          (54, 2, 1, 20, 'Orbit Two', 'ORBIT 2', 'ZZ1 1AA', 'ZZ1 1AA', NULL)
    """)
    assert [r["input_id"] for r in rows] == [2, 51, 51, 52, 52, 53, 54]
    assert [r["use_postcode_model"] for r in rows] == [
        False,
        True,
        True,
        False,
        False,
        False,
        False,
    ]
    assert [r["postcode_advantage"] for r in rows] == [0, 1, -1, 0, 0, 0, 0]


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
        assert row["postcode_advantage"] == 0
        assert not row["use_postcode_model"]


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
    assert not rows[-1]["use_postcode_model"]
