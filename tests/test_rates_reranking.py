from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from uk_address_matcher.linking_model.matching.stages.rates_premise import (
    _RatesPremiseStage,
)
from uk_address_matcher.post_linkage.distinguishing_features.acceptance import (
    _apply_contextual_acceptance,
    _contextual_decisions,
)
from uk_address_matcher.post_linkage.distinguishing_features.rates import (
    _rates_evidence,
    _rates_postcode_review,
    _rates_scores,
)

if TYPE_CHECKING:
    import duckdb


def _review(con: duckdb.DuckDBPyConnection, **changes: object):
    args = {
        "text": "UNIT 8A GALAXY WORKS",
        "addr1": "UNIT 8D GALAXY WORKS",
        "addr2": "UNIT 8A GALAXY WORKS",
        "cls1": "CI03",
        "cls2": "CI03",
        "code": "IF3",
        "postcode": "XY1 1ZZ",
        "allowed": True,
        "weight": 12,
        "parent": 1,
        "district": "XY2 1ZZ",
        "anchors": 0,
        "repeat_id": False,
        "rivals": 0,
        **changes,
    }
    con.sql(
        "SELECT " + ", ".join(f"${key} AS {key}" for key in args), params=args
    ).create("args")
    con.sql("""
        SELECT 1 AS input_id, rk AS original_rank, if(rk=2, weight, 13) AS weight,
            NULL::DOUBLE AS support, rivals AS rival_count, 1.0 AS neither_strength,
            (rk=1 OR allowed) AS allowed, 0.5 AS selection_score
        FROM args, (VALUES (1), (2)) x(rk)
    """).create("scores")
    con.sql("""
        SELECT 1 AS ukam_address_id_r, 1 AS unique_id_r, rk AS unique_id_l,
            rk AS ukam_address_id_l, rk AS candidate_rank, 'XY1 1ZZ' AS postcode_r,
            if(rk=1, 'XY1 1ZZ', postcode) AS postcode_l,
            text AS address_concat_r, if(rk=1, addr1, addr2) AS clean_full_address_l
        FROM args, (VALUES (1),(2)) x(rk)
        UNION ALL
        SELECT n, n, if(repeat_id, 3, n), n, 1, district, district, 'SHOP', 'SHOP'
        FROM args, range(3, 3 + anchors) x(n)
    """).create("best")
    con.sql("""
        SELECT ukam_address_id_l AS ukam_address_id,
            CASE unique_id_l WHEN 1 THEN cls1 WHEN 2 THEN cls2 ELSE 'CR08' END
                AS classificationcode,
            IF(unique_id_l=2, parent, NULL) AS parentuprn
        FROM best, args
    """).create("canonical")
    con.sql("""
        SELECT DISTINCT unique_id_r AS unique_id, code AS vo FROM best, args
    """).create("codes")
    evidence = _rates_evidence(
        con,
        con.table("scores"),
        con.table("best"),
        con.table("canonical"),
        con.table("codes"),
    )
    evidence.create("review")
    adjusted = _rates_scores(con, con.table("scores"), con.table("review"))
    adjusted.create("adjusted")
    return con.table("review").fetchall()


@pytest.mark.parametrize(
    "overrides",
    [
        {"allowed": False},
        {"weight": -4},
        {"postcode": "XY1 1ZY"},
        {"code": ""},
        {"cls1": "RD02", "cls2": "RD02"},
        {"text": "UNIT 8A-8D GALAXY WORKS"},
        {"text": "UNIT 8A & 8D GALAXY WORKS"},
        {"text": "UNIT 8A UNIT 8D GALAXY WORKS"},
        {"addr1": "UNIT 8A GALAXY WORKS"},
        {"addr1": "SUITE 8D GALAXY WORKS"},
        {"addr2": "UNIT 18A GALAXY WORKS"},
    ],
)
def test_unsafe_or_ambiguous_pair_is_unchanged(duck_con, overrides):
    assert _review(duck_con, **overrides) == []
    assert duck_con.sql("SELECT selection_score FROM adjusted").fetchall() == [
        (0.5,),
        (0.5,),
    ]


def test_specific_unit_breaks_tie_before_calibration(duck_con):
    assert _review(duck_con) == [(1, 2, "unit")]
    assert duck_con.sql(
        "SELECT selection_score FROM adjusted ORDER BY original_rank"
    ).fetchall() == [(0.2,), (0.8,)]
    d = _contextual_decisions(duck_con, duck_con.table("adjusted"))
    assert d.project("winning_rank, report_balanced").fetchall() == [(2, True)]
    penalised = duck_con.table("adjusted").project(
        "* REPLACE (10 * neither_strength AS neither_strength)"
    )
    rejected = _contextual_decisions(duck_con, penalised)
    assert rejected.project("winning_rank, report_balanced").fetchall() == [(2, False)]


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"anchors": 10}, [(1, 2, "use")]),
        ({"anchors": 10, "parent": 50}, []),
        ({"anchors": 9}, []),
        ({"anchors": 10, "repeat_id": True}, []),
        ({"anchors": 10, "district": "XY1 2XX"}, []),
        ({"cls1": "RD06"}, [(1, 2, "commercial")]),
        ({"text": "GALAXY CAMPSITE"}, [(1, 2, "name")]),
        ({"text": "GALAXY CAMPSITE", "rivals": 2}, []),
    ],
)
def test_rates_preference_needs_evidence(duck_con, overrides, expected):
    assert (
        _review(
            duck_con,
            text=overrides.pop("text", "GALAXY"),
            addr1="GALAXY",
            addr2="GALAXY CAMPSITE",
            cls2="CR08",
            **overrides,
        )
        == expected
    )


def test_sharing_requires_site_support_and_no_local_alternative(duck_con):
    assert (
        _review(
            duck_con,
            text="UNIT B ORBIT FOUNDRY",
            addr1="ORBIT FOUNDRY",
            addr2="OTHER FOUNDRY",
            postcode="XY2 2AA",
            anchors=10,
            rivals=2,
        )
        == []
    )
    duck_con.execute("UPDATE scores SET support=0.97, selection_score=0.2")
    for other_postcode, expected in [
        ("XY1 1ZZ", []),
        ("XY2 2AA", [(1, 1, "shared")]),
    ]:
        duck_con.execute(
            "UPDATE best SET postcode_l=? WHERE unique_id_l=2", [other_postcode]
        )
        e = _rates_evidence(
            duck_con,
            duck_con.table("scores"),
            duck_con.table("best"),
            duck_con.table("canonical"),
            duck_con.table("codes"),
        )
        assert e.fetchall() == expected
    outcome = _rates_scores(duck_con, duck_con.table("scores"), e)
    outcome.create("reweighted")
    scores = duck_con.sql(
        "SELECT selection_score FROM reweighted ORDER BY original_rank"
    ).fetchall()
    assert 0.5 < scores[0][0] < 0.97
    assert scores[1][0] == 0.2
    for text in ["CAR PARKING ORBIT FOUNDRY", "UNIT B ORBIT NORTH FOUNDRY"]:
        duck_con.execute("UPDATE best SET address_concat_r=?", [text])
        assert e.fetchall() == []


def test_rates_phrase_is_unique_within_scope(duck_con):
    src = duck_con.sql("""
        SELECT * FROM (VALUES
        (1,'FIRST FLOOR NORTH COMET HOUSE HIGH ROAD','XY1 1AA'),
        (2,'FIRST FLOOR SOUTH COMET HOUSE HIGH ROAD','XY1 1AA'),
        (3,'UNIT 4 SUITE A COMET PARK','XY1 1AA'),
        (4,'UNIT 4 SUITE B COMET PARK','XY1 1AA'),
        (5,'UNIT 4 SUITE C COMET PARK','XY1 1AA'),
        (6,'UNIT 4 SUITE D COMET PARK','XY1 1AA'),
        (7,'FIRST FLOOR FRONT COMET HOUSE HIGH ROAD','XY1 1AA'),
        (8,'UNIT 4 SUITE F COMET PARK','XY1 1AA'),
        (9,'UNIT 4 SUITE G COMET PARK','XY1 1AA')
        ) t(ukam_address_id, clean_full_address,postcode)
    """)
    ref = duck_con.sql("""
        SELECT * FROM (VALUES
        (1,10,'CO01','ALPHA FIRST FLOOR NORTH COMET HOUSE HIGH ROAD','XY1 1BB'),
        (2,10,'CO01','BETA FIRST FLOOR NORTH COMET HOUSE HIGH ROAD','XY1 1CC'),
        (3,11,'CO01','FIRST FLOOR SOUTH COMET HOUSE HIGH ROAD','XY1 1AA'),
        (4,12,'CO01','FIRST FLOOR SOUTH COMET HOUSE HIGH ROAD','XY1 1BB'),
        (5,13,'CO01','ALPHA UNIT 4 SUITE A COMET PARK','XY1 1AA'),
        (6,14,'CO01','UNIT 4 SUITE B COMET PARK','XY1 1BB'),
        (7,15,'PP','UNIT 4 SUITE C COMET PARK','XY1 1AA'),
        (8,16,'RD02','UNIT 4 SUITE D COMET PARK','XY1 1AA'),
        (9,17,'CO01','FIRST FLOOR FRONT COMET HOUSE HIGH ROAD','XY2 1AA'),
        (10,18,'CO01','UNIT 4 SUITE F COMET PARK AND SUITE Y','XY1 1AA'),
        (11,19,'CO01','UNIT 4 SUITE G COMET PARKLAND','XY1 1AA')
        ) t(ukam_address_id, unique_id, classificationcode, clean_full_address,postcode)
    """)
    results = _RatesPremiseStage().find_matches(duck_con, "rates_premises", src, ref)
    assert results is not None
    results.create("retrieved")
    assert duck_con.sql("""SELECT ukam_address_id,resolved_canonical_id
        FROM retrieved ORDER BY ukam_address_id""").fetchall() == [(1, 10), (3, 13)]


def test_missing_metadata_only_disables_dependent_evidence(duck_con):
    _review(duck_con)
    for metadata, expected in [
        ("ukam_address_id", []),
        ("ukam_address_id, classificationcode", [(1, 2, "unit")]),
    ]:
        evidence = _rates_evidence(
            duck_con,
            duck_con.table("scores"),
            duck_con.table("best"),
            duck_con.table("canonical").project(metadata),
            duck_con.table("codes"),
        )
        assert evidence.fetchall() == expected


def test_sparse_rates_reports_use_fresh_confidence_and_keep_eligibility(duck_con):
    duck_con.sql("""
        CREATE TABLE ref AS SELECT * FROM (VALUES
            (1, 101, '8 ORBIT POINT INDUSTRIAL ESTATE COMET ROAD', 'XY1 1AA'),
            (2, 102, 'UNIT 8 THE GALAXY SHEDS LUNAR WAY', 'XY1 2BB'),
            (3, 103, '9 ORBIT POINT INDUSTRIAL ESTATE COMET ROAD', 'XY1 1AA'),
            (4, 104, '10 ORBIT POINT INDUSTRIAL ESTATE COMET ROAD', 'XY1 1AA'),
            (5, 105, 'GROUND FLOOR OFFICE 2 ORBIT ROAD', 'XY1 2BB')
        ) t(ukam_address_id, unique_id, clean_full_address, postcode)
    """)
    source = duck_con.sql("""
        SELECT * FROM (VALUES
            (1, 11, 'UNIT 8'), (2, 12, 'GROUND FLOOR OFFICES')
        ) t(ukam_address_id, unique_id, clean_full_address)
    """)
    source.create("inputs")
    duck_con.sql("""
        CREATE TABLE best AS SELECT s.ukam_address_id AS ukam_address_id_r,
            s.unique_id AS unique_id_r, s.clean_full_address AS address_concat_r,
            'XY1 1AA' AS postcode_r, c.ukam_address_id AS ukam_address_id_l,
            c.unique_id AS unique_id_l, c.clean_full_address AS clean_full_address_l,
            c.postcode AS postcode_l, IF(c.unique_id = 102, 2, 1) AS candidate_rank,
            IF(c.unique_id = 102, -1.5, 7.4)::DOUBLE AS match_weight
        FROM inputs s JOIN ref c ON (s.unique_id = 11 AND c.unique_id IN (101, 102))
            OR (s.unique_id = 12 AND c.unique_id = 105)
    """)
    best = duck_con.table("best")
    # The generic floor is confident enough to bypass the first review.
    reports = best.filter("unique_id_r = 12").project(
        "*, 0.99::DOUBLE AS first_pass_support"
    )
    codes = source.project("unique_id, NULL::VARCHAR AS vo")

    def run(rates: duckdb.DuckDBPyRelation | None, allowed: str):
        gates = best.project(
            "ukam_address_id_r AS input_id, candidate_rank AS original_rank, "
            f"{allowed} AS allowed"
        )
        result = _apply_contextual_acceptance(
            duck_con,
            best,
            reports,
            gates,
            "balanced",
            -20,
            canonical=duck_con.table("ref"),
            source=source,
            rates_codes=rates,
        )
        assert result.columns == [*best.columns, "match_confidence"]
        return (
            result.order("unique_id_r")
            .project("unique_id_l, match_weight, match_confidence")
            .fetchall()
        )

    original = run(None, "true")
    assert [row[0] for row in original] == [102, 105]
    [(winner, weight, confidence)] = run(codes, "true")
    assert (winner, weight) == (101, 7.4)
    assert 0.5 <= confidence <= 1 and confidence != original[0][2]
    assert run(codes, "candidate_rank = 2") == []


def test_ambiguous_local_number_and_peer_evidence(duck_con):
    duck_con.sql("""
        CREATE TABLE ref AS SELECT * FROM (VALUES
            (1, 10, '8 COMET WORKS', 'CI'),
            (2, 20, 'UNIT 8 NEBULA ROAD', 'CI'),
            (3, 30, '9 COMET WORKS', 'CI'),
            (4, 40, '10 COMET WORKS', 'CI'),
            (5, 10, 'UNIT 8 COMET WORKS', 'CI')
        ) t(ukam_address_id, unique_id, clean_full_address, classificationcode)
    """)
    ref = duck_con.table("ref").project(
        "*, IF(unique_id = 20, 'XY1 2BB', 'XY1 1AA') AS postcode"
    )
    source = duck_con.sql("""
        SELECT * FROM (VALUES (1, 'UNIT 8'), (2, 'UNIT 9'))
            t(ukam_address_id, clean_full_address)
    """)
    issued = duck_con.sql("""
        SELECT *, 'XY1 1AA' AS postcode_r FROM (VALUES
            (1, 11, 20, 2, 3, 0.90), (2, 12, 30, 1, 7, 0.85)
        ) t(ukam_address_id_r, unique_id_r, unique_id_l, candidate_rank,
            match_weight, match_confidence)
    """)
    leader = duck_con.sql("""
        SELECT 1 AS ukam_address_id_r, 1 AS ukam_address_id_l,
            10 AS unique_id_l, 1 AS candidate_rank, 7 AS match_weight
    """)

    def check(rows: duckdb.DuckDBPyRelation):
        review = _rates_postcode_review(
            duck_con, rows, leader, ref, source, rows.project("unique_id_r AS unique_id")
        )
        return review.filter("ukam_address_id_r = 1").project("rescore").fetchall()

    # The explicit unit belongs to another alias. It cannot supply site evidence.
    assert check(issued.filter("unique_id_r = 11")) == [(None,)]
    assert check(
        issued.filter("unique_id_r = 11").union(
            issued.filter("unique_id_r = 12").project(
                "* REPLACE (0.84 AS match_confidence)"
            )
        )
    ) == [(None,)]
    assert check(issued) == [(True,)]
    duck_con.execute("INSERT INTO ref VALUES (6, 50, '7-11 LUNAR ROAD', 'CI')")
    assert check(issued) == [(False,)]
    duck_con.execute("INSERT INTO ref VALUES (7, 50, 'PARENT', 'PP01')")
    assert check(issued) == [(True,)]
    duck_con.execute("INSERT INTO ref VALUES (8, 60, 'STUDIO 8', 'CI')")
    assert check(issued) == [(False,)]


def test_generic_floor_needs_known_conflict_for_every_alias_and_rates_scope(duck_con):
    source = duck_con.sql("""
        SELECT * FROM (VALUES
            (1, 'FIRST FLOOR SOUTH OFFICES'), (2, 'GROUND FLOOR ORBIT HOUSE'),
            (3, 'GROUND FLOOR'), (4, 'GROUND FLOOR'), (5, 'GROUND FLOOR'),
            (6, 'GROUND FLOOR'), (7, 'GROUND FLOOR')
        ) t(ukam_address_id, clean_full_address)
    """)
    issued = source.project("""
        ukam_address_id AS ukam_address_id_r, ukam_address_id AS unique_id_r,
        ukam_address_id AS unique_id_l, 1 AS candidate_rank,
        8 AS match_weight, 0.99 AS match_confidence,
        IF(ukam_address_id = 6, NULL, 'XY1 1AA') AS postcode_r
    """)
    ref = duck_con.sql("""
        SELECT *, 'OFFICE' AS clean_full_address FROM (VALUES
            (1, 1, 'XY1 2BB'), (2, 2, 'XY1 2BB'), (3, 3, 'XY1 2BB'),
            (4, 3, 'xy11aa'), (5, 4, 'XY1 2BB'), (6, 4, NULL),
            (7, 5, 'XY1 2BB'), (8, 6, 'XY1 2BB'), (9, 7, 'XY1')
        ) t(ukam_address_id, unique_id, postcode)
    """)
    review = _rates_postcode_review(
        duck_con,
        issued,
        issued.project("*, unique_id_l AS ukam_address_id_l"),
        ref,
        source,
        source.filter("ukam_address_id <> 5").project("ukam_address_id AS unique_id"),
    )
    assert review.order("unique_id_r").project("rescore").fetchall() == [
        (False,),
        *[(None,)] * 6,
    ]
