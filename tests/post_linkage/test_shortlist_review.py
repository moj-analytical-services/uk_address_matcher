from __future__ import annotations

import duckdb
import pytest

from uk_address_matcher.post_linkage.distinguishing_features.shortlist import (
    contextual_review,
    score_shortlist,
    set_features,
    shortlist_decisions,
    shortlist_features,
    shortlist_probabilities,
)


def test_same_site_with_conflicting_subpremises() -> None:
    with duckdb.connect() as con:
        pairs = con.sql("""
            SELECT 'query' AS uid,
                'UNIT 4 LOWER GROUND FLOOR EAST SUITE 12 TEST ROAD' AS input_text,
                'ZZ1 1ZZ' AS input_pc, NULL::VARCHAR AS candidate_pc, 5 AS wt,
                true AS allowed, 0.99 AS support, * FROM (VALUES
                ('a',1,'UNIT 3 GROUND FLOOR WEST SUITE 12 TEST ROAD'),
                ('b',2,'10-14 TEST ROAD WEST SUSSEX'),
                ('c',3,'SHOP UNIT 4 LOWER GROUND FLOOR EAST SUITE 12 TEST ROAD')
            ) candidates(pid,rk,candidate_text)
        """)
        shortlist_features(con, pairs).create("comparisons")
        f = con.table("comparisons")
        assert f.order("rk").project(
            "units_agreement,levels_agreement,orientations_agreement,"
            "conflict,in_range,contains_query"
        ).fetchall() == [
            (-3, -3, -3, True, False, False),
            (-2, -2, -2, False, True, False),
            (2, 2, 2, False, False, True),
        ]
        g = set_features(con, f)
        assert g.project("properties,no_postcode,consistent_count").fetchall() == [
            (3, True, 2)
        ]
        # A bypassed leader still competes with every other property.
        score_shortlist(con, f, g, "units_agreement*10.0", "consistent_count*3.0").create(
            "scores"
        )
        scored = con.sql("SELECT * FROM scores JOIN comparisons USING(uid,pid)")
        inputs = con.sql("SELECT 'query' AS uid,'a' AS winner,0.99 AS confidence")
        d = shortlist_decisions(con, scored, inputs)
        assert d.project("leading_rank,direct").fetchall() == [(3, "c")]
        assert contextual_review(con, d, d, scored, threshold=0.15).project(
            "action,selected"
        ).fetchall() == [("switch", "c")]


@pytest.mark.parametrize(
    "logits",
    [
        "(1,1,0.0),(1,1,1.0)",
        "(1,1,NULL)",
        "(1,1,'Infinity'::DOUBLE)",
        "(2,1,0.0)",
    ],
)
def test_invalid_property_support_fails_closed(logits: str) -> None:
    with duckdb.connect() as con:
        p = con.sql("SELECT 1 AS uid,0.7 AS p_present")
        s = con.sql(f"FROM (VALUES {logits}) AS t(uid,pid,logit)")
        with pytest.raises(duckdb.InvalidInputException, match="Invalid or duplicated"):
            shortlist_probabilities(con, s, p).fetchall()


def test_absent_tied_and_ineligible_winners() -> None:
    with duckdb.connect() as con:
        p = con.sql("FROM (VALUES (1,0.02),(2,0.95),(3,0.99)) AS t(uid,p_present)")
        x = con.sql("""FROM (VALUES (1,1,1000),(2,1,1),(2,2,1),(3,1,9),(3,2,3))
            AS t(uid,pid,logit)""")
        shortlist_probabilities(con, x, p).create("scores")
        assert con.sql("""SELECT max(abs(total-1))<1e-10 FROM (
            SELECT uid,sum(p_property)+max(p_none) AS total FROM scores GROUP BY uid
        )""").fetchall() == [(True,)]
        s = con.sql("""SELECT *,pid AS rk, NOT(uid=3 AND pid=1) AS eligible,
            false AS conflict,true AS allowed,false AS missing_postcode FROM scores""")
        q = con.sql("""FROM (VALUES (1,1,0.99),(2,NULL,NULL),(3,NULL,NULL),
            (4,NULL,NULL),(5,20,NULL)) AS t(uid,winner,confidence)""")
        d = shortlist_decisions(con, s, q)
        assert d.order("uid").project("direct").fetchall() == [(None,)] * 4 + [(20,)]
        r = contextual_review(con, d, d, s, threshold=0.15)
        assert r.order("uid").project("action,selected").fetchall() == [
            ("withhold", None),
            ("unresolved", None),
            ("unresolved", None),
            ("empty", None),
            ("deterministic", 20),
        ]


def test_missing_postcode_recovery_keeps_premise_gate() -> None:
    with duckdb.connect() as con:
        scored = con.sql("""SELECT *,1 AS rk,0.88 AS pair_support,0.92 AS p_property,
            0.08 AS p_none,false AS eligible,false AS conflict
            FROM (VALUES (1,'900000000001',true,true),(2,'40',false,true),
                (3,'50',true,false))
            AS t(uid,pid,allowed,missing_postcode)""")
        inputs = scored.project("uid,NULL::BIGINT AS winner,NULL::DOUBLE AS confidence")
        d = shortlist_decisions(con, scored, inputs)
        r = contextual_review(con, d, d, scored, threshold=0.15)
        assert r.order("uid").project("selected").fetchall() == [
            (900000000001,),
            (None,),
            (None,),
        ]
