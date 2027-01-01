from __future__ import annotations

from uk_address_matcher.cleaning.commercial import _expand_rates_inputs
from uk_address_matcher.post_linkage.distinguishing_features.rates_recovery import (
    _rates_decisions,
    _rates_recovery,
    _rates_review,
)


def _proposals(con, inputs, candidates, decisions=None, pairs=None):
    con.sql(f"""SELECT * FROM (VALUES {inputs})
        i(unique_id, vo, original_short, postcode)""").create("requests_test")
    con.sql(f"""SELECT unique_id, classificationcode, NULL::varchar AS parentuprn,
        postcode, string_split(addr, ' ') AS clean_full_address_tokens
        FROM (VALUES {candidates}) t(unique_id, classificationcode, addr, postcode)
    """).create("ref_test")
    selected = con.sql("""SELECT unique_id, NULL::varchar AS answer,
                NULL::varchar AS alias, NULL::double AS match_confidence
              FROM requests_test""")
    if decisions:
        selected = con.sql(f"""SELECT * FROM (VALUES {decisions})
            t(unique_id,answer,alias,match_confidence)""")
    full = con.sql("""SELECT unique_id, NULL::varchar AS answer,
                   NULL::double AS match_confidence FROM requests_test""")
    shortlist = con.sql("""SELECT 0 AS id,'' AS uprn, 0 AS candidate_rank LIMIT 0""")
    if pairs:
        shortlist = con.sql(f"SELECT * FROM (VALUES {pairs}) t(id,uprn,candidate_rank)")
    result = _rates_recovery(
        con,
        inputs=con.table("requests_test"),
        reference=con.table("ref_test"),
        selected=selected,
        full_pass=full,
        pairs=shortlist,
    )
    return (
        result.project("unique_id, proposed, review_group").order("unique_id").fetchall()
    )


def test_rates_distinct_properties_and_eligibility(duck_con):
    rows = _proposals(
        duck_con,
        """(1,'CO','the willow barn cedar lane','XY12AB'),
           (2,'CO','elm works cedar lane','XY12AB'),
           (3,'CO','orchard yard cedar lane','XY12AB'),
           (4,'','the willow barn cedar lane','XY12AB'),
           (5,'CO','the willow barn cedar lane','')""",
        """('1','CO01','OLD BUSINESS WILLOW BARN CEDAR LANE','XY1 2AB'),
           ('1','CO01','ANOTHER NAME WILLOW BARN CEDAR LANE','XY1 2AB'),
           ('2','CO01','ELM WORKS CEDAR LANE','XY1 2AB'),
           ('3','CO01','COMPANY ELM WORKS CEDAR LANE','XY1 2AB'),
           ('4','CO01','ORCHARD YARD CEDAR LANE','XY1 2AB'),
           ('4','PP01','ORCHARD YARD CEDAR LANE','XY1 2AB')""",
    )
    assert rows == [(1, "1", "standard")]


def test_rates_respects_floor_unit_and_relative_addresses(duck_con):
    rows = _proposals(
        duck_con,
        """(1,'CO','second floor north island house','XY12AB'),
           (2,'CO','unit 4a lunar trading estate','XY12AB'),
           (3,'CO','unit 4 lunar trading estate','XY12AB'),
           (4,'CO','the ash lodge cedar lane','XY12AB'),
           (5,'CO','second floor west island house','XY12AB')""",
        """('a','CO01','SECOND FLOOR SOUTH ISLAND HOUSE','XY1 2AB'),
           ('b','CO01','SECOND FLOOR WEST ISLAND HOUSE','XY1 2AB'),
           ('c','CO01','COMPANY UNIT 4 LUNAR TRADING ESTATE','XY1 2AB'),
           ('d','CL06','TENNIS 70M FROM THE ASH LODGE CEDAR LANE','XY1 2AB')""",
    )
    assert rows == [(3, "c", "standard"), (5, "b", "standard")]


def test_use_can_break_tie_but_cannot_replace_protected_results(duck_con):
    rows = _proposals(
        duck_con,
        """(1,'CG','old petrol station 42 west road','XY12AB'),
           (2,'CG','old petrol station 42 west road','XY12AB'),
           (3,'CG','old petrol station 42 west road','XY12AB'),
           (4,'CG','old petrol station 43 west road','XY12AB')""",
        """('a','CR05','NEW FILLING STATION 42 WEST ROAD','XY1 2AB'),
           ('b','CR02','LOCKERS 42 WEST ROAD','XY1 2AB')""",
        """(1,'b','LOCKERS 42 WEST ROAD',0.75),
           (2,'b','LOCKERS 42 WEST ROAD',0.975),
           (3,'b','LOCKERS 42 WEST ROAD',NULL),
           (4,NULL,NULL,NULL)""",
        "(1,'a',2),(2,'a',2),(3,'a',2),(4,'a',1)",
    )
    assert rows == [(1, "a", "standard")]


def test_parking_uses_explicit_host_number(duck_con):
    rows = _proposals(
        duck_con,
        "(1,'CP1','car parking spaces 1-4 at unit 7 cobalt court','XY12AB')",
        """('host','CO01','UNIT 7 COBALT COURT','XY1 2AB'),
           ('other','CO01','UNIT 4 COBALT COURT','XY1 2AB')""",
        pairs="(1,'host',1),(1,'other',2)",
    )
    assert rows == [(1, "host", "ancillary")]


def test_rates_conflicting_positions_and_bay_numbers(duck_con):
    rows = _proposals(
        duck_con,
        """(1,'CO','part first floor left hand side rear 21-23 willow road','XY12AB'),
           (2,'CP1','car space 28 delta house 16 willow road','XY12AB'),
           (3,'CO','part first floor left hand side front 21-23 willow road','XY12AB'),
           (4,'CP1','car space 2 delta house 16 willow road','XY12AB')""",
        """('a','CO01','PART FIRST FLOOR LEFT HAND SIDE LEFT FRONT 21-23 WILLOW ROAD',
           'XY1 2AB'),
           ('b','CO01','OFFICE 28 DELTA HOUSE 16 WILLOW ROAD','XY1 2AB'),
           ('c','CO01','OFFICES 2-4 DELTA HOUSE 16 WILLOW ROAD','XY1 2AB')""",
        pairs="(1,'a',1),(2,'b',1),(3,'a',1),(4,'c',1)",
    )
    assert rows == [(3, "a", "standard")]


def test_compare_passes_and_propose_without_moving_confidence(duck_con):
    raw = duck_con.sql("""
        SELECT * FROM (VALUES
            (1,'CO','1st flr 1st flr front mercury house','XY12AB',
                 'first floor front mercury house'),
            (2,'CP1','3 parking spaces 14 lunar road','XY12AB',
                 '3 parking spaces 14 lunar road'),
            (3,'CO','unit 6 comet park','XY12AB','unit 6 comet park'),
            (4,'CO','unit 7 comet park','XY12AB','unit 7 comet park'),
            (5,'CO','20 lunar road','XY12AB','20 lunar road'),
            (6,'CO','unit 8 comet park','XY12AB','unit 8 comet park')
        ) t(unique_id,vo,original_short,postcode,address_concat)
    """)
    _expand_rates_inputs(duck_con, raw).create("expanded")
    assert duck_con.sql("""
        SELECT original_short, raw_short FROM expanded WHERE unique_id=1
    """).fetchall() == [
        ("first floor front mercury house", "1st flr 1st flr front mercury house")
    ]
    reference = duck_con.sql("""
        SELECT uid AS unique_id, cls AS classificationcode, 'XY1 2AB' AS postcode,
               string_split(addr, ' ') AS clean_full_address_tokens
        FROM (VALUES
          ('a','CO01','FIRST FLOOR FRONT MERCURY HOUSE'),
          ('b','CO01','3 LUNAR ROAD'),
          ('c','CO01','UNIT 6 COMET PARK'),
          ('c','PP01','OLD UNIT 6 COMET PARK'),
          ('d','CO01','UNIT 7 COMET PARK'),
          ('e','CO01','21 LUNAR ROAD'),
          ('f','CO01','UNIT 8 COMET PARK')
        ) p(uid,cls,addr)
    """)
    trial = duck_con.sql("""
        SELECT *, 'splink' AS match_reason FROM (VALUES
            (1,'d','UNIT 7 COMET PARK',0.71),
            (2,'b','3 LUNAR ROAD',0.88),
            (3,'c','UNIT 6 COMET PARK',0.94),
            (4,'b','3 LUNAR ROAD',0.70),
            (5,'e','21 LUNAR ROAD',0.85),
            (6,NULL,NULL,NULL)
        ) t(unique_id,answer,alias,match_confidence)
    """)
    original = duck_con.sql("""
        SELECT 4 AS unique_id, 'd' AS answer, 'UNIT 7 COMET PARK' AS alias,
               'splink' AS match_reason, 0.93 AS match_confidence
    """)
    phrases = duck_con.sql("""
        SELECT 1 AS unique_id, 'a' AS answer,'FIRST FLOOR FRONT MERCURY HOUSE' AS alias,
               'rates_premise' AS match_reason, NULL::DOUBLE AS match_confidence
    """)
    _rates_decisions(
        duck_con,
        inputs=duck_con.table("expanded"),
        reference=reference,
        expanded=trial,
        original=original,
        full_pass=original,
        premises=phrases,
    ).create("chosen")
    assert duck_con.sql("""
        SELECT unique_id, answer, match_confidence::DOUBLE
        FROM chosen ORDER BY unique_id
    """).fetchall() == [
        (1, "a", None),
        (2, None, None),
        (3, None, None),
        (4, "d", 0.93),
        (5, None, None),
        (6, None, None),
    ]
    pairs = duck_con.sql("SELECT 6 AS id, 'f' AS uprn, 1 AS candidate_rank")
    review = _rates_review(
        duck_con,
        inputs=duck_con.table("expanded"),
        reference=reference,
        selected=duck_con.table("chosen"),
        full_pass=original,
        pairs=pairs,
    )
    assert review.project("unique_id,answer,match_confidence,proposed").fetchall() == [
        (6, None, None, "f")
    ]
