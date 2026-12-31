from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.post_linkage.distinguishing_features.commercial_anchor import (
    _commercial_candidates,
    _commercial_proposals,
)

if TYPE_CHECKING:
    import duckdb


def _run(
    con: duckdb.DuckDBPyConnection,
    src: str,
    ref: str,
    *,
    with_names: bool = True,
) -> list[tuple[str, str, str]]:
    con.sql(f"""SELECT * FROM (VALUES {src})
              s(unique_id,address_concat,postcode,organisation)""").create("sample")
    con.sql(f"""SELECT unique_id,classificationcode,postcode,parentuprn,
              string_split(address,' ') AS clean_full_address_tokens
              FROM (VALUES {ref})
              r(unique_id,address,postcode,classificationcode,parentuprn)""").create(
        "properties"
    )
    inputs = con.table("sample")
    if not with_names:
        inputs = inputs.project("unique_id,address_concat,postcode")
    _commercial_candidates(con, inputs=inputs, reference=con.table("properties")).create(
        "signals"
    )
    return con.sql("SELECT source_id,uprn,evidence FROM signals ORDER BY 1").fetchall()


def test_candidate_counts_properties_and_rejects_pp_and_duplicates(duck_con):
    rows = _run(
        duck_con,
        """(1,'12 Iris Lane','XY12AB',NULL),
           (2,'17 Willow Lane','XY12AB',NULL),
           (3,'4 Raven Road','XY12AB',NULL),
           (4,'5 Oak Road','XY12AB',NULL),
           (4,'12 Iris Lane','XY12AB',NULL),
           (5,'5 Oak Road','',NULL),
           (6,'7 Cedar Road','XY12AB',NULL)""",
        """('a','OLD NAME 12 IRIS LANE','XY1 2AB','CO01',NULL),
           ('a','NEW NAME 12 IRIS LANE','XY1 2AB','CO01',NULL),
           ('b','17 WILLOW LANE','XY1 2AB','CR02',NULL),
           ('c','17 WILLOW LANE','XY1 2AB','CR02',NULL),
           ('d','4 RAVEN ROAD','XY1 2AB','CO01',NULL),
           ('d','4 RAVEN ROAD','XY1 2AB','PP01',NULL),
           ('e','5 OAK ROAD','XY1 2AB','CO01',NULL),
           ('f','7 CEDAR ROAD','XY1 2AB','RD01',NULL)""",
        with_names=False,
    )
    assert rows == [("1", "a", "address")]


def test_optional_organisation_needs_separate_address_support(duck_con):
    rows = _run(
        duck_con,
        """(1,'16 Alder Road','XY12AB','Fir & Arch Ltd'),
           (2,'16 Alder Road','XY12AB',NULL),
           (3,'16 Alder Road','XY12AB','Fir Arc Ltd'),
           (4,'Fir Arch House','XY12AB','Fir Arch Ltd'),
           (5,'16 Alder Road','XY12AB','Fir Arch Ltd')""",
        """('a','FIR AND ARCH LIMITED 16 ALDER ROAD','XY1 2AB','CO01',NULL),
           ('b','COPPER INC 16 ALDER ROAD','XY1 2AB','CO01',NULL),
           ('c','FIR AND ARCH LIMITED 18 ALDER ROAD','XY1 2AB','CO01',NULL)""",
    )
    assert rows == [("1", "a", "organisation"), ("5", "a", "organisation")]


def test_no_evidence_stitching_across_aliases_or_conflicting_details(duck_con):
    rows = _run(
        duck_con,
        """(1,'Unit C2 18 Flint Road','XY12AB','Orange Tools'),
           (2,'1st flr north 6 Flint Road','XY12AB','Orange Tools'),
           (3,'first floor rear 6 Flint Road','XY12AB','Orange Tools'),
           (4,'Unit 4 8 Flint Road','XY12AB','Orange Tools'),
           (5,'Unit 4A 8 Flint Road','XY12AB','Orange Tools'),
           (6,'car parking spaces at 8 Flint Road','XY12AB','Orange Tools'),
           (7,'8 Flint Lane','XY12AB','Orange Tools')""",
        """('a','ORANGE TOOLS UNIT C 2 18 FLINT LANE','XY1 2AB','CO01',NULL),
           ('a','ORANGE TOOLS UNIT C 3 18 FLINT ROAD','XY1 2AB','CO01',NULL),
           ('b','ORANGE TOOLS SECOND FLOOR NORTH 6 FLINT ROAD','XY1 2AB','CO01',NULL),
           ('c','ORANGE TOOLS FIRST FLOOR FRONT 6 FLINT ROAD','XY1 2AB','CO01',NULL),
           ('d','ORANGE TOOLS UNIT 4A 8 FLINT ROAD','XY1 2AB','CO01',NULL)""",
    )
    assert rows == [("5", "d", "organisation")]


def test_long_prefix_review_and_no_address_only_overrides(duck_con):
    rows = _run(
        duck_con,
        """(1,'Deep Blue Testing Partners Limited 72 Marine Road','XY12AB',NULL),
           (2,'72 Marine Road','XY12AB',NULL),
           (3,'72 Marine Road','XY13AB',NULL)""",
        "('a','72 MARINE ROAD','XY1 2AB','CR02',NULL)",
    )
    assert rows == [("1", "a", "reverse"), ("2", "a", "address")]
    selected = duck_con.sql("""SELECT * FROM (VALUES
              ('1',NULL,NULL,NULL), ('2','b','ANOTHER FIRM 72 MARINE ROAD',0.63))
              t(unique_id,answer,alias,match_confidence)""")
    proposals = _commercial_proposals(
        duck_con,
        candidates=duck_con.table("signals"),
        selected=selected,
        reference=duck_con.table("properties"),
    )
    assert proposals.project("source_id, action, supported_fill").fetchall() == [
        ("1", "fill", False)
    ]


def test_incumbent_confidence_and_independent_firm_evidence(duck_con):
    _run(
        duck_con,
        ",".join(
            f"({i},'9 Willow Road Eastport','XY12AB','Indigo Tools')" for i in range(1, 8)
        ),
        """('a','INDIGO TOOLS LIMITED 9 WILLOW ROAD EASTPORT','XY1 2AB','CO01',NULL),
           ('b','BETA 9 WILLOW ROAD EASTPORT','XY1 2AB','CO01','a')""",
    )
    selected = duck_con.sql("""SELECT * FROM (VALUES
             ('1','b','BETA',0.974), ('2','b','BETA',0.975), ('3','b','BETA',NULL),
             ('4','x','DELTA',0.91), ('5','x','DELTA',0.72), ('6','x','INDIGO',0.61),
             ('7','a','INDIGO TOOLS',0.65))
             t(unique_id,answer,alias,match_confidence)""")
    result = _commercial_proposals(
        duck_con,
        candidates=duck_con.table("signals"),
        selected=selected,
        reference=duck_con.table("properties"),
    )
    assert result.project("source_id, action").order("1").fetchall() == [
        ("1", "direct_link"),
        ("5", "replace"),
    ]


def test_missing_parent_metadata_disables_only_related_switch(duck_con):
    _run(
        duck_con,
        """(1,'8 Clover Street Westray','XY12AB','Willow Ware'),
           (2,'8 Clover Street Westray','XY12AB','Willow Ware')""",
        "('a','WILLOW WARE 8 CLOVER STREET WESTRAY','XY1 2AB','CO01','b')",
    )
    selected = duck_con.sql("""SELECT * FROM (VALUES
             ('1','b','OTHER',0.94),('2',NULL,NULL,NULL))
             t(unique_id,answer,alias,match_confidence)""")
    proposals = _commercial_proposals(
        duck_con,
        candidates=duck_con.table("signals"),
        selected=selected,
        reference=duck_con.table("properties").project("unique_id"),
    )
    assert proposals.project("source_id, action, supported_fill").fetchall() == [
        ("2", "fill", True)
    ]
