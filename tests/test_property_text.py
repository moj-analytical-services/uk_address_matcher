import duckdb
import pytest

from uk_address_matcher.post_linkage.distinguishing_features.property_text import (
    _rerank_guarded_initials,
    promote_named_properties,
)


@pytest.mark.parametrize(
    "address,target,rival,third,deltas,postcode",
    [
        # Explicit annexe beats the bare site; ANNEX and ANNEXE are equivalent.
        (
            "THE ANNEXE 44 PINE DRIVE",
            "ANNEX AT 44 PINE DRIVE",
            "44 PINE DRIVE",
            "12 OAK ROAD",
            (0, -24, 0),
            "AB1 2CD",
        ),
        # Two annexes on the same site are ambiguous.
        (
            "THE ANNEXE 44 PINE DRIVE",
            "ANNEX AT 44 PINE DRIVE",
            "44 PINE DRIVE",
            "ANNEXE 44 PINE DRIVE",
            (0, 0, 0),
            "AB1 2CD",
        ),
        # Postcode evidence is required.
        (
            "THE ANNEXE 44 PINE DRIVE",
            "ANNEX AT 44 PINE DRIVE",
            "44 PINE DRIVE",
            "12 OAK ROAD",
            (0, 0, 0),
            "",
        ),
        # A named plot beats the civic number that equals the plot number.
        (
            "SILVER WOOD PLOT 1A BIRCHAM STREET",
            "SILVERWOOD BIRCHAM STREET",
            "NO 1A BIRCHAM STREET",
            "1B BIRCHAM STREET",
            (8, -24, 0),
            "AB1 2CD",
        ),
        # A different civic suffix is not a rival.
        (
            "SILVER WOOD PLOT 1A BIRCHAM STREET",
            "SILVERWOOD BIRCHAM STREET",
            "1B BIRCHAM STREET",
            "1A-3A BIRCHAM STREET",
            (0, 0, 0),
            "AB1 2CD",
        ),
        # A name only in directions loses; a near spelling keeps its score.
        (
            "FERNDALE BIRCHAM",
            "FERNDALE BIRCHAM",
            "PINE FARM ROAD FROM FERNDALE",
            "FERNDALEE ACCESS TO FERNDALE",
            (0, -16, 0),
            "AB1 2CD",
        ),
        # Overlapping plot and route deductions take the larger one.
        (
            "SHANLEIGH PLOT 1 BIRCHAM STREET",
            "SHANLEIGH BIRCHAM STREET",
            "1 BIRCHAM STREET ROAD FROM SHANLEIGH",
            "12 OAK ROAD",
            (8, -24, 0),
            "AB1 2CD",
        ),
    ],
)
def test_promote_named_properties(address, target, rival, third, deltas, postcode):
    with duckdb.connect() as con:
        source = con.sql(f"""
            SELECT 1 AS ukam_address_id, '{address}' AS clean_full_address,
                '{postcode}' AS postcode
        """)
        predictions = con.sql(f"""
            SELECT *, 1 AS ukam_address_id_r, '{postcode}' AS postcode_l
            FROM (VALUES (101, 'target', '{target}', 12.0),
                         (201, 'rival', '{rival}', 20.0),
                         (301, 'third', '{third}', 10.0))
                AS t(ukam_address_id_l, unique_id_l, clean_full_address_l, match_weight)
        """)
        result = promote_named_properties(con, predictions, source)
        assert result.order("ukam_address_id_l").select("match_weight").fetchall() == [
            (12.0 + deltas[0],),
            (20.0 + deltas[1],),
            (10.0 + deltas[2],),
        ]


@pytest.mark.parametrize(
    "source_name,target_name,target_site,target_postcode,rarity,lead,third,bonus",
    [
        (
            "CAN FICTIONAL NURSERY",
            "THE CIVIC ACORN NURSERY",
            "18 ORCHARD ROAD",
            "AB1 2CD",
            "unusual",
            0.4,
            "ORCHARD HOUSE",
            1.0,
        ),
        (
            "LBC CLUB",
            "LARCH BIRCH CLUB",
            "18 ORCHARD ROAD",
            "AB1 2CD",
            "extreme",
            0.4,
            "ORCHARD HOUSE",
            1.0,
        ),
        # A second matching expansion prevents a bonus.
        (
            "CAN NURSERY",
            "CIVIC ACORN NURSERY",
            "18 ORCHARD ROAD",
            "AB1 2CD",
            "unusual",
            0.4,
            "CHERRY APPLE NURSERY",
            0.0,
        ),
        (
            "CAN NURSERY",
            "CIVIC ACORN NURSERY",
            "18 ORCHARD ROAD",
            "AB1 2CD",
            "common",
            0.4,
            "ORCHARD HOUSE",
            0.0,
        ),
        (
            "CAN NURSERY",
            "CIVIC ACORN NURSERY",
            "18 ORCHARD ROAD",
            "AB1 2CD",
            "unusual",
            2.1,
            "ORCHARD HOUSE",
            0.0,
        ),
        (
            "CAN NURSERY",
            "CIVIC ACORN NURSERY",
            "19 ORCHARD ROAD",
            "AB1 2CD",
            "unusual",
            0.4,
            "ORCHARD HOUSE",
            0.0,
        ),
        (
            "CAN NURSERY",
            "CIVIC ACORN NURSERY",
            "18 EAST ORCHARD ROAD",
            "AB1 2CD",
            "unusual",
            0.4,
            "ORCHARD HOUSE",
            0.0,
        ),
        (
            "CAN NURSERY",
            "CIVIC ACORN NURSERY",
            "18 ORCHARD ROAD",
            "AB1 2CE",
            "unusual",
            0.4,
            "ORCHARD HOUSE",
            0.0,
        ),
        (
            "CNS SCHOOL ROAD",
            "CIVIC NORTH SCHOOL ROAD",
            "18 ORCHARD ROAD",
            "AB1 2CD",
            "unusual",
            0.4,
            "ORCHARD HOUSE",
            0.0,
        ),
        # The letters must come from consecutive words.
        (
            "CAN NURSERY",
            "CIVIC LITTLE ACORN NURSERY",
            "18 ORCHARD ROAD",
            "AB1 2CD",
            "unusual",
            0.4,
            "ORCHARD HOUSE",
            0.0,
        ),
    ],
)
def test_guarded_initials(
    source_name, target_name, target_site, target_postcode, rarity, lead, third, bonus
):
    with duckdb.connect() as con:
        initials = source_name.split()[0]
        con.sql(
            """
            SELECT 1 AS ukam_address_id, ? AS clean_full_address, 'AB1 2CD' AS postcode,
                ?::VARCHAR[] AS unusual_tokens_arr,
                ?::VARCHAR[] AS extremely_unusual_tokens_arr
            """,
            params=[
                f"{source_name} 18 ORCHARD ROAD",
                [initials] if rarity == "unusual" else [],
                [initials] if rarity == "extreme" else [],
            ],
        ).create("initials_source")
        con.sql(
            """
            SELECT *, 1 AS ukam_address_id_r FROM (VALUES
                (101, 'target', ?, ?, ?),
                (201, 'incumbent', 'CARETAKER 18 ORCHARD ROAD', 'AB1 2CD', 20.0),
                (301, 'third', ?, 'AB1 2CD', 19.0)
            ) AS t(ukam_address_id_l, unique_id_l, clean_full_address_l,
                postcode_l, match_weight)
            """,
            params=[
                f"{target_name} {target_site}",
                target_postcode,
                20.0 - lead,
                f"{third} 18 ORCHARD ROAD",
            ],
        ).create("initials_candidates")
        result = _rerank_guarded_initials(
            con, con.table("initials_candidates"), con.table("initials_source")
        )
        assert result.order("ukam_address_id_l").select("match_weight").fetchall() == [
            (20.0 - lead + bonus,),
            (20.0,),
            (19.0,),
        ]
