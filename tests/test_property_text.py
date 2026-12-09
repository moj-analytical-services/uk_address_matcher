import duckdb
import pytest

from uk_address_matcher.post_linkage.distinguishing_features.property_text import (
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
