import pytest

from uk_address_matcher import (
    ExactMatchStage,
    PeeledAddressStage,
    UniqueTrigramStage,
)
from uk_address_matcher.cleaning.steps import road_resources
from uk_address_matcher.linking_model.matching import runner as matching_runner
from uk_address_matcher.linking_model.matching.runner import _run_matching
from uk_address_matcher.linking_model.matching.stages import peeled as peeled_stage
from uk_address_matcher.linking_model.matching.stages.exact_match import (
    _exact_matches,
)
from uk_address_matcher.linking_model.matching.stages.peeled import (
    _peeled_address_matches,
)
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason


@pytest.fixture
def fictional_localities(monkeypatch):
    monkeypatch.setattr(
        road_resources,
        "_load_end_tokens_for_regex",
        lambda: ("TESTVILLE", "DEMOFORD", "WALES"),
    )
    monkeypatch.setattr(
        peeled_stage,
        "_build_suffix_peel_regex_sql_literal",
        peeled_stage._build_suffix_peel_regex_sql_literal.__wrapped__,
    )


@pytest.fixture
def locality_rows(fictional_localities):
    return """
        SELECT *, clean_full_address AS original_address_concat,
            []::VARCHAR[] AS numeric_tokens, false AS has_flat_indicator,
            false AS has_business_unit, NULL::VARCHAR AS flat_positional,
            NULL::VARCHAR AS sub_premise_location, NULL::VARCHAR AS flat_letter,
            NULL::VARCHAR AS flat_number, NULL::VARCHAR AS business_unit_type,
            NULL::VARCHAR AS business_unit_id
        FROM ({rows}) AS input(ukam_address_id, unique_id, clean_full_address, postcode)
    """


def test_trigram_requires_a_distinctive_opening_and_ordered_words(
    duck_con, locality_rows
):
    source = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
            (1, 'a', 'ROSE COTTAGE LITTLE TESTVILLE', 'ZZ1 1AA'),
            (2, 'b', '10 PEAR TREE AVENUE TESTVILLE', 'ZZ1 1AB'),
            (3, 'c', 'IVY HOUSE FARM MILL ROAD TESTVILLE', 'ZZ1 1AC'),
            (4, 'd', '11 PEAR TREE AVENUE TESTVILLE', 'ZZ1 1AD'),
            (5, 'e', 'OAK FARM LANE', 'ZZ1 1AE'),
            (6, 'f', 'ELM FARM LANE OLD OLD TESTVILLE', 'ZZ1 1AF'),
            (7, 'g', 'ASH FARM ROAD LITTLE TESTVILLE', 'ZZ1 1AG')
            """
        )
    )
    canonical = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
            (11, 'A', 'IVY COTTAGE LITTLE TESTVILLE', 'ZZ1 1AA'),
            (12, 'B', 'ROSE COTTAGE OLD LITTLE TESTVILLE', 'ZZ1 1AA'),
            (21, 'C', 'PEAR TREE AVENUE TESTVILLE', 'ZZ1 1AB'),
            (22, 'C', '10 PEAR TREE AVENUE RIVERDALE TESTVILLE', 'ZZ1 1AB'),
            (23, 'C', '10 PEAR TREE AVENUE RIVERDALE TESTVILLE', 'ZZ1 1AB'),
            (31, 'D', 'IVY HOUSE FARM ROAD MILL TESTVILLE', 'ZZ1 1AC'),
            (41, 'E', '11 PEAR TREE AVENUE RIVERDALE TESTVILLE', 'ZZ1 1AD'),
            (42, 'F', 'FLAT 11 OTHER ROAD', 'ZZ1 1AD'),
            (51, 'G', 'OAK FARM LANE TESTVILLE', 'ZZ1 1AE'),
            (61, 'H', 'ELM FARM LANE OLD NEW TESTVILLE', 'ZZ1 1AF'),
            (71, 'I', 'ASH FARM ROAD TESTVILLE', 'ZZ1 1AG')
            """
        )
    )
    matches = UniqueTrigramStage().find_matches(duck_con, "tri", source, canonical)
    assert matches.select(
        "ukam_address_id, canonical_ukam_address_id, resolved_canonical_id, "
        "trigram_hit_count"
    ).order("ukam_address_id").fetchall() == [(2, 22, "C", 3), (7, 71, "I", 1)]

    strict = UniqueTrigramStage(
        min_unique_hits=2, include_conflicts=True, include_trigram_text=False
    )
    matches = strict.find_matches(duck_con, "strict", source, canonical)
    assert "supporting_trigram_texts" not in matches.columns
    assert matches.select("ukam_address_id").fetchall() == [(2,)]


def test_trigram_rejects_conflicting_words_phrases_and_units(duck_con, locality_rows):
    source = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
            (1, 'a', 'OAK FARM ROAD MILL TESTVILLE', 'ZZ1 1AA'),
            (2, 'b', 'ELM FARM ROAD HILL PARK TESTVILLE', 'ZZ1 1AB'),
            (3, 'c', 'BIRCH HOUSE ROAD TESTVILLE', 'ZZ1 1AC'),
            (4, 'd', 'CEDAR FARM ROAD TESTVILLE', 'ZZ1 1AD')
            """
        )
    )
    canonical = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
            (11, 'A', 'OAK FARM ROAD TESTVILLE', 'ZZ1 1AA'),
            (12, 'B', 'MILL HOUSE', 'ZZ1 1AA'),
            (21, 'C', 'ELM FARM ROAD TESTVILLE', 'ZZ1 1AB'),
            (22, 'D', 'IVY HOUSE HILL PARK TESTVILLE', 'ZZ1 1AB'),
            (23, 'E', 'HILL PARK DEMOFORD', 'ZZ1 1AB'),
            (31, 'F', 'BIRCH HOUSE ROAD FLAT A TESTVILLE', 'ZZ1 1AC'),
            (41, 'G', 'CEDAR FARM ROAD 2 TESTVILLE', 'ZZ1 1AD')
            """
        )
    ).select("""
        * REPLACE (ukam_address_id = 31 AS has_flat_indicator,
                   IF(ukam_address_id = 41, ['2'], []) AS numeric_tokens)
    """)
    matches = UniqueTrigramStage().find_matches(duck_con, "tri", source, canonical)
    assert matches.fetchall() == []


@pytest.fixture
def rescue_data(duck_con, locality_rows):
    source = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
        (1, 's1', '10 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AA'),
        (2, 's2', '11 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AA'),
        (3, 's3', '12 EXAMPLE ROAD WALES', 'ZZ1 1AA'),
        (4, 's4', '13 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AA'),
        (5, 's5', '15 EXAMPLE ROAD', 'ZZ1 1AA'),
        (6, 's6', '25 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AA'),
        (7, 's7', '20 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AA'),
        (8, 's8', '21 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AA')
    """
        )
    )
    canonical = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
        (101, '1001', '10 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AB'),
        (102, '1001', '10 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AB'),
        (201, '1002', '11 EXAMPLE ROAD DEMOFORD', 'ZZ1 1AB'),
        (301, '1003', '12 EXAMPLE ROAD WALES', 'ZZ1 1AB'),
        (401, '1004', '13 EXAMPLE ROAD DEMOFORD TESTVILLE', 'ZZ1 1AB'),
        (402, '1005', '13 EXAMPLE ROAD DEMOFORD', 'ZZ1 1AB'),
        (501, '1005', '15 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AB'),
        (601, 'other', '25 EXAMPLEROAD TESTVILLE', 'ZZ1 1AB'),
        (602, '1006', '25 EXAMPLE ROAD TESTVILLE', 'ZZ1 1AB'),
        (701, '1007', '20 EXAMPLE ROAD DEMOFORD TESTVILLE', 'ZZ1 1AB'),
        (801, '1008', '21 EXAMPLE ROAD DEMOFORD', 'ZZ1 1AA')
    """
        )
    )
    return source, canonical


def test_peeled_district_rescue_guards(duck_con, rescue_data):
    source, canonical = rescue_data
    matched = PeeledAddressStage(inward_postcode_levenshtein=2).find_matches(
        duck_con, "rescue", source, canonical
    )
    assert matched.select("ukam_address_id, resolved_canonical_id").order(
        "ukam_address_id"
    ).fetchall() == [
        (1, "1001"),
        (2, "1002"),
        (3, "1003"),
        (5, "1005"),
        # Row 6 collides with a second entity after whitespace removal.
        (7, "1007"),
        (8, "1008"),
    ]


def test_peeled_zero_cap_rejects_multiple_entities_by_default(duck_con, rescue_data):
    source, canonical = rescue_data
    source.select("* REPLACE ('ZZ1 1AB' AS postcode)").create("zero_cap_sources")
    matched = PeeledAddressStage().find_matches(
        duck_con, "zero_cap", duck_con.table("zero_cap_sources"), canonical
    )
    assert matched.filter("ukam_address_id = 4").fetchall() == []


@pytest.fixture
def test_data(duck_con):
    """Set up test data as DuckDB PyRelations for exact matching tests."""
    df_fuzzy = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                (
                    1,
                    '4 SAMPLE STREET',
                    '4 SAMPLE STREET',
                    'CC3 3CC',
                    CAST([] AS VARCHAR[]),
                    1::BIGINT
                ),
                (
                    10,
                    '4 SAMPLE STREET',
                    '4 SAMPLE STREET',
                    'CC3 3CC',
                    CAST([] AS VARCHAR[]),
                    2::BIGINT
                ),
                (
                    2,
                    '5 DEMO RD',
                    '5 DEMO RD',
                    'DD4 4DD',
                    CAST([] AS VARCHAR[]),
                    3::BIGINT
                ),
                (
                    2,
                    '5 DEMO RD',
                    '5 DEMO RD',
                    'DD4 4DD',
                    CAST([] AS VARCHAR[]),
                    4::BIGINT
                ),
                (
                    2,
                    '5 DEMO ROAD',
                    '5 DEMO ROAD',
                    'DD4 4DD',
                    CAST([] AS VARCHAR[]),
                    5::BIGINT
                ),
                (
                    2,
                    '5 DEMO ROAD',
                    '5 DEMO ROAD',
                    'DD4 4DD',
                    CAST([] AS VARCHAR[]),
                    6::BIGINT
                ),
                (
                    2,
                    '4 SAMPLE ST',
                    '4 SAMPLE ST',
                    'CC3 3CC',
                    CAST([] AS VARCHAR[]),
                    7::BIGINT
                ),
                (
                    3,
                    '999 MYSTERY LANE',
                    '999 MYSTERY LANE',
                    'EE5 5EE',
                    CAST([] AS VARCHAR[]),
                    8::BIGINT
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            ukam_address_id
        )
        """)

    df_canonical = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                (
                    1000,
                    '4 SAMPLE STREET',
                    '4 SAMPLE STREET',
                    'CC3 3CC',
                    CAST([] AS VARCHAR[]),
                    1
                ),
                (
                    2000,
                    '5 DEMO RD',
                    '5 DEMO RD',
                    'DD4 4DD',
                    CAST([] AS VARCHAR[]),
                    2
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            ukam_address_id
        )
        """)

    return df_fuzzy, df_canonical


ADDRESS_ROW_COLUMNS_SQL = """
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            numeric_tokens,
            has_flat_indicator,
            flat_positional,
            flat_letter,
            flat_number,
            has_business_unit,
            business_unit_type,
            business_unit_id,
            ukam_address_id
"""

NO_WS_MESSY_ROW_SQL = """
(
    1,
    '12 HIGH ROAD',
    '12 HIGH ROAD',
    'AA1 1AA',
    CAST([] AS VARCHAR[]),
    ARRAY['12', '10']::VARCHAR[],
    FALSE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    NULL::VARCHAR,
    FALSE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    1::BIGINT
)
"""

NO_WS_CANONICAL_ROW_SQL = """
(
    1001,
    '12HIGHROAD',
    '12HIGHROAD',
    'AA1 1AA',
    CAST([] AS VARCHAR[]),
    ARRAY['12']::VARCHAR[],
    FALSE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    NULL::VARCHAR,
    FALSE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    10::BIGINT
)
"""

FLAT_MESSY_ROW_SQL = """
(
    1,
    'FLAT 2 10 HIGH STREET',
    'FLAT 2 10 HIGH STREET',
    'AA1 1AA',
    CAST([] AS VARCHAR[]),
    ARRAY['2', '10']::VARCHAR[],
    TRUE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    '2',
    FALSE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    1::BIGINT
)
"""

FLAT_CANONICAL_ROW_SQL = """
(
    1002,
    '2 10 HIGH STREET',
    '2 10 HIGH STREET',
    'AA1 1AA',
    CAST([] AS VARCHAR[]),
    ARRAY['2', '10']::VARCHAR[],
    TRUE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    '2',
    FALSE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    20::BIGINT
)
"""

FLAT_CANONICAL_DUPLICATE_ROW_SQL = """
(
    1002,
    '2 10 HIGH STREET',
    '2 10 HIGH STREET',
    'AA1 1AA',
    CAST([] AS VARCHAR[]),
    ARRAY['2', '10']::VARCHAR[],
    TRUE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    '2',
    FALSE,
    NULL::VARCHAR,
    NULL::VARCHAR,
    21::BIGINT
)
"""


def _address_relation_from_values(duck_con, values_sql: str):
    return duck_con.sql(f"""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                {values_sql}
        ) AS t(
            {ADDRESS_ROW_COLUMNS_SQL}
        )
        """)


def test_exact_matching_applies_no_whitespace_fallback_by_default(duck_con):
    df_messy = _address_relation_from_values(duck_con, NO_WS_MESSY_ROW_SQL)
    df_canonical = _address_relation_from_values(duck_con, NO_WS_CANONICAL_ROW_SQL)

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage()],
    )
    row = results.fetchdf().iloc[0]
    assert row["resolved_canonical_id"] == 1001
    assert row["match_reason"] == MatchReason.EXACT_NO_WHITESPACE.value


def test_exact_matching_retains_flat_keyword(duck_con):
    df_messy = _address_relation_from_values(duck_con, FLAT_MESSY_ROW_SQL)
    df_canonical = _address_relation_from_values(duck_con, FLAT_CANONICAL_ROW_SQL)

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage()],
    )
    assert results.fetchdf()["resolved_canonical_id"].isna().all()


def test_exact_matching_retains_fflat_keyword(duck_con):
    df_messy = _address_relation_from_values(duck_con, FLAT_MESSY_ROW_SQL).select(
        """
        * EXCLUDE (original_address_concat, clean_full_address),
        regexp_replace(original_address_concat, '^FLAT', 'FFLAT')
            AS original_address_concat,
        regexp_replace(clean_full_address, '^FLAT', 'FFLAT') AS clean_full_address
        """
    )
    df_canonical = _address_relation_from_values(duck_con, FLAT_CANONICAL_ROW_SQL)

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage()],
    )

    assert results.fetchdf()["resolved_canonical_id"].isna().all()


def test_exact_matching_retains_flat_with_duplicate_candidates(duck_con):
    df_messy = _address_relation_from_values(duck_con, FLAT_MESSY_ROW_SQL)
    df_canonical = _address_relation_from_values(
        duck_con,
        f"{FLAT_CANONICAL_ROW_SQL},\n{FLAT_CANONICAL_DUPLICATE_ROW_SQL}",
    )

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage()],
    )
    matched = results.fetchdf().dropna(subset=["resolved_canonical_id"])
    assert matched.empty


def test_exact_matching_retains_flat_with_conflicting_sub_premise_location(
    duck_con,
):
    df_messy = _address_relation_from_values(duck_con, FLAT_MESSY_ROW_SQL).select(
        "* EXCLUDE (sub_premise_location), 'RIGHT'::VARCHAR AS sub_premise_location"
    )
    df_canonical = _address_relation_from_values(duck_con, FLAT_CANONICAL_ROW_SQL).select(
        "* EXCLUDE (sub_premise_location), 'LEFT'::VARCHAR AS sub_premise_location"
    )

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage()],
    )
    matched = results.fetchdf().dropna(subset=["resolved_canonical_id"])
    assert matched.empty


# -----------------------------------------------------------------------------
# Peeled address matching tests
# -----------------------------------------------------------------------------


@pytest.fixture
def peeled_test_data(duck_con):
    """Test data for peeled address matching with locality tokens to remove."""
    # Fuzzy addresses with various peeled token scenarios
    df_fuzzy = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                -- Case 1: Single peeled token (LONDON)
                -- '100 HIGH STREET LONDON' should match '100 HIGH STREET' after peeling
                (
                    1,
                    '100 HIGH STREET LONDON',
                    '100 HIGH STREET LONDON',
                    'SW1A 1AA',
                    ARRAY['LONDON'],
                    ARRAY['100']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    1::BIGINT
                ),
                -- Case 2: Multi-token peeled (GREATER LONDON counts as 2 words)
                -- '200 PARK AVENUE LONDON GREATER LONDON' peels to '200 PARK AVENUE'
                (
                    2,
                    '200 PARK AVENUE LONDON GREATER LONDON',
                    '200 PARK AVENUE LONDON GREATER LONDON',
                    'SW1A 2BB',
                    ARRAY['LONDON', 'GREATER LONDON'],
                    ARRAY['200']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    2::BIGINT
                ),
                -- Case 3: Two-word multi-token (TUNBRIDGE WELLS)
                -- '50 MAIN ROAD TUNBRIDGE WELLS' peels to '50 MAIN ROAD'
                (
                    3,
                    '50 MAIN ROAD TUNBRIDGE WELLS',
                    '50 MAIN ROAD TUNBRIDGE WELLS',
                    'TN1 1AA',
                    ARRAY['TUNBRIDGE WELLS'],
                    ARRAY['50']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    3::BIGINT
                ),
                -- Case 4: No peeling (address not ending in locality)
                -- Should NOT match via peeled matching (exact match only)
                (
                    4,
                    '75 OAK DRIVE',
                    '75 OAK DRIVE',
                    'SW1A 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['75']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    4::BIGINT
                ),
                -- Case 5: Multiple single tokens peeled
                -- '10 TEST LANE HACKNEY LONDON' peels to '10 TEST LANE'
                (
                    5,
                    '10 TEST LANE HACKNEY LONDON',
                    '10 TEST LANE HACKNEY LONDON',
                    'E8 1AA',
                    ARRAY['HACKNEY', 'LONDON'],
                    ARRAY['10']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    5::BIGINT
                ),
                -- Case 6: Address that matches only after peeling on canonical side
                -- Fuzzy has no peeling, but canonical does
                (
                    6,
                    '300 CHURCH ROAD',
                    '300 CHURCH ROAD',
                    'M1 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['300']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    6::BIGINT
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            numeric_tokens,
            has_flat_indicator,
            flat_positional,
            flat_letter,
            flat_number,
            has_business_unit,
            business_unit_type,
            business_unit_id,
            ukam_address_id
        )
        """)

    # Canonical addresses - some with peeling, some without
    df_canonical = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                -- Matches Case 1: same postcode, peeled address = '100 HIGH STREET'
                (
                    1001,
                    '100 HIGH STREET',
                    '100 HIGH STREET',
                    'SW1A 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['100']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    101
                ),
                -- Matches Case 2: same postcode, peeled address = '200 PARK AVENUE'
                (
                    1002,
                    '200 PARK AVENUE',
                    '200 PARK AVENUE',
                    'SW1A 2BB',
                    CAST([] AS VARCHAR[]),
                    ARRAY['200']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    102
                ),
                -- Matches Case 3: same postcode, peeled address = '50 MAIN ROAD'
                (
                    1003,
                    '50 MAIN ROAD',
                    '50 MAIN ROAD',
                    'TN1 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['50']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    103
                ),
                -- Case 4 canonical: same as fuzzy (exact match, not peeled match)
                (
                    1004,
                    '75 OAK DRIVE',
                    '75 OAK DRIVE',
                    'SW1A 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['75']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    104
                ),
                -- Matches Case 5: peeled address = '10 TEST LANE'
                (
                    1005,
                    '10 TEST LANE',
                    '10 TEST LANE',
                    'E8 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['10']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    105
                ),
                -- Matches Case 6: canonical has peeling, fuzzy doesn't
                -- '300 CHURCH ROAD MANCHESTER' peels to '300 CHURCH ROAD'
                (
                    1006,
                    '300 CHURCH ROAD MANCHESTER',
                    '300 CHURCH ROAD MANCHESTER',
                    'M1 1AA',
                    ARRAY['MANCHESTER'],
                    ARRAY['300']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    106
                ),
                -- Non-matching canonical (different postcode)
                (
                    9999,
                    '100 HIGH STREET',
                    '100 HIGH STREET',
                    'XX9 9XX',
                    CAST([] AS VARCHAR[]),
                    ARRAY['100']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    999
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            numeric_tokens,
            has_flat_indicator,
            flat_positional,
            flat_letter,
            flat_number,
            has_business_unit,
            business_unit_type,
            business_unit_id,
            ukam_address_id
        )
        """)

    return df_fuzzy, df_canonical


def test_peeled_address_matching_finds_matches(duck_con, peeled_test_data):
    """Test that peeled address matching correctly finds matches after removing
    locality tokens."""
    df_fuzzy, df_canonical = peeled_test_data

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_fuzzy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage(), PeeledAddressStage()],
    )

    # Convert to list of dicts for easier assertions
    results_df = results.fetchdf()

    # Check that we got all input rows back
    assert len(results_df) == 6, f"Expected 6 rows, got {len(results_df)}"

    # Check specific matches
    matched = results_df[results_df["resolved_canonical_id"].notna()]
    matched_dict = dict(zip(matched["ukam_address_id"], matched["resolved_canonical_id"]))

    # Case 1: '100 HIGH STREET LONDON' -> '100 HIGH STREET' (canonical 1001)
    assert matched_dict.get(1) == 1001, "Case 1 should match canonical 1001"

    # Case 2: '200 PARK AVENUE LONDON GREATER LONDON'
    # -> '200 PARK AVENUE' (canonical 1002)
    assert matched_dict.get(2) == 1002, "Case 2 should match canonical 1002"

    # Case 3: '50 MAIN ROAD TUNBRIDGE WELLS' -> '50 MAIN ROAD' (canonical 1003)
    assert matched_dict.get(3) == 1003, "Case 3 should match canonical 1003"

    # Case 4: No peeling - matches via exact match (EXACT_MATCHES is always on)
    # Note: This matches via "exact: full match", not peeled_address
    assert matched_dict.get(4) == 1004, "Case 4 should match via exact match"

    # Case 5: '10 TEST LANE HACKNEY LONDON' -> '10 TEST LANE' (canonical 1005)
    assert matched_dict.get(5) == 1005, "Case 5 should match canonical 1005"

    # Case 6: Canonical has peeling, fuzzy doesn't - should still match
    assert matched_dict.get(6) == 1006, "Case 6 should match canonical 1006"


def test_run_matching_handles_non_identifier_uid(duck_con, peeled_test_data, monkeypatch):
    """Ensure temporary table names remain SQL-safe even for unusual run IDs."""
    df_fuzzy, df_canonical = peeled_test_data

    monkeypatch.setattr(matching_runner, "_uid", lambda n=6: "abc-def")

    results, _ = matching_runner._run_matching(
        con=duck_con,
        df_messy_clean=df_fuzzy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage(), PeeledAddressStage()],
    )

    assert results.count("*").fetchall()[0][0] == df_fuzzy.count("*").fetchall()[0][0]


def test_peeled_address_matching_preserves_row_count(duck_con, peeled_test_data):
    """Test that peeled address matching doesn't inflate or reduce row count."""
    df_fuzzy, df_canonical = peeled_test_data

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_fuzzy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage(), PeeledAddressStage()],
    )

    input_row_count = df_fuzzy.count("*").fetchall()[0][0]
    output_row_count = results.count("*").fetchall()[0][0]

    assert output_row_count == input_row_count, (
        f"Row count changed: input={input_row_count}, output={output_row_count}"
    )


def test_peeled_address_matching_match_reason(duck_con, peeled_test_data):
    """Test that peeled matches have the correct match_reason."""
    df_fuzzy, df_canonical = peeled_test_data

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_fuzzy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage(), PeeledAddressStage()],
    )

    results_df = results.fetchdf()
    matched = results_df[results_df["resolved_canonical_id"].notna()]

    # Check match reasons - should have a mix of exact and peeled matches
    match_reasons = matched["match_reason"].value_counts().to_dict()

    # Case 4 (75 OAK DRIVE) should match via exact: full match (EXACT_MATCHES always on)
    assert "exact: full match" in match_reasons, (
        f"Should have at least one exact match. Got: {match_reasons}"
    )

    # Cases 1, 2, 3, 5, 6 should match via peeled_address
    peeled_reason = "peeled_address: match after removing common UK end tokens"
    assert peeled_reason in match_reasons, (
        f"Should have at least one peeled_address match. Got: {match_reasons}"
    )


def test_peeled_address_partial_postcode_matching(duck_con):
    """Match peeled addresses with an outward postcode and one inward edit."""
    df_messy = _address_relation_from_values(
        duck_con,
        """
        (
            1,
            '123 PARK AVENUE NEWTOWN HACKNEY LONDON',
            '123 PARK AVENUE NEWTOWN HACKNEY LONDON',
            'PR5 2AB',
            CAST([] AS VARCHAR[]),
            ARRAY['123']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            1::BIGINT
        ),
        (
            2,
            '50 MAIN ROAD HACKNEY LONDON',
            '50 MAIN ROAD HACKNEY LONDON',
            'PR5 3BC',
            CAST([] AS VARCHAR[]),
            ARRAY['50']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            2::BIGINT
        ),
        (
            3,
            '75 OAK DRIVE HACKNEY LONDON',
            '75 OAK DRIVE HACKNEY LONDON',
            'PR5 4AB',
            CAST([] AS VARCHAR[]),
            ARRAY['75']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            3::BIGINT
        ),
        (
            4,
            '60 SIDE ROAD HACKNEY LONDON',
            '60 SIDE ROAD HACKNEY LONDON',
            'PR5 5BC',
            CAST([] AS VARCHAR[]),
            ARRAY['60']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            4::BIGINT
        )
        """,
    )
    df_canonical = _address_relation_from_values(
        duck_con,
        """
        (
            1001,
            '123 PARK AVENUE NEWTOWN',
            '123 PARK AVENUE NEWTOWN',
            'PR5 2AA',
            CAST([] AS VARCHAR[]),
            ARRAY['123']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            101::BIGINT
        ),
        (
            1002,
            '123 PARK AVENUE NEWTOWN',
            '123 PARK AVENUE NEWTOWN',
            'PR5 2AB',
            CAST([] AS VARCHAR[]),
            ARRAY['123']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            102::BIGINT
        ),
        (
            1003,
            '50 MAIN ROAD',
            '50 MAIN ROAD',
            'PR5 3BA',
            CAST([] AS VARCHAR[]),
            ARRAY['50']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            103::BIGINT
        ),
        (
            1004,
            '75 OAK DRIVE',
            '75 OAK DRIVE',
            'PR6 4AA',
            CAST([] AS VARCHAR[]),
            ARRAY['75']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            104::BIGINT
        ),
        (
            1005,
            '60 SIDE ROAD',
            '60 SIDE ROAD',
            'PR5 5XY',
            CAST([] AS VARCHAR[]),
            ARRAY['60']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            105::BIGINT
        )
        """,
    )

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[
            ExactMatchStage(),
            PeeledAddressStage(inward_postcode_levenshtein=1),
        ],
    )

    results_df = results.fetchdf().set_index("ukam_address_id")

    assert results_df.loc[1, "resolved_canonical_id"] == 1002
    assert results_df.loc[1, "match_reason"] == MatchReason.PEELED_ADDRESS.value
    assert results_df.loc[2, "resolved_canonical_id"] == 1003
    assert results_df["resolved_canonical_id"].isna().loc[3]
    assert results_df["resolved_canonical_id"].isna().loc[4]

    baseline_results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[
            ExactMatchStage(),
            PeeledAddressStage(inward_postcode_levenshtein=0),
        ],
    )
    baseline_df = baseline_results.fetchdf().set_index("ukam_address_id")
    assert baseline_df["resolved_canonical_id"].isna().loc[2]

    two_edit_results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[
            ExactMatchStage(),
            PeeledAddressStage(inward_postcode_levenshtein=2),
        ],
    )
    assert (
        two_edit_results.fetchdf()
        .set_index("ukam_address_id")["resolved_canonical_id"]
        .loc[4]
        == 1005
    )


def test_inward_postcode_levenshtein_cap_applies_to_exact_matches(duck_con):
    df_messy = _address_relation_from_values(
        duck_con,
        """
        (
            1,
            '10 MAIN ROAD',
            '10 MAIN ROAD',
            'AA1 1AB',
            CAST([] AS VARCHAR[]),
            ARRAY['10']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            1::BIGINT
        )
        """,
    )

    def canonical(postcode: str):
        return _address_relation_from_values(
            duck_con,
            f"""
            (
                1001,
                '10 MAIN ROAD',
                '10 MAIN ROAD',
                '{postcode}',
                CAST([] AS VARCHAR[]),
                ARRAY['10']::VARCHAR[],
                FALSE,
                NULL::VARCHAR,
                NULL::VARCHAR,
                NULL::VARCHAR,
                FALSE,
                NULL::VARCHAR,
                NULL::VARCHAR,
                101::BIGINT
            )
            """,
        )

    no_match, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=canonical("AA1 1AC"),
        stages=[ExactMatchStage()],
    )
    assert no_match.fetchdf()["resolved_canonical_id"].isna().all()

    one_edit, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=canonical("AA1 1AC"),
        stages=[
            ExactMatchStage(
                inward_postcode_levenshtein=1,
            )
        ],
    )
    one_edit_df = one_edit.fetchdf()
    assert one_edit_df.loc[0, "resolved_canonical_id"] == 1001
    assert one_edit_df.loc[0, "match_reason"] == MatchReason.EXACT_PARTIAL_POSTCODE.value

    two_edits, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=canonical("AA1 1CD"),
        stages=[
            ExactMatchStage(
                inward_postcode_levenshtein=2,
            )
        ],
    )
    assert two_edits.fetchdf().loc[0, "resolved_canonical_id"] == 1001


def test_zero_inward_postcode_levenshtein_skips_sql_function():
    exact_steps = _exact_matches(inward_postcode_levenshtein=0)
    peeled_steps = _peeled_address_matches(inward_postcode_levenshtein=0)

    assert all("levenshtein(" not in step.sql.lower() for step in exact_steps.steps)
    assert all("levenshtein(" not in step.sql.lower() for step in peeled_steps.steps)
    assert any(
        "levenshtein(" in step.sql.lower()
        for step in _exact_matches(inward_postcode_levenshtein=1).steps
    )
    assert any(
        "levenshtein(" in step.sql.lower()
        for step in _peeled_address_matches(inward_postcode_levenshtein=1).steps
    )


@pytest.mark.parametrize("stage", [ExactMatchStage, PeeledAddressStage])
@pytest.mark.parametrize("value", [-1, True])
def test_inward_postcode_levenshtein_requires_non_negative_integer(stage, value):
    with pytest.raises(ValueError, match="non-negative integer"):
        stage(inward_postcode_levenshtein=value)


def test_exact_matching_rejects_multiple_canonical_entities_by_default(duck_con):
    df_messy = _address_relation_from_values(duck_con, NO_WS_MESSY_ROW_SQL)
    df_canonical = _address_relation_from_values(
        duck_con,
        f"""
        {NO_WS_CANONICAL_ROW_SQL},
        (
            1002,
            '12HIGHROAD',
            '12HIGHROAD',
            'AA1 1AA',
            CAST([] AS VARCHAR[]),
            ARRAY['12']::VARCHAR[],
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            NULL::VARCHAR,
            FALSE,
            NULL::VARCHAR,
            NULL::VARCHAR,
            11::BIGINT
        )
        """,
    )

    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_messy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage()],
    )

    assert results.fetchdf()["resolved_canonical_id"].isna().all()


def test_peeled_address_multi_word_token_handling(duck_con):
    """Test that multi-word peeled tokens like 'TUNBRIDGE WELLS' are handled correctly.

    The key challenge: peeled_tokens_list=['TUNBRIDGE WELLS'] has length 1,
    but we need to remove 2 words from the tokenised clean_full_address.
    """
    # Setup: fuzzy has 'TUNBRIDGE WELLS' as a single entry in peeled_tokens_list
    df_fuzzy = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                (
                    1,
                    '10 TEST STREET TUNBRIDGE WELLS',
                    '10 TEST STREET TUNBRIDGE WELLS',
                    'TN1 1AA',
                    ARRAY['TUNBRIDGE WELLS'],
                    ARRAY['10']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    1::BIGINT
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            numeric_tokens,
            has_flat_indicator,
            flat_positional,
            flat_letter,
            flat_number,
            has_business_unit,
            business_unit_type,
            business_unit_id,
            ukam_address_id
        )
        """)

    # Canonical: '10 TEST STREET' (no locality suffix)
    df_canonical = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                (
                    1000,
                    '10 TEST STREET',
                    '10 TEST STREET',
                    'TN1 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['10']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    100
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            numeric_tokens,
            has_flat_indicator,
            flat_positional,
            flat_letter,
            flat_number,
            has_business_unit,
            business_unit_type,
            business_unit_id,
            ukam_address_id
        )
        """)

    results, _stage_diagnostics = _run_matching(
        con=duck_con,
        df_messy_clean=df_fuzzy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage(), PeeledAddressStage()],
    )

    results_df = results.fetchdf()
    assert results_df.iloc[0]["resolved_canonical_id"] == 1000, (
        "Multi-word token 'TUNBRIDGE WELLS' should be correctly counted as 2 words"
    )


def test_peeled_address_stripped_matching_is_enabled_by_default(duck_con):
    df_fuzzy = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                (
                    1,
                    '10 TEST-LANE HACKNEY LONDON',
                    '10 TEST-LANE HACKNEY LONDON',
                    'E8 1AA',
                    ARRAY['HACKNEY', 'LONDON'],
                    ARRAY['10']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    1::BIGINT
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            numeric_tokens,
            has_flat_indicator,
            flat_positional,
            flat_letter,
            flat_number,
            has_business_unit,
            business_unit_type,
            business_unit_id,
            ukam_address_id
        )
        """)

    df_canonical = duck_con.sql("""
        SELECT *, NULL::VARCHAR AS sub_premise_location
        FROM (
            VALUES
                (
                    1000,
                    '10 TEST LANE',
                    '10 TEST LANE',
                    'E8 1AA',
                    CAST([] AS VARCHAR[]),
                    ARRAY['10']::VARCHAR[],
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    FALSE,
                    NULL::VARCHAR,
                    NULL::VARCHAR,
                    100::BIGINT
                )
        ) AS t(
            unique_id,
            original_address_concat,
            clean_full_address,
            postcode,
            peeled_tokens_list,
            numeric_tokens,
            has_flat_indicator,
            flat_positional,
            flat_letter,
            flat_number,
            has_business_unit,
            business_unit_type,
            business_unit_id,
            ukam_address_id
        )
        """)

    default_results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=df_fuzzy,
        df_canonical_clean=df_canonical,
        stages=[ExactMatchStage(), PeeledAddressStage()],
    )
    default_row = default_results.fetchdf().iloc[0]

    assert default_row["resolved_canonical_id"] == 1000
    assert default_row["match_reason"] == (
        "peeled_address_stripped: match after peeling and removing whitespace "
        "and punctuation"
    )


@pytest.mark.parametrize(
    "stage_kind, inward_cap, canonical_postcode",
    [
        ("exact", 0, "E8 1AA"),
        ("exact", 1, "E8 1AB"),
        ("peeled", 0, "E8 1AA"),
        ("peeled", 1, "E8 1AB"),
    ],
)
@pytest.mark.parametrize("include_exact_candidate", [False, True])
@pytest.mark.parametrize(
    "source_number, conflicting_number",
    [("12", "1-2"), ("1-2", "12"), ("1 2", "12"), ("12", "1 2")],
)
def test_deterministic_stripping_preserves_numeric_boundaries(
    duck_con,
    fictional_localities,
    stage_kind,
    inward_cap,
    canonical_postcode,
    include_exact_candidate,
    source_number,
    conflicting_number,
):
    projection = """
        SELECT unique_id, address AS original_address_concat,
               address AS clean_full_address, '{postcode}' AS postcode,
               []::VARCHAR[] AS peeled_tokens_list,
               regexp_extract_all(address, '[0-9]+(?:[-/][0-9]+)*') AS numeric_tokens,
               starts_with(address, 'FLAT ') AS has_flat_indicator,
               NULL::VARCHAR AS flat_positional, NULL::VARCHAR AS flat_letter,
               CASE WHEN starts_with(address, 'FLAT ')
                    THEN regexp_extract(address, '[0-9]+') END AS flat_number,
               FALSE AS has_business_unit, NULL::VARCHAR AS business_unit_type,
               NULL::VARCHAR AS business_unit_id,
               NULL::VARCHAR AS sub_premise_location, ukam_address_id
        FROM ({rows}) AS input(unique_id, address, ukam_address_id)
    """
    suffix = " TESTVILLE" if stage_kind == "peeled" else ""
    source_address = f"{source_number} TEST LANE{suffix}"
    messy = duck_con.sql(
        projection.format(
            rows=f"VALUES (1, '{source_address}', 90::BIGINT)", postcode="E8 1AA"
        )
    )
    canonical_rows = f"VALUES (1000, '{conflicting_number} TESTLANE{suffix}', 10::BIGINT)"
    if include_exact_candidate:
        canonical_rows += f", (1001, '{source_number} TESTLANE{suffix}', 20::BIGINT)"
    canonical = duck_con.sql(
        projection.format(rows=canonical_rows, postcode=canonical_postcode)
    )
    stage_type = PeeledAddressStage if stage_kind == "peeled" else ExactMatchStage
    results, _ = _run_matching(
        con=duck_con,
        df_messy_clean=messy,
        df_canonical_clean=canonical,
        stages=[stage_type(inward_postcode_levenshtein=inward_cap)],
    )
    assert results.select("resolved_canonical_id").fetchall()[0][0] == (
        1001 if include_exact_candidate else None
    )


@pytest.mark.parametrize("stage", [ExactMatchStage, PeeledAddressStage])
def test_compact_collision_blocks_literal_match(duck_con, rescue_data, stage):
    source, canonical = rescue_data
    source = source.filter("ukam_address_id = 6").select(
        "* REPLACE ('ZZ1 1AB' AS postcode)"
    )
    assert not stage().find_matches(duck_con, "tie", source, canonical).fetchall()


def test_peeled_suffix_guards(duck_con, locality_rows):
    source = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
        (1, 'a', '14 TEST LANE WESTFIELD', 'ZZ1 1AA'),
        (2, 'b', '15 TEST LANE FLAT', 'ZZ1 1AA'),
        (3, 'c', '16 TEST LANE WESTFIELD', 'ZZ1 1AA')
    """
        )
    )
    canonical = duck_con.sql(
        locality_rows.format(
            rows="""VALUES
        (10, 'x', '14 TESTLANE', 'ZZ1 1AA'),
        (11, 'x', '14 TEST LANE', 'ZZ1 1AA'),
        (20, 'y', '15 TEST LANE', 'ZZ1 1AA'),
        (30, 'z', '16 TEST LANE', 'ZZ1 1AA'),
        (31, 'q', '16 TEST LANE FLAT 2', 'ZZ1 1AA')
    """
        )
    )
    hits = PeeledAddressStage().find_matches(duck_con, "suffix", source, canonical)
    result = hits.select("ukam_address_id, resolved_canonical_id, match_reason")
    assert result.fetchall() == [(1, "x", MatchReason.PEELED_ADDRESS_SUFFIX.value)]


@pytest.mark.parametrize("size, expected", [(3, 0), (4, 4)])
def test_ending_changes_need_local_support(duck_con, locality_rows, size, expected):
    def rows(ending):
        query = f"""
            SELECT i, i, '12 TEST ROAD {ending}', 'ZZ1 ' || i || 'AA'
            FROM range({size}) t(i)
        """
        return duck_con.sql(locality_rows.format(rows=query))

    hits = PeeledAddressStage().find_matches(
        duck_con, "local", rows("WESTFIELD"), rows("EASTFIELD")
    )
    assert len(hits.fetchall()) == expected
