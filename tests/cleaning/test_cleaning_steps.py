import logging

import duckdb

from uk_address_matcher.cleaning import chunking_strategies
from uk_address_matcher.cleaning.chunking_strategies import (
    DISTINGUISHING_FEATURE_COLUMNS,
    prepare_data_for_matching,
)
from uk_address_matcher.cleaning.steps import (
    _add_term_frequencies_to_address_tokens,
    _add_term_frequencies_to_address_tokens_using_registered_df,
    _derive_numeric_range,
    _parse_out_address_structure_premise,
    _parse_out_numbers,
    _parse_out_sub_premise,
    _parse_out_sub_premise_location,
    _remove_duplicate_end_tokens,
    _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records,
    _separate_unusual_tokens,
    _split_numeric_tokens_to_cols,
)
from uk_address_matcher.cleaning.steps.token_parsing import _address_for_parsing
from uk_address_matcher.sql_pipeline.runner import DebugOptions, DuckDBPipeline


def _run_single_stage(stage_factory, input_relation, connection):
    pipeline = DuckDBPipeline(connection, input_relation)
    pipeline.add_step(stage_factory())
    return pipeline.run(DebugOptions(pretty_print_sql=False))


def _run_adjacent_stage(input_relation, connection, *, use_precomputed_tokens=False):
    pipeline = DuckDBPipeline(connection, input_relation)
    pipeline.add_step(
        _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records(
            use_precomputed_tokens=use_precomputed_tokens
        )
    )
    return pipeline.run(DebugOptions(pretty_print_sql=False))


def test_address_for_parsing_only_rewrites_matching_exclusion_markers():
    connection = duckdb.connect()
    input_relation = connection.sql("""
        SELECT * FROM (VALUES
            ('EXCLUDING ROAD FLAT 2 42 FICTIONAL ROAD'),
            ('FLAT 2 (EXCLUDING ROAD) 42 FICTIONAL ROAD'),
            ('UNEXCLUDING ROAD FLAT 2 42 FICTIONAL ROAD'),
            ('excluding road flat 2 42 fictional road')
        ) AS addresses(address)
    """)

    parsed = input_relation.project(
        f"{_address_for_parsing('address')} AS parsed_address"
    ).fetchall()

    assert parsed == [
        ("EXCLUDING_ROAD FLAT 2 42 FICTIONAL ROAD",),
        ("FLAT 2 (EXCLUDING_ROAD) 42 FICTIONAL ROAD",),
        ("UNEXCLUDING ROAD FLAT 2 42 FICTIONAL ROAD",),
        ("excluding road flat 2 42 fictional road",),
    ]


def _run_legacy_adjacent_query(input_relation, connection):
    neighbour_names = ("lag_1", "lag_2", "lag_3", "lead_1", "lead_2", "lead_3")
    suffix_length_expressions = []
    for neighbour_name in neighbour_names:
        suffix_length_expressions.append(
            f"""
            CASE
                WHEN __{neighbour_name}_unique_id IS NULL
                    OR __{neighbour_name}_unique_id = unique_id
                    THEN 0
                ELSE COALESCE(
                    list_position(
                        list_transform(
                            list_zip(
                                list_reverse(__tokens),
                                list_reverse(__{neighbour_name}_tokens),
                                true
                            ),
                            lambda token_pair: token_pair[1] != token_pair[2]
                        ),
                        true
                    ) - 1,
                    least(
                        len(__tokens),
                        len(__{neighbour_name}_tokens)
                    )
                )
            END AS __{neighbour_name}_common_suffix_length
            """
        )

    input_query = input_relation.sql_query()
    return connection.sql(
        f"""
        WITH tokenised_addresses AS (
            SELECT
                ukam_address_id,
                unique_id,
                clean_full_address,
                string_split(clean_full_address, ' ')::VARCHAR[] AS __tokens
            FROM ({input_query}) AS input_address
        ),
        neighbouring_addresses AS (
            SELECT
                ukam_address_id,
                unique_id,
                __tokens,
                lag(unique_id, 1) OVER address_order AS __lag_1_unique_id,
                lag(__tokens, 1) OVER address_order AS __lag_1_tokens,
                lag(unique_id, 2) OVER address_order AS __lag_2_unique_id,
                lag(__tokens, 2) OVER address_order AS __lag_2_tokens,
                lag(unique_id, 3) OVER address_order AS __lag_3_unique_id,
                lag(__tokens, 3) OVER address_order AS __lag_3_tokens,
                lead(unique_id, 1) OVER address_order AS __lead_1_unique_id,
                lead(__tokens, 1) OVER address_order AS __lead_1_tokens,
                lead(unique_id, 2) OVER address_order AS __lead_2_unique_id,
                lead(__tokens, 2) OVER address_order AS __lead_2_tokens,
                lead(unique_id, 3) OVER address_order AS __lead_3_unique_id,
                lead(__tokens, 3) OVER address_order AS __lead_3_tokens
            FROM tokenised_addresses
            WINDOW address_order AS (
                ORDER BY
                    reverse(clean_full_address),
                    CAST(unique_id AS VARCHAR),
                    ukam_address_id
            )
        ),
        suffix_lengths AS (
            SELECT
                ukam_address_id,
                __tokens,
                {", ".join(suffix_length_expressions)}
            FROM neighbouring_addresses
        ),
        maximum_suffix_lengths AS (
            SELECT
                ukam_address_id,
                __tokens,
                greatest(
                    __lag_1_common_suffix_length,
                    __lag_2_common_suffix_length,
                    __lag_3_common_suffix_length,
                    __lead_1_common_suffix_length,
                    __lead_2_common_suffix_length,
                    __lead_3_common_suffix_length
                ) AS __max_common_suffix_length
            FROM suffix_lengths
        )
        SELECT
            ukam_address_id,
            CASE
                WHEN COALESCE(__max_common_suffix_length, 0) > 0
                    THEN COALESCE(
                        list_slice(
                            __tokens,
                            1,
                            len(__tokens) - __max_common_suffix_length
                        ),
                        []::VARCHAR[]
                    )
                ELSE []::VARCHAR[]
            END::VARCHAR[] AS distinguishing_adj_start_tokens,
            CASE
                WHEN COALESCE(__max_common_suffix_length, 0) > 0
                    THEN COALESCE(
                        list_slice(
                            __tokens,
                            len(__tokens) - __max_common_suffix_length + 1,
                            len(__tokens)
                        ),
                        []::VARCHAR[]
                    )
                ELSE COALESCE(__tokens, []::VARCHAR[])
            END::VARCHAR[] AS common_adj_start_tokens
        FROM maximum_suffix_lengths
        """
    )


def test_parse_out_numbers_excludes_road_references():
    with duckdb.connect() as connection:
        source = connection.sql("""
            SELECT *, clean_full_address AS original_address FROM (VALUES
                ('FICTIONAL TEST CROFT A96T C110S', NULL, []::VARCHAR[]),
                ('FICTIONAL TEST HOUSE A90T FICTIONAL TEST ROAD', NULL, []),
                ('FICTIONAL TEST HOUSE A 952 TO B 9001', NULL, []),
                ('FICTIONAL TEST FARM U36S B 992 TO A 947', NULL, []),
                ('12 FICTIONAL TEST ROAD A96T C110S', NULL, ['12']),
                ('12A FICTIONAL TEST ROAD B9001', NULL, ['12A']),
                ('1-3 FICTIONAL TEST ROAD C110S', NULL, ['1-3']),
                ('UNIT A12 7 FICTIONAL TEST ROAD A96T', NULL, ['A12', '7']),
                ('FLAT B12 8 FICTIONAL TEST ROAD C110S', NULL, ['B12', '8']),
                ('FFLAT B12 8 FICTIONAL TEST ROAD C110S', NULL, ['B12', '8']),
                ('FLAT A 12 8 FICTIONAL TEST ROAD A 952', NULL, ['12', '8']),
                ('UNIT C4 FICTIONAL TEST ROAD A90T', NULL, ['C4']),
                ('PLOT U123A 6 FICTIONAL TEST ROAD C110S', NULL, ['U123A', '6']),
                ('FLAT 2 18 FICTIONAL TEST ROAD A90', '2', ['18']),
                ('A96T C110S 42 7 FICTIONAL TEST ROAD', NULL, ['42', '7']),
                ('FICTIONAL TEST ROAD D12 X24', NULL, ['D12', 'X24']),
                ('FICTIONAL TEST COTTAGE', NULL, []),
                (NULL, NULL, NULL),
                ('UNIT A12 UNIT B34 7 FICTIONAL TEST ROAD', NULL, ['A12', 'B34', '7']),
                ('1 FICTIONAL TEST ROAD B12', NULL, ['1']),
                ('12 A FICTIONAL TEST ROAD', NULL, ['12'])
            ) AS source(clean_full_address, flat_letter, expected_numeric_tokens)
        """)
        result = _run_single_stage(_parse_out_numbers, source, connection)
        assert (
            result.filter("""
            numeric_tokens IS DISTINCT FROM expected_numeric_tokens
            OR clean_full_address IS DISTINCT FROM original_address
        """).fetchall()
            == []
        )
        assert result.count("*").fetchall()[0][0] == 21
        assert "__numeric_token_address" not in result.columns


def test_token_frequencies_preserve_repetitions_and_use_the_selected_lookup(duck_con):
    tokens = duck_con.sql("""
        SELECT 1 AS ukam_address_id, ['A', 'B', 'A'] AS address_without_numbers_tokenised
    """)
    duck_con.execute("""
        CREATE TEMP TABLE __ukam__tmp_rel_tok_freq AS
        SELECT 'A' AS token, 0.25::DOUBLE AS rel_freq
    """)
    for stage, expected in (
        (_add_term_frequencies_to_address_tokens, [2 / 3, 1 / 3, 2 / 3]),
        (_add_term_frequencies_to_address_tokens_using_registered_df, [0.25, 5e-5, 0.25]),
    ):
        result = _run_single_stage(stage, tokens, duck_con)
        [(values,)] = result.project("token_rel_freq_arr").fetchall()
        assert [item["tok"] for item in values] == ["A", "B", "A"]
        assert [item["rel_freq"] for item in values] == expected


def test_separate_unusual_tokens_preserves_source_order_for_frequency_ties():
    connection = duckdb.connect()
    input_relation = connection.sql("""
        SELECT [
            {'tok': 'CLEEVE', 'rel_freq': 5e-5},
            {'tok': 'ALCESTER', 'rel_freq': 5e-5},
            {'tok': 'BENHOLMS', 'rel_freq': 5e-8},
            {'tok': 'TILLYDRON', 'rel_freq': 5e-8}
        ] AS token_rel_freq_arr
    """)

    result = next(
        iter(
            _run_single_stage(
                _separate_unusual_tokens,
                input_relation,
                connection,
            )
            .limit(1)
            .fetchall()
        ),
        None,
    )

    assert result[-2:] == (
        ["CLEEVE", "ALCESTER"],
        ["BENHOLMS", "TILLYDRON"],
    )


def test_separate_distinguishing_tokens_uses_valid_local_neighbours():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            (1, 'A1', 'FLAT A 1 HIGH STREET CAMDEN LONDON', 'preserved-a'),
            (2, 'A2', '1 HIGH STREET CAMDEN LONDON', 'preserved-b'),
            (3, 'B1', 'OLD STATION HOUSE RAINBOW LANE TAUNTON', 'preserved-c'),
            (4, 'B2', 'NEW STATION RAINBOW LANE TAUNTON', 'preserved-d'),
            (5, 'C1', '9 SOLO ROAD YORK', 'preserved-e')
        ) AS t(ukam_address_id, unique_id, clean_full_address, source_marker)
        """
    )

    result = _run_single_stage(
        _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records,
        input_relation,
        connection,
    )
    assert result.columns.count("ukam_address_id") == 1
    actual = {
        unique_id: (distinguishing, common, source_marker)
        for unique_id, distinguishing, common, source_marker in result.project(
            """
            unique_id,
            distinguishing_adj_start_tokens,
            common_adj_start_tokens,
            source_marker
            """
        ).fetchall()
    }

    assert actual == {
        "A1": (
            ["FLAT", "A"],
            ["1", "HIGH", "STREET", "CAMDEN", "LONDON"],
            "preserved-a",
        ),
        "A2": ([], ["1", "HIGH", "STREET", "CAMDEN", "LONDON"], "preserved-b"),
        "B1": (
            ["OLD", "STATION", "HOUSE"],
            ["RAINBOW", "LANE", "TAUNTON"],
            "preserved-c",
        ),
        "B2": (
            ["NEW", "STATION"],
            ["RAINBOW", "LANE", "TAUNTON"],
            "preserved-d",
        ),
        "C1": ([], ["9", "SOLO", "ROAD", "YORK"], "preserved-e"),
    }


def test_prepare_data_derives_distinguishing_tokens_across_cleaning_chunks(
    monkeypatch,
):
    connection = duckdb.connect()
    candidate_addresses = [
        f"FLAT {letter} 1 HIGH STREET CAMDEN LONDON" for letter in ("A", "B", "C", "D")
    ]
    partitioned_addresses = connection.sql(
        "SELECT address, abs(hash(address)) % 2 AS partition FROM (VALUES "
        + ", ".join(f"('{address}')" for address in candidate_addresses)
        + ") AS candidates(address)"
    ).fetchall()
    first_address = partitioned_addresses[0][0]
    first_partition = partitioned_addresses[0][1]
    second_address = next(
        address
        for address, partition in partitioned_addresses[1:]
        if partition != first_partition
    )
    input_relation = connection.sql(
        f"""
        SELECT * FROM (VALUES
            ('A1', '{first_address}', 'N1 1AA'),
            ('A2', '{second_address}', 'N1 1AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    )

    monkeypatch.setattr(
        chunking_strategies,
        "_calculate_chunk_size",
        lambda total_records, num_of_chunks: 1,
    )
    result = prepare_data_for_matching(
        input_relation,
        con=connection,
        num_of_chunks=2,
        derive_distinguishing_wrt_adjacent_records=True,
        dataset_role="canonical",
        show_progress=False,
    )

    rows = result.project(
        "unique_id, distinguishing_adj_start_tokens, common_adj_start_tokens"
    ).fetchall()
    assert len(rows) == 2
    assert all(distinguishing for _, distinguishing, _ in rows)
    assert all(
        common == ["1", "HIGH", "STREET", "CAMDEN", "LONDON"] for _, _, common in rows
    )
    assert "clean_full_address_tokens" in result.columns


def test_raw_canonical_preparation_preserves_distinguishing_features():
    connection = duckdb.connect()
    canonical = connection.sql("""
        SELECT * FROM (VALUES
            ('flat', 'FLAT A 1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            ('house', '1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            ('old', 'OLD STATION HOUSE RAINBOW LANE TAUNTON', 'TA1 1AA'),
            ('new', 'NEW RAINBOW LANE TAUNTON', 'TA1 1AA')
        ) AS t(unique_id, address_concat, postcode)
    """)

    prepared = prepare_data_for_matching(
        canonical,
        con=connection,
        num_of_chunks=2,
        derive_distinguishing_wrt_adjacent_records=True,
        dataset_role="canonical",
        show_progress=False,
    )

    assert set(DISTINGUISHING_FEATURE_COLUMNS) <= set(prepared.columns)
    rows = {
        unique_id: (distinguishing, common, structural, lexical, parts)
        for unique_id, distinguishing, common, structural, lexical, parts in (
            prepared.project(
                "unique_id, " + ", ".join(DISTINGUISHING_FEATURE_COLUMNS)
            ).fetchall()
        )
    }
    assert rows == {
        "flat": (
            ["FLAT", "A"],
            ["1", "HIGH", "STREET", "CAMDEN", "LONDON"],
            ["FLAT", "A"],
            [],
            [{"token": "FLAT", "is_lexical": False}, {"token": "A", "is_lexical": False}],
        ),
        "house": (
            [],
            ["1", "HIGH", "STREET", "CAMDEN", "LONDON"],
            [],
            [],
            [],
        ),
        "old": (
            ["OLD", "STATION", "HOUSE"],
            ["RAINBOW", "LANE", "TAUNTON"],
            [],
            ["OLD", "STATION", "HOUSE"],
            [
                {"token": token, "is_lexical": True}
                for token in ("OLD", "STATION", "HOUSE")
            ],
        ),
        "new": (
            ["NEW"],
            ["RAINBOW", "LANE", "TAUNTON"],
            [],
            ["NEW"],
            [{"token": "NEW", "is_lexical": True}],
        ),
    }


def test_separate_distinguishing_tokens_matches_legacy_for_duplicate_ids():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT
            *,
            string_split(clean_full_address, ' ')::VARCHAR[]
                AS clean_full_address_tokens
        FROM (VALUES
            (1, 'A', '1 ALPHA HIGH STREET LONDON'),
            (2, 'A', '2 ALPHA HIGH STREET LONDON'),
            (3, 'A', '3 ALPHA HIGH STREET LONDON'),
            (4, 'B', '4 ALPHA HIGH STREET LONDON'),
            (5, 'C', 'SAME ROAD'),
            (6, 'D', 'SAME ROAD'),
            (7, 'E', 'ORANGE'),
            (8, 'F', 'PURPLE')
        ) AS t(ukam_address_id, unique_id, clean_full_address)
        """
    )

    actual = (
        _run_adjacent_stage(
            input_relation,
            connection,
            use_precomputed_tokens=True,
        )
        .project(
            """
        ukam_address_id,
        distinguishing_adj_start_tokens,
        common_adj_start_tokens
        """
        )
        .order("ukam_address_id")
        .fetchall()
    )
    expected = (
        _run_legacy_adjacent_query(connection.sql(input_relation.sql_query()), connection)
        .project(
            """
        ukam_address_id,
        distinguishing_adj_start_tokens,
        common_adj_start_tokens
        """
        )
        .order("ukam_address_id")
        .fetchall()
    )

    assert actual == expected
    assert actual[:4] == [
        (1, ["1"], ["ALPHA", "HIGH", "STREET", "LONDON"]),
        (2, ["2"], ["ALPHA", "HIGH", "STREET", "LONDON"]),
        (3, ["3"], ["ALPHA", "HIGH", "STREET", "LONDON"]),
        (4, ["4"], ["ALPHA", "HIGH", "STREET", "LONDON"]),
    ]


def test_separate_distinguishing_tokens_handles_boundary_and_no_common_suffix():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            (1, 'A', 'ORANGE'),
            (2, 'B', 'PURPLE')
        ) AS t(ukam_address_id, unique_id, clean_full_address)
        """
    )

    actual = (
        _run_single_stage(
            _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records,
            input_relation,
            connection,
        )
        .project(
            "ukam_address_id, distinguishing_adj_start_tokens, common_adj_start_tokens"
        )
        .order("ukam_address_id")
        .fetchall()
    )

    assert actual == [
        (1, [], ["ORANGE"]),
        (2, [], ["PURPLE"]),
    ]


def test_separate_distinguishing_tokens_handles_whole_shared_address():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            (1, 'A', 'SAME ROAD'),
            (2, 'B', 'SAME ROAD')
        ) AS t(ukam_address_id, unique_id, clean_full_address)
        """
    )

    actual = (
        _run_single_stage(
            _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records,
            input_relation,
            connection,
        )
        .project(
            "ukam_address_id, distinguishing_adj_start_tokens, common_adj_start_tokens"
        )
        .order("ukam_address_id")
        .fetchall()
    )

    assert actual == [
        (1, [], ["SAME", "ROAD"]),
        (2, [], ["SAME", "ROAD"]),
    ]


def test_separate_distinguishing_tokens_can_choose_best_left_or_right_neighbour():
    connection = duckdb.connect()
    left_input = connection.sql(
        """
        SELECT * FROM (VALUES
            (1, 'LEFT', '1 COMMON ROAD LONDON'),
            (2, 'TARGET', '2 COMMON ROAD LONDON'),
            (3, 'RIGHT', '3 ZZZ LONDON')
        ) AS t(ukam_address_id, unique_id, clean_full_address)
        """
    )
    right_input = connection.sql(
        """
        SELECT * FROM (VALUES
            (1, 'LEFT', '1 AAA LONDON'),
            (2, 'TARGET', '2 COMMON ROAD LONDON'),
            (3, 'RIGHT', '3 COMMON ROAD LONDON')
        ) AS t(ukam_address_id, unique_id, clean_full_address)
        """
    )

    left_target = next(
        iter(
            _run_single_stage(
                _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records,
                left_input,
                connection,
            )
            .filter("ukam_address_id = 2")
            .project("distinguishing_adj_start_tokens, common_adj_start_tokens")
            .limit(1)
            .fetchall()
        ),
        None,
    )
    right_target = next(
        iter(
            _run_single_stage(
                _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records,
                right_input,
                connection,
            )
            .filter("ukam_address_id = 2")
            .project("distinguishing_adj_start_tokens, common_adj_start_tokens")
            .limit(1)
            .fetchall()
        ),
        None,
    )

    assert left_target == (
        ["2"],
        ["COMMON", "ROAD", "LONDON"],
    )
    assert right_target == (
        ["2"],
        ["COMMON", "ROAD", "LONDON"],
    )


def test_separate_distinguishing_tokens_skips_same_id_to_offset_three():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            (1, 'U4', 'DELTA LANE TAUNTON'),
            (2, 'U3', 'ALPHA RAINBOW LANE TAUNTON'),
            (3, 'U3', 'ALPHB RAINBOW LANE TAUNTON'),
            (4, 'U3', 'ALPHC RAINBOW LANE TAUNTON')
        ) AS t(ukam_address_id, unique_id, clean_full_address)
        """
    )

    result = _run_single_stage(
        _separate_distinguishing_start_tokens_from_with_respect_to_adjacent_records,
        input_relation,
        connection,
    )
    target = next(
        iter(
            result.filter("clean_full_address = 'ALPHC RAINBOW LANE TAUNTON'")
            .project("distinguishing_adj_start_tokens, common_adj_start_tokens")
            .limit(1)
            .fetchall()
        ),
        None,
    )

    assert target == (["ALPHC", "RAINBOW"], ["LANE", "TAUNTON"])


def test_parse_out_flat_positional():
    connection = duckdb.connect()

    def _sql_literal(value):
        if value is None:
            return "NULL"
        return "'" + str(value).replace("'", "''") + "'"

    # Format of test cases:
    # (input_address, flat_positional, flat_letter, flat_number)
    # Note: When a number+letter pattern exists (e.g., 11A, 15B),
    # only the LETTER is a flat determinant.
    # The number is the building/house number, not a flat identifier
    test_cases = [
        ("11A SPITFIRE COURT BIRMINGHAM", None, "A", None),
        ("FLAT A 11 SPITFIRE COURT BIRMINGHAM", None, "A", None),
        ("FFLAT A 11 SPITFIRE COURT BIRMINGHAM", None, "A", None),
        ("BASEMENT FLAT A 11 SPITFIRE COURT BIRMINGHAM", "BASEMENT", "A", None),
        (
            "BASEMENT FLAT 11 243 SPITFIRE COURT BIRMINGHAM",
            "BASEMENT",
            None,
            "11",
        ),
        ("GARDEN FLAT 11 243 SPITFIRE COURT BIRMINGHAM", "GARDEN", None, "11"),
        ("TOP FLOOR FLAT 12A HIGH STREET", "TOP FLOOR", "A", "12"),
        ("ATTIC FLAT 12 HIGH STREET", "TOP FLOOR", None, None),
        ("FLAT ATTIC FLOOR 12 HIGH STREET", "TOP FLOOR", None, None),
        ("SECOND FLOOR FLAT 12 A HIGH STREET", "SECOND FLOOR", "A", "12"),
        ("GROUND FLOOR FLAT B 25 MAIN ROAD", "GROUND FLOOR", "B", None),
        ("FIRST FLOOR 15B LONDON ROAD", "FIRST FLOOR", "B", None),
        ("FLAT C MY HOUSE 120 MY ROAD", None, "C", None),
        ("FLAT 2 733 FICTIONAL ROAD", None, None, "2"),
        ("FFLAT 2 733 FICTIONAL ROAD", None, None, "2"),
        (
            "2 7 FICTIONAL ROAD",
            None,
            None,
            None,
        ),  # Ambiguous - no explicit FLAT indicator
        ("773 FICTIONAL ROAD", None, None, None),
        ("FLAT C SECOND FLOOR 27 OK ROAD", "SECOND FLOOR", "C", None),
        ("FLAT A GROUND FLOOR 18 RAVENSWOOD STREET", "GROUND FLOOR", "A", None),
        ("FLAT 3/2 41 DUMMY ROAD", None, None, "2"),
        ("FFLAT 3/2 41 DUMMY ROAD", None, None, "2"),
        ("FLAT THE CROWN TESTING ROAD", None, None, None),
        ("FFLAT THE CROWN TESTING ROAD", None, None, None),
        (
            "FLAT 12A HIGH STREET",
            None,
            "A",
            "12",
        ),
        (
            "FLAT 2B 10 KINGS ROAD LONDON",
            None,
            "B",
            "2",
        ),
        ("SNOWDON HALL FLAT 4", None, None, "4"),
        (
            "15B LONDON ROAD",
            None,
            "B",
            None,
        ),  # digit+letter: letter is flat determinant, not the number
        (
            "BASEMENT 15B LONDON ROAD",
            "BASEMENT",
            "B",
            None,
        ),  # floor + digit+letter
        (
            "FLAT A MY HOUSE 120-122 SOME ROAD",
            None,
            "A",
            None,
        ),
        # Floor-first single numbers remain ambiguous.
        ("UPPER FLOOR FLAT 120 TEST", "UPPER FLOOR", None, None),
        ("FIRST FLOOR FFLAT 120 TEST", "FIRST FLOOR", None, None),
        ("GROUND FLAT 4 HIGH STREET", None, None, None),
        ("FLAT LOWER GROUND FLOOR 35 ATOP THE HILL LONDON", "BASEMENT", None, None),
        ("FLAT LOWER GROUND 35 ATOP THE HILL LONDON", "BASEMENT", None, None),
        ("LOWER GROUND FLAT 35 ATOP THE HILL LONDON", "BASEMENT", None, None),
        ("LOWER GROUND 35 ATOP THE HILL LONDON", "BASEMENT", None, None),
        ("LOWER FLOOR FLAT 10 TEST ROAD", "LOWER FLOOR", None, None),
        # UPPER GROUND variant
        ("UPPER GROUND FLAT 20 EXAMPLE STREET", "UPPER GROUND", None, None),
        # BLOCK indicates a flat block (e.g., "BLOCK B STANNARD HALL")
        ("BLOCK B STANNARD HALL 4 PILSWORTH ROAD BURY", "BLOCK", "B", None),
        ("FLAT 44 ALPHA HOUSE BLOCK A HIGH STREET", "BLOCK", "A", "44"),
        # Multi-floor patterns using "FLOORS" (plural)
        (
            "GROUND FIRST SECOND AND THIRD FLOORS 352 KENNINGTON ROAD",
            "GROUND FIRST SECOND AND THIRD FLOORS",
            None,
            None,
        ),
        (
            "FIRST AND SECOND FLOORS 45 MARKET STREET",
            "FIRST AND SECOND FLOORS",
            None,
            None,
        ),
        (
            "THIRD AND FOURTH FLOORS 99 EXAMPLE ROAD",
            "THIRD AND FOURTH FLOORS",
            None,
            None,
        ),
        # Comma-separated multi-floor patterns
        (
            "FIRST, SECOND AND THIRD FLOORS 20 HIGH STREET",
            "FIRST, SECOND AND THIRD FLOORS",
            None,
            None,
        ),
        (
            "GROUND, FIRST AND SECOND FLOORS 15 MAIN ROAD",
            "GROUND, FIRST AND SECOND FLOORS",
            None,
            None,
        ),
    ]

    input_relation = connection.sql(
        "SELECT * FROM (VALUES "
        + ",".join(
            "(" + ", ".join([_sql_literal(address), _sql_literal(address)]) + ")"
            for address, _, _, _ in test_cases
        )
        + ") AS t(clean_full_address, original_address_concat)"
    )

    result = _run_single_stage(_parse_out_sub_premise, input_relation, connection)
    rows = result.fetchall()
    columns = result.columns
    positional_idx = columns.index("flat_positional")
    letter_idx = columns.index("flat_letter")
    number_idx = columns.index("flat_number")
    indicator_idx = columns.index("has_flat_indicator")

    for (
        address,
        expected_pos,
        expected_letter,
        expected_number,
    ), row in zip(test_cases, rows):
        assert row[positional_idx] == expected_pos, (
            f"Address '{address}' expected positional '{expected_pos}' "
            f"but got '{row[positional_idx]}'"
        )
        assert row[letter_idx] == expected_letter, (
            f"Address '{address}' expected letter '{expected_letter}' "
            f"but got '{row[letter_idx]}'"
        )
        assert row[number_idx] == expected_number, (
            f"Address '{address}' expected number '{expected_number}' "
            f"but got '{row[number_idx]}'"
        )
        # has_flat_indicator is True if any of the three fields are set,
        # OR if the word FLAT appears in the address
        expected_indicator = (
            any(
                value is not None
                for value in (expected_pos, expected_letter, expected_number)
            )
            or "FLAT" in address
        )
        assert row[indicator_idx] == expected_indicator, (
            f"Address '{address}' expected has_flat_indicator '{expected_indicator}' "
            f"but got '{row[indicator_idx]}'"
        )

    comma_separated_flat_relation = connection.sql(
        "SELECT "
        + _sql_literal("FLAT 6 HIGH STREET")
        + " AS clean_full_address, "
        + _sql_literal("FLAT, 6 HIGH STREET")
        + " AS original_address_concat"
    )
    comma_separated_flat_row = next(
        iter(
            _run_single_stage(
                _parse_out_sub_premise,
                comma_separated_flat_relation,
                connection,
            )
            .limit(1)
            .fetchall()
        ),
        None,
    )
    assert comma_separated_flat_row[number_idx] is None


def test_parse_out_sub_premise_location():
    connection = duckdb.connect()

    test_cases = [
        ("GROUND FLOOR RIGHT FLAT 4 UFTON ROAD LONDON", "RIGHT"),
        ("GROUND FLOOR LEFT FLAT 4 UFTON ROAD LONDON", "LEFT"),
        ("FLAT SECOND FLOOR CENTRE 5 MORESBY ROAD LONDON", "CENTRE"),
        ("FLAT SECOND FLOOR CENTER 5 MORESBY ROAD LONDON", "CENTRE"),
        ("FLAT FIRST FLOOR FRONT 176 LOWER CLAPTON ROAD LONDON", "FRONT"),
        ("FLAT FIRST FLOOR REAR 176 LOWER CLAPTON ROAD LONDON", "REAR"),
        ("MAISONETTE GROUND FIRST AND SECOND FLOOR REAR 18 HIGH ROAD", "REAR"),
        ("FLAT 5 FIRST FLOOR MIDDLE 20 HIGH STREET", "CENTRE"),
        ("MIDDLE FLAT 20 HIGH STREET", "CENTRE"),
        ("FIRST FLOOR FLAT 20 MIDDLE STREET", None),
        ("FLAT 5 FIRST FLOOR 20 FRONT STREET", None),
        ("FFLAT RIGHT MAIN ROAD", "RIGHT"),
        (
            "MAISONETTE BASEMENT AND GROUND FLOOR RIGHT 46 LANSDOWNE DRIVE LONDON",
            "RIGHT",
        ),
        ("COMMERCIAL CENTRE 40 MARTELL ROAD", None),
        ("GROUND FLOOR FLAT 4 UFTON ROAD LONDON", None),
        ("UNIT 4 REAR 42 TEST ROAD", "REAR"),
        ("UNIT 4 LEFT 42 TEST ROAD", "LEFT"),
    ]

    input_relation = connection.sql(
        "SELECT *, regexp_split_to_array(clean_full_address, '\\s+')::VARCHAR[] "
        "AS clean_full_address_tokens FROM (VALUES "
        + ",".join(f"('{address}', '{address}')" for address, _expected in test_cases)
        + ") AS t(clean_full_address, original_address_concat)"
    )

    pipeline = DuckDBPipeline(connection, input_relation)
    pipeline.add_step(_parse_out_sub_premise())
    pipeline.add_step(_parse_out_sub_premise_location())
    result = pipeline.run(DebugOptions(pretty_print_sql=False))

    location_idx = result.columns.index("sub_premise_location")
    rows = result.fetchall()

    for (address, expected_location), row in zip(test_cases, rows):
        assert row[location_idx] == expected_location, (
            f"Address '{address}' expected location '{expected_location}' "
            f"but got '{row[location_idx]}'"
        )


def test_split_numeric_tokens_to_cols_extracts_scalars_once():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            (['1', '20A-22B', '20A-22B']::VARCHAR[]),
            (['A5', '6', '7']::VARCHAR[]),
            ([]::VARCHAR[]),
            (NULL::VARCHAR[])
        ) AS t(numeric_tokens)
        """
    )

    result = (
        _run_single_stage(
            _split_numeric_tokens_to_cols,
            input_relation,
            connection,
        )
        .project("numeric_token_1, numeric_token_2, numeric_token_3")
        .fetchall()
    )

    assert result == [
        ("1", "20", "22"),
        ("5", "6", "7"),
        (None, None, None),
        (None, None, None),
    ]


def test_derive_numeric_range_preserves_typed_flags_and_first_range():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            ('10-12', ['10-12']::VARCHAR[]),
            ('12-10', ['12-10']::VARCHAR[]),
            ('10-10', ['10-10']::VARCHAR[]),
            ('10A-12B', ['10A-12B']::VARCHAR[]),
            ('1-30', ['1-30']::VARCHAR[]),
            ('REFERENCE 1-2', ['1-2']::VARCHAR[]),
            ('30-40 50-60', ['30-40', '50-60']::VARCHAR[])
        ) AS t(clean_full_address, numeric_tokens)
        """
    )

    result = (
        _run_single_stage(
            _derive_numeric_range,
            input_relation,
            connection,
        )
        .project("numeric_range")
        .fetchall()
    )

    assert result[0][0] == {
        "raw": "10-12",
        "lower": 10,
        "upper": 12,
        "width": 2,
        "lower_suffix": None,
        "upper_suffix": None,
        "role": 1,
        "flags": 0,
        "lower_tf": None,
    }
    assert result[1][0]["flags"] == 1
    assert result[2][0]["flags"] == 2
    assert result[3][0]["flags"] == 4
    assert result[4][0]["flags"] == 8
    assert result[5][0]["role"] == 3
    assert result[5][0]["flags"] == 16
    assert result[6][0]["raw"] == "30-40"


def test_remove_duplicate_end_tokens():
    connection = duckdb.connect()
    test_cases = [
        (
            "9A SOUTHVIEW ROAD SOUTHWICK LONDON LONDON",
            "9A SOUTHVIEW ROAD SOUTHWICK LONDON",
        ),
        (
            "1 HIGH STREET ST ALBANS ST ALBANS",
            "1 HIGH STREET ST ALBANS",
        ),
        (
            "2 CORINATION ROAD KINGS LANGLEY HERTFORDSHIRE HERTFORDSHIRE",
            "2 CORINATION ROAD KINGS LANGLEY HERTFORDSHIRE",
        ),
        (
            "FLAT 2 8 ORCHARD WAY MILTON KEYNES MILTON KEYNES",
            "FLAT 2 8 ORCHARD WAY MILTON KEYNES",
        ),
        (
            "9 SOUTHVIEW ROAD SOUTHWICK LONDON",
            "9 SOUTHVIEW ROAD SOUTHWICK LONDON",
        ),
        (
            "1 LONDON ROAD LONDON",
            "1 LONDON ROAD LONDON",
        ),
    ]

    input_relation = connection.sql(
        "SELECT * FROM (VALUES "
        + ",".join(f"('{address}')" for address, _ in test_cases)
        + ") AS t(clean_full_address)"
    )

    result = _run_single_stage(_remove_duplicate_end_tokens, input_relation, connection)
    rows = result.fetchall()

    for (address, expected), row in zip(test_cases, rows):
        assert row[0] == expected, (
            f"Address '{address}' expected '{expected}' but got '{row[0]}'"
        )


def test_supplied_postcode_does_not_strip_postcode_like_floor_tokens():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            ('a', 'FLAT D1 2ND FLR EXAMPLE HOUSE LONDON', 'SE1 2AB', '1'),
            ('b', 'UNIT Q3 2ND FLR EXAMPLE WORKS LONDON', 'SE1 2AB', '2'),
            ('c', 'FLAT A 3RD FLR EXAMPLE HOUSE LONDON', 'SE1 2AB', '3'),
            ('d', '10 DOWNING STREET SW1A 2AA', 'SW1A 2AA', '4'),
            ('e', '10 DOWNING STREET SW1A 2AA', NULL, '5')
        ) AS t(unique_id, address_concat, postcode, ukam_label)
        """
    )

    cleaned = prepare_data_for_matching(
        input_relation,
        con=connection,
        num_of_chunks=1,
        dataset_role="messy",
    )

    actual = (
        cleaned.project(
            """
            unique_id,
            postcode,
            clean_full_address
            """
        )
        .order("unique_id")
        .fetchall()
    )

    assert actual == [
        (
            "a",
            "SE1 2AB",
            "FLAT D 1 SECOND FLOOR EXAMPLE HOUSE LONDON",
        ),
        (
            "b",
            "SE1 2AB",
            "UNIT Q 3 SECOND FLOOR EXAMPLE WORKS LONDON",
        ),
        (
            "c",
            "SE1 2AB",
            "FLAT A THIRD FLOOR EXAMPLE HOUSE LONDON",
        ),
        ("d", "SW1A 2AA", "10 DOWNING STREET"),
        ("e", "SW1A 2AA", "10 DOWNING STREET"),
    ]


def test_prepare_data_progress_off_suppresses_stage_status_logs(caplog):
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT * FROM (VALUES
            ('1', '10 DOWNING STREET', 'SW1A 2AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    )

    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        cleaned = prepare_data_for_matching(
            input_relation,
            con=connection,
            show_progress="off",
        )

    assert cleaned.count("*").fetchall()[0][0] == 1
    stage_prefixes = ("Cleaning and preprocessing", "Applying term frequencies")
    assert not any(
        record.getMessage().startswith(stage_prefix)
        and (
            " records across " in record.getMessage()
            or " completed:" in record.getMessage()
        )
        for record in caplog.records
        for stage_prefix in stage_prefixes
    )


def test_parse_out_address_structure_premise_keeps_legacy_aliases():
    connection = duckdb.connect()
    input_relation = connection.sql(
        """
        SELECT 'PARKING SPACE 12 HIGH STREET' AS clean_full_address
        """
    )

    stage = _parse_out_address_structure_premise()
    result = _run_single_stage(
        _parse_out_address_structure_premise,
        input_relation,
        connection,
    )

    assert stage.name == "parse_out_address_structure_premise"
    assert result.project(
        "address_structure_premise_type, address_structure_premise_id, "
        "has_address_structure_premise, commercial_premise_type, "
        "commercial_premise_id, has_commercial_premise"
    ).fetchall() == [("PARKING SPACE", "12", True, "PARKING SPACE", "12", True)]


def test_parse_out_business_unit():
    """Test business unit parsing for commercial addresses.

    Business addresses often have unit identifiers (UNIT, SUITE, OFFICE, etc.)
    that distinguish different tenants within the same building.
    """
    connection = duckdb.connect()

    # Format: (input_address, business_unit_type, business_unit_id, has_business_unit)
    test_cases = [
        # UNIT patterns
        ("UNIT C 32 PARKHALL BUSINESS CENTRE 40 MARTELL ROAD", "UNIT", "C", True),
        ("UNIT F 32 PARKHALL BUSINESS CENTRE 40 MARTELL ROAD", "UNIT", "F", True),
        ("UNIT 5 ENTERPRISE PARK BIRMINGHAM", "UNIT", "5", True),
        ("UNIT 5A INDUSTRIAL ESTATE", "UNIT", "5A", True),
        ("UNIT A5 BUSINESS CENTRE", "UNIT", "A5", True),
        ("UNITS 1-3 WAREHOUSE COMPLEX", "UNIT", "1", True),  # Plural form
        # SUITE patterns
        ("SUITE 100 TOWER HOUSE", "SUITE", "100", True),
        ("SUITE A GROUND FLOOR OFFICE BUILDING", "SUITE", "A", True),
        ("SUITE 2B COMMERCIAL CENTRE", "SUITE", "2B", True),
        # OFFICE patterns
        ("OFFICE 5 RIVERSIDE BUSINESS PARK", "OFFICE", "5", True),
        ("OFFICE A FIRST FLOOR 20 HIGH STREET", "OFFICE", "A", True),
        # WORKSHOP patterns
        ("WORKSHOP 3 INDUSTRIAL UNITS", "WORKSHOP", "3", True),
        ("WORKSHOP B THE YARD", "WORKSHOP", "B", True),
        # WAREHOUSE patterns
        ("WAREHOUSE A LOGISTICS PARK", "WAREHOUSE", "A", True),
        ("WAREHOUSE 7 DISTRIBUTION CENTRE", "WAREHOUSE", "7", True),
        # STUDIO patterns (common for creative/media businesses)
        ("STUDIO 4 CREATIVE QUARTER", "STUDIO", "4", True),
        ("STUDIO B ARTS COMPLEX", "STUDIO", "B", True),
        # Non-business addresses (should not match)
        ("FLAT A 15 HIGH STREET", None, None, False),
        ("123 MAIN ROAD LONDON", None, None, False),
        ("THE COTTAGE VILLAGE LANE", None, None, False),
        # Edge cases
        ("UNIT UNKNOWN ADDRESS", None, None, False),  # UNIT without ID
        ("MY OFFICE IS HERE 10 STREET", None, None, False),  # OFFICE in wrong context
    ]

    input_relation = connection.sql(
        "SELECT * FROM (VALUES "
        + ",".join(f"('{address}', '{address}')" for address, _, _, _ in test_cases)
        + ") AS t(clean_full_address, original_address_concat)"
    )

    result = _run_single_stage(_parse_out_sub_premise, input_relation, connection)
    rows = result.fetchall()
    columns = result.columns
    type_idx = columns.index("business_unit_type")
    id_idx = columns.index("business_unit_id")
    indicator_idx = columns.index("has_business_unit")

    for (address, expected_type, expected_id, expected_indicator), row in zip(
        test_cases, rows
    ):
        assert row[type_idx] == expected_type, (
            f"Address '{address}' expected type '{expected_type}' "
            f"but got '{row[type_idx]}'"
        )
        id_error = "Address '{}' expected id '{}' but got '{}'".format(
            address,
            expected_id,
            row[id_idx],
        )
        assert row[id_idx] == expected_id, id_error
        assert row[indicator_idx] == expected_indicator, (
            f"Address '{address}' expected has_business_unit={expected_indicator} "
            f"but got {row[indicator_idx]}"
        )
