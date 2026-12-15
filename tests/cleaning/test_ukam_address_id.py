from unittest.mock import patch

import pytest

import uk_address_matcher.cleaning.chunking_strategies as chunking_strategies
from uk_address_matcher import prepare_canonical_folder
from uk_address_matcher.cleaning.chunking_strategies import (
    clean_data_pre_term_frequencies,
)
from uk_address_matcher.cleaning.materialisation import _CanonicalIntermediates


def test_duplicate_records_get_unique_ukam_address_id(duck_con):
    # Create test data with:
    # - Two identical addresses but different unique_ids
    #   (should get different ukam_address_id)
    # - Two completely identical rows including unique_id
    #   (should still get a distinct row-level ukam_address_id)
    sql = """
    CREATE OR REPLACE TABLE test_data AS
    SELECT * FROM (VALUES
        ('1', '10 DOWNING STREET LONDON', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET LONDON', 'SW1A 2AA'),
        ('1', '10 DOWNING STREET LONDON', 'SW1A 2AA')
    ) AS t(unique_id, address_concat, postcode)
    """
    duck_con.execute(sql).fetchall()
    test_data = duck_con.table("test_data")

    # Clean the data (single chunk to isolate the ID generation logic)
    cleaned = clean_data_pre_term_frequencies(test_data, con=duck_con, num_of_chunks=1)

    # Check that ukam_address_id column exists
    assert "ukam_address_id" in cleaned.columns, (
        "ukam_address_id column should exist in cleaned data"
    )
    assert "__ukam_row_id" not in cleaned.columns

    # Get the ukam_address_id values
    result = duck_con.sql(
        "SELECT unique_id, ukam_address_id "
        "FROM cleaned ORDER BY unique_id, ukam_address_id"
    ).fetchall()

    assert len(result) == 3, "Expected 3 records in output"
    assert len(set(result)) == 3

    ukam_ids = [ukam_address_id for _, ukam_address_id in result]
    assert sorted(ukam_ids) == [1, 2, 3]
    assert all(isinstance(ukam_address_id, int) for ukam_address_id in ukam_ids)


def test_chunking_with_duplicates_across_chunk_boundaries(duck_con):
    """
    Test that identical records landing in different chunks still
    receive distinct ukam_address_id values.
    """
    # Create data where identical records will likely span chunk boundaries
    # Using 20 records with 4 chunks = 5 records per chunk
    sql = """
    CREATE OR REPLACE TABLE test_data AS
    SELECT * FROM (VALUES
        ('1', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('3', '10 DOWNING STREET', 'SW1A 2AA'),
        ('4', '10 DOWNING STREET', 'SW1A 2AA'),
        ('5', '10 DOWNING STREET', 'SW1A 2AA'),
        ('6', '10 DOWNING STREET', 'SW1A 2AA'),
        ('7', '10 DOWNING STREET', 'SW1A 2AA'),
        ('8', '10 DOWNING STREET', 'SW1A 2AA'),
        ('9', '10 DOWNING STREET', 'SW1A 2AA'),
        ('1', '10 DOWNING STREET', 'SW1A 2AA'),
        ('1', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('2', '10 DOWNING STREET', 'SW1A 2AA'),
        ('19', '10 DOWNING STREET', 'SW1A 2AA'),
        ('20', '10 DOWNING STREET', 'SW1A 2AA')
    ) AS t(unique_id, address_concat, postcode)
    """
    duck_con.execute(sql).fetchall()
    test_data = duck_con.table("test_data")

    # Process with 4 chunks (5 records each)
    cleaned = clean_data_pre_term_frequencies(test_data, con=duck_con, num_of_chunks=4)

    nonempty_chunks = duck_con.execute(
        """
        SELECT COUNT(DISTINCT CAST(abs(hash(address_concat)) % 4 AS INTEGER))
        FROM test_data
        """
    ).fetchall()[0][0]
    assert nonempty_chunks == 1

    # Get all ukam_address_id values
    result = cleaned.select("ukam_address_id").fetchall()
    ukam_ids = [row[0] for row in result]

    assert len(ukam_ids) == 20, f"Expected 20 records in output, got {len(ukam_ids)}"

    # All 20 identical records should have unique ukam_address_ids
    assert len(set(ukam_ids)) == 20, (
        f"All ukam_address_id values should be unique across chunks. "
        f"Got {len(set(ukam_ids))} unique values for 20 identical records."
    )

    assert sorted(ukam_ids) == list(range(1, 21))
    assert all(ukam_address_id is not None for ukam_address_id in ukam_ids)
    assert all(isinstance(ukam_address_id, int) for ukam_address_id in ukam_ids)
    assert (
        duck_con.execute("DESCRIBE SELECT ukam_address_id FROM cleaned").fetchall()[0][1]
        == "INTEGER"
    )


def test_existing_ukam_address_id_is_replaced_with_fresh_integer(duck_con):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT * FROM (VALUES
            ('1', '10 DOWNING STREET', 'SW1A 2AA', 101::BIGINT),
            ('2', '11 DOWNING STREET', 'SW1A 2AA', 102::BIGINT)
        ) AS t(unique_id, address_concat, postcode, ukam_address_id)
        """
    ).fetchall()

    cleaned = clean_data_pre_term_frequencies(
        duck_con.table("test_data"),
        con=duck_con,
        num_of_chunks=2,
    )

    result = duck_con.sql("SELECT ukam_address_id FROM cleaned").fetchall()

    assert sorted(row[0] for row in result) == [1, 2]
    assert cleaned.columns.count("ukam_address_id") == 1


def test_ids_are_unique_and_contiguous(duck_con):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT * FROM (VALUES
            ('2', '1 DOWNING STREET LONDON', 'SW1A 2AA'),
            ('1', '99 DOWNING STREET LONDON', 'SW1A 2AA'),
            ('3', '1 HIGH STREET OXFORD', 'OX1 1AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    ).fetchall()

    cleaned = clean_data_pre_term_frequencies(
        duck_con.table("test_data"),
        con=duck_con,
        num_of_chunks=1,
    )

    ids = [row[0] for row in cleaned.select("ukam_address_id").fetchall()]

    assert sorted(ids) == [1, 2, 3]
    assert len(set(ids)) == len(ids)
    assert all(identifier is not None for identifier in ids)
    assert (
        duck_con.execute("DESCRIBE SELECT ukam_address_id FROM cleaned").fetchall()[0][1]
        == "INTEGER"
    )


def test_multi_chunk_id_association_matches_legacy_chunk_order(duck_con):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT
            CAST(address_number AS VARCHAR) AS unique_id,
            CONCAT(CAST(address_number AS VARCHAR), ' HIGH STREET LONDON')
                AS address_concat,
            'SW1A 2AA' AS postcode
        FROM range(32) AS addresses(address_number)
        """
    ).fetchall()
    num_chunks = 4
    duck_con.execute(
        f"""
        CREATE OR REPLACE TABLE legacy_chunked AS
        SELECT
            *,
            CAST(abs(hash(address_concat)) % {num_chunks} AS INTEGER) AS chunk_index
        FROM test_data
        """
    ).fetchall()

    legacy_unique_ids = []
    for chunk_index in range(num_chunks):
        legacy_unique_ids.extend(
            row[0]
            for row in duck_con.execute(
                f"""
                SELECT unique_id
                FROM legacy_chunked
                WHERE chunk_index = {chunk_index}
                """
            ).fetchall()
        )

    cleaned = clean_data_pre_term_frequencies(
        duck_con.table("test_data"),
        con=duck_con,
        num_of_chunks=num_chunks,
    )

    expected = [
        (identifier, unique_id)
        for identifier, unique_id in enumerate(legacy_unique_ids, start=1)
    ]
    assert cleaned.select("ukam_address_id, unique_id").fetchall() == expected


def test_multi_chunk_physical_scan_has_ascending_ids(duck_con):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT
            CAST(address_number AS VARCHAR) AS unique_id,
            CONCAT(CAST(address_number AS VARCHAR), ' HIGH STREET LONDON')
                AS address_concat,
            'SW1A 2AA' AS postcode
        FROM range(32) AS addresses(address_number)
        """
    ).fetchall()

    cleaned = clean_data_pre_term_frequencies(
        duck_con.table("test_data"),
        con=duck_con,
        num_of_chunks=4,
    )

    out_of_order_count = duck_con.execute(
        f"""
        WITH scanned AS (
            SELECT
                ukam_address_id,
                LAG(ukam_address_id) OVER () AS previous_id
            FROM ({cleaned.sql_query()}) AS cleaned
        )
        SELECT COUNT(*)
        FROM scanned
        WHERE previous_id IS NOT NULL
          AND ukam_address_id <= previous_id
        """
    ).fetchall()[0][0]

    assert out_of_order_count == 0


def test_chunk_cleaning_failure_drops_materialised_chunks(duck_con):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT
            CAST(address_number AS VARCHAR) AS unique_id,
            CONCAT(CAST(address_number AS VARCHAR), ' HIGH STREET LONDON')
                AS address_concat,
            'SW1A 2AA' AS postcode
        FROM range(64) AS addresses(address_number)
        """
    ).fetchall()
    assert (
        duck_con.execute(
            """
            SELECT COUNT(DISTINCT CAST(abs(hash(address_concat)) % 4 AS INTEGER))
            FROM test_data
            """
        ).fetchall()[0][0]
        > 1
    )

    original_clean = chunking_strategies._clean_data_pre_term_frequencies
    call_count = 0

    def fail_on_second_chunk(address_table, con, *, debug_options=None):
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            raise RuntimeError("forced chunk cleaning failure")
        return original_clean(address_table, con, debug_options=debug_options)

    with patch(
        "uk_address_matcher.cleaning.chunking_strategies._clean_data_pre_term_frequencies",
        side_effect=fail_on_second_chunk,
    ):
        with pytest.raises(RuntimeError, match="forced chunk cleaning failure"):
            clean_data_pre_term_frequencies(
                duck_con.table("test_data"),
                con=duck_con,
                num_of_chunks=4,
            )

    table_names = [name for (name,) in duck_con.execute("SHOW TABLES").fetchall()]
    leaked_tables = [
        name
        for name in table_names
        if name.startswith(
            (
                "__ukam_chunk_input_",
                "__ukam_chunked_input_",
                "__ukam_cleaned_chunk_",
            )
        )
    ]
    assert not leaked_tables


def test_single_chunk_skips_hash_partition_materialisation(duck_con):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT * FROM (VALUES
            ('1', '10 DOWNING STREET LONDON', 'SW1A 2AA'),
            ('2', '11 DOWNING STREET LONDON', 'SW1A 2AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    ).fetchall()

    materialised_tables: list[tuple[str, str | None]] = []
    original_materialise = chunking_strategies._materialise_relation

    def spy_materialise(con, relation, table_name, **kwargs):
        materialised_tables.append((table_name, kwargs.get("partition_by")))
        return original_materialise(con, relation, table_name, **kwargs)

    with patch(
        "uk_address_matcher.cleaning.chunking_strategies._materialise_relation",
        side_effect=spy_materialise,
    ):
        cleaned = clean_data_pre_term_frequencies(
            duck_con.table("test_data"),
            con=duck_con,
            num_of_chunks=1,
        )

    assert not any(
        name.startswith("__ukam_chunked_input_") for name, _ in materialised_tables
    )
    assert all(partition_by is None for _, partition_by in materialised_tables)
    assert cleaned.select("ukam_address_id, unique_id").fetchall() == [
        (1, "1"),
        (2, "2"),
    ]


@pytest.mark.parametrize(
    ("num_chunks", "identical_addresses"),
    [(1, False), (4, False), (4, True)],
)
def test_parquet_storage_derives_ukam_address_id_without_chunk_staging(
    duck_con, num_chunks, identical_addresses
):
    address_expr = (
        "'10 DOWNING STREET LONDON'"
        if identical_addresses
        else (
            "CASE WHEN i < 10 THEN '10 DOWNING STREET LONDON' "
            "ELSE CONCAT(CAST(i AS VARCHAR), ' HIGH STREET LONDON') END"
        )
    )
    duck_con.execute(
        f"""
        CREATE OR REPLACE TABLE test_data AS
        SELECT
            CAST(i AS VARCHAR) AS unique_id,
            {address_expr} AS address_concat,
            'SW1A 2AA' AS postcode
        FROM range(32) AS addresses(i)
        """
    ).fetchall()

    legacy = clean_data_pre_term_frequencies(
        duck_con.table("test_data"),
        con=duck_con,
        num_of_chunks=num_chunks,
    )

    materialised_tables: list[str] = []
    original_materialise = chunking_strategies._materialise_relation

    def spy_materialise(con, relation, table_name, **kwargs):
        materialised_tables.append(table_name)
        return original_materialise(con, relation, table_name, **kwargs)

    owned_chunks: dict[str, int] = {}
    with _CanonicalIntermediates(duck_con) as storage:
        with patch(
            "uk_address_matcher.cleaning.chunking_strategies._materialise_relation",
            side_effect=spy_materialise,
        ):
            cleaned = clean_data_pre_term_frequencies(
                duck_con.table("test_data"),
                con=duck_con,
                num_of_chunks=num_chunks,
                _owned_chunks=owned_chunks,
                _storage=storage,
            )

        assert not any(
            name.startswith("__ukam_chunk_input_") for name in materialised_tables
        )
        assert cleaned.columns == legacy.columns
        assert cleaned.columns[:3] == [
            "unique_id",
            "original_address_concat",
            "ukam_address_id",
        ]
        assert (
            duck_con.execute(
                f"DESCRIBE SELECT ukam_address_id FROM ({cleaned.sql_query()})"
            ).fetchall()[0][1]
            == "INTEGER"
        )
        ids = [row[0] for row in cleaned.select("ukam_address_id").fetchall()]
        assert ids == list(range(1, 33))
        assert max(owned_chunks.values()) == 32


@pytest.mark.parametrize(
    ("add_debug_features", "expected_prefix"),
    [
        (False, ["unique_id", "ukam_address_id"]),
        (True, ["unique_id", "original_address_concat", "ukam_address_id"]),
    ],
)
def test_prepare_canonical_folder_preserves_address_id_column_order(
    duck_con, tmp_path, add_debug_features, expected_prefix
):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT * FROM (VALUES
            ('1', '10 DOWNING STREET LONDON', 'SW1A 2AA'),
            ('2', '11 DOWNING STREET LONDON', 'SW1A 2AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    ).fetchall()

    out_dir = tmp_path / f"canonical_{add_debug_features}"
    prepare_canonical_folder(
        duck_con.table("test_data"),
        out_dir,
        con=duck_con,
        cleaning_num_chunks=1,
        add_debug_features=add_debug_features,
    )
    rel = duck_con.read_parquet(str(out_dir / "ukam_canonical_addresses.parquet"))
    assert rel.columns[: len(expected_prefix)] == expected_prefix


def test_existing_file_row_number_column_falls_back_to_chunk_staging(duck_con):
    duck_con.execute(
        """
        CREATE OR REPLACE TABLE test_data AS
        SELECT * FROM (VALUES
            ('1', '10 DOWNING STREET LONDON', 'SW1A 2AA', 500),
            ('2', '11 DOWNING STREET LONDON', 'SW1A 2AA', 600)
        ) AS t(unique_id, address_concat, postcode, file_row_number)
        """
    ).fetchall()

    with _CanonicalIntermediates(duck_con) as storage:
        cleaned = clean_data_pre_term_frequencies(
            duck_con.table("test_data"),
            con=duck_con,
            num_of_chunks=1,
            _storage=storage,
        )
        rows = cleaned.select("unique_id, ukam_address_id, file_row_number").fetchall()

    assert rows == [("1", 1, 500), ("2", 2, 600)]


def test_canonical_intermediate_row_id_column_parquet_native_and_guards(duck_con):
    with _CanonicalIntermediates(duck_con) as storage:
        parquet_rel = storage.write(
            duck_con.sql("SELECT 'A' AS unique_id, 10 AS v UNION ALL SELECT 'B', 20"),
            "parquet_with_id",
            row_id_column=("ukam_address_id", 10),
        )
        assert parquet_rel.columns == ["unique_id", "ukam_address_id", "v"]
        assert str(parquet_rel.types[1]) == "INTEGER"
        assert parquet_rel.fetchall() == [("A", 11, 10), ("B", 12, 20)]

        no_uid_rel = storage.write(
            duck_con.sql("SELECT 10 AS v UNION ALL SELECT 20"),
            "no_uid_with_id",
            row_id_column=("ukam_address_id", 5),
        )
        assert no_uid_rel.columns == ["ukam_address_id", "v"]
        assert no_uid_rel.fetchall() == [(6, 10), (7, 20)]

        native_rel = storage.write(
            duck_con.sql(
                "SELECT 'A' AS unique_id, 1::HUGEINT AS v "
                "UNION ALL SELECT 'B', 2::HUGEINT"
            ),
            "native_with_id",
            row_id_column=("ukam_address_id", 10),
        )
        assert "native_with_id" in storage._native
        assert native_rel.columns == ["unique_id", "ukam_address_id", "v"]
        assert str(native_rel.types[1]) == "INTEGER"
        assert native_rel.fetchall() == [("A", 11, 1), ("B", 12, 2)]

        with pytest.raises(ValueError, match="single non-partitioned"):
            storage.write(
                duck_con.sql("SELECT 1 AS p"),
                "bad_part",
                partition_by="p",
                row_id_column=("ukam_address_id", 0),
            )
        with pytest.raises(ValueError, match="single non-partitioned"):
            storage.write(
                duck_con.sql("SELECT 'C' AS unique_id, 30 AS v"),
                "parquet_with_id",
                append=True,
                row_id_column=("ukam_address_id", 12),
            )
        with pytest.raises(ValueError, match="already exists"):
            storage.write(
                duck_con.sql("SELECT 1 AS ukam_address_id"),
                "dup_col",
                row_id_column=("ukam_address_id", 0),
            )
        with pytest.raises(ValueError, match="file_row_number"):
            storage.write(
                duck_con.sql("SELECT 1 AS File_Row_Number"),
                "reserved_col",
                row_id_column=("ukam_address_id", 0),
            )

    with pytest.raises(ValueError, match="requires Parquet intermediate storage"):
        chunking_strategies._materialise_relation(
            duck_con,
            duck_con.sql("SELECT 1 AS v"),
            "no_storage_with_id",
            row_id_column=("ukam_address_id", 0),
        )
