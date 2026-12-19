import json
import logging
import re
import tempfile
from pathlib import Path
from time import perf_counter
from unittest.mock import Mock

import duckdb
import pyarrow
import pytest
from splink import SettingsCreator

from uk_address_matcher import (
    AddressMatcher,
    ExactMatchStage,
    PeeledAddressStage,
    SplinkStage,
    UniqueTrigramStage,
    prepare_canonical_folder,
)
from uk_address_matcher.cleaning.pipelines import _register_inverted_index_table
from uk_address_matcher.linking_model.splink_model import (
    _get_production_model_settings,
)
from uk_address_matcher.post_linkage.match_result import MatchResult

CANONICAL_RECORDS = [
    {
        "unique_id": "C1",
        "address_concat": "1 high street london",
        "postcode": "SW1A 1AA",
    },
    {
        "unique_id": "C2",
        "address_concat": "2 low street manchester",
        "postcode": "M1 1AA",
    },
    {
        "unique_id": "C3",
        "address_concat": "3 middle road birmingham",
        "postcode": "B1 1AA",
    },
]

MESSY_RECORDS = [
    {
        "unique_id": "M1",
        "address_concat": "1 high street london",
        "postcode": "SW1A 1AA",
    },
    {
        "unique_id": "M2",
        "address_concat": "2 low st manchester",
        "postcode": "M1 1AA",
    },
]


def _make_addresses(con, records):
    return con.from_arrow(pyarrow.Table.from_pylist(records))


def _make_large_records(count: int, *, prefix: str) -> list[dict[str, str]]:
    return [
        {
            "unique_id": f"{prefix}{index}",
            "address_concat": f"{index} high street london",
            "postcode": "SW1A 1AA",
        }
        for index in range(count)
    ]


@pytest.fixture
def con():
    return duckdb.connect(database=":memory:")


@pytest.fixture
def canonical_data(con):
    return _make_addresses(con, CANONICAL_RECORDS)


@pytest.fixture
def messy_data(con):
    return _make_addresses(con, MESSY_RECORDS)


def test_match_with_default_stages(con, canonical_data, messy_data):
    """Default stages (ExactMatchStage + SplinkStage) should produce results."""
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
    )
    result = matcher.match()

    assert isinstance(result, MatchResult)
    assert isinstance(result.matches(), duckdb.DuckDBPyRelation)
    assert result.matches().count("*").fetchall()[0][0] > 0


def test_match_with_explicit_stages(con, canonical_data, messy_data):
    """Passing explicit stages should work identically."""
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    )
    result = matcher.match()

    assert isinstance(result, MatchResult)
    assert isinstance(result.matches(), duckdb.DuckDBPyRelation)
    assert result.matches().count("*").fetchall()[0][0] > 0


@pytest.mark.parametrize("prepared", [False, True])
def test_preschool_spelling_matches_on_both_sides(con, tmp_path, prepared):
    canonical: duckdb.DuckDBPyRelation | Path = _make_addresses(
        con,
        [
            {
                "unique_id": "C1",
                "address_concat": "Fable Pre School 18 Sample Road",
                "postcode": "ZZ1 1AA",
            },
        ],
    )
    if prepared:
        prepare_canonical_folder(canonical, output_folder=tmp_path, con=con)
        canonical = tmp_path

    cases = [
        ("Fable Preschool", "FABLE PRESCHOOL", "C1"),
        ("Fable Pre-School", "FABLE PRESCHOOL", "C1"),
        ("Fable pre -  school", "FABLE PRESCHOOL", "C1"),
        ("Fable Supre School", "FABLE SUPRE SCHOOL", None),
        ("Fable Pre Schools", "FABLE PRE SCHOOLS", None),
        ("Fable Pre, School", "FABLE PRE SCHOOL", "C1"),
    ]
    source = [
        {
            "unique_id": str(index),
            "address_concat": f"{name} 18 Sample Road",
            "postcode": "ZZ1 1AA",
        }
        for index, (name, _, _) in enumerate(cases)
    ]
    with AddressMatcher(
        canonical_addresses=canonical,
        addresses_to_match=source,
        con=con,
        stages=[ExactMatchStage()],
    ).match() as result:
        assert result.matches(all_columns=True).select(
            "address_id, original_address_concat, clean_full_address, "
            "canonical_address_id, clean_full_address_canonical"
        ).order("address_id").fetchall() == [
            (
                record["unique_id"],
                record["address_concat"],
                f"{cleaned} 18 SAMPLE ROAD",
                uprn,
                "FABLE PRESCHOOL 18 SAMPLE ROAD" if uprn else None,
            )
            for record, (_, cleaned, uprn) in zip(source, cases, strict=True)
        ]


@pytest.mark.parametrize("reference", ["raw", "prepared", "legacy"])
def test_source_locality_endings_use_canonical_district_or_global_fallback(
    con, tmp_path, reference
):
    canonical = _make_addresses(
        con,
        [
            {
                "unique_id": f"C{index}",
                "address_concat": f"{index} HIGH STREET CLUN PONTYCLUN",
                "postcode": "CF72 8AA",
            }
            for index in range(100)
        ],
    )
    if reference != "raw":
        prepare_canonical_folder(canonical, output_folder=tmp_path, con=con)
        if reference == "legacy":
            (tmp_path / "ukam_district_endings.parquet").unlink()
        canonical = tmp_path

    result = AddressMatcher(
        canonical_addresses=canonical,
        addresses_to_match=[
            {
                "unique_id": "district",
                "address_concat": "1 HIGH STREET CLUN PONTYCLUN",
                "postcode": "cf728aa",
            },
            *(
                {
                    "unique_id": row_id,
                    "address_concat": "86 BENLAND PETERBOROUGH",
                    "postcode": postcode,
                }
                for row_id, postcode in [
                    ("missing", None),
                    ("partial", "CF72"),
                    ("invalid", "NOT A POSTCODE"),
                    ("wrong", "N1 1AA"),
                    ("profiled", "CF72 8AA"),
                ]
            ),
        ],
        con=con,
        stages=[ExactMatchStage()],
    ).match()

    assert result.matches(all_columns=True).select(
        "address_id, locality_end_tokens, canonical_address_id"
    ).order("address_id").fetchall() == [
        ("district", [] if reference == "legacy" else ["CLUN", "PONTYCLUN"], "C1"),
        ("invalid", ["PETERBOROUGH"], None),
        ("missing", ["PETERBOROUGH"], None),
        ("partial", ["PETERBOROUGH"], None),
        ("profiled", [], None),
        ("wrong", [], None),
    ]


@pytest.mark.parametrize("matching_num_chunks", [3, 32])
def test_chunked_matching_preserves_all_rows(
    con, canonical_data, matching_num_chunks, caplog
):
    records = [
        {
            **CANONICAL_RECORDS[index % len(CANONICAL_RECORDS)],
            "unique_id": f"M{index}",
        }
        for index in range(12)
    ]
    records.extend(
        [
            {**records[0], "address_concat": "unknown address", "postcode": None},
            {**records[1]},
            {**records[2], "unique_id": None},
        ]
    )
    messy = _make_addresses(con, records)
    expected = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy,
        con=con,
        stages=[ExactMatchStage()],
    ).match()
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy,
        con=con,
        stages=[ExactMatchStage()],
        matching_num_chunks=matching_num_chunks,
    )

    with caplog.at_level(logging.INFO, logger="uk_address_matcher"):
        caplog.clear()
        actual = matcher.match()

    columns = "address_id, canonical_address_id, match_reason"
    assert actual.matches().count("*").fetchall()[0][0] == len(records)
    assert actual.matches().project(columns).order("ALL").fetchall() == (
        expected.matches().project(columns).order("ALL").fetchall()
    )
    summaries = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.INFO
        and record.getMessage().startswith("Chunk ")
        and "completed in" in record.getMessage()
    ]
    assert len(summaries) > 1
    assert "remaining" not in summaries[0] + summaries[-1]
    assert "100% complete" in summaries[-1]
    assert "Address matching started | 15 records" in caplog.text
    assert "Address matching completed | 15 records" in caplog.text
    assert "Matched: 14 | Unmatched: 1" in caplog.text
    assert "matching completed in" not in caplog.text
    assert caplog.text.count("Cleaning and preprocessing: 3 records") == 1
    actual.close()
    expected.close()


@pytest.mark.slow
@pytest.mark.parametrize("fail_on_second_chunk", [False, True])
def test_chunked_splink_reuses_and_cleans_canonical_cache(
    con, canonical_data, tmp_path, monkeypatch, fail_on_second_chunk
):
    from uk_address_matcher.linking_model import splink_model

    folder = tmp_path / "prepared"
    canonical_data = canonical_data.select(
        "*, 123456789012345678901234567890::HUGEINT AS cached_number, "
        "'canonical'::ENUM('canonical', 'messy') AS cached_enum"
    )
    prepare_canonical_folder(
        canonical_data, output_folder=folder, con=con, show_progress="off"
    )
    records = [
        {**MESSY_RECORDS[index % len(MESSY_RECORDS)], "unique_id": f"M{index}"}
        for index in range(12)
    ]
    settings = _get_production_model_settings().create_settings_dict("duckdb")
    settings["additional_columns_to_retain"].extend(["cached_number", "cached_enum"])
    matcher = AddressMatcher(
        folder,
        _make_addresses(con, records).select(
            "*, NULL::HUGEINT AS cached_number, "
            "NULL::ENUM('canonical', 'messy') AS cached_enum"
        ),
        con=con,
        stages=[
            SplinkStage(
                custom_splink_settings=SettingsCreator.from_path_or_dict(settings)
            )
        ],
        show_progress="off",
    )
    original_register_index = matcher._register_inverted_index

    def register_index(index):
        original_register_index(index)
        assert con.sql(
            "SELECT count(*) FROM duckdb_tables() WHERE table_name = ?",
            params=[matcher._inverted_index_table_name],
        ).fetchall() == [(int(matcher.matching_num_chunks == 1),)]

    monkeypatch.setattr(matcher, "_register_inverted_index", register_index)
    expected = None if fail_on_second_chunk else matcher.match()
    cached_files = []
    original_get_linker = splink_model._get_linker

    def get_linker(*args, **kwargs):
        assert (
            con.sql(
                "SELECT 1 FROM duckdb_tables() "
                "WHERE table_name IN (?, '__ukam_inverted_index')",
                params=[matcher._inverted_index_table_name],
            ).fetchall()
            == []
        )
        kwargs["df_addresses_to_search_within"] = kwargs[
            "df_addresses_to_search_within"
        ].select("* REPLACE (123456789012345678901234567890::HUGEINT AS cached_number)")
        linker = original_get_linker(*args, **kwargs)
        path = Path(kwargs["canonical_cache_path"])
        cached_files.append((path, path.stat().st_mtime_ns))
        assert "local_key_index" not in con.read_parquet(str(path)).columns
        canonical_frame = next(
            frame
            for frame in linker._input_tables_dict.values()
            if frame.dataset_display_name == "c_"
        )
        assert canonical_frame.as_duckdbpyrelation().select(
            "cached_number, cached_enum"
        ).fetchall() == [(123456789012345678901234567890, "canonical")] * len(
            CANONICAL_RECORDS
        )
        if fail_on_second_chunk and len(cached_files) == 2:
            raise RuntimeError("stop on second chunk")
        return linker

    monkeypatch.setattr(splink_model, "_get_linker", get_linker)
    matcher.matching_num_chunks = 3
    if expected is None:
        with pytest.raises(RuntimeError, match="stop on second chunk"):
            matcher.match()
    else:
        with expected, matcher.match() as actual:
            stable_columns = "* EXCLUDE (ukam_address_id, canonical_ukam_address_id)"
            assert actual.matches().select(stable_columns).order("ALL").fetchall() == (
                expected.matches().select(stable_columns).order("ALL").fetchall()
            )
    assert len(cached_files) > 1
    assert len(set(cached_files)) == 1
    assert all(not path.exists() for path, _ in cached_files)
    assert all(not path.parent.exists() for path, _ in cached_files)
    assert matcher.stages[0]._canonical_cache_path is None
    assert (
        con.sql(
            "SELECT view_name FROM duckdb_views() "
            "WHERE starts_with(view_name, '__ukam__inverted_index_')"
        ).fetchall()
        == []
    )


def test_chunked_canonical_count_refreshes_between_matches(con, canonical_data):
    canonical_data.create("canonical_count_source")
    records = [{**CANONICAL_RECORDS[0], "unique_id": f"M{index}"} for index in range(12)]
    matcher = AddressMatcher(
        con.table("canonical_count_source"),
        _make_addresses(con, records),
        con=con,
        stages=[ExactMatchStage()],
        cleaning_num_chunks=1,
        matching_num_chunks=3,
        show_progress="off",
    )

    for expected_count in (3, 4):
        if expected_count == 4:
            con.execute(
                "INSERT INTO canonical_count_source VALUES "
                "('C4', '99 FICTIONAL TEST ROAD', 'SW1A 1AA')"
            )
        result = matcher.match()
        assert matcher._canonical_count == expected_count
        assert result.matches().select("canonical_address_id").fetchall() == [
            ("C1",)
        ] * len(records)
        result.close()


@pytest.mark.slow
def test_chunked_matching_with_prepared_canonical(con, canonical_data, tmp_path):
    folder = tmp_path / "prepared"
    prepare_canonical_folder(
        canonical_data, output_folder=folder, con=con, show_progress="off"
    )
    messy = _make_addresses(con, MESSY_RECORDS).select(
        "*, unique_id AS source_id, "
        "123456789012345678901234567890::HUGEINT AS source_number"
    )
    matcher = AddressMatcher(
        folder, messy, con=con, show_progress="off", matching_num_chunks=1
    )
    expected = matcher.match()
    matcher.matching_num_chunks = 32
    actual = matcher.match()
    output_directory = Path(actual._temporary_directory.name)
    assert len(list(output_directory.glob("*.parquet"))) == 2
    assert str(output_directory) in actual._relation.sql_query()

    assert actual.matches().order("address_id").fetchall() == (
        expected.matches().order("address_id").fetchall()
    )
    assert actual.join_input_columns(
        canonical=[{"input_column": "unique_id", "alias": "canonical_id"}],
        messy=["source_id"],
    ).select("address_id, canonical_id, source_id").order("address_id").fetchall() == [
        ("M1", "C1", "M1"),
        ("M2", "C2", "M2"),
    ]
    assert (
        actual.join_input_columns(messy=["source_number"])
        .select("source_number")
        .fetchall()
        == [(123456789012345678901234567890,)] * 2
    )
    assert sum(row["matched_this_stage"] for row in actual._stage_diagnostics) == 2
    actual.close()
    actual.close()
    assert not output_directory.exists()
    assert expected.matches().count("*").fetchall()[0][0] == 2
    expected.close()
    assert canonical_data.count("*").fetchall()[0][0] == len(CANONICAL_RECORDS)


@pytest.mark.parametrize("matching_num_chunks", [1, 3])
def test_chunked_matching_rejects_empty_input(con, canonical_data, matching_num_chunks):
    matcher = AddressMatcher(
        canonical_data,
        _make_addresses(con, MESSY_RECORDS).limit(0),
        con=con,
        stages=[ExactMatchStage()],
        matching_num_chunks=matching_num_chunks,
        show_progress="off",
    )
    with pytest.raises(ValueError, match="no records"):
        matcher.match()


@pytest.mark.parametrize(
    "value, error", [(0, ValueError), (-1, ValueError), (1.5, TypeError)]
)
def test_matching_num_chunks_requires_positive_integer(
    con, canonical_data, messy_data, value, error
):
    with pytest.raises(error, match="matching_num_chunks"):
        AddressMatcher(canonical_data, messy_data, con=con, matching_num_chunks=value)


@pytest.mark.slow
def test_match_5000_rows_with_repeated_external_ids(
    con, canonical_data, tmp_path, record_property
):
    canonical_folder = tmp_path / "canonical"
    prepare_canonical_folder(
        canonical_data,
        con=con,
        output_folder=canonical_folder,
        show_progress="off",
    )
    records = [
        {**MESSY_RECORDS[index % len(MESSY_RECORDS)], "unique_id": str(index)}
        for index in range(5_000)
    ]
    source_path = tmp_path / "messy.csv"
    input_rows = _make_addresses(con, records)
    timings = {}

    for repeated_ids in (False, True):
        source = input_rows
        if repeated_ids:
            source = source.select("* REPLACE ('repeated' AS unique_id)")
        source.write_csv(str(source_path))
        source = con.read_csv(str(source_path), all_varchar=True)
        started = perf_counter()
        result = AddressMatcher(
            canonical_addresses=canonical_folder,
            addresses_to_match=source,
            con=con,
            cleaning_num_chunks=1,
            stages=[ExactMatchStage(), SplinkStage()],
            show_progress="off",
        ).match()
        try:
            counts = (
                result.matches(all_columns=True)
                .aggregate("""
                COUNT(*),
                COUNT(DISTINCT ukam_address_id),
                COUNT(DISTINCT address_id),
                COUNT(*) FILTER (
                    WHERE canonical_address_id = CASE
                        WHEN postcode = 'SW1A 1AA' THEN 'C1'
                        ELSE 'C2'
                    END
                )
            """)
                .fetchall()[0]
            )
            assert counts == (5_000, 5_000, 1 if repeated_ids else 5_000, 5_000)
            elapsed = perf_counter() - started
            case = "repeated_ids" if repeated_ids else "distinct_ids"
            timings[case] = elapsed
            record_property(f"{case}_seconds", elapsed)
            logging.getLogger(__name__).info("5000-row %s: %.3fs", case, elapsed)
        finally:
            result.close()

    runtime_ratio = timings["repeated_ids"] / timings["distinct_ids"]
    record_property("repeated_to_distinct_runtime_ratio", runtime_ratio)
    assert runtime_ratio < 5, f"Repeated IDs were {runtime_ratio:.2f}x slower"


def test_stage_timing_logs_at_debug_level(con, canonical_data, messy_data, caplog):
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    )

    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        matcher.match()

    debug_messages = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.DEBUG
    ]
    timing_messages = [
        message for message in debug_messages if message.startswith("Stage '")
    ]

    assert timing_messages, "Expected at least one stage timing debug message"
    assert any(
        re.fullmatch(r"Stage '.+' completed in \d+m \d{2}s\.", message)
        for message in timing_messages
    )


def test_match_with_relations_from_different_connection(con):
    source_con = duckdb.connect(database=":memory:")
    canonical_data = _make_addresses(source_con, CANONICAL_RECORDS)
    messy_data = _make_addresses(source_con, MESSY_RECORDS)

    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    )

    result = matcher.match()

    assert isinstance(result, MatchResult)
    assert result.matches().count("*").fetchall()[0][0] > 0


def test_match_result_has_expected_columns(con, canonical_data, messy_data):
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    )
    result = matcher.match()
    cols = result.matches().columns

    assert "address_id" in cols
    assert "match_reason" in cols
    assert "postcode" in cols
    assert "postcode_canonical" in cols


@pytest.fixture
def enrichment_result(con):
    matches = con.sql("""
        SELECT * FROM (VALUES
            ('M1', 1, 101, 'exact', 'SW1A 1AA'),
            ('M1', 3, 102, 'exact', 'SW1A 1AA'),
            ('M2', 2, NULL, NULL, 'M1 1AA')
        ) AS t(unique_id, ukam_address_id, canonical_ukam_address_id,
            match_reason, postcode)
    """)
    canonical = con.sql("""
        SELECT * FROM (VALUES (101, 'C1', 'RD', 7), (102, 'C1', 'CO', 8))
            AS t(ukam_address_id, unique_id, classificationcode, customer_id)
    """)
    messy = con.sql("""
        SELECT * FROM (VALUES (1, 'one', 11), (2, 'two', 12), (3, 'three', 13))
            AS t(ukam_address_id, postcode, customer_id)
    """)
    return MatchResult(
        matches,
        con=con,
        _canonical_relation=canonical,
        _messy_relation=messy,
    )


def test_public_matches_filter_and_identifiers(enrichment_result):
    relation = enrichment_result._relation.project(
        "*, CASE WHEN canonical_ukam_address_id IS NOT NULL THEN 'C1' END "
        "AS resolved_canonical_id, 'source metadata' AS address_id, "
        "'other metadata' AS canonical_address_id"
    )
    result = MatchResult(relation, con=enrichment_result.con)
    metrics = result.match_metrics().fetchall()
    for all_columns in (False, True):
        rows = result.matches(all_columns=all_columns)
        assert "unique_id" not in rows.columns
        assert "resolved_canonical_id" not in rows.columns
        assert len(rows.columns) == len(set(rows.columns))
        assert rows.select(
            "address_id, ukam_address_id, canonical_address_id, canonical_ukam_address_id"
        ).order("ukam_address_id").fetchall() == [
            ("M1", 1, "C1", 101),
            ("M2", 2, None, None),
            ("M1", 3, "C1", 102),
        ]
        assert result.matches(all_columns=all_columns, include_unmatched=False).select(
            "ukam_address_id"
        ).order("ukam_address_id").fetchall() == [(1,), (3,)]
    assert (result.matches().count("*").limit(1).fetchall())[0] == (3,)
    assert result.match_metrics().fetchall() == metrics


def test_join_input_columns_mixed_selections_aliases_and_unmatched_rows(
    enrichment_result,
):
    result = enrichment_result
    enriched = result.join_input_columns(
        canonical=[
            "classificationcode",
            {"input_column": "customer_id", "alias": "canonical_customer_id"},
        ],
        messy=["customer_id", {"input_column": "postcode", "alias": "messy_postcode"}],
    )
    assert isinstance(enriched, duckdb.DuckDBPyRelation)
    assert enriched.columns == result.matches().columns + [
        "classificationcode",
        "canonical_customer_id",
        "customer_id",
        "messy_postcode",
    ]
    assert enriched.order("customer_id").fetchall() == [
        ("M1", 1, "SW1A 1AA", 101, "exact", "RD", 7, 11, "one"),
        ("M2", 2, "M1 1AA", None, None, None, None, 12, "two"),
        ("M1", 3, "SW1A 1AA", 102, "exact", "CO", 8, 13, "three"),
    ]
    assert result.matches().columns == [
        "address_id",
        "ukam_address_id",
        "postcode",
        "canonical_ukam_address_id",
        "match_reason",
    ]


def test_join_input_columns_reports_all_output_collisions(enrichment_result):
    with pytest.raises(ValueError) as error:
        enrichment_result.join_input_columns(
            canonical=["classificationcode", "classificationcode", "customer_id"],
            messy=[
                "customer_id",
                {"input_column": "postcode", "alias": "POSTCODE"},
            ],
        )
    message = str(error.value)
    assert "postcode: matches.postcode" in message
    assert "customer_id: canonical.customer_id" in message
    assert "messy.customer_id" in message
    assert "classificationcode: canonical.classificationcode" in message
    assert "messy.postcode AS POSTCODE" in message


@pytest.mark.parametrize(
    "selection, exception",
    [
        ({"postcode": "alias"}, TypeError),
        ([{}], ValueError),
        ([{"input_column": 1, "alias": "other"}], TypeError),
        ([{"input_column": "postcode", "alias": ""}], ValueError),
    ],
)
def test_join_input_columns_rejects_invalid_selectors(
    enrichment_result, selection, exception
):
    with pytest.raises(exception, match=r"canonical(?:\[0\])?"):
        enrichment_result.join_input_columns(canonical=selection)


def test_join_input_columns_requires_a_selection(enrichment_result):
    with pytest.raises(ValueError, match="No input columns were selected"):
        enrichment_result.join_input_columns()


def test_join_input_columns_quotes_identifiers_and_preserves_types(enrichment_result):
    result = enrichment_result
    result._canonical_relation = result._canonical_relation.select(
        '*, 42::INTEGER AS "floor ""number", 1.25::DECIMAL(4, 2) AS "select"'
    )
    enriched = result.join_input_columns(
        canonical=[
            {"input_column": 'floor "number', "alias": 'chosen "floor'},
            {"input_column": "select", "alias": "group"},
            {"input_column": "CLASSIFICATIONCODE", "alias": "Code"},
        ],
    )
    selected = enriched.select('"chosen ""floor", "group", "Code"').order(
        '"chosen ""floor" NULLS LAST, "Code"'
    )
    assert [str(data_type) for data_type in selected.types] == [
        "INTEGER",
        "DECIMAL(4,2)",
        "VARCHAR",
    ]
    assert selected.fetchall() == [(42, 1.25, "CO"), (42, 1.25, "RD"), (None, None, None)]


def test_join_input_columns_prepared_canonical_uses_supplied_dataset(
    con, canonical_data, tmp_path
):
    folder = tmp_path / "prepared"
    prepare_canonical_folder(
        canonical_data, output_folder=folder, con=con, show_progress="off"
    )
    result = AddressMatcher(
        folder,
        _make_addresses(con, MESSY_RECORDS[:1]),
        con=con,
        stages=[ExactMatchStage()],
        show_progress="off",
    ).match()
    assert result.join_input_columns(
        canonical=[{"input_column": "unique_id", "alias": "source_canonical_id"}]
    ).select("address_id, source_canonical_id").fetchall() == [("M1", "C1")]
    with pytest.raises(duckdb.BinderException, match="unavailable_upstream"):
        result.join_input_columns(canonical=["unavailable_upstream"])


@pytest.mark.parametrize("matching_num_chunks", [1, 3])
def test_join_input_columns_lifetime_is_scoped_to_each_result(
    con, canonical_data, messy_data, matching_num_chunks
):
    matcher = AddressMatcher(
        canonical_data.select("*, 'RD' AS classificationcode"),
        messy_data.select("*, 11 AS customer_id"),
        con=con,
        stages=[ExactMatchStage()],
        show_progress="off",
        matching_num_chunks=matching_num_chunks,
    )
    canonical = ["classificationcode"]
    first = matcher.match()
    first_relation = first.join_input_columns(canonical=canonical, messy=["customer_id"])
    first_rows = first_relation.order("address_id").fetchall()
    second = matcher.match()
    assert first._canonical_relation is not second._canonical_relation
    assert first_relation.order("address_id").fetchall() == first_rows
    first.close()
    first.close()
    assert (
        second.join_input_columns(canonical=canonical, messy=["customer_id"])
        .order("address_id")
        .fetchall()
        == first_rows
    )
    second.close()
    assert canonical_data.count("*").fetchall()[0][0] == 3
    assert messy_data.count("*").fetchall()[0][0] == 2


@pytest.mark.slow
def test_lean_and_debug_prepared_canonical_matching_is_identical(
    con, canonical_data, messy_data, tmp_path
):
    lean_folder = tmp_path / "lean"
    debug_folder = tmp_path / "debug"
    prepare_canonical_folder(
        canonical_data,
        output_folder=lean_folder,
        con=con,
        overwrite=True,
    )
    prepare_canonical_folder(
        canonical_data,
        output_folder=debug_folder,
        con=con,
        add_debug_features=True,
        overwrite=True,
    )

    results = []
    for canonical_folder in (lean_folder, debug_folder):
        variant_con = duckdb.connect(database=":memory:")
        try:
            variant_messy_data = _make_addresses(variant_con, MESSY_RECORDS)
            result = AddressMatcher(
                canonical_addresses=canonical_folder,
                addresses_to_match=variant_messy_data,
                con=variant_con,
            ).match()
            all_matches = result.matches(all_columns=True)
            results.append(
                (
                    set(all_matches.columns),
                    all_matches.select(
                        "address_id, canonical_address_id, "
                        "canonical_ukam_address_id, match_reason, match_weight, "
                        "distinguishability"
                    )
                    .order("address_id")
                    .fetchall(),
                )
            )
        finally:
            variant_con.close()

    lean_columns, lean_rows = results[0]
    debug_columns, debug_rows = results[1]

    assert lean_rows == debug_rows
    assert {"original_address_concat", "clean_full_address_canonical"} <= lean_columns
    assert "original_address_concat_canonical" not in lean_columns
    assert {
        "original_address_concat",
        "clean_full_address_canonical",
        "original_address_concat_canonical",
    } <= debug_columns


def test_lean_splink_inspection_uses_clean_canonical_address(
    con, canonical_data, messy_data, tmp_path
):
    prepared_folder = tmp_path / "lean"
    prepare_canonical_folder(
        canonical_data,
        output_folder=prepared_folder,
        con=con,
        overwrite=True,
    )

    result = AddressMatcher(
        canonical_addresses=prepared_folder,
        addresses_to_match=messy_data,
        con=con,
    ).match()

    candidates = result._splink_results_for_messy_id("M2")

    assert "original_address_canonical" in candidates.columns
    assert candidates.fetchall()[0][3] == "2 LOW STREET MANCHESTER"


def test_legacy_prepared_canonical_keeps_canonical_raw_result_column(
    con, canonical_data, messy_data, tmp_path
):
    prepared_folder = tmp_path / "legacy"
    prepare_canonical_folder(
        canonical_data,
        output_folder=prepared_folder,
        con=con,
        add_debug_features=True,
        overwrite=True,
    )

    canonical_path = prepared_folder / "ukam_canonical_addresses.parquet"
    legacy_path = prepared_folder / "ukam_canonical_addresses.legacy.parquet"
    con.execute(
        f"""
        COPY (
                SELECT * EXCLUDE (clean_full_address_tokens),
                    array_to_string(clean_full_address_tokens, ' ')
                        AS clean_full_address,
                    []::VARCHAR[] AS very_unusual_tokens_arr
            FROM read_parquet('{canonical_path}')
        ) TO '{legacy_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    ).fetchall()
    canonical_path.unlink()
    legacy_path.rename(canonical_path)

    manifest_path = prepared_folder / "ukam_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest.pop("preparation_options")
    manifest_path.write_text(json.dumps(manifest))

    result = AddressMatcher(
        canonical_addresses=prepared_folder,
        addresses_to_match=messy_data,
        con=con,
    ).match()

    assert "original_address_concat_canonical" in result.matches().columns
    assert (
        result.matches()
        .filter("address_id = 'M2'")
        .select("original_address_concat_canonical")
        .fetchall()[0][0]
        == "2 low street manchester"
    )
    assert "original_address_concat_canonical" in result.matches(all_columns=True).columns


def test_v1_2_0_prepared_canonical_matches(con):
    prepared_folder = Path(__file__).parent / "data" / "ukam_prepared_canonical"
    messy_data = (
        con.read_parquet(str(prepared_folder / "ukam_canonical_addresses.parquet"))
        .limit(1)
        .select("unique_id, original_address_concat AS address_concat, postcode")
    )

    with pytest.warns(UserWarning, match="v1.2.0"):
        result = AddressMatcher(
            canonical_addresses=prepared_folder,
            addresses_to_match=messy_data,
            con=con,
            stages=[
                ExactMatchStage(),
                PeeledAddressStage(),
                SplinkStage(
                    minimum_match_weight=12,
                    retain_intermediate_calculation_columns=True,
                ),
            ],
        ).match()

    assert (result.matches().count("*").limit(1).fetchall())[0] == (1,)
    assert (
        result.matches()
        .filter("canonical_address_id IS NOT NULL")
        .count("*")
        .limit(1)
        .fetchall()
    )[0] == (1,)


def test_prepared_canonical_without_numeric_range_still_matches(
    con, canonical_data, messy_data, tmp_path
):
    prepared_folder = tmp_path / "without_numeric_range"
    prepare_canonical_folder(
        canonical_data,
        output_folder=prepared_folder,
        con=con,
        overwrite=True,
    )

    canonical_path = prepared_folder / "ukam_canonical_addresses.parquet"
    without_range_path = (
        prepared_folder / "ukam_canonical_addresses.without_range.parquet"
    )
    con.execute(
        f"""
        COPY (
            SELECT * EXCLUDE (
                numeric_range
            )
            FROM read_parquet('{canonical_path}')
        ) TO '{without_range_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    ).fetchall()
    canonical_path.unlink()
    without_range_path.rename(canonical_path)

    result = AddressMatcher(
        canonical_addresses=prepared_folder,
        addresses_to_match=messy_data,
        con=con,
        stages=[SplinkStage()],
        show_progress=False,
    ).match()

    assert result.matches().count("*").fetchall()[0][0] > 0


def test_inferred_road_scoring_without_road_catalogue_still_matches(
    con, canonical_data, messy_data, tmp_path, caplog
):
    prepared_folder = tmp_path / "without_inferred_road"
    prepare_canonical_folder(
        canonical_data,
        output_folder=prepared_folder,
        con=con,
        overwrite=True,
    )

    canonical_path = prepared_folder / "ukam_canonical_addresses.parquet"
    without_road_path = prepared_folder / "ukam_canonical_addresses.without_road.parquet"
    con.execute(
        f"""
        COPY (
            SELECT * EXCLUDE (road_1_norm)
            FROM read_parquet('{canonical_path}')
        ) TO '{without_road_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    ).fetchall()
    canonical_path.unlink()
    without_road_path.rename(canonical_path)
    (prepared_folder / "roadlike_places.parquet").unlink()
    (prepared_folder / "ukam_district_endings.parquet").unlink()

    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        result = AddressMatcher(
            canonical_addresses=prepared_folder,
            addresses_to_match=messy_data,
            con=con,
            stages=[SplinkStage()],
            show_progress=False,
        ).match()

    assert result.matches().count("*").fetchall()[0][0] > 0
    assert any(
        record.getMessage() == "No road catalogue available; skipping road parsing"
        for record in caplog.records
    )


def test_cleaning_num_chunks_is_propagated_to_cleaning_steps(
    con,
    caplog,
):
    canonical_data = _make_addresses(
        con,
        _make_large_records(20_500, prefix="C"),
    )
    messy_data = _make_addresses(
        con,
        _make_large_records(20_500, prefix="M"),
    )

    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
        cleaning_num_chunks=2,
    )

    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        matcher._resolve_canonical_data()
        matcher._resolve_messy_data()

    info_messages = [
        record.getMessage() for record in caplog.records if record.levelno == logging.INFO
    ]
    debug_messages = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.DEBUG
    ]

    cleaned_info_logs = [
        message
        for message in info_messages
        if message.startswith("Cleaning and preprocessing")
    ]
    tf_info_logs = [
        message
        for message in info_messages
        if message.startswith("Applying term frequencies")
    ]
    assert any(
        "Cleaning and preprocessing: 20,500 records across 2 chunks" == message
        for message in cleaned_info_logs
    )
    assert any(
        message.startswith("Cleaning and preprocessing completed:")
        for message in cleaned_info_logs
    )
    assert any(
        "Applying term frequencies: 20,500 records across 2 chunks" == message
        for message in tf_info_logs
    )
    assert any(
        message.startswith("Applying term frequencies completed:")
        for message in tf_info_logs
    )
    assert any("chunk 1/2" in message for message in cleaned_info_logs)
    assert any("chunk 2/2" in message for message in cleaned_info_logs)
    assert any("chunk 1/2" in message for message in tf_info_logs)
    assert any("chunk 2/2" in message for message in tf_info_logs)
    progress_glyphs = ("█", "░", "▕", "▏", "▮", "▯")
    assert all(
        all(glyph not in message for glyph in progress_glyphs)
        for message in info_messages
    )
    assert all(
        all(glyph not in message for glyph in progress_glyphs)
        for message in debug_messages
    )


def test_matcher_progress_stages_logs_boundaries_without_chunk_updates(
    con, canonical_data, messy_data, caplog
):
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
        show_progress="stages",
    )

    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        matcher._resolve_canonical_data()
        matcher._resolve_messy_data()

    messages = [record.getMessage() for record in caplog.records]

    assert any(message.startswith("Cleaning for TF derivation:") for message in messages)
    assert any(message.startswith("Applying term frequencies:") for message in messages)
    assert not any("chunk 1/" in message for message in messages)


def test_matcher_progress_off_suppresses_stage_status_logs(
    con, canonical_data, messy_data, caplog
):
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
        show_progress="off",
    )

    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        matcher._resolve_canonical_data()
        matcher._resolve_messy_data()

    stage_prefixes = (
        "Cleaning for TF derivation",
        "Cleaning and preprocessing",
        "Applying term frequencies",
        "Building inverted index",
    )
    assert not any(
        record.getMessage().startswith(stage_prefix)
        and (
            " records across " in record.getMessage()
            or " completed:" in record.getMessage()
        )
        for record in caplog.records
        for stage_prefix in stage_prefixes
    )


def test_matcher_rejects_unknown_progress_mode(con, canonical_data, messy_data):
    with pytest.raises(ValueError, match="show_progress must be one of"):
        AddressMatcher(
            canonical_addresses=canonical_data,
            addresses_to_match=messy_data,
            con=con,
            show_progress="verbose",
        )


def test_match_with_custom_splink_stage(con, canonical_data, messy_data):
    """SplinkStage parameters should be passable directly."""
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[
            ExactMatchStage(),
            SplinkStage(
                minimum_match_weight=5.0,
                retain_intermediate_calculation_columns=True,
            ),
        ],
    )
    result = matcher.match()
    assert isinstance(result, MatchResult)
    assert isinstance(result.matches(), duckdb.DuckDBPyRelation)


@pytest.mark.parametrize("mode", ["low", "medium", "high"])
def test_raw_matching_without_reranking(con, canonical_data, messy_data, mode):
    stage = SplinkStage(rerank_candidates=False)
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data.project("""
            * REPLACE (
                replace(address_concat, 'manchester', 'manchestr') AS address_concat
            )
        """),
        con=con,
        stages=[ExactMatchStage(), PeeledAddressStage(), stage],
        run_mode=mode,
        show_progress="off",
    )
    with matcher.match() as result:
        assert result.matches().project("address_id, canonical_address_id").order(
            "address_id"
        ).fetchall() == [("M1", "C1"), ("M2", "C2")]
        raw = con.table(stage.predictions_table)
        unadjusted = con.table(stage.improved_predictions_table)
        columns = "ukam_address_id_l, ukam_address_id_r, match_weight"
        assert raw.count("*").fetchall()[0][0] > 0
        assert (
            raw.project(columns).order(columns).fetchall()
            == unadjusted.project(columns).order(columns).fetchall()
        )
        assert unadjusted.filter("mw_adjustment <> 0").fetchall() == []


def test_splink_reranker_internal_defaults_are_stable():
    stage = SplinkStage()

    assert stage._predict_threshold_match_weight == -20
    assert stage._improve_threshold_match_weight == -20
    assert stage._use_relation_marker_reranker is False


def test_sequential_matchers_share_connection_with_splink(
    con, canonical_data, messy_data
):
    stages = [ExactMatchStage(), SplinkStage()]
    first_result = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=stages,
    ).match()

    second_messy_data = _make_addresses(
        con,
        [
            {
                "unique_id": "M3",
                "address_concat": "3 middle boulevard birmingham",
                "postcode": "B1 1AA",
            }
        ],
    )
    second_result = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=second_messy_data,
        con=con,
        stages=stages,
    ).match()

    assert first_result.matches().count("*").fetchall()[0][0] == 2
    assert second_result.matches().count("*").fetchall()[0][0] == 1
    reranker_intermediates = con.execute(
        """
        SELECT table_name
        FROM duckdb_tables()
        WHERE table_name SIMILAR TO
            '__ukam__tmp_(good_matches|top_n_matches|token_addresses|block_statistics)_%'
        """
    ).fetchall()
    assert reranker_intermediates == []


def _catalogue_snapshot(con):
    tables = {
        name
        for (name,) in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()
    }
    views = {
        name
        for (name,) in con.execute(
            "SELECT view_name FROM duckdb_views() WHERE NOT internal"
        ).fetchall()
    }
    return tables | views


def test_splink_matching_preserves_user_tables_with_legacy_internal_names(
    con, canonical_data, messy_data
):
    user_table_names = (
        "m_",
        "c_",
        "good_match_keys",
        "candidate_search_keys",
        "good_matches",
        "top_n_matches",
        "token_addresses",
        "block_statistics",
        "__ukam__distinguishability_matches",
    )
    for table_name in user_table_names:
        con.execute(
            f"CREATE TABLE \"{table_name}\" AS SELECT 'user data' AS marker"
        ).fetchall()

    result = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[SplinkStage(minimum_match_weight=-20.0)],
    ).match()

    assert result.matches().count("*").fetchall()[0][0] == 2
    for table_name in user_table_names:
        assert con.table(table_name).fetchall() == [("user data",)]


@pytest.mark.parametrize("matching_num_chunks", [1, 3])
def test_splink_stage_failure_restores_user_tables_and_leaves_no_leftovers(
    con, canonical_data, messy_data, monkeypatch, matching_num_chunks, tmp_path
):
    """A mid-Splink exception must not leave m_/c_ shadowed or leak objects."""
    import uk_address_matcher.post_linkage.analyse_results as analyse_results

    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    con.execute("CREATE TABLE m_ AS SELECT 'user data' AS marker").fetchall()
    con.execute("CREATE TABLE c_ AS SELECT 'user data' AS marker").fetchall()

    def boom(**kwargs):
        raise RuntimeError("simulated failure mid-splink")

    monkeypatch.setattr(analyse_results, "best_matches_with_distinguishability", boom)

    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[SplinkStage(minimum_match_weight=-20.0)],
        matching_num_chunks=matching_num_chunks,
    )
    # Matcher input bindings remain available for retrying a failed run.
    baseline = _catalogue_snapshot(con)
    with pytest.raises(RuntimeError, match="simulated failure"):
        matcher.match()

    assert list(tmp_path.glob("ukam-match-chunks-*")) == []
    # User tables must resolve to user data again, not the matcher's relations
    assert con.sql("SELECT * FROM m_").fetchall() == [("user data",)]
    assert con.sql("SELECT * FROM c_").fetchall() == [("user data",)]

    leftovers = {
        name
        for name in _catalogue_snapshot(con) - baseline
        if name.startswith(("__splink__", "__ukam"))
        and name not in {"__ukam_derived_term_frequencies", "__ukam_index_meta"}
    }
    assert leftovers == set()


def test_match_result_close_is_scoped_and_idempotent(con, canonical_data, messy_data):
    baseline = _catalogue_snapshot(con)
    stages = [SplinkStage(minimum_match_weight=-20.0)]

    first_result = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=stages,
    ).match()

    first_predictions = first_result._splink_predictions().fetchall()
    second_messy = _make_addresses(
        con,
        [
            {
                "unique_id": "M3",
                "address_concat": "3 middle boulevard birmingham",
                "postcode": "B1 1AA",
            }
        ],
    )
    second_result = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=second_messy,
        con=con,
        stages=stages,
    ).match()

    assert first_result._splink_predictions().fetchall() == first_predictions
    second_predictions = second_result._splink_predictions().fetchall()
    # Closing the earlier result must not break the later live one
    first_result.close()
    assert second_result.matches().count("*").fetchall()[0][0] == 1
    assert second_result._splink_predictions().fetchall() == second_predictions

    second_result.close()
    second_result.close()  # idempotent

    leftovers = {
        name
        for name in _catalogue_snapshot(con) - baseline
        if name.startswith(
            (
                "__splink__",
                "__ukam__splink__",
                "__ukam__processed_",
                "__ukam_final_matches_",
                "__ukam__inverted_index_",
                "__ukam_derived_inverted_index_",
            )
        )
    }
    assert leftovers == set()


def test_match_result_is_a_context_manager(con, canonical_data, messy_data):
    with AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    ).match() as result:
        assert result.matches().count("*").fetchall()[0][0] == 2
    assert result._owned_table_names == ()


def test_file_backed_database_is_clean_after_close(canonical_data, con, tmp_path):
    database_path = tmp_path / "matcher.duckdb"
    file_con = duckdb.connect(str(database_path))
    try:
        canonical = _make_addresses(file_con, CANONICAL_RECORDS)
        messy = _make_addresses(file_con, MESSY_RECORDS)
        matcher = AddressMatcher(
            canonical_addresses=canonical,
            addresses_to_match=messy,
            con=file_con,
            stages=[ExactMatchStage(), SplinkStage(minimum_match_weight=-20.0)],
        )
        # Input registrations belong to the reusable matcher, not one result.
        baseline = _catalogue_snapshot(file_con)
        result = matcher.match()
        result.matches().fetchall()
        result.close()
        leftovers = _catalogue_snapshot(file_con) - baseline
    finally:
        file_con.close()

    # Known pre-existing exceptions: fixed-name derived TF / index-meta tables
    # are outside the ownership model (tracked separately — see review H3).
    allowed = {"__ukam_derived_term_frequencies", "__ukam_index_meta"}
    assert leftovers <= allowed

    reopened = duckdb.connect(str(database_path))
    try:
        persisted = {
            name
            for (name,) in reopened.execute(
                "SELECT table_name FROM duckdb_tables()"
            ).fetchall()
        }
    finally:
        reopened.close()
    assert persisted <= allowed


def test_match_from_prepared_folder(con, canonical_data, messy_data):
    """Loading canonical data from a prepared folder should work end-to-end."""
    with tempfile.TemporaryDirectory() as tmp:
        prepare_canonical_folder(
            canonical_data, output_folder=tmp, con=con, overwrite=True
        )

        matcher = AddressMatcher(
            canonical_addresses=tmp,
            addresses_to_match=messy_data,
            con=con,
            stages=[ExactMatchStage()],
        )
        result = matcher.match()

        assert isinstance(result, MatchResult)
        assert isinstance(result.matches(), duckdb.DuckDBPyRelation)
        assert result.matches().count("*").fetchall()[0][0] > 0


def test_match_from_prepared_folder_path_object(con, canonical_data, messy_data):
    """Same as above but passing a Path rather than a string."""
    with tempfile.TemporaryDirectory() as tmp:
        prepare_canonical_folder(
            canonical_data, output_folder=tmp, con=con, overwrite=True
        )

        matcher = AddressMatcher(
            canonical_addresses=Path(tmp),
            addresses_to_match=messy_data,
            con=con,
            stages=[ExactMatchStage()],
        )
        result = matcher.match()
        assert result.matches().count("*").fetchall()[0][0] > 0


def test_cleaning_reuses_existing_inverted_index_table(con):
    con.execute(
        """
        CREATE TABLE prepared_inverted_index AS
        SELECT
            'SW1A' AS key,
            ['C1']::VARCHAR[] AS unique_ids,
            'postcode' AS index_strategy
        """
    ).fetchall()

    table_name = _register_inverted_index_table(
        con,
        con.table("prepared_inverted_index"),
    )

    assert table_name == "__ukam_inverted_index"
    tables = {
        row[0]: row[1]
        for row in con.execute(
            "SELECT table_name, table_type FROM information_schema.tables"
        ).fetchall()
    }
    assert tables["prepared_inverted_index"] == "BASE TABLE"
    assert tables["__ukam_inverted_index"] == "VIEW"


def test_inverted_index_property_returns_registered_relation(
    con,
    canonical_data,
    messy_data,
):
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    )

    assert matcher._inverted_index is None

    matcher._resolve_canonical_data()
    inverted_index = matcher._inverted_index

    assert inverted_index is not None
    assert {"key", "unique_ids", "index_strategy"}.issubset(inverted_index.columns)
    assert inverted_index.count("*").fetchall()[0][0] > 0


@pytest.mark.parametrize("output_chunk_count", [1, 5])
def test_match_from_prepared_folder_e2e_chunked_output(
    con,
    canonical_data,
    messy_data,
    tmp_path,
    output_chunk_count,
):
    """Prepare canonical artefacts, load from folder path, then run match()."""
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
        output_chunk_count=output_chunk_count,
        overwrite=True,
    )

    matcher = AddressMatcher(
        canonical_addresses=tmp_path,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    )

    result = matcher.match()

    assert isinstance(result, MatchResult)
    assert isinstance(result.matches(), duckdb.DuckDBPyRelation)
    assert result.matches().count("*").fetchall()[0][0] > 0


def test_canonical_address_filter_applies_to_prepared_folder(con):
    canonical_records = [
        {
            "unique_id": "C1",
            "address_concat": "1 high street london",
            "postcode": "SW1A 1AA",
            "classificationcode": "RD06",
            "lowertierlocalauthoritygsscode": "E07000219",
        },
        {
            "unique_id": "C2",
            "address_concat": "2 low street manchester",
            "postcode": "M1 1AA",
            "classificationcode": "RD07",
            "lowertierlocalauthoritygsscode": "E07000219",
        },
    ]
    messy_records = [
        {
            "unique_id": "M1",
            "address_concat": "1 high street london",
            "postcode": "SW1A 1AA",
        },
        {
            "unique_id": "M2",
            "address_concat": "2 low street manchester",
            "postcode": "M1 1AA",
        },
    ]

    canonical_data = _make_addresses(con, canonical_records)
    messy_data = _make_addresses(con, messy_records)

    with tempfile.TemporaryDirectory() as tmp:
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp,
            con=con,
            overwrite=True,
        )

        matcher = AddressMatcher(
            canonical_addresses=tmp,
            addresses_to_match=messy_data,
            canonical_address_filter=(
                "classificationcode = 'RD06' "
                "AND lowertierlocalauthoritygsscode = 'E07000219'"
            ),
            con=con,
            stages=[ExactMatchStage()],
        )
        result = matcher.match().matches().order("address_id")
        rows = result.select("address_id, canonical_address_id").fetchall()

    assert rows == [("M1", "C1"), ("M2", None)]


def test_canonical_address_filter_applies_to_relation(con):
    canonical_records = [
        {
            "unique_id": "C1",
            "address_concat": "1 high street london",
            "postcode": "SW1A 1AA",
            "classificationcode": "RD06",
            "lowertierlocalauthoritygsscode": "E07000219",
        },
        {
            "unique_id": "C2",
            "address_concat": "2 low street manchester",
            "postcode": "M1 1AA",
            "classificationcode": "RD07",
            "lowertierlocalauthoritygsscode": "E07000219",
        },
    ]
    messy_records = [
        {
            "unique_id": "M1",
            "address_concat": "1 high street london",
            "postcode": "SW1A 1AA",
        },
        {
            "unique_id": "M2",
            "address_concat": "2 low street manchester",
            "postcode": "M1 1AA",
        },
    ]

    canonical_data = _make_addresses(con, canonical_records)
    messy_data = _make_addresses(con, messy_records)

    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        canonical_address_filter=(
            "classificationcode = 'RD06' AND lowertierlocalauthoritygsscode = 'E07000219'"
        ),
        con=con,
        stages=[ExactMatchStage()],
    )
    result = matcher.match().matches().order("address_id")
    rows = result.select("address_id, canonical_address_id").fetchall()

    assert rows == [("M1", "C1"), ("M2", None)]


def test_stage_repr_is_concise_and_informative():
    exact_repr = repr(ExactMatchStage())
    peeled_repr = repr(PeeledAddressStage())
    splink_repr = repr(SplinkStage(minimum_match_weight=7.0))
    trigram_repr = repr(UniqueTrigramStage(min_unique_hits=2))

    assert exact_repr.startswith("ExactMatchStage()")
    assert "\n  Purpose:" in exact_repr
    assert (
        "Deterministic exact matching on `clean_full_address` and `postcode`."
        in exact_repr
    )  # noqa: E501
    assert "\n  Import:  from uk_address_matcher import ExactMatchStage" in exact_repr

    assert peeled_repr.startswith("PeeledAddressStage()")
    assert "\n  Purpose:" in peeled_repr
    assert (
        "Deterministic matching after peeling common UK locality suffixes." in peeled_repr
    )  # noqa: E501
    assert "\n  Import:  from uk_address_matcher import PeeledAddressStage" in peeled_repr

    assert splink_repr.startswith("SplinkStage(minimum_match_weight=7.0)")
    assert "\n  Purpose:" in splink_repr
    assert "Probabilistic matching stage built on Splink." in splink_repr
    assert "\n  Import:  from uk_address_matcher import SplinkStage" in splink_repr

    assert trigram_repr.startswith("UniqueTrigramStage(min_unique_hits=2)")
    assert "\n  Purpose:" in trigram_repr
    assert (
        "Deterministic matching using n-grams that identify one canonical row."
        in trigram_repr
    )  # noqa: E501
    assert (
        "\n  Import:  from uk_address_matcher import UniqueTrigramStage" in trigram_repr
    )


def test_available_stages_prints_human_guidance():
    text = str(AddressMatcher.available_stages())

    assert text.startswith("Available matching stages (import from uk_address_matcher):")
    assert "ExactMatchStage" in text
    assert "PeeledAddressStage" in text
    assert "SplinkStage" in text
    assert "UniqueTrigramStage" in text
    assert "Usage:" in text
    assert "from uk_address_matcher import" in text


def _normalise_hash_suffix(name: str) -> str:
    """Normalise dynamic hash-like suffixes used in DuckDB temp object names."""
    return re.sub(r"_[a-z0-9]{8,32}$", "", name)


def test_matching_does_not_leak_unnamed_relations(con, canonical_data, messy_data):
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage(), SplinkStage()],
    )
    matcher.match()

    table_names = [
        row[0] for row in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()
    ]

    unnamed_relations = [
        name for name in table_names if re.fullmatch(r"unnamed_relation_[0-9a-f]+", name)
    ]
    assert not unnamed_relations, (
        "Unexpected unnamed_relation tables leaked into the connection: "
        f"{sorted(unnamed_relations)}"
    )

    splink_numeric_tf = [
        name for name in table_names if name.startswith("__splink__df_tf_numeric_token_")
    ]
    normalised = {_normalise_hash_suffix(name) for name in splink_numeric_tf}
    assert len(normalised) == len(splink_numeric_tf), (
        "Splink numeric TF table signatures collided after hash normalisation: "
        f"raw={sorted(splink_numeric_tf)}, normalised={sorted(normalised)}"
    )

    root_tables = [name for name in table_names if re.fullmatch(r"root_[a-z0-9]+", name)]
    assert len(root_tables) <= 2, (
        "Expected at most two root_* tables for canonical/messy inputs, "
        f"found {len(root_tables)}: {sorted(root_tables)}"
    )

    processed_tables = [
        name
        for name in table_names
        if re.fullmatch(r"(?:__ukam__|ukam__)processed_(messy|canonical)_[a-z0-9]+", name)
    ]
    assert len(processed_tables) == 2, (
        "Expected one processed table each for messy/canonical inputs, "
        f"found {len(processed_tables)}: {sorted(processed_tables)}"
    )

    legacy_processed_tables = [
        name for name in table_names if name.startswith("__ukam_addresses_processed_")
    ]
    assert not legacy_processed_tables, (
        "Legacy processed table names should no longer be created: "
        f"{sorted(legacy_processed_tables)}"
    )


@pytest.mark.parametrize(
    "failure_point", ["before_registration", "after_tf_registration"]
)
def test_linker_setup_failure_cleans_only_new_objects(
    con, canonical_data, messy_data, monkeypatch, failure_point
):
    import uk_address_matcher.linking_model.splink_model as splink_model

    stage = SplinkStage()
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[stage],
    )
    # A previous run and caller-owned tables must survive a later failure.
    previous = matcher.match()
    previous_predictions = previous._splink_predictions().fetchall()
    for name in ("m_", "c_", "__ukam_results_existing", "__ukam__tmp_existing"):
        con.execute(f"CREATE TABLE {name} AS SELECT 'user data' AS marker").fetchall()
    baseline = _catalogue_snapshot(con)
    original_get_linker = splink_model._get_linker

    def fail_setup(**kwargs):
        if failure_point == "after_tf_registration":
            original_get_linker(**kwargs)
            assert kwargs["owned_splink_frames"]
        raise ValueError("simulated linker setup failure")

    monkeypatch.setattr(splink_model, "_get_linker", fail_setup)
    with pytest.raises(ValueError, match="simulated linker setup failure"):
        matcher.match()

    assert _catalogue_snapshot(con) == baseline
    assert previous.matches().count("*").fetchall()[0][0] == 2
    assert previous._splink_predictions().fetchall() == previous_predictions
    for name in ("m_", "c_", "__ukam_results_existing", "__ukam__tmp_existing"):
        assert con.table(name).fetchall() == [("user data",)]
    previous.close()


def test_failed_stage_write_removes_results_and_stage_tables(
    con, canonical_data, messy_data, monkeypatch
):
    matcher = AddressMatcher(
        canonical_addresses=canonical_data,
        addresses_to_match=messy_data,
        con=con,
        stages=[ExactMatchStage()],
    )
    baseline = _catalogue_snapshot(con)

    def fail_write(self, **kwargs):
        assert kwargs["results_table"] in _catalogue_snapshot(con)
        con.execute("CREATE TABLE __ukam_stage_matches_failure AS SELECT 1").fetchall()
        raise RuntimeError("simulated stage write failure")

    monkeypatch.setattr(ExactMatchStage, "_write_matches_to_results", fail_write)
    with pytest.raises(RuntimeError, match="simulated stage write failure"):
        matcher.match()
    leftovers = _catalogue_snapshot(con) - baseline
    assert leftovers <= {"__ukam_derived_term_frequencies", "__ukam_index_meta"}


def test_result_context_manager_releases_tables_when_body_raises(con):
    con.execute(
        "CREATE TABLE __ukam_final_matches_context AS SELECT 1 AS marker"
    ).fetchall()
    result = MatchResult(
        con.table("__ukam_final_matches_context"),
        con=con,
        _owned_table_names=("__ukam_final_matches_context",),
    )
    with pytest.raises(ValueError, match="consumer failed"):
        with result:
            raise ValueError("consumer failed")
    assert "__ukam_final_matches_context" not in _catalogue_snapshot(con)
    assert (con.sql("SELECT 42").limit(1).fetchall())[0] == (42,)
    result.close()


@pytest.mark.parametrize("owner_kind", ["stage", "result"])
def test_splink_cleanup_does_not_hide_unexpected_errors(con, owner_kind):
    frame = Mock()
    frame.drop_table_from_database_and_remove_from_cache.side_effect = RuntimeError(
        "unexpected cleanup error"
    )
    if owner_kind == "stage":
        owner = SplinkStage()
        cleanup = owner._release_splink_tables
    else:
        owner = MatchResult(con.sql("SELECT 1"), con=con)
        cleanup = owner.close
    owner._owned_splink_frames = (frame,)
    with pytest.raises(RuntimeError, match="unexpected cleanup error"):
        cleanup()
