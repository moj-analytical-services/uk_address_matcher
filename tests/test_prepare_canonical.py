import io
import json
import logging
import shutil
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pyarrow
import pyarrow.parquet as pyarrow_parquet
import pytest

from uk_address_matcher import (
    AddressMatcher,
    ExactMatchStage,
    SplinkStage,
    prepare_canonical_folder,
)
from uk_address_matcher.cleaning import chunking_strategies
from uk_address_matcher.cleaning.chunking_strategies import prepare_data_for_matching
from uk_address_matcher.cleaning.local_keys import prepare_canonical_local_keys
from uk_address_matcher.cleaning.materialisation import (
    _CanonicalIntermediates,
    _input_has_collation,
    _parquet_preserves_type,
)
from uk_address_matcher.cleaning.pipelines import _clean_data_pre_term_frequencies
from uk_address_matcher.logging import progress as progress_helpers
from uk_address_matcher.logging.progress import _ProgressBar
from uk_address_matcher.memory_profiles import _resolve_memory_profile
from uk_address_matcher.prepare_canonical import (
    DISTRICT_ENDINGS_FILENAME,
    MAX_CHUNK_COUNT,
    _coerce_prepare_input_to_relation,
    _PreparedCanonical,
    _read_manifest,
    _rehydrate_canonical_addresses,
    load_prepared_canonical_data,
)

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


class _FakeStream(io.StringIO):
    def __init__(self, *, isatty_value: bool) -> None:
        super().__init__()
        self._isatty_value = isatty_value

    def isatty(self) -> bool:
        return self._isatty_value


class _AsciiStream(_FakeStream):
    @property
    def encoding(self) -> str:
        return "ascii"


class _BrokenWriteStream(_FakeStream):
    def write(self, s: str) -> int:
        raise UnicodeEncodeError("ascii", s, 0, 1, "cannot encode")


def _write_raw_canonical_csv(path: Path, records: list[dict[str, str]]) -> None:
    rows = ["unique_id,address_concat,postcode"]
    for record in records:
        rows.append(
            f"{record['unique_id']},{record['address_concat']},{record['postcode']}"
        )
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def _fake_relation(*, columns: list[str], row_count: int) -> MagicMock:
    relation = MagicMock(spec=duckdb.DuckDBPyRelation)
    relation.columns = columns
    relation.count.return_value.fetchall.return_value = [(row_count,)]
    return relation


@pytest.fixture
def mock_remote_hybrid(monkeypatch):
    hybrid = MagicMock(return_value=({"policy_id": "ukam_hybrid_v1"}, []))
    monkeypatch.setattr(
        "uk_address_matcher.prepare_canonical._write_hybrid_sidecar", hybrid
    )
    return hybrid


@pytest.fixture
def con():
    return duckdb.connect(database=":memory:")


@pytest.fixture
def canonical_data(con):
    return con.from_arrow(pyarrow.Table.from_pylist(CANONICAL_RECORDS))


@pytest.mark.parametrize(
    "address",
    [
        "FLAT 4 DEMO LODGE 12A DEMO ROAD",
        "FLAT 2 18-20 DEMO ROAD",
        "FLAT 4 12 DEMO ROAD",
        "UNIT G 3 AT 55-57 DEMO ROAD",
        "GROUND FLOOR REAR UNIT 4 19A DEMO ROAD",
        "STUDIO 8 42A DEMO ROAD",
        "FLAT A1 AT 156 DEMO ROAD",
        "FIRST FLOOR OFFICE 3 12 DEMO ROAD",
    ],
)
def test_reloaded_numeric_slots_match_live_cleaning(con, address):
    source = con.sql(
        "SELECT 'C1' unique_id, ? address_concat, 'ZZ1 1ZZ' postcode",
        params=[address],
    )
    cleaned = _clean_data_pre_term_frequencies(source, con)
    restored = _rehydrate_canonical_addresses(
        cleaned.select("""* EXCLUDE (
            numeric_token_2, numeric_token_3, business_unit_type, business_unit_id,
            has_business_unit, has_flat_indicator, flat_identity, flat_floor_prefixes
        )""")
    )
    slots = """
        numeric_token_1, numeric_token_2, numeric_token_3,
        business_unit_type, business_unit_id, has_business_unit,
        has_flat_indicator, flat_number, flat_letter, flat_identity
    """
    assert restored.select(slots).fetchall() == cleaned.select(slots).fetchall()


@pytest.fixture(scope="module")
def prepared_folder(tmp_path_factory):
    """A ready-made prepared folder for tests that only need to read."""
    folder = tmp_path_factory.mktemp("prepared_canonical")
    with duckdb.connect(database=":memory:") as con:
        prepare_canonical_folder(
            con.from_arrow(pyarrow.Table.from_pylist(CANONICAL_RECORDS)),
            output_folder=folder,
            con=con,
            preparation_mode="high",
        )
    return folder


@pytest.fixture
def mutable_prepared_folder(prepared_folder, tmp_path):
    return shutil.copytree(prepared_folder, tmp_path / "prepared")


def test_prepare_creates_expected_files(prepared_folder, con):
    assert (prepared_folder / "ukam_canonical_addresses.parquet").exists()
    assert (prepared_folder / "ukam_term_frequencies.parquet").exists()
    assert (prepared_folder / "ukam_inverted_index.parquet").exists()
    assert (prepared_folder / "roadlike_places.parquet").exists()
    assert (prepared_folder / "ukam_manifest.json").exists()
    assert not list(prepared_folder.rglob("manifest.json"))
    stored_columns = con.read_parquet(
        str(prepared_folder / "ukam_canonical_addresses.parquet")
    ).columns
    assert not {
        "sub_premise_details",
        "business_unit_type",
        "business_unit_id",
        "has_business_unit",
        "has_flat_indicator",
        "flat_identity",
        "flat_floor_prefixes",
    }.intersection(stored_columns)
    assert "sub_premise_building_number" in stored_columns
    assert "flat_letter" in stored_columns
    assert "flat_number" in stored_columns
    prepared = load_prepared_canonical_data(prepared_folder, con)
    assert {
        "premise_keys",
        "premise_scope_uncertain",
        "floor_keys",
        "floor_scope_uncertain",
    }.issubset(prepared.addresses.columns)


@pytest.mark.parametrize(
    "optional_columns",
    [
        {},
        {"classificationcode": "RD01"},
        {"classification_code": "RD01"},
        {"floorlevel": 0, "source_note": "example"},
        {"classificationcode": "RD01", "floorlevel": 0, "source_note": "example"},
        {"classification_code": "RD01", "floorlevel": 0, "source_note": "example"},
    ],
    ids=[
        "minimal",
        "classification",
        "classification-underscore",
        "metadata",
        "classification-and-metadata",
        "classification-underscore-and-metadata",
    ],
)
def test_prepare_accepts_minimal_columns_and_optional_metadata(
    con, tmp_path, optional_columns
):
    source = con.from_arrow(
        pyarrow.Table.from_pylist(
            [
                {
                    "input_id": record["unique_id"],
                    "address_concat": record["address_concat"],
                    "postcode": record["postcode"],
                    **optional_columns,
                }
                for record in CANONICAL_RECORDS
            ]
        )
    )

    prepare_canonical_folder(source, tmp_path, con=con, show_progress="off")
    prepared = load_prepared_canonical_data(tmp_path, con)

    assert prepared.addresses.project("unique_id").order("unique_id").fetchall() == [
        (record["unique_id"],) for record in CANONICAL_RECORDS
    ]
    assert (
        prepared.addresses.filter("clean_full_address IS NULL OR clean_full_address = ''")
        .count("*")
        .limit(1)
        .fetchall()
    )[0] == (0,)
    assert prepared.roadlike_places is not None
    assert prepared.roadlike_places.count("*").fetchall()[0][0] > 0
    for column, value in optional_columns.items():
        assert prepared.addresses.project(column).fetchall() == [(value,)] * len(
            CANONICAL_RECORDS
        )


def test_prepared_local_keys_span_cleaning_and_output_chunks(con, tmp_path):
    canonical = con.sql("""
        SELECT * FROM (VALUES
            ('001', 'MEADOW COTTAGE 54 TEST ROAD', 'ZZ1 1ZZ'),
            ('002', 'MEADOW COTTAGE 56 TEST ROAD', 'ZZ1 1ZZ'),
            ('003', 'ORCHARD HOUSE 58 TEST ROAD', 'ZZ1 1ZZ'),
            ('004', 'PINE LODGE 60 TEST ROAD', 'ZZ1 1ZZ')
        ) addresses(unique_id, address_concat, postcode)
    """)
    prepare_canonical_folder(
        canonical,
        output_folder=tmp_path,
        con=con,
        cleaning_num_chunks=3,
        output_chunk_count=2,
    )
    loaded = load_prepared_canonical_data(tmp_path, con)
    assert "local_key_tokens" not in loaded.addresses.columns
    index = (
        loaded.addresses.filter("unique_id = '001'")
        .select("local_key_index")
        .fetchall()[0][0]
    )
    assert {
        (key["pos"], key["kind"], key["key"], key["df_uprns"], key["n_uprns"])
        for key in index
    } >= {
        (1, "word", "MEADOW", 2, 4),
        (1, "phrase", "MEADOW COTTAGE", 2, 4),
    }
    manifest = json.loads((tmp_path / "ukam_manifest.json").read_text())
    assert "derive_local_keys" not in manifest["preparation_options"]


@pytest.mark.parametrize("num_of_chunks", [1, 2, 10])
def test_larger_road_batches_preserve_fallback_scope(con, num_of_chunks):
    source = con.sql("""
        SELECT *, regexp_extract_all(clean_full_address, '[0-9]+') AS numeric_tokens,
            string_split(clean_full_address, ' ') AS clean_full_address_tokens
        FROM (
            SELECT alias_id AS ukam_address_id,
                CASE WHEN alias_id IN (1, 9) THEN 'shared-property'
                    WHEN alias_id IN (2, 8) THEN NULL
                    WHEN alias_id IN (3, 24) THEN 'second-property'
                    ELSE alias_id::VARCHAR END AS unique_id,
                'A' || chr(65 + (alias_id // 10)::INTEGER)
                    || (alias_id % 10)::VARCHAR || ' 1AA' AS postcode,
                CASE WHEN alias_id IN (3, 8, 9) THEN '14 MYSTERY HAMLET'
                    ELSE '12 HIGH STREET' END AS clean_full_address
            FROM range(1, 161) rows(alias_id)
        ) addresses
    """)
    expected = chunking_strategies.derive_roadlike_places(
        source, con, postcode_districts_per_batch=16, show_progress="off"
    )
    columns = ", ".join(expected.columns)
    expected_rows = expected.order(columns).fetchall()
    assert any(row[1] == "MYSTERY HAMLET" for row in expected_rows)
    actual = chunking_strategies.derive_roadlike_places(source, con, show_progress="off")
    assert actual.order(columns).fetchall() == expected_rows

    seen_rows = []
    for batch, total_batches in chunking_strategies._postcode_batches(
        source, con, num_of_chunks=num_of_chunks, property_scope_column="road_scope"
    ):
        assert total_batches == num_of_chunks
        seen_rows.extend(batch.select("ukam_address_id").fetchall())
    assert (
        sorted(seen_rows)
        == source.order("ukam_address_id").select("ukam_address_id").fetchall()
    )

    roads, keys, _, _ = chunking_strategies._derive_postcode_features(
        source,
        con,
        include_local_keys=True,
        num_of_chunks=num_of_chunks,
        show_progress="off",
    )
    assert roads.order(columns).fetchall() == expected_rows
    key_columns = ", ".join(keys.columns)
    assert (
        keys.order("ukam_address_id").fetchall()
        == prepare_canonical_local_keys(con, source)
        .select(key_columns)
        .order("ukam_address_id")
        .fetchall()
    )


@pytest.mark.parametrize("prepared", [True, False])
def test_postcode_features_use_cleaning_chunk_count(con, tmp_path, caplog, prepared):
    source = con.sql("""
        SELECT alias_id::VARCHAR AS unique_id,
            '12 HIGH STREET' AS address_concat,
            'A' || chr(65 + (alias_id // 10)::INTEGER)
                || (alias_id % 10)::VARCHAR || ' 1AA' AS postcode
        FROM range(160) addresses(alias_id)
    """)
    with caplog.at_level(logging.INFO, logger="uk_address_matcher"):
        if prepared:
            prepare_canonical_folder(
                source, tmp_path, con=con, cleaning_num_chunks=3, show_progress="stages"
            )
        else:
            matcher = AddressMatcher(
                canonical_addresses=source,
                addresses_to_match=source.limit(1),
                con=con,
                cleaning_num_chunks=3,
                stages=[SplinkStage()],
                show_progress="stages",
            )
            with matcher.match() as result:
                assert result.matches().count("*").fetchall()[0][0] == 1
    assert (
        "Deriving canonical postcode features: 160 records across 3 chunks"
        in caplog.messages
    )


def test_shared_road_batches_preserve_local_keys(con):
    source = con.sql("""
        SELECT *, 99 AS batch_id, ['KEPT', 'PAYLOAD'] AS extra_payload,
            regexp_extract_all(clean_full_address, '[0-9]+') AS numeric_tokens,
            string_split(clean_full_address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            (1, 'A', 'MEADOW COTTAGE 2 TEST ROAD', 'ZZ1 1ZZ'),
            (2, 'A', 'MEADOW COTTAGE ALTERNATE 2 TEST ROAD', 'ZZ1 1ZZ'),
            (3, 'B', 'MEADOW HOUSE 4 TEST ROAD', 'ZZ1 1ZZ'),
            (4, 'C', 'PINE LODGE 6 DEMO ROAD', 'ZZ2 1ZZ'),
            (5, 'D', 'ELM HALL', NULL),
            (6, 'E', 'OAK LODGE', NULL),
            (7, 'F', 'SYCAMORE COTTAGE', ''),
            (8, 'G', 'ASH COTTAGE 8 SAMPLE ROAD', 'ZZ3 1ZZ')
        ) addresses(ukam_address_id, unique_id, clean_full_address, postcode)
    """)
    expected_keys = prepare_canonical_local_keys(con, source)
    expected_keys.create("shared_expected_keys")
    expected_roads = chunking_strategies.derive_roadlike_places(
        source, con, postcode_districts_per_batch=1, show_progress="off"
    )
    road_columns = ", ".join(expected_roads.columns)
    expected_road_rows = expected_roads.order(road_columns).fetchall()
    with _CanonicalIntermediates(con) as storage:
        roads, keys, _, _ = chunking_strategies._derive_postcode_features(
            source,
            con,
            include_local_keys=True,
            postcode_districts_per_batch=1,
            show_progress="off",
            _storage=storage,
        )
        assert roads.order(road_columns).fetchall() == expected_road_rows
        columns = ", ".join(keys.columns)
        reference = con.table("shared_expected_keys").project(columns)
        assert (
            keys.order("ukam_address_id").fetchall()
            == reference.order("ukam_address_id").fetchall()
        )
        enriched = chunking_strategies._attach_canonical_features(
            source, con, keys.alias, _storage=storage
        )
        assert (
            enriched.order("ukam_address_id").fetchall()
            == expected_keys.order("ukam_address_id").fetchall()
        )


def test_district_singletons_share_complete_postcode_batches(con):
    source = con.sql("""
        SELECT row_number() OVER () AS ukam_address_id, *,
            []::VARCHAR[] AS numeric_tokens,
            string_split(clean_full_address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            ('1', 'UNIQUE LOCAL PHRASE', 'ZZ1 1ZZ'),
            ('1', 'UNIQUE LOCAL PHRASE', 'ZZ1 2ZZ'),
            ('2', 'COMMON LOCAL PHRASE', 'ZZ1 1ZZ'),
            ('3', 'COMMON LOCAL PHRASE', 'ZZ1 2ZZ'),
            ('4', 'COMMON LOCAL PHRASE', 'ZZ2 1ZZ'),
            ('005', 'ALREADY GLOBAL PHRASE', 'ZZ1 1ZZ'),
            ('999', 'ALREADY GLOBAL PHRASE', 'ZZ5 1ZZ'),
            ('6', 'ECHO ECHO ECHO ECHO', 'ZZ1 1ZZ'),
            ('009', 'CROSS DISTRICT PHRASE', 'ZZ3 1ZZ'),
            ('010', 'CROSS DISTRICT PHRASE', 'ZZ4 1ZZ'),
            ('7', 'MISSING POSTCODE PHRASE', NULL),
            ('8', 'INVALID POSTCODE PHRASE', 'ZZ1 1ZZ EXTRA'),
            ('', 'MISSING LABEL PHRASE', 'ZZ1 1ZZ'),
            (NULL, 'NULL LABEL PHRASE', 'ZZ1 1ZZ')
        ) addresses(unique_id, clean_full_address, postcode)
    """)
    con.execute("""
        CREATE TABLE singleton_global_index AS
        SELECT 'ALREADY GLOBAL PHRASE' AS key,
            list(lpad(index_value::VARCHAR, 3, '0')) AS unique_ids,
            'trigram' AS index_strategy
        FROM range(1, 21) ids(index_value)
        UNION ALL
        SELECT 'ECHO ECHO ECHO', ['base-bigram'], 'bigram'
        UNION ALL
        SELECT 'UNTOUCHED GLOBAL PHRASE', ['base-trigram'], 'trigram'
    """)
    baseline_rows = con.table("singleton_global_index").fetchall()
    roads, keys, updated_index, _ = chunking_strategies._derive_postcode_features(
        source,
        con,
        include_local_keys=True,
        singleton_trigram_index=con.table("singleton_global_index"),
        postcode_districts_per_batch=1,
        show_progress="off",
    )
    assert roads is not None and keys.count("*").fetchall()[0][0] == 14
    assert updated_index is not None
    local_rows = [
        ("ZZ1|ECHO ECHO ECHO", ["6"]),
        ("ZZ1|UNIQUE LOCAL PHRASE", ["1"]),
        ("ZZ2|COMMON LOCAL PHRASE", ["4"]),
        ("ZZ3|CROSS DISTRICT PHRASE", ["009"]),
        ("ZZ4|CROSS DISTRICT PHRASE", ["010"]),
    ]
    assert updated_index.order("key, index_strategy").fetchall() == sorted(
        baseline_rows
        + [
            (key, unique_ids, "unique_postcode_district_trigram")
            for key, unique_ids in local_rows
        ]
    )
    messy = con.sql("""
        SELECT * FROM (VALUES
            ('same', 'ALREADY GLOBAL PHRASE', 'ZZ5 1ZZ'),
            ('other', 'ALREADY GLOBAL PHRASE', 'ZZ9 1ZZ'),
            ('eligible', 'COMMON LOCAL PHRASE', 'ZZ2 1ZZ'),
            ('ambiguous', 'COMMON LOCAL PHRASE', 'ZZ1 1ZZ'),
            ('cross', 'CROSS DISTRICT PHRASE', 'ZZ4 1ZZ'),
            ('missing', 'COMMON LOCAL PHRASE', NULL)
        ) addresses(unique_id, address_concat, postcode)
    """)
    prepared = prepare_data_for_matching(
        messy,
        con,
        inverted_index=updated_index,
        num_of_chunks=1,
        dataset_role="messy",
        show_progress="off",
    )
    assert dict(prepared.select("unique_id, exploding_unique_ids").fetchall()) == {
        "same": [f"{index:03d}" for index in range(1, 21)],
        "other": [f"{index:03d}" for index in range(1, 21)],
        "eligible": ["4"],
        "ambiguous": [],
        "cross": ["010"],
        "missing": [],
    }
    assert con.table("singleton_global_index").fetchall() == baseline_rows


@pytest.mark.parametrize("num_of_chunks", [1, 3])
def test_district_endings_count_distinct_uprns_across_all_aliases(con, num_of_chunks):
    source = con.sql("""
        WITH aliases AS (
            SELECT uprn, district || CASE WHEN uprn % 2 = 0 THEN ' 1ZZ'
                    ELSE ' 2ZZ' END AS postcode,
                CASE
                    WHEN district = 'ZZ1' AND uprn <= 75 THEN '8 MIDDLE BRIDGE BRIDGE'
                    WHEN district = 'ZZ2' AND uprn <= 76 THEN '8 MIDDLE PONTYCLUN CLUN'
                    WHEN district = 'ZZ3' THEN '8 MIDDLE HAMLET'
                    WHEN district = 'ZZ4' AND uprn <= 76 THEN '8 MIDDLE AB12 VALE'
                    ELSE '8 MIDDLE X 7'
                END AS clean_full_address
            FROM (VALUES ('ZZ1', 100), ('ZZ2', 100), ('ZZ3', 99), ('ZZ4', 100))
                districts(district, population)
            CROSS JOIN LATERAL range(1, population + 1) properties(uprn)
            UNION ALL
            SELECT uprn, 'ZZ1 1ZZ', '8 MIDDLE BRIDGE BRIDGE' FROM range(1, 76) t(uprn)
            UNION ALL
            SELECT uprn, 'ZZ2 1ZZ', '9 MIDDLE CLUN GROVE' FROM range(1, 77) t(uprn)
            UNION ALL
            SELECT uprn, 'ZZ5 1ZZ EXTRA', '8 MIDDLE INVALID TOWN'
            FROM range(1, 101) t(uprn)
        )
        SELECT uprn AS unique_id, postcode, clean_full_address,
            string_split(clean_full_address, ' ') AS clean_full_address_tokens
        FROM aliases
    """)
    _, _, _, district_endings = chunking_strategies._derive_postcode_features(
        source,
        con,
        include_local_keys=False,
        include_road_catalogue=False,
        num_of_chunks=num_of_chunks,
        show_progress="off",
    )
    assert district_endings.order("district").fetchall() == [
        ("ZZ2", ["CLUN", "GROVE", "PONTYCLUN"]),
        ("ZZ4", ["VALE"]),
    ]


@pytest.mark.parametrize("prepared", [False, True])
def test_matcher_loads_district_endings_with_chunked_matching(con, tmp_path, prepared):
    source = con.sql("""
        SELECT uprn::VARCHAR AS unique_id,
            uprn || ' SAMPLE PONTYCLUN CLUN' AS address_concat,
            'CF72 1AA' AS postcode, uprn <= 75 AS eligible
        FROM range(1, 101) properties(uprn)
    """)
    if prepared:
        prepare_canonical_folder(source, tmp_path, con=con, show_progress="off")

    matcher = AddressMatcher(
        canonical_addresses=tmp_path if prepared else source,
        # A match-time filter on a prepared bundle should not alter the profile.
        canonical_address_filter="eligible" if prepared else None,
        addresses_to_match=source.filter("unique_id::INT <= 12"),
        con=con,
        stages=[ExactMatchStage(), SplinkStage()],
        cleaning_num_chunks=2,
        matching_num_chunks=3,
        show_progress="off",
    )
    with matcher.match() as result:
        assert result.matches(all_columns=True, include_unmatched=False).filter(
            "locality_end_tokens = ['PONTYCLUN', 'CLUN']"
        ).count("*").fetchall() == [(12,)]


def test_prepared_district_singletons_use_district_scoped_lookup(con, tmp_path):
    source = con.sql("""
        SELECT lpad(property_id::VARCHAR, 3, '0') AS unique_id,
            'AMBER MEADOW COTTAGE' AS address_concat,
            CASE WHEN property_id <= 2 THEN 'ZZ1 1ZZ'
                ELSE 'ZZ' || property_id::VARCHAR || ' 1ZZ' END AS postcode
        FROM range(1, 32) properties(property_id)
        UNION ALL
        SELECT lpad((property_id + 100)::VARCHAR, 3, '0'),
            'TOO MANY LOCAL COTTAGE', 'YY' || property_id::VARCHAR || ' 1YY'
        FROM range(1, 32) properties(property_id)
    """)
    prepare_canonical_folder(
        source,
        tmp_path,
        con=con,
        cleaning_num_chunks=2,
        show_progress="off",
    )
    loaded = load_prepared_canonical_data(tmp_path, con=con)
    index = loaded.inverted_index
    assert index.order("index_strategy, key").fetchall() == sorted(
        [
            (
                f"ZZ{property_id}|AMBER MEADOW COTTAGE",
                [f"{property_id:03d}"],
                "unique_postcode_district_trigram",
            )
            for property_id in range(3, 32)
        ]
        + [
            (
                f"YY{property_id}|{phrase}",
                [f"{property_id + 100:03d}"],
                "unique_postcode_district_trigram",
            )
            for property_id in range(1, 32)
            for phrase in ("MANY LOCAL COTTAGE", "TOO MANY LOCAL")
        ]
    )
    manifest = json.loads((tmp_path / "ukam_manifest.json").read_text())
    assert "derive_district_singleton_trigrams" not in manifest["preparation_options"]
    assert manifest["row_counts"]["unique_postcode_district_trigram"] == 91
    portfolio = manifest["inverted_index_portfolio"]
    assert all(index["keys_sql_expr"] for index in portfolio["physical_indexes"])
    assert portfolio["posting_unit"] == "distinct_canonical_ids"
    assert portfolio["messy_lookup_strategies"]
    assert [
        {key: index[key] for key in ("name", "maximum_posting_size")}
        for index in portfolio["physical_indexes"]
    ] == [
        {"name": "bigram", "maximum_posting_size": 20},
        {"name": "trigram", "maximum_posting_size": 20},
        {"name": "unique_postcode_district_trigram", "maximum_posting_size": 1},
    ]
    messy = con.sql("""
        SELECT 'amber' AS unique_id, 'AMBER MEADOW COTTAGE' AS address_concat,
            'ZZ1 9ZZ' AS postcode
        UNION ALL
        SELECT 'amber_valid', 'AMBER MEADOW COTTAGE', 'ZZ3 9ZZ'
        UNION ALL
        SELECT 'too_many', 'TOO MANY LOCAL COTTAGE', 'YY1 9YY'
        UNION ALL
        SELECT 'too_many_other', 'TOO MANY LOCAL COTTAGE', 'YY32 9YY'
    """)
    prepared = prepare_data_for_matching(
        messy,
        con,
        inverted_index=index,
        num_of_chunks=1,
        dataset_role="messy",
        show_progress="off",
    )
    lookup_results = (
        prepared.order("unique_id")
        .select("exploding_unique_ids, signature_score_map, signature_unique_hits_map")
        .fetchall()
    )
    assert [row[0] for row in lookup_results] == [[], ["003"], ["101"], []]
    assert all(row[1] == {} and row[2] == {} for row in lookup_results)


def test_preparation_releases_consumed_source_chunks(con, tmp_path, monkeypatch):
    original = chunking_strategies._clean_data_using_precomputed_rel_tok_freq
    remaining = []

    def finish(*args, **kwargs):
        remaining.append(
            sum(
                name.startswith("__ukam_cleaned_chunk_")
                for (name,) in con.execute("SHOW TABLES").fetchall()
            )
        )
        return original(*args, **kwargs)

    monkeypatch.setattr(
        chunking_strategies, "_clean_data_using_precomputed_rel_tok_freq", finish
    )
    monkeypatch.setattr(chunking_strategies, "_calculate_chunk_size", lambda n, c: 4)
    source = con.sql("""
        SELECT i AS unique_id, i || ' EXAMPLE ROAD' AS address_concat,
            'AA1 1AA' AS postcode FROM range(20) AS t(i)
    """)
    prepare_canonical_folder(source, tmp_path, con=con, show_progress="off")
    assert remaining[0] == 5 and remaining[-1] < remaining[0]
    assert remaining == sorted(remaining, reverse=True)
    assert not any(
        name.startswith("__ukam_cleaned_chunk_")
        for (name,) in con.execute("SHOW TABLES").fetchall()
    )


def test_prepared_canonical_persists_split_letter_dashes(con, tmp_path):
    records = CANONICAL_RECORDS + [
        {
            "unique_id": "C-DASH",
            "address_concat": "PEN-Y-GRAIG TONYPANDY",
            "postcode": "CF40 2EL",
        }
    ]
    canonical_data = con.from_arrow(pyarrow.Table.from_pylist(records))
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
    )
    prepared = load_prepared_canonical_data(tmp_path, con)
    tokens = (
        prepared.addresses.filter("unique_id = 'C-DASH'")
        .project("clean_full_address_tokens")
        .fetchall()[0][0]
    )

    assert tokens == ["PEN", "Y", "GRAIG", "TONYPANDY"]


def test_prepare_persists_compact_road_blocking_eligibility(prepared_folder, con):
    prepared = load_prepared_canonical_data(prepared_folder, con)

    assert {
        "road_1_norm",
    }.issubset(prepared.addresses.columns)
    assert prepared.roadlike_places is not None
    assert prepared.roadlike_places.count("*").fetchall()[0][0] > 0


@pytest.mark.parametrize(
    "source_postcode",
    [None, "NOT A POSTCODE"],
    ids=["missing", "invalid"],
)
def test_prepare_uses_roads_without_valid_postcode(con, tmp_path, source_postcode):
    postcode_projection = (
        "" if source_postcode is None else f", '{source_postcode}'::VARCHAR AS postcode"
    )
    source = con.sql(f"""
        SELECT
            '1'::VARCHAR AS unique_id,
            '12 HIGH STREET'::VARCHAR AS address_concat
            {postcode_projection}
    """)
    output_folder = tmp_path / "road_fallback_without_valid_postcode"

    prepare_canonical_folder(
        source,
        output_folder=output_folder,
        con=con,
    )
    prepared = load_prepared_canonical_data(output_folder, con)

    assert prepared.roadlike_places is not None
    assert (output_folder / "roadlike_places.parquet").exists()
    assert (prepared.roadlike_places.project("postcode_district").limit(1).fetchall())[
        0
    ] == ("",)
    assert "postcode_district" not in prepared.addresses.columns
    assert (prepared.addresses.project("road_1_norm").limit(1).fetchall())[0] == (
        "HIGH STREET",
    )
    assert (prepared.addresses.project("postcode").limit(1).fetchall())[0] == (
        source_postcode,
    )


def test_prepare_derives_road_catalogue_by_default(canonical_data, con, tmp_path):
    output_folder = tmp_path / "default_with_road_keys"

    prepare_canonical_folder(
        canonical_data,
        output_folder=output_folder,
        con=con,
    )
    prepared = load_prepared_canonical_data(output_folder, con)

    assert (output_folder / "roadlike_places.parquet").exists()
    assert prepared.roadlike_places is not None
    assert "road_1_norm" in prepared.addresses.columns


def test_prepare_derives_road_catalogue_for_all_canonical_districts(con, tmp_path):
    source = con.sql("""
        SELECT * FROM (VALUES
            ('1', '12 HIGH STREET', 'AB1 2CD'),
            ('2', '14 MAIN ROAD', 'TF1 1AA')
        ) AS rows(unique_id, address_concat, postcode)
    """)
    output_folder = tmp_path / "all_districts_road_catalogue"

    prepare_canonical_folder(
        source,
        output_folder=output_folder,
        con=con,
    )
    prepared = load_prepared_canonical_data(output_folder, con)

    assert prepared.roadlike_places is not None
    assert sorted(prepared.roadlike_places.project("candidate_phrase").fetchall()) == [
        ("HIGH STREET",),
        ("MAIN ROAD",),
    ]
    assert "road_1_norm" in prepared.addresses.columns


@pytest.mark.parametrize(
    ("classification_column", "include_conflicting_alias"),
    [
        ("classificationcode", False),
        ("classification_code", False),
        ("classificationcode", True),
    ],
    ids=["classificationcode", "classification_code", "both"],
)
def test_prepare_road_catalogue_includes_all_classified_rows(
    con, tmp_path, classification_column, include_conflicting_alias
):
    source = con.sql(f"""
        SELECT * FROM (VALUES
            ('1', '12 HIGH STREET', 'AB1 2CD', 'RD01'),
            ('2', '14 COMMERCIAL ROAD', 'AB1 3CD', 'CI01')
        ) AS rows(unique_id, address_concat, postcode, {classification_column})
    """)
    if include_conflicting_alias:
        source = source.project("*, 'CI01' AS classification_code")
    output_folder = tmp_path / "all_classified_roadlike_places"

    prepare_canonical_folder(
        source,
        output_folder=output_folder,
        con=con,
    )

    prepared = load_prepared_canonical_data(output_folder, con)
    assert prepared.roadlike_places is not None
    assert prepared.roadlike_places.project("candidate_phrase").order(
        "candidate_phrase"
    ).fetchall() == [
        ("COMMERCIAL ROAD",),
        ("HIGH STREET",),
    ]


def test_progress_bar_disabled_writes_nothing():
    stream = _FakeStream(isatty_value=True)
    progress = _ProgressBar(label="Testing", total=10, enabled=False, stream=stream)

    progress.update(5)
    progress.close()

    assert stream.getvalue() == ""


def test_progress_bar_enabled_writes_carriage_return_and_newline():
    stream = _FakeStream(isatty_value=True)
    progress = _ProgressBar(
        label="Testing",
        total=10,
        total_units=4,
        enabled=True,
        stream=stream,
    )

    progress.update(5, completed_units=2)
    progress.close()

    output = stream.getvalue()
    assert "\rTesting:  50% ▕" in output
    assert "▮" * 12 in output
    assert "▯" * 12 in output
    assert "5/10 records" in output
    assert output.endswith("\n")


def test_progress_bar_caps_progress_at_total():
    stream = _FakeStream(isatty_value=True)
    progress = _ProgressBar(
        label="Testing",
        total=10,
        total_units=4,
        enabled=True,
        stream=stream,
    )

    progress.update(25, completed_units=8)

    assert "10/10 records" in stream.getvalue()
    assert f"▕{'▮' * 24}▏" in stream.getvalue()


def test_progress_bar_disables_live_output_for_non_tty_stream():
    stream = _FakeStream(isatty_value=False)
    progress = _ProgressBar(label="Testing", total=10, stream=stream)

    progress.update(5)

    assert progress.enabled is False
    assert stream.getvalue() == ""


def test_progress_bar_disables_itself_when_stream_cannot_render():
    stream = _BrokenWriteStream(isatty_value=True)
    progress = _ProgressBar(
        label="Testing",
        total=10,
        total_units=4,
        enabled=True,
        stream=stream,
    )

    progress.update(5, completed_units=2)
    progress.close()

    assert progress.enabled is False


def test_progress_bar_ascii_fallback_uses_plain_glyphs():
    stream = _AsciiStream(isatty_value=True)
    progress = _ProgressBar(
        label="Testing",
        total=10,
        total_units=4,
        enabled=True,
        stream=stream,
    )

    progress.update(5, completed_units=2)
    progress.close()

    output = stream.getvalue()
    assert "[" in output and "]" in output
    assert "#" in output and "-" in output
    assert "▕" not in output and "▮" not in output


def test_progress_bar_close_without_render_writes_nothing():
    stream = _FakeStream(isatty_value=True)
    progress = _ProgressBar(label="Testing", total=10, enabled=True, stream=stream)

    progress.close()

    assert stream.getvalue() == ""


def test_progress_bar_clears_leftover_characters_on_shorter_render():
    stream = _FakeStream(isatty_value=True)
    progress = _ProgressBar(
        label="Testing",
        total=10,
        total_units=4,
        enabled=True,
        stream=stream,
    )

    progress.update(10, completed_units=4)
    progress.update(1, completed_units=1)

    output = stream.getvalue()
    assert "\rTesting: 100%" in output
    assert "\rTesting:  10%" in output
    assert output.endswith(" " * 2) or "  " in output.split("\r")[-1]


def test_prepare_accepts_local_csv_path_input(con, tmp_path):
    input_csv = tmp_path / "canonical.csv"
    _write_raw_canonical_csv(input_csv, CANONICAL_RECORDS)

    prepare_canonical_folder(input_csv, output_folder=tmp_path / "prepared", con=con)

    assert (tmp_path / "prepared" / "ukam_canonical_addresses.parquet").exists()
    assert (tmp_path / "prepared" / "ukam_term_frequencies.parquet").exists()
    assert (tmp_path / "prepared" / "ukam_inverted_index.parquet").exists()
    assert (tmp_path / "prepared" / "ukam_manifest.json").exists()


def test_prepare_accepts_list_of_local_csv_paths(con, tmp_path):
    first_csv = tmp_path / "canonical_part_1.csv"
    second_csv = tmp_path / "canonical_part_2.csv"
    _write_raw_canonical_csv(first_csv, CANONICAL_RECORDS[:2])
    _write_raw_canonical_csv(second_csv, CANONICAL_RECORDS[2:])

    prepare_canonical_folder(
        [first_csv, second_csv],
        output_folder=tmp_path / "prepared",
        con=con,
        output_chunk_count=2,
    )

    chunk_files = sorted(
        (tmp_path / "prepared" / "ukam_canonical_addresses_chunks").glob("*.parquet")
    )
    assert len(chunk_files) == 2
    assert (tmp_path / "prepared" / "ukam_manifest.json").exists()


def test_prepare_can_create_chunked_canonical_output(con, canonical_data, tmp_path):
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
        output_chunk_count=3,
        overwrite=True,
    )

    chunk_dir = tmp_path / "ukam_canonical_addresses_chunks"
    chunk_files = sorted(chunk_dir.glob("*.parquet"))

    assert chunk_dir.exists()
    assert len(chunk_files) == 3
    assert chunk_files[0].name == "canonical_addresses_chunk_00001_of_00003.parquet"
    assert chunk_files[1].name == "canonical_addresses_chunk_00002_of_00003.parquet"
    assert chunk_files[2].name == "canonical_addresses_chunk_00003_of_00003.parquet"
    assert not (tmp_path / "ukam_canonical_addresses.parquet").exists()


def test_prepare_sorts_canonical_parquet_for_compression(con, canonical_data, tmp_path):
    con.execute("SET threads = 8").fetchall()
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
        overwrite=True,
    )

    assert con.read_parquet(str(tmp_path / "ukam_canonical_addresses.parquet")).select(
        "postcode, unique_id"
    ).fetchall() == [
        ("B1 1AA", "C3"),
        ("M1 1AA", "C2"),
        ("SW1A 1AA", "C1"),
    ]
    assert con.execute("SELECT current_setting('threads')").fetchall()[0][0] == 8


@pytest.mark.parametrize("output_chunk_count", [1, 3])
@pytest.mark.parametrize("add_debug_features", [False, True])
def test_prepared_canonical_schema_matches_debug_option(
    con,
    canonical_data,
    tmp_path,
    output_chunk_count,
    add_debug_features,
):
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
        output_chunk_count=output_chunk_count,
        add_debug_features=add_debug_features,
        overwrite=True,
    )

    if output_chunk_count == 1:
        canonical_paths = [tmp_path / "ukam_canonical_addresses.parquet"]
    else:
        canonical_paths = sorted(
            (tmp_path / "ukam_canonical_addresses_chunks").glob("*.parquet")
        )

    canonical_relation = con.read_parquet([str(path) for path in canonical_paths])
    columns = set(canonical_relation.columns)
    manifest = json.loads((tmp_path / "ukam_manifest.json").read_text())
    loaded_relation = load_prepared_canonical_data(tmp_path, con=con).addresses
    loaded_columns = set(loaded_relation.columns)
    expected_numeric_token_views = (
        canonical_relation.select(
            """
        unique_id,
        list_extract(regexp_extract_all(
            array_to_string(numeric_tokens, ' '), '\\d+'), 2) AS numeric_token_2,
        list_extract(regexp_extract_all(
            array_to_string(numeric_tokens, ' '), '\\d+'), 3) AS numeric_token_3
        """
        )
        .order("unique_id")
        .fetchall()
    )
    actual_numeric_token_views = (
        loaded_relation.select(
            """
        unique_id,
        numeric_token_2,
        numeric_token_3
        """
        )
        .order("unique_id")
        .fetchall()
    )

    assert "very_unusual_tokens_arr" not in columns
    assert actual_numeric_token_views == expected_numeric_token_views
    assert {"numeric_token_2", "numeric_token_3"}.isdisjoint(columns)
    assert {
        "tf_numeric_token_1",
        "tf_numeric_token_2",
        "tf_numeric_token_3",
    }.isdisjoint(columns)
    assert ("original_address_concat" in columns) is add_debug_features
    assert {
        "distinguishing_adj_start_tokens",
        "distinguishing_lexical_tokens",
    }.isdisjoint(columns) is (not add_debug_features)
    compact_columns = {"ukam_distinguishing_prefix_length", "ukam_local_key_parts"}
    assert compact_columns <= columns
    assert compact_columns.isdisjoint(loaded_columns)
    assert {
        "common_adj_start_tokens",
        "distinguishing_token_parts",
        "local_key_index",
    }.isdisjoint(columns)
    debug_columns = {
        "original_address_concat",
        "numeric_role_keys",
        "numeric_broad_roles",
        "distinguishing_structural_tokens",
        "distinguishing_adj_start_tokens",
        "distinguishing_lexical_tokens",
    }
    assert debug_columns.issubset(columns) is add_debug_features
    assert {
        "common_adj_start_tokens",
        "distinguishing_adj_start_tokens",
        "distinguishing_lexical_tokens",
        "local_key_index",
    }.issubset(loaded_columns)
    assert "clean_full_address_tokens" in columns
    assert "clean_full_address" not in columns
    expected_clean_address_views = (
        canonical_relation.select(
            "unique_id, array_to_string(clean_full_address_tokens, ' ') "
            "AS clean_full_address"
        )
        .order("unique_id")
        .fetchall()
    )
    actual_clean_address_views = (
        loaded_relation.select("unique_id, clean_full_address")
        .order("unique_id")
        .fetchall()
    )
    assert actual_clean_address_views == expected_clean_address_views
    assert canonical_relation.count("*").fetchall()[0][0] == 3
    assert manifest["preparation_options"] == {
        "output_chunk_count": output_chunk_count,
        "derive_distinguishing_wrt_adjacent_records": True,
        "add_debug_features": add_debug_features,
        "preparation_mode": "medium",
        "feature_profile_version": 2,
        "retrieval_policy": "ukam_hybrid_v1",
    }

    for canonical_path in canonical_paths:
        relative_name = str(canonical_path.relative_to(tmp_path))
        physical_columns = set(con.read_parquet(str(canonical_path)).columns)
        assert set(manifest["files"][relative_name]["columns"]) == physical_columns


def test_old_manifest_without_preparation_options_still_loads(
    con, mutable_prepared_folder
):
    manifest_path = mutable_prepared_folder / "ukam_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest.pop("preparation_options")
    manifest_path.write_text(json.dumps(manifest))

    loaded = load_prepared_canonical_data(mutable_prepared_folder, con=con)

    assert loaded.addresses.count("*").fetchall()[0][0] == 3


def test_legacy_string_only_canonical_rehydrates_tokens(con, mutable_prepared_folder):
    canonical_path = mutable_prepared_folder / "ukam_canonical_addresses.parquet"
    legacy_path = mutable_prepared_folder / "ukam_canonical_addresses.legacy.parquet"
    con.execute(
        f"""
        COPY (
            SELECT * EXCLUDE (clean_full_address_tokens),
                array_to_string(clean_full_address_tokens, ' ')
                    AS clean_full_address
            FROM read_parquet('{canonical_path}')
        ) TO '{legacy_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    ).fetchall()
    canonical_path.unlink()
    legacy_path.rename(canonical_path)

    loaded = load_prepared_canonical_data(mutable_prepared_folder, con=con)

    assert "clean_full_address" in loaded.addresses.columns
    assert "clean_full_address_tokens" in loaded.addresses.columns
    assert (
        loaded.addresses.order("unique_id")
        .select("clean_full_address_tokens")
        .limit(1)
        .fetchall()
    )[0] == (["1", "HIGH", "STREET", "LONDON"],)


def test_v1_2_0_prepared_canonical_rehydrates_sub_premise_location(con):
    """Legacy prepared canonical data receives the current nullable field."""
    with pytest.warns(UserWarning, match="v1.2.0"):
        loaded = load_prepared_canonical_data(
            Path(__file__).parent / "data" / "ukam_prepared_canonical",
            con=con,
        )

    assert "sub_premise_location" in loaded.addresses.columns
    assert (
        loaded.addresses.filter("sub_premise_location IS NOT NULL")
        .count("*")
        .limit(1)
        .fetchall()
    )[0] == (0,)


def test_prepare_show_progress_false_suppresses_live_output(
    con, canonical_data, tmp_path, monkeypatch
):
    stream = _FakeStream(isatty_value=True)
    monkeypatch.setattr(progress_helpers.sys, "stderr", stream)

    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path / "prepared",
        con=con,
        overwrite=True,
        show_progress=False,
    )

    assert stream.getvalue() == ""


def test_prepare_progress_stages_logs_boundaries_without_chunk_updates(
    con, canonical_data, tmp_path, monkeypatch, caplog
):
    stream = _FakeStream(isatty_value=True)
    monkeypatch.setattr(progress_helpers.sys, "stderr", stream)

    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp_path / "prepared",
            con=con,
            overwrite=True,
            show_progress="stages",
        )

    messages = [record.getMessage() for record in caplog.records]

    assert any(message.startswith("Cleaning and preprocessing:") for message in messages)
    assert any(
        message.startswith("Cleaning and preprocessing completed:")
        for message in messages
    )
    assert not any("chunk 1/" in message for message in messages)
    assert stream.getvalue() == ""


def test_prepare_progress_off_suppresses_stage_status_logs(
    con, canonical_data, tmp_path, caplog
):
    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp_path / "prepared",
            con=con,
            overwrite=True,
            show_progress="off",
        )

    stage_prefixes = (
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


def test_prepare_default_show_progress_enables_live_output(
    con, canonical_data, tmp_path, monkeypatch
):
    enabled_values: list[bool] = []

    class _RecordingProgressBar:
        def __init__(
            self,
            *,
            label: str,
            total: int,
            total_units: int | None = None,
            enabled: bool = True,
            stream: object | None = None,
        ) -> None:
            del label, total, total_units, stream
            enabled_values.append(enabled)

        def update(
            self,
            current: int,
            *,
            completed_units: int | None = None,
        ) -> None:
            del current, completed_units

        def close(self) -> None:
            return None

    monkeypatch.setattr(chunking_strategies, "_ProgressBar", _RecordingProgressBar)

    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path / "prepared",
        con=con,
        overwrite=True,
    )

    assert enabled_values
    assert all(value is True for value in enabled_values)


def test_prepare_logs_stage_and_batch_progress(con, canonical_data, tmp_path, caplog):
    with caplog.at_level(logging.DEBUG, logger="uk_address_matcher"):
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp_path / "prepared",
            con=con,
            overwrite=True,
            show_progress=True,
        )

    info_messages = [
        record.getMessage() for record in caplog.records if record.levelno == logging.INFO
    ]
    assert "Cleaning and preprocessing: 3 records" in info_messages
    assert any(
        message.startswith("Cleaning and preprocessing completed:")
        for message in info_messages
    )
    assert "Applying term frequencies: 3 records" in info_messages
    assert any(
        message.startswith("Applying term frequencies completed:")
        for message in info_messages
    )
    assert any(
        message.startswith("Building inverted index (bigram): chunk 1/10,")
        for message in info_messages
    )
    assert all("chunk 1/1," not in message for message in info_messages)
    progress_glyphs = ("█", "░", "▕", "▏", "▮", "▯")
    assert all(
        all(glyph not in message for glyph in progress_glyphs)
        for message in info_messages
    )


@pytest.mark.parametrize(
    ("input_value", "reader_name", "expected_argument"),
    [
        (
            "s3://bucket/input/os_fake.csv",
            "read_csv",
            "s3://bucket/input/os_fake.csv",
        ),
        (
            "gs://bucket/input/data.parquet?version=1",
            "read_parquet",
            "gs://bucket/input/data.parquet?version=1",
        ),
        (
            [
                "abfs://container/input/part-1.csv",
                "abfs://container/input/part-2.csv",
            ],
            "read_csv",
            [
                "abfs://container/input/part-1.csv",
                "abfs://container/input/part-2.csv",
            ],
        ),
    ],
)
def test_coerce_prepare_input_reads_cloud_paths_with_duckdb(
    input_value, reader_name, expected_argument
):
    con = MagicMock()
    relation = _fake_relation(
        columns=["unique_id", "address_concat", "postcode"],
        row_count=3,
    )
    getattr(con, reader_name).return_value = relation

    result = _coerce_prepare_input_to_relation(input_value, con=con)

    assert result is relation
    getattr(con, reader_name).assert_called_once_with(expected_argument)


def test_coerce_prepare_input_projects_original_address_concat():
    con = MagicMock()
    original_relation = MagicMock()
    projected_relation = _fake_relation(
        columns=["unique_id", "original_address_concat", "address_concat"],
        row_count=3,
    )
    original_relation.columns = ["unique_id", "original_address_concat"]
    original_relation.project.return_value = projected_relation
    con.read_csv.return_value = original_relation

    result = _coerce_prepare_input_to_relation("s3://bucket/input/raw.csv", con=con)

    assert result is projected_relation
    original_relation.project.assert_called_once_with(
        "*, original_address_concat AS address_concat"
    )


@pytest.mark.parametrize("invalid_chunk_count", [0, -1, -10])
def test_prepare_rejects_non_positive_output_chunk_count(
    con, canonical_data, tmp_path, invalid_chunk_count
):
    with pytest.raises(ValueError, match="output_chunk_count must be at least 1"):
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp_path,
            con=con,
            output_chunk_count=invalid_chunk_count,
            overwrite=True,
        )


def test_prepare_rejects_output_chunk_count_above_supported_digits(
    con, canonical_data, tmp_path
):
    with pytest.raises(ValueError, match="output_chunk_count must be at most"):
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp_path,
            con=con,
            output_chunk_count=MAX_CHUNK_COUNT + 1,
            overwrite=True,
        )


@pytest.mark.parametrize("invalid_chunk_count", [0, -1, -10])
def test_prepare_rejects_non_positive_cleaning_num_chunks(
    con, canonical_data, tmp_path, invalid_chunk_count
):
    with pytest.raises(ValueError, match="cleaning_num_chunks must be at least 1"):
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp_path,
            con=con,
            cleaning_num_chunks=invalid_chunk_count,
            overwrite=True,
        )


def test_prepare_rejects_cleaning_num_chunks_above_supported_digits(
    con, canonical_data, tmp_path
):
    with pytest.raises(ValueError, match="cleaning_num_chunks must be at most"):
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp_path,
            con=con,
            cleaning_num_chunks=MAX_CHUNK_COUNT + 1,
            overwrite=True,
        )


def test_resume_canonical_across_interrupted_stages(tmp_path, monkeypatch, caplog):
    source = tmp_path / "input.csv"
    _write_raw_canonical_csv(source, CANONICAL_RECORDS)
    folder = tmp_path / "output"
    path = folder / "ukam_manifest.json"

    def run(chunks):
        with duckdb.connect(config={"threads": 1}) as connection:
            prepare_canonical_folder(
                source,
                folder,
                con=connection,
                cleaning_num_chunks=chunks,
                output_chunk_count=2,
                show_progress="off",
            )

    def interrupt(*args, **kwargs):
        raise MemoryError("interrupted")

    def repeated(*args, **kwargs):
        pytest.fail("Repeated a completed stage")

    with monkeypatch.context() as patch:
        patch.setattr(chunking_strategies, "prepare_data_for_matching", interrupt)
        with pytest.raises(MemoryError, match="interrupted"):
            run(1)
    progress = json.loads(path.read_text())
    assert progress["status"] == "in_progress"
    assert set(progress["stages"]) == {"precleaned", "term_frequencies"}
    assert all((folder / name).is_file() for name in progress["files"])

    monkeypatch.setattr(chunking_strategies, "clean_data_pre_term_frequencies", repeated)
    monkeypatch.setattr(
        chunking_strategies, "_derive_term_frequencies_from_precleaned", repeated
    )
    with monkeypatch.context() as patch:
        patch.setattr(chunking_strategies, "_derive_postcode_features", interrupt)
        with pytest.raises(MemoryError, match="interrupted"):
            run(2)
    progress = json.loads(path.read_text())
    assert set(progress["stages"]) == {"cleaned", "term_frequencies", "base_index"}

    monkeypatch.setattr(chunking_strategies, "prepare_data_for_matching", repeated)
    monkeypatch.setattr(chunking_strategies, "derive_inverted_index", repeated)
    with monkeypatch.context() as patch:
        patch.setattr(
            f"{prepare_canonical_folder.__module__}._write_hybrid_sidecar", interrupt
        )
        with pytest.raises(MemoryError, match="interrupted"):
            run(2)
    progress = json.loads(path.read_text())
    assert len(progress["stages"]["canonical_addresses"]) == 2
    with duckdb.connect() as connection, pytest.raises(ValueError, match="incomplete"):
        load_prepared_canonical_data(folder, connection)

    monkeypatch.setattr(chunking_strategies, "_derive_postcode_features", repeated)
    caplog.set_level(logging.INFO, logger="uk_address_matcher")
    run(1)
    assert "Resuming interrupted canonical preparation." in caplog.messages
    assert "Will rebuild the hybrid index." in caplog.messages
    assert any(
        msg.startswith("Will reuse") and "canonical addresses" in msg
        for msg in caplog.messages
    )
    complete = json.loads(path.read_text())
    assert complete["status"] == "complete"
    assert complete["row_counts"] == progress["row_counts"]
    assert complete["stages"]["hybrid"]
    assert not (folder / ".ukam_checkpoints").exists()
    assert set(complete["files"]) == {
        file.relative_to(folder).as_posix() for file in folder.rglob("*.parquet")
    }
    with duckdb.connect() as connection:
        addresses = load_prepared_canonical_data(folder, connection).addresses
        assert addresses.project("unique_id, clean_full_address").order(
            "unique_id"
        ).fetchall() == [
            (row["unique_id"], row["address_concat"].upper()) for row in CANONICAL_RECORDS
        ]


def test_repair_lookups_and_upgrade_without_recleaning(
    con, mutable_prepared_folder, canonical_data, monkeypatch, caplog
):
    folder = mutable_prepared_folder
    path = folder / "ukam_manifest.json"
    before = json.loads(path.read_text())
    before["ukam_version"] = "2.0.0"
    before["stage_versions"]["district_endings"] = [0]
    path.write_text(json.dumps(before))
    monkeypatch.setattr("uk_address_matcher.__version__", "2.0.1")
    canonical = folder / "ukam_canonical_addresses.parquet"
    original_time = canonical.stat().st_mtime_ns
    district = folder / DISTRICT_ENDINGS_FILENAME
    district.touch()
    original_district = district.stat().st_mtime_ns
    frequencies = folder / "ukam_term_frequencies.parquet"
    expected = con.read_parquet(str(frequencies)).order("token").fetchall()
    frequencies.unlink()
    index = folder / "ukam_inverted_index.parquet"
    expected_index = con.read_parquet(str(index)).order("index_strategy, key").fetchall()
    with index.open("r+b") as stream:
        stream.write(b"Oops")  # Same size, wrong checksum.

    def unexpected_clean(*args, **kwargs):
        pytest.fail("The canonical tokens are reusable")

    monkeypatch.setattr(
        chunking_strategies, "clean_data_pre_term_frequencies", unexpected_clean
    )
    caplog.set_level(logging.INFO, logger="uk_address_matcher")
    prepare_canonical_folder(
        canonical_data, folder, con=con, preparation_mode="high", cleaning_num_chunks=1
    )
    plan = caplog.text.partition("Saved canonical preparation checkpoint")[0]
    assert f"Found an existing canonical folder at '{folder}'" in plan
    assert "Updating the prepared folder from UKAM 2.0.0 to 2.0.1" in plan
    assert f"Will generate missing file '{frequencies.name}'" in plan
    assert f"Will rebuild '{district.name}'" in plan
    assert f"Will rebuild '{index.name}'" in plan
    assert "Resuming interrupted" not in plan
    after = json.loads(path.read_text())
    assert after["ukam_version"] == "2.0.1"
    assert after["hybrid"] == before["hybrid"]
    assert after["row_counts"] == before["row_counts"]
    assert canonical.stat().st_mtime_ns == original_time
    assert district.stat().st_mtime_ns != original_district
    loaded = load_prepared_canonical_data(folder, con)
    assert loaded.term_frequencies.order("token").fetchall() == expected
    assert loaded.inverted_index.order("index_strategy, key").fetchall() == expected_index


def test_version_only_upgrade_never_publishes_an_incomplete_folder(
    con, mutable_prepared_folder, canonical_data, monkeypatch, caplog
):
    folder = mutable_prepared_folder
    path = folder / "ukam_manifest.json"
    before = json.loads(path.read_text())
    before["ukam_version"] = "2.0.0"
    path.write_text(json.dumps(before))
    monkeypatch.setattr("uk_address_matcher.__version__", "2.0.1")
    replace = Path.replace
    statuses = []

    def observe_publish(source, target):
        if target == path:
            statuses.append(json.loads(source.read_text())["status"])
        return replace(source, target)

    monkeypatch.setattr(Path, "replace", observe_publish)
    caplog.set_level(logging.INFO, logger="uk_address_matcher")
    prepare_canonical_folder(canonical_data, folder, con=con, preparation_mode="high")
    assert "Only ukam_manifest.json will change." in caplog.text
    assert "Will rebuild" not in caplog.text
    after = json.loads(path.read_text())
    assert statuses == ["complete"]
    assert after["ukam_version"] == "2.0.1"
    assert after["files"] == before["files"]
    assert after["row_counts"] == before["row_counts"]


def test_resume_rejects_incompatible_folders(
    con, mutable_prepared_folder, canonical_data
):
    folder = mutable_prepared_folder
    path = folder / "ukam_manifest.json"
    original = path.read_bytes()
    changed = canonical_data.project("* REPLACE ('DIFFERENT' AS address_concat)")
    with pytest.raises(ValueError, match="input"):
        prepare_canonical_folder(changed, folder, con=con, preparation_mode="high")
    with pytest.raises(ValueError, match="preparation"):
        prepare_canonical_folder(canonical_data, folder, con=con, preparation_mode="low")
    assert path.read_bytes() == original
    manifest = json.loads(original)
    manifest["ukam_version"] = "1.6.0"
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="major"):
        prepare_canonical_folder(canonical_data, folder, con=con, preparation_mode="high")
    assert json.loads(path.read_text()) == manifest
    path.write_text("{")
    with pytest.raises(ValueError, match="Cannot read the preparation manifest"):
        prepare_canonical_folder(canonical_data, folder, con=con, preparation_mode="high")
    assert path.read_text() == "{"
    path.unlink()
    with pytest.raises(FileExistsError, match="without a manifest"):
        prepare_canonical_folder(canonical_data, folder, con=con, preparation_mode="high")


def test_resume_rebuilds_incomplete_canonical_chunk_set(
    con, tmp_path, canonical_data, caplog
):
    def prepare():
        prepare_canonical_folder(
            canonical_data,
            tmp_path,
            con=con,
            preparation_mode="low",
            output_chunk_count=2,
            cleaning_num_chunks=1,
        )

    prepare()
    manifest = json.loads((tmp_path / "ukam_manifest.json").read_text())
    first, second = [
        tmp_path / name for name in manifest["stages"]["canonical_addresses"]
    ]
    index = tmp_path / "ukam_inverted_index.parquet"
    index_time = index.stat().st_mtime_ns
    first.unlink()
    with pytest.raises(ValueError, match="Canonical files differ"):
        load_prepared_canonical_data(tmp_path, con)
    caplog.set_level(logging.INFO, logger="uk_address_matcher")
    prepare()
    assert "Will rebuild all 2 canonical address chunks" in caplog.text
    assert "Updating the prepared folder" not in caplog.text
    assert first.exists() and second.exists()
    assert index.stat().st_mtime_ns == index_time
    addresses = load_prepared_canonical_data(tmp_path, con).addresses
    assert addresses.order("ukam_address_id").select("ukam_address_id").fetchall() == [
        (1,),
        (2,),
        (3,),
    ]


def test_repair_hybrid_keeps_compatible_core_files(
    con, canonical_data, mutable_prepared_folder
):
    folder = mutable_prepared_folder
    path = folder / "ukam_manifest.json"
    manifest = json.loads(path.read_text())
    (folder / manifest["stages"]["hybrid"][0]).unlink()
    times = {
        name: (folder / name).stat().st_mtime_ns
        for name in manifest["files"]
        if name not in manifest["stages"]["hybrid"]
    }
    prepare_canonical_folder(canonical_data, folder, con=con, preparation_mode="high")
    repaired = json.loads(path.read_text())
    assert repaired["status"] == "complete"
    assert repaired["row_counts"] == manifest["row_counts"]
    assert repaired["hybrid"]["directory"] != manifest["hybrid"]["directory"]
    assert all((folder / name).is_file() for name in repaired["files"])
    assert all((folder / name).stat().st_mtime_ns == t for name, t in times.items())


def test_prepare_overwrite_false_raises(con, canonical_data, caplog):
    with tempfile.TemporaryDirectory() as tmp:
        prepare_canonical_folder(
            canonical_data, output_folder=tmp, con=con, overwrite=True
        )
        caplog.set_level(logging.INFO, logger="uk_address_matcher")
        with pytest.raises(FileExistsError):
            prepare_canonical_folder(
                canonical_data, output_folder=tmp, con=con, overwrite=False
            )
        assert (
            "The prepared folder is up to date. No files will change." in caplog.messages
        )


def test_prepare_overwrite_true_succeeds(con, canonical_data, caplog):
    with tempfile.TemporaryDirectory() as tmp:
        prepare_canonical_folder(
            canonical_data, output_folder=tmp, con=con, overwrite=True
        )
        caplog.set_level(logging.INFO, logger="uk_address_matcher")
        prepare_canonical_folder(
            canonical_data, output_folder=tmp, con=con, overwrite=True
        )
        assert "Found an existing canonical folder" not in caplog.text


@pytest.mark.parametrize("add_debug_features", [False, True])
def test_prepare_remote_csv_input_writes_remote_output(
    monkeypatch, add_debug_features, mock_remote_hybrid
):
    from uk_address_matcher.cleaning import chunking_strategies

    con = MagicMock()
    raw_relation = _fake_relation(
        columns=["unique_id", "address_concat", "postcode"],
        row_count=3,
    )
    con.read_csv.return_value = raw_relation
    con.read_parquet.side_effect = FileNotFoundError("missing")

    tf_relation = _fake_relation(columns=["token", "count"], row_count=4)
    inverted_relation = _fake_relation(columns=["token", "address_id"], row_count=5)
    clean_relation = _fake_relation(
        columns=[
            "unique_id",
            "postcode",
            "clean_full_address",
            "clean_full_address_tokens",
            "ukam_address_id",
        ],
        row_count=3,
    )
    roadlike_places = _fake_relation(
        columns=["candidate_phrase", "terminal_token"],
        row_count=2,
    )
    district_endings = _fake_relation(columns=["district", "endings"], row_count=1)

    monkeypatch.setattr(
        chunking_strategies,
        "clean_data_pre_term_frequencies",
        lambda data, con, num_of_chunks, show_progress=True, **kwargs: clean_relation,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "_derive_term_frequencies_from_precleaned",
        lambda data, con: tf_relation,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "prepare_data_for_matching",
        lambda *args, **kwargs: clean_relation,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "_add_canonical_road_blocking_keys",
        lambda addresses, con, **kwargs: addresses,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "_derive_postcode_features",
        lambda data, con, **kwargs: (
            roadlike_places,
            clean_relation,
            None,
            district_endings,
        ),
    )
    monkeypatch.setattr(
        chunking_strategies,
        "derive_inverted_index",
        lambda df_clean, con, num_of_chunks, show_progress=True, **kwargs: (
            inverted_relation
        ),
    )
    feature_attachment = MagicMock(return_value=clean_relation)
    monkeypatch.setattr(
        "uk_address_matcher.cleaning.chunking_strategies._attach_canonical_features",
        feature_attachment,
    )
    prepare_canonical_folder(
        "s3://bucket/input/canonical.csv",
        "s3://bucket/output/prepared",
        con=con,
        add_debug_features=add_debug_features,
        preparation_mode="high",
    )

    feature_attachment.assert_called_once()
    con.read_csv.assert_called_once_with("s3://bucket/input/canonical.csv")

    copy_sql = [
        call.args[0]
        for call in con.execute.call_args_list
        if call.args and "COPY" in call.args[0]
    ]

    def _written(path: str) -> bool:
        return any(f"TO '{path}'" in sql for sql in copy_sql)

    parquet_copies = [sql for sql in copy_sql if "FORMAT PARQUET" in sql]
    assert parquet_copies
    assert all("PARQUET_VERSION V2" in sql for sql in parquet_copies)
    assert all("COMPRESSION ZSTD" in sql for sql in parquet_copies)
    inverted_index_copies = [
        sql for sql in parquet_copies if "ukam_inverted_index.parquet" in sql
    ]
    other_copies = [
        sql for sql in parquet_copies if "ukam_inverted_index.parquet" not in sql
    ]
    assert len(inverted_index_copies) == 1
    assert "COMPRESSION_LEVEL 9" in inverted_index_copies[0]
    assert (
        "ORDER BY index_strategy, left(key, 1), unique_ids, key"
        in (inverted_index_copies[0])
    )
    assert all("COMPRESSION_LEVEL 6" in sql for sql in other_copies)
    assert all("ROW_GROUP_SIZE 122880" in sql for sql in parquet_copies)

    assert _written("s3://bucket/output/prepared/ukam_term_frequencies.parquet")
    assert _written("s3://bucket/output/prepared/ukam_inverted_index.parquet")
    assert _written("s3://bucket/output/prepared/ukam_canonical_addresses.parquet")
    assert _written("s3://bucket/output/prepared/roadlike_places.parquet")
    assert _written(f"s3://bucket/output/prepared/{DISTRICT_ENDINGS_FILENAME}")
    assert any(
        "ukam_manifest.json" in call.args[0]
        for call in con.execute.call_args_list
        if call.args
    )
    manifest_parameters = [
        call.args[1]
        for call in con.execute.call_args_list
        if len(call.args) > 1 and "preparation_options" in str(call.args[0])
    ]
    assert json.loads(manifest_parameters[0][4]) == {
        "add_debug_features": add_debug_features,
        "preparation_mode": "high",
        "feature_profile_version": 2,
        "retrieval_policy": "ukam_hybrid_v1",
    }
    assert mock_remote_hybrid.call_args.args[2] == "s3://bucket/output/prepared"
    assert json.loads(manifest_parameters[0][7]) == {"policy_id": "ukam_hybrid_v1"}


@pytest.mark.parametrize("add_debug_features", [False, True])
def test_prepare_remote_output_writes_chunked_paths(
    monkeypatch, add_debug_features, mock_remote_hybrid
):
    from uk_address_matcher.cleaning import chunking_strategies

    con = MagicMock()
    raw_relation = _fake_relation(
        columns=["unique_id", "address_concat", "postcode"],
        row_count=3,
    )
    con.read_csv.return_value = raw_relation
    con.read_parquet.side_effect = FileNotFoundError("missing")

    tf_relation = _fake_relation(columns=["token", "count"], row_count=4)
    inverted_relation = _fake_relation(columns=["token", "address_id"], row_count=5)
    clean_relation = _fake_relation(
        columns=[
            "unique_id",
            "postcode",
            "clean_full_address",
            "clean_full_address_tokens",
            "ukam_address_id",
        ],
        row_count=3,
    )
    roadlike_places = _fake_relation(
        columns=["candidate_phrase", "terminal_token"],
        row_count=2,
    )
    district_endings = _fake_relation(columns=["district", "endings"], row_count=1)

    chunk_queries = []
    for row_count in (2, 1):
        chunk_query = _fake_relation(
            columns=["unique_id", "address_concat", "postcode"],
            row_count=row_count,
        )
        chunk_queries.append(chunk_query)
    con.sql.side_effect = chunk_queries

    monkeypatch.setattr(
        chunking_strategies,
        "clean_data_pre_term_frequencies",
        lambda data, con, num_of_chunks, show_progress=True, **kwargs: clean_relation,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "_derive_term_frequencies_from_precleaned",
        lambda data, con: tf_relation,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "prepare_data_for_matching",
        lambda *args, **kwargs: clean_relation,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "_add_canonical_road_blocking_keys",
        lambda addresses, con, **kwargs: addresses,
    )
    monkeypatch.setattr(
        chunking_strategies,
        "_derive_postcode_features",
        lambda data, con, **kwargs: (
            roadlike_places,
            clean_relation,
            None,
            district_endings,
        ),
    )
    monkeypatch.setattr(
        chunking_strategies,
        "derive_inverted_index",
        lambda df_clean, con, num_of_chunks, show_progress=True, **kwargs: (
            inverted_relation
        ),
    )
    feature_attachment = MagicMock(return_value=clean_relation)
    monkeypatch.setattr(
        "uk_address_matcher.cleaning.chunking_strategies._attach_canonical_features",
        feature_attachment,
    )

    prepare_canonical_folder(
        "s3://bucket/input/canonical.csv",
        "s3://bucket/output/prepared",
        con=con,
        output_chunk_count=2,
        add_debug_features=add_debug_features,
    )

    feature_attachment.assert_called_once()
    copy_sql = [
        call.args[0]
        for call in con.execute.call_args_list
        if call.args and "COPY" in call.args[0]
    ]

    def _written(path: str) -> bool:
        return any(f"TO '{path}'" in sql for sql in copy_sql)

    assert _written(
        "s3://bucket/output/prepared/ukam_canonical_addresses_chunks/"
        "canonical_addresses_chunk_00001_of_00002.parquet"
    )
    assert _written(
        "s3://bucket/output/prepared/ukam_canonical_addresses_chunks/"
        "canonical_addresses_chunk_00002_of_00002.parquet"
    )
    manifest_parameters = [
        call.args[1]
        for call in con.execute.call_args_list
        if len(call.args) > 1 and "preparation_options" in str(call.args[0])
    ]
    assert json.loads(manifest_parameters[0][4]) == {
        "add_debug_features": add_debug_features,
        "preparation_mode": "medium",
        "feature_profile_version": 2,
        "retrieval_policy": "ukam_hybrid_v1",
    }


def test_prepared_canonical_chunks_are_compression_sorted_and_use_parquet_v2(
    con, tmp_path
):
    canonical = con.sql("""
        SELECT * FROM (VALUES
            (2::BIGINT, '2 BETA STREET', 'B2 2BB', 'z.parquet'),
            (1::BIGINT, '1 ALPHA STREET', 'A1 1AA', 'z.parquet'),
            (1::BIGINT, '1 ALPHA STREET', 'A1 1AA', 'a.parquet'),
            (3::BIGINT, '3 ALPHA STREET', 'A1 1AA', 'a.parquet')
        ) AS source(unique_id, address_concat, postcode, filename)
    """)

    prepare_canonical_folder(
        canonical,
        output_folder=tmp_path,
        con=con,
        output_chunk_count=2,
        overwrite=True,
    )

    chunk_paths = sorted((tmp_path / "ukam_canonical_addresses_chunks").glob("*.parquet"))
    addresses = con.read_parquet([str(path) for path in chunk_paths])
    physical_ids = addresses.select("ukam_address_id").fetchall()

    assert addresses.count("*").fetchall()[0][0] == 4
    assert sorted(physical_ids) == [(1,), (2,), (3,), (4,)]
    assert addresses.columns == con.read_parquet(str(chunk_paths[0])).columns

    for path in chunk_paths:
        chunk_addresses = con.read_parquet(str(path))
        physical_keys = chunk_addresses.select("postcode, unique_id").fetchall()
        assert physical_keys == sorted(physical_keys)
        parquet_file = pyarrow_parquet.ParquetFile(path)
        assert parquet_file.metadata.format_version.startswith("2.")
        metadata = con.execute(
            """
            SELECT row_group_num_rows, path_in_schema, compression, encodings
            FROM parquet_metadata(?)
            """,
            [str(path)],
        ).fetchall()
        assert metadata
        assert {row[2] for row in metadata} == {"ZSTD"}
        assert max(row[0] for row in metadata) <= 122_880

    id_type = con.execute(
        "DESCRIBE SELECT ukam_address_id FROM read_parquet(?)",
        [str(chunk_paths[0])],
    ).fetchall()[0][1]
    assert id_type == "INTEGER"

    inverted_index_path = tmp_path / "ukam_inverted_index.parquet"
    inverted_index = con.read_parquet(str(inverted_index_path))
    assert inverted_index.columns == ["key", "unique_ids", "index_strategy"]
    assert [str(value) for value in inverted_index.types] == [
        "VARCHAR",
        "BIGINT[]",
        "VARCHAR",
    ]
    inverted_index_row_count = inverted_index.count("*").fetchall()[0][0]
    assert inverted_index_row_count > 0
    assert (
        inverted_index.select("key, index_strategy")
        .distinct()
        .count("*")
        .fetchall()[0][0]
        == inverted_index_row_count
    )
    assert (
        inverted_index.fetchall()
        == inverted_index.order(
            "index_strategy, left(key, 1), unique_ids, key"
        ).fetchall()
    )

    index_parquet_file = pyarrow_parquet.ParquetFile(inverted_index_path)
    assert index_parquet_file.metadata.format_version.startswith("2.")
    index_metadata = con.execute(
        """
        SELECT row_group_num_rows, path_in_schema, compression, encodings
        FROM parquet_metadata(?)
        """,
        [str(inverted_index_path)],
    ).fetchall()
    assert index_metadata
    assert {row[2] for row in index_metadata} == {"ZSTD"}
    assert max(row[0] for row in index_metadata) <= 122_880
    unique_ids_encodings = [
        row[3] for row in index_metadata if row[1] == "unique_ids, list, element"
    ]
    assert unique_ids_encodings
    assert all("DELTA_BINARY_PACKED" in encodings for encodings in unique_ids_encodings)


def test_overwrite_clears_stale_files(con, canonical_data):
    """overwrite=True should remove temp files left by a previous interrupted run."""
    with tempfile.TemporaryDirectory() as tmp:
        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp,
            con=con,
            overwrite=True,
            preparation_mode="high",
        )

        stale = Path(tmp) / "ukam_manifest.json.tmp"
        stale.write_text("stale")
        assert stale.exists()

        stale_chunk_dir = Path(tmp) / "ukam_canonical_addresses_chunks"
        stale_chunk_dir.mkdir(parents=True, exist_ok=True)
        (stale_chunk_dir / "old_chunk.parquet").write_text("stale")
        legacy_minhash = Path(tmp) / "ukam_minhash_index.parquet"
        legacy_minhash.write_text("stale")

        stale_profile = Path(tmp) / DISTRICT_ENDINGS_FILENAME
        stale_profile.unlink()
        stale_profile.mkdir()

        prepare_canonical_folder(
            canonical_data,
            output_folder=tmp,
            con=con,
            overwrite=True,
            preparation_mode="high",
        )

        assert not stale.exists()
        assert not stale_chunk_dir.exists()
        assert stale_profile.is_file()
        assert not legacy_minhash.exists()
        assert (Path(tmp) / "ukam_manifest.json").exists()
        assert (Path(tmp) / "ukam_canonical_addresses.parquet").exists()


def test_manifest_contains_expected_fields(prepared_folder):
    manifest = json.loads((prepared_folder / "ukam_manifest.json").read_text())

    assert "ukam_version" in manifest
    assert "created_at" in manifest
    assert "created_with_duckdb_version" in manifest
    assert manifest["row_counts"]["canonical_addresses"] == 3
    assert manifest["row_counts"]["canonical_output_chunks"] == 1
    assert manifest["row_counts"]["roadlike_places"] > 0
    assert manifest["row_counts"]["district_endings"] == 0
    assert manifest["preparation_options"]["add_debug_features"] is False

    # Per-file metadata
    assert "files" in manifest
    addr_meta = manifest["files"]["ukam_canonical_addresses.parquet"]
    assert "size_bytes" in addr_meta
    assert "sha256" in addr_meta
    assert "columns" in addr_meta
    assert isinstance(addr_meta["columns"], list)
    assert len(addr_meta["columns"]) > 0
    road_meta = manifest["files"]["roadlike_places.parquet"]
    assert "sha256" in road_meta
    assert "columns" in road_meta
    assert len(road_meta["columns"]) > 0
    assert manifest["files"][DISTRICT_ENDINGS_FILENAME]["columns"] == [
        "district",
        "endings",
    ]


def test_manifest_version_mismatch_warns(con, mutable_prepared_folder):
    manifest_path = mutable_prepared_folder / "ukam_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["ukam_version"] = "0.0.0"
    manifest_path.write_text(json.dumps(manifest))

    with pytest.warns(UserWarning, match="v0.0.0"):
        load_prepared_canonical_data(mutable_prepared_folder, con=con)


def test_missing_manifest_warns(con, mutable_prepared_folder):
    """Loading from a folder with no manifest should warn."""
    (mutable_prepared_folder / "ukam_manifest.json").unlink()

    with pytest.warns(UserWarning, match="No manifest file found"):
        load_prepared_canonical_data(mutable_prepared_folder, con=con)


def test_file_size_mismatch_warns(con, mutable_prepared_folder):
    """A recorded size that doesn't match the actual file should warn."""
    manifest_path = mutable_prepared_folder / "ukam_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["files"]["ukam_canonical_addresses.parquet"]["size_bytes"] = 1
    manifest_path.write_text(json.dumps(manifest))

    with pytest.warns(UserWarning, match="size.*bytes"):
        load_prepared_canonical_data(mutable_prepared_folder, con=con)


def test_load_returns_prepared_canonical_relations_with_expected_row_counts(
    con, prepared_folder
):
    result = load_prepared_canonical_data(prepared_folder, con=con)

    assert isinstance(result, _PreparedCanonical)
    assert isinstance(result.addresses, duckdb.DuckDBPyRelation)
    assert isinstance(result.term_frequencies, duckdb.DuckDBPyRelation)
    assert isinstance(result.inverted_index, duckdb.DuckDBPyRelation)
    assert result.addresses.count("*").fetchall()[0][0] == 3
    assert result.term_frequencies.count("*").fetchall()[0][0] > 0
    assert result.inverted_index.count("*").fetchall()[0][0] > 0


@pytest.mark.parametrize("output_chunk_count", [1, 2])
def test_prepare_persists_distinguishing_tokens_with_array_types(
    con,
    tmp_path,
    output_chunk_count,
):
    canonical = con.sql(
        """
        SELECT * FROM (VALUES
            ('C1', 'FLAT A 1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            ('C2', '1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            ('C3', '9 SOLO ROAD YORK', 'Y1 1AA'),
            ('C4', 'BEECH FARM 1 HIGH STREET CAMDEN LONDON', 'N1 1AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    )
    prepare_canonical_folder(
        canonical,
        output_folder=tmp_path,
        con=con,
        output_chunk_count=output_chunk_count,
        overwrite=True,
        show_progress=False,
    )

    loaded = load_prepared_canonical_data(tmp_path, con=con).addresses
    column_types = dict(zip(loaded.columns, map(str, loaded.types)))
    actual = {
        unique_id: (prefix, lexical, suffix)
        for unique_id, prefix, lexical, suffix in loaded.project(
            """
            unique_id,
            distinguishing_adj_start_tokens,
            distinguishing_lexical_tokens,
            common_adj_start_tokens
            """
        ).fetchall()
    }

    assert column_types["distinguishing_adj_start_tokens"] == "VARCHAR[]"
    shared_suffix = ["1", "HIGH", "STREET", "CAMDEN", "LONDON"]
    assert actual == {
        "C1": (["FLAT", "A"], [], shared_suffix),
        "C2": ([], [], shared_suffix),
        "C3": ([], [], ["9", "SOLO", "ROAD", "YORK"]),
        "C4": (["BEECH", "FARM"], ["BEECH"], shared_suffix),
    }


def test_prepare_can_disable_distinguishing_token_derivation(con, tmp_path):
    prepare_canonical_folder(
        con.sql(
            """
            SELECT * FROM (VALUES
                ('C1', '1 HIGH STREET CAMDEN LONDON', 'N1 1AA')
            ) AS t(unique_id, address_concat, postcode)
            """
        ),
        output_folder=tmp_path,
        con=con,
        derive_distinguishing_wrt_adjacent_records=False,
        overwrite=True,
        show_progress=False,
    )

    loaded = load_prepared_canonical_data(tmp_path, con=con).addresses

    assert "distinguishing_adj_start_tokens" not in loaded.columns
    assert "common_adj_start_tokens" not in loaded.columns


def test_chunked_canonical_manifest_row_audit(con, canonical_data, tmp_path):
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
        output_chunk_count=3,
        overwrite=True,
    )

    manifest = json.loads((tmp_path / "ukam_manifest.json").read_text())
    chunk_files = sorted((tmp_path / "ukam_canonical_addresses_chunks").glob("*.parquet"))

    total_rows_across_chunks = sum(
        con.read_parquet(str(chunk_path)).count("*").fetchall()[0][0]
        for chunk_path in chunk_files
    )

    assert manifest["row_counts"]["canonical_addresses"] == 3
    assert manifest["row_counts"]["canonical_output_chunks"] == 3
    assert total_rows_across_chunks == manifest["row_counts"]["canonical_addresses"]


def test_load_reads_chunked_canonical_layout(con, canonical_data, tmp_path):
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
        output_chunk_count=4,
        overwrite=True,
    )

    result = load_prepared_canonical_data(tmp_path, con=con)

    assert isinstance(result, _PreparedCanonical)
    assert result.addresses.count("*").fetchall()[0][0] == 3


def test_load_accepts_string_path(con, prepared_folder):
    result = load_prepared_canonical_data(str(prepared_folder), con=con)
    assert result.addresses.count("*").fetchall()[0][0] == 3


def test_invalid_folder_raises(con):
    with pytest.raises(FileNotFoundError):
        load_prepared_canonical_data("/tmp/nonexistent_folder_xyz_123", con=con)


def test_corrupt_parquet_raises(con, mutable_prepared_folder):
    """A corrupt Parquet file should be caught during validation."""
    corrupt_path = mutable_prepared_folder / "ukam_canonical_addresses.parquet"
    corrupt_path.write_bytes(b"not a parquet file")

    with pytest.raises(FileNotFoundError, match="not a valid Parquet file"):
        load_prepared_canonical_data(mutable_prepared_folder, con=con)


@pytest.mark.parametrize("has_profile", [True, False])
def test_load_remote_folder_reads_chunked_layout_and_applies_filter(has_profile):
    folder_uri = "s3://test-bucket/prepared"

    addresses_rel = MagicMock()
    filtered_addresses_rel = MagicMock()
    addresses_rel.limit.return_value = addresses_rel
    addresses_rel.fetchone.return_value = (1,)
    addresses_rel.filter.return_value = filtered_addresses_rel

    tf_rel = MagicMock()
    tf_rel.limit.return_value = tf_rel
    tf_rel.fetchone.return_value = (1,)

    idx_rel = MagicMock()
    idx_rel.limit.return_value = idx_rel
    idx_rel.fetchone.return_value = (1,)
    profile_rel = MagicMock()

    con = MagicMock()

    def _read_parquet_side_effect(path):
        if path == f"{folder_uri}/ukam_term_frequencies.parquet":
            return tf_rel
        if path == f"{folder_uri}/ukam_inverted_index.parquet":
            return idx_rel
        if path == f"{folder_uri}/ukam_canonical_addresses_chunks/*.parquet":
            return addresses_rel
        if path == f"{folder_uri}/{DISTRICT_ENDINGS_FILENAME}":
            if has_profile:
                return profile_rel
            raise duckdb.IOException("HTTP 404")
        raise AssertionError(f"Unexpected path: {path}")

    con.read_parquet.side_effect = _read_parquet_side_effect

    result = load_prepared_canonical_data(
        folder_uri,
        con=con,
        canonical_address_filter="postcode = 'SW1A2AA'",
    )

    assert isinstance(result, _PreparedCanonical)
    assert result.addresses is filtered_addresses_rel
    assert result.term_frequencies is tf_rel
    assert result.inverted_index is idx_rel
    assert result.district_endings is (profile_rel if has_profile else None)
    addresses_rel.filter.assert_called_once_with("postcode = 'SW1A2AA'")


@pytest.mark.parametrize("has_manifest", [True, False])
def test_read_remote_preparation_profile(con, tmp_path, monkeypatch, has_manifest):
    options = {"preparation_mode": "high", "feature_profile_version": 1}
    manifest_path = tmp_path / "ukam_manifest.json"
    expected = {"preparation_options": options} if has_manifest else {}
    if has_manifest:
        manifest_path.write_text(json.dumps(expected))
    monkeypatch.setattr(
        "uk_address_matcher.prepare_canonical.join_remote_path",
        lambda folder, name: str(tmp_path / name),
    )
    assert _read_manifest("s3://test-bucket/prepared", con) == expected


def test_load_remote_folder_reads_single_dataset_directory_layout():
    folder_uri = "s3://test-bucket/prepared"

    addresses_rel = MagicMock()
    addresses_rel.limit.return_value = addresses_rel
    addresses_rel.fetchone.return_value = (1,)

    tf_rel = MagicMock()
    tf_rel.limit.return_value = tf_rel
    tf_rel.fetchone.return_value = (1,)

    idx_rel = MagicMock()
    idx_rel.limit.return_value = idx_rel
    idx_rel.fetchone.return_value = (1,)

    con = MagicMock()

    def _read_parquet_side_effect(path):
        if path == f"{folder_uri}/ukam_term_frequencies.parquet":
            return tf_rel
        if path == f"{folder_uri}/ukam_inverted_index.parquet":
            return idx_rel
        if path == f"{folder_uri}/ukam_canonical_addresses_chunks/*.parquet":
            raise FileNotFoundError("No files found for chunk glob")
        if path == f"{folder_uri}/ukam_canonical_addresses.parquet":
            raise FileNotFoundError("Path is a directory-like prefix")
        if path == f"{folder_uri}/ukam_canonical_addresses.parquet/*.parquet":
            return addresses_rel
        if path == f"{folder_uri}/{DISTRICT_ENDINGS_FILENAME}":
            raise FileNotFoundError(path)
        raise AssertionError(f"Unexpected path: {path}")

    con.read_parquet.side_effect = _read_parquet_side_effect

    result = load_prepared_canonical_data(folder_uri, con=con)

    assert isinstance(result, _PreparedCanonical)
    assert result.addresses is addresses_rel


def test_load_remote_folder_rolls_back_and_falls_back_to_single_file():
    folder_uri = "s3://test-bucket/prepared"

    addresses_rel = MagicMock()
    addresses_rel.limit.return_value = addresses_rel
    addresses_rel.fetchone.return_value = (1,)

    tf_rel = MagicMock()
    tf_rel.limit.return_value = tf_rel
    tf_rel.fetchone.return_value = (1,)

    idx_rel = MagicMock()
    idx_rel.limit.return_value = idx_rel
    idx_rel.fetchone.return_value = (1,)

    con = MagicMock()

    def _read_parquet_side_effect(path):
        if path == f"{folder_uri}/ukam_term_frequencies.parquet":
            return tf_rel
        if path == f"{folder_uri}/ukam_inverted_index.parquet":
            return idx_rel
        if path == f"{folder_uri}/ukam_canonical_addresses_chunks/*.parquet":
            raise FileNotFoundError("No files found for chunk glob")
        if path == f"{folder_uri}/ukam_canonical_addresses.parquet":
            return addresses_rel
        if path == f"{folder_uri}/{DISTRICT_ENDINGS_FILENAME}":
            raise FileNotFoundError(path)
        raise AssertionError(f"Unexpected path: {path}")

    con.read_parquet.side_effect = _read_parquet_side_effect

    result = load_prepared_canonical_data(folder_uri, con=con)

    assert isinstance(result, _PreparedCanonical)
    assert result.addresses is addresses_rel
    con.execute.assert_any_call("ROLLBACK")


def test_load_remote_folder_missing_required_files_raises_filenotfound():
    folder_uri = "s3://test-bucket/prepared"

    con = MagicMock()
    con.read_parquet.side_effect = FileNotFoundError("No files found")

    with pytest.raises(FileNotFoundError, match="missing required files"):
        load_prepared_canonical_data(folder_uri, con=con)


def test_load_remote_folder_permission_error_raises_permissionerror():
    folder_uri = "s3://test-bucket/prepared"

    con = MagicMock()
    con.read_parquet.side_effect = RuntimeError("HTTP 403 Forbidden")

    with pytest.raises(PermissionError, match="Cannot access prepared canonical data"):
        load_prepared_canonical_data(folder_uri, con=con)


@pytest.mark.parametrize(
    "expression,native",
    [
        (
            "struct_pack(tokens := ['EXAMPLE'], counts := MAP {'x': 2::BIGINT}, "
            "amount := 1.25::DECIMAL(20, 4))",
            False,
        ),
        (
            "struct_pack(payload := [170141183460469231731687303715884105727::HUGEINT])",
            True,
        ),
        ("[1, 2]::INTEGER[2]", True),
        ("'left'::ENUM('left', 'right')", True),
        ("TIMESTAMP '2020-01-01'::TIMESTAMP_S", True),
        ("NULL::INTEGER", False),
    ],
)
def test_canonical_intermediate_types_and_cleanup(con, expression, native):
    source = con.sql(f"SELECT {expression} AS value, 1::INTEGER AS part")
    source.create("caller_owned_type_reference")
    expected = con.table("caller_owned_type_reference")
    with _CanonicalIntermediates(con) as storage:
        result = storage.write(source, "intermediate", partition_by="part")
        assert result.types == expected.types
        assert result.fetchall() == expected.fetchall()
        assert ("intermediate" in storage._native) == native
        storage.write(source, "intermediate", append=True)
        assert con.table("intermediate").count("*").fetchall()[0][0] == 2
        storage.drop("intermediate")
        assert not list(storage.directory.iterdir())
    assert not storage.directory.exists()
    assert con.table("caller_owned_type_reference").count("*").fetchall()[0][0] == 1


def test_canonical_intermediate_empty_and_failed_append(con):
    with _CanonicalIntermediates(con) as storage:
        source = con.sql("SELECT 1::INTEGER AS part WHERE false")
        result = storage.write(source, "empty", partition_by="part")
        assert result.types == source.types and result.count("*").fetchall()[0][0] == 0
        paths = list(storage.directory.rglob("*.parquet"))
        with pytest.raises(duckdb.InvalidInputException):
            storage.write(
                con.sql("SELECT error('expected')::INTEGER AS part"), "empty", append=True
            )
        assert list(storage.directory.rglob("*.parquet")) == paths
        assert con.table("empty").count("*").fetchall()[0][0] == 0
    assert not storage.directory.exists()


@pytest.mark.parametrize("fail_export", [False, True])
def test_folder_intermediates_live_until_export_and_are_removed(
    con,
    canonical_data,
    tmp_path,
    monkeypatch,
    fail_export,
):
    import importlib

    module = importlib.import_module("uk_address_matcher.prepare_canonical")
    owners = []
    original_write = module._write_parquet_artefact

    def owner(connection):
        storage = _CanonicalIntermediates(connection)
        owners.append(storage)
        return storage

    def write(*args, **kwargs):
        assert owners[0].directory.exists()
        assert list(owners[0].directory.rglob("*.parquet"))
        if fail_export:
            raise RuntimeError("expected export failure")
        return original_write(*args, **kwargs)

    monkeypatch.setattr(chunking_strategies, "_CANONICAL_ADJACENT_BATCH_ROWS", 2)
    monkeypatch.setattr(module, "_CanonicalIntermediates", owner)
    monkeypatch.setattr(module, "_write_parquet_artefact", write)
    if fail_export:
        with pytest.raises(RuntimeError, match="expected export failure"):
            prepare_canonical_folder(
                canonical_data, tmp_path, con=con, show_progress="off"
            )
    else:
        prepare_canonical_folder(canonical_data, tmp_path, con=con, show_progress="off")
        assert (tmp_path / "ukam_manifest.json").exists()
    assert not owners[0].directory.exists()
    assert not owners[0]._files and not owners[0]._native


@pytest.mark.parametrize(
    "expression",
    [
        "'Aa' COLLATE NOCASE",
        "struct_pack(label := 'Aa' COLLATE NOCASE)",
        "row('Aa' COLLATE NOCASE, 1)",
        "['Aa' COLLATE NOCASE]",
        "map(['Aa' COLLATE NOCASE], ['B'])",
        "map(['B'], ['Aa' COLLATE NOCASE])",
    ],
)
def test_collation_guard_checks_nested_bound_types(con, expression):
    source = con.sql(f"SELECT {expression} AS metadata")
    assert _input_has_collation(con, source)
    assert not _input_has_collation(con, con.sql("SELECT ['Aa'] AS metadata"))
    unnamed = con.sql("SELECT row('Aa', 1) AS metadata")
    assert not _input_has_collation(con, unnamed)
    assert not _parquet_preserves_type(unnamed.types[0])
    assert not any(
        name.startswith("__ukam_collation_check_")
        for (name,) in con.execute("SHOW TABLES").fetchall()
    )


def test_collated_folder_input_uses_native_storage(
    con, canonical_data, tmp_path, monkeypatch
):
    source = canonical_data.select("*, ['Aa' COLLATE NOCASE] AS metadata")

    def unexpected_parquet(*args, **kwargs):
        pytest.fail("Collated input must retain native intermediate semantics")

    monkeypatch.setattr(_CanonicalIntermediates, "write", unexpected_parquet)
    prepare_canonical_folder(source, tmp_path, con=con, show_progress="off")
    assert (tmp_path / "ukam_manifest.json").exists()


@pytest.mark.parametrize(
    ("memory_limit", "expected_profile"),
    [
        ("512MB", "16gb"),
        ("12GiB", "16gb"),
        ("20GiB", "16gb"),
        ("24GiB", "32gb"),
        ("40GiB", "32gb"),
        ("49GiB", "64gb"),
        ("90GiB", "64gb"),
        ("99GiB", "uncapped"),
        ("198GiB", "uncapped"),
        ("1TiB", "uncapped"),
        ("none", "16gb"),
    ],
)
def test_resolve_memory_profile_auto_from_memory_limit(memory_limit, expected_profile):
    local_con = duckdb.connect()
    try:
        local_con.execute(f"SET memory_limit = '{memory_limit}'").fetchall()
        assert _resolve_memory_profile(local_con, "auto").name == expected_profile
    finally:
        local_con.close()


def test_resolve_memory_profile_auto_falls_back_to_16gb_on_error():
    mock_con = MagicMock()
    mock_con.execute.side_effect = RuntimeError("unsupported")
    profile = _resolve_memory_profile(mock_con, "auto")
    assert profile.name == "16gb"
    assert profile.cleaning_num_chunks == 10
    assert profile.export_max_threads == 4
    assert profile.attach_batch_rows == 1_000_000


def test_resolve_memory_profile_rejects_unknown_value(con):
    with pytest.raises(ValueError, match="memory_profile must be one of"):
        _resolve_memory_profile(con, "invalid")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    (
        "memory_profile",
        "cleaning_num_chunks",
        "expected_chunks",
        "expected_threads",
        "expected_batch_rows",
    ),
    [
        ("16gb", None, 10, 4, 1_000_000),
        ("32gb", None, 10, 8, 5_000_000),
        ("64gb", None, 10, 12, 5_000_000),
        ("uncapped", None, 1, None, None),
        ("64gb", 4, 4, 12, 5_000_000),
        ("16gb", 1, 1, 4, 1_000_000),
    ],
)
def test_prepare_canonical_applies_memory_profile_and_chunk_override(
    con,
    canonical_data,
    tmp_path,
    monkeypatch,
    memory_profile,
    cleaning_num_chunks,
    expected_chunks,
    expected_threads,
    expected_batch_rows,
):
    import importlib

    module = importlib.import_module("uk_address_matcher.prepare_canonical")
    recorded_threads: list[int | None] = []
    recorded_attach_batch: list[int | None] = []
    recorded_chunks: list[int] = []

    original_write = module._write_parquet_artefact
    original_attach = chunking_strategies._attach_canonical_features
    original_clean = chunking_strategies.clean_data_pre_term_frequencies

    def capture_write(connection, relation, path, **kwargs):
        if Path(path).name == "ukam_canonical_addresses.parquet":
            recorded_threads.append(kwargs["settings"].max_threads)
        return original_write(connection, relation, path, **kwargs)

    def capture_attach(*args, **kwargs):
        recorded_attach_batch.append(kwargs.get("batch_rows"))
        return original_attach(*args, **kwargs)

    def capture_clean(*args, **kwargs):
        recorded_chunks.append(kwargs["num_of_chunks"])
        return original_clean(*args, **kwargs)

    monkeypatch.setattr(module, "_write_parquet_artefact", capture_write)
    monkeypatch.setattr(chunking_strategies, "_attach_canonical_features", capture_attach)
    monkeypatch.setattr(
        chunking_strategies, "clean_data_pre_term_frequencies", capture_clean
    )

    con.execute("SET threads = 8").fetchall()
    prepare_canonical_folder(
        canonical_data,
        output_folder=tmp_path,
        con=con,
        cleaning_num_chunks=cleaning_num_chunks,
        memory_profile=memory_profile,
        overwrite=True,
        show_progress="off",
    )
    assert recorded_chunks == [expected_chunks]
    assert recorded_threads == [expected_threads]
    assert recorded_attach_batch == [expected_batch_rows]
    assert con.execute("SELECT current_setting('threads')").fetchall()[0][0] == 8


def test_attach_canonical_features_single_pass_matches_batched(con, monkeypatch):
    source = con.sql("""
        SELECT * FROM (VALUES
            (1, 'U1', '1 HIGH ST', 'SW1A 1AA', ['HIGH']),
            (2, 'U2', '2 HIGH ST', 'SW1A 1AA', ['HIGH']),
            (3, 'U3', '3 LOW RD', 'M1 1AA', ['LOW']),
            (4, 'U4', '4 LOW RD', 'M1 1AA', ['LOW']),
            (5, 'U5', '5 PARK LN', 'B1 1AA', ['PARK'])
        ) AS t(ukam_address_id, unique_id, clean_full_address, postcode, local_key_tokens)
    """)
    road_features = con.sql("""
        SELECT * FROM (VALUES
            (1, 'HIGH STREET'),
            (3, 'LOW ROAD'),
            (5, 'PARK LANE')
        ) AS r(ukam_address_id, road_1_norm)
    """)
    local_features_sql = """
        SELECT * FROM (VALUES
            (1, ['K1']),
            (2, ['K2']),
            (3, ['K3']),
            (4, ['K4']),
            (5, ['K5'])
        ) AS f(ukam_address_id, local_key_index)
    """

    append_calls: list[bool] = []
    original_materialise = chunking_strategies._materialise_relation

    def spy_materialise(*args, **kwargs):
        if len(args) >= 3 and str(args[2]).startswith(
            "__ukam_canonical_with_local_keys_"
        ):
            append_calls.append(bool(kwargs.get("append", False)))
        return original_materialise(*args, **kwargs)

    monkeypatch.setattr(chunking_strategies, "_materialise_relation", spy_materialise)

    with _CanonicalIntermediates(con) as storage:
        con.sql(local_features_sql).create("test_local_batched")
        batched = chunking_strategies._attach_canonical_features(
            source,
            con,
            "test_local_batched",
            road_features=road_features,
            batch_rows=2,
            _storage=storage,
        )
        batched_columns = batched.columns
        batched_rows = batched.fetchall()
        batched_appends = list(append_calls)

        append_calls.clear()
        con.sql(local_features_sql).create("test_local_single")
        single = chunking_strategies._attach_canonical_features(
            source,
            con,
            "test_local_single",
            road_features=road_features,
            batch_rows=None,
            _storage=storage,
        )
        single_columns = single.columns
        single_rows = single.fetchall()
        single_appends = list(append_calls)

    assert single_columns == batched_columns
    assert single_rows == batched_rows
    assert batched_appends == [False, True, True]
    assert single_appends == [False]


@pytest.mark.parametrize(
    ("preparation_mode", "allowed_modes"),
    [
        ("low", {"low"}),
        ("medium", {"low", "medium"}),
        ("high", {"low", "medium", "high"}),
    ],
)
def test_run_modes_prepare_and_match(con, tmp_path, preparation_mode, allowed_modes):
    canonical = con.sql("""
        SELECT 'A' AS unique_id, 'CHURCHILLS' AS address_concat, 'SW1A 1AA' AS postcode
    """)
    prepare_canonical_folder(
        canonical,
        tmp_path,
        con=con,
        preparation_mode=preparation_mode,
        show_progress="off",
    )
    manifest_path = tmp_path / "ukam_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    assert manifest["preparation_options"]["preparation_mode"] == preparation_mode
    assert (tmp_path / DISTRICT_ENDINGS_FILENAME).exists() == (preparation_mode != "low")
    if preparation_mode == "low":
        prepared = load_prepared_canonical_data(tmp_path, con)
        assert prepared.roadlike_places is None
        assert {
            "local_key_index",
            "road_1_norm",
            "distinguishing_adj_start_tokens",
        }.isdisjoint(prepared.addresses.columns)
        assert {
            s["name"]
            for s in manifest["inverted_index_portfolio"]["messy_lookup_strategies"]
        } == {"trigram", "bigram"}

    source = con.sql("""
        SELECT 'Q' AS unique_id, 'CHURHCILLS' AS address_concat, NULL::VARCHAR AS postcode
    """)
    for mode in {"low", "medium", "high"} - allowed_modes:
        matcher = AddressMatcher(
            canonical_addresses=tmp_path,
            addresses_to_match=source,
            con=con,
            stages=[SplinkStage()],
            run_mode=mode,
            show_progress="off",
        )
        with pytest.raises(ValueError, match=f"Cannot run in '{mode}' mode"):
            matcher.match()
    assert json.loads(manifest_path.read_text()) == manifest
