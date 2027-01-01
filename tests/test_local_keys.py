from __future__ import annotations

import pytest
from splink import SettingsCreator

from uk_address_matcher import (
    AddressMatcher,
    SplinkStage,
    prepare_canonical_folder,
)
from uk_address_matcher.cleaning.chunking_strategies import prepare_data_for_matching
from uk_address_matcher.cleaning.local_keys import (
    _premises_suffix_sql,
    add_local_key_features,
    prepare_canonical_local_keys,
    prepare_source_local_keys,
)
from uk_address_matcher.cleaning.steps.token_parsing import _derive_local_key_tokens
from uk_address_matcher.linking_model.matching.stages._sql_helpers import run_sql_pipeline
from uk_address_matcher.linking_model.matching.stages.local_keys import (
    _local_key_recovery,
)
from uk_address_matcher.linking_model.splink_model import (
    _align_postcode_name_columns,
    _get_model_settings_dict,
)
from uk_address_matcher.post_linkage.distinguishing_features.name_aliases import (
    _preserve_anchored_name_aliases as preserve_anchored_name_aliases,
)
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason
from uk_address_matcher.sql_pipeline.runner import create_sql_pipeline


def test_premises_suffix_requires_unambiguous_venue_and_safe_prefix(duck_con):
    duck_con.execute("""
        CREATE TEMP TABLE premises_inputs AS
        SELECT id, postcode, prefix_text || ' FALLOW HALL TEST LANE' AS clean_full_address
        FROM (VALUES
            (1, 'ZZ1 1AA', 'GREEN BIRD NURSERY'),
            (2, 'ZZ1 1BB', 'GREEN BIRD NURSERY'),
            (3, 'ZZ1 1CC', 'GREEN BIRD NURSERY'),
            (4, 'ZZ1 1AA', 'UNIT GREEN BIRD NURSERY'),
            (5, 'ZZ1 1AA', '2 GREEN BIRD NURSERY'),
            (6, 'ZZ1 1AA', 'GREEN BIRD HOUSE'),
            (7, 'ZZ1 1DD', 'GREEN BIRD NURSERY'),
            (8, 'ZZ1 1AA', 'HAPPY LITTLE SILVER BIRD SONG NURSERY'),
            (9, 'ZZ1 1AA', 'HAPPY LITTLE SILVER BIRD MORNING SONG NURSERY')
        ) inputs(id, postcode, prefix_text)
        UNION ALL
        SELECT 10, 'ZZ1 1EE', 'GREEN BIRD NURSERY FALLOW TEST LANE'
    """)
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('a', 'ZZ1 1AA', 'FALLOW HALL TEST LANE', 'CC04'),
            ('a', 'ZZ1 1AA', 'FALLOW HALL TEST LANE', 'CC04'),
            ('b', 'ZZ1 1BB', 'FALLOW HALL TEST LANE', 'CC04'),
            ('c', 'ZZ1 1BB', 'FALLOW HALL TEST LANE', 'CE02'),
            ('d', 'ZZ1 1CC', 'FALLOW HALL TEST LANE', 'CC04'),
            ('e', 'ZZ1 1CC', 'GREEN BIRD NURSERY TEST LANE', 'CE02'),
            ('f', 'ZZ1 1EE', 'FALLOW TEST LANE', 'CC04')
        ) aliases(unique_id, postcode, clean_full_address, classificationcode)
    """)
    assert duck_con.sql(_premises_suffix_sql(canonical)).order("id").fetchall() == [
        (1, "a", True),
        (8, "a", True),
    ]


@pytest.mark.parametrize("postcode", ["ZZ1 1ZZ", "ZZ2 1ZZ", "WR9 9XX", None, "missing"])
@pytest.mark.parametrize("prepared_index", [False, True])
def test_local_key_evidence_uses_canonical_postcode_rarity(
    duck_con, postcode, prepared_index
):
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('001', 'a1', 'MEADOW COTTAGE', 'ZZ1 1ZZ'),
            ('002', 'b1', 'ROSE BANK', 'ZZ1 1ZZ'),
            ('003', 'c1', 'LAUREL GROVE', 'ZZ1 1ZZ'),
            ('004', 'd1', 'MEADOW COTTAGE', 'ZZ2 1ZZ'),
            ('005', 'e1', 'MEADOW COTTAGE', 'ZZ2 1ZZ'),
            ('006', 'f1', 'LAUREL GROVE', 'ZZ2 1ZZ')
        ) addresses(unique_id, ukam_address_id, clean_full_address, postcode)
    """)
    if prepared_index:
        canonical = prepare_canonical_local_keys(duck_con, canonical)
    source = duck_con.sql(
        """
        SELECT *, $postcode::VARCHAR AS postcode, []::VARCHAR[] AS numeric_tokens,
            false AS has_flat_indicator, false AS has_business_unit
        FROM (VALUES ('literal', 'MEADOW COTTAGE'), ('spacing', 'ROSEBANK'))
            queries(ukam_address_id, clean_full_address)
    """,
        params={"postcode": postcode},
    )
    if postcode == "missing":
        source = source.select("* EXCLUDE (postcode)")
    featured, _ = add_local_key_features(duck_con, source, canonical)
    assert featured.select("ukam_address_id, lk_level_by_alias, lk_anchor_uprns").order(
        "ukam_address_id"
    ).fetchall() == [
        ("literal", {"a1": 6}, ["001"])
        if prepared_index and postcode == "ZZ1 1ZZ"
        else ("literal", {}, []),
        ("spacing", {"b1": 2}, [])
        if prepared_index and postcode == "ZZ1 1ZZ"
        else ("spacing", {}, []),
    ]


def test_local_key_lookup_avoids_expanding_unrelated_postcodes(duck_con):
    duck_con.execute("SET memory_limit = '64MB'").fetchall()
    duck_con.execute("SET max_temp_directory_size = '0B'").fetchall()
    duck_con.execute("SET threads = 1").fetchall()
    canonical = duck_con.sql("""
        SELECT address_id::VARCHAR AS ukam_address_id,
            address_id::VARCHAR AS unique_id,
            'ZZ' || (address_id // 2)::VARCHAR || ' 1ZZ' AS postcode,
            CASE WHEN address_id % 2 = 0 THEN 'MEADOW COTTAGE'
                ELSE 'ORCHARD HOUSE' END AS clean_full_address,
            [struct_pack(pos := 1, kind := 'word',
                key := CASE WHEN address_id % 2 = 0 THEN 'MEADOW' ELSE 'ORCHARD' END,
                df_uprns := 1::UTINYINT, n_uprns := 2::UINTEGER),
             struct_pack(pos := 2, kind := 'word',
                key := CASE WHEN address_id % 2 = 0 THEN 'COTTAGE' ELSE 'HOUSE' END,
                df_uprns := 1::UTINYINT, n_uprns := 2::UINTEGER),
             struct_pack(pos := 1, kind := 'phrase',
                key := clean_full_address,
                df_uprns := 1::UTINYINT, n_uprns := 2::UINTEGER)] AS local_key_index
        FROM range(200000) addresses(address_id)
    """)
    source = duck_con.sql("""
        SELECT *, 'ZZ0 1ZZ' AS postcode, []::VARCHAR[] AS numeric_tokens,
            false AS has_flat_indicator, false AS has_business_unit
        FROM (VALUES ('literal', 'MEADOW COTTAGE'), ('spacing', 'MEADOWCOTTAGE'))
            queries(ukam_address_id, clean_full_address)
    """)
    featured, returned_canonical = add_local_key_features(duck_con, source, canonical)
    assert featured.select("ukam_address_id, lk_level_by_alias, lk_anchor_uprns").order(
        "ukam_address_id"
    ).fetchall() == [("literal", {"0": 6}, ["0"]), ("spacing", {"0": 2}, [])]
    assert returned_canonical.count("*").fetchall()[0][0] == 200_000


def test_canonical_local_key_statistics_are_materialised_once(duck_con):
    duck_con.execute("""
        CREATE TEMP TABLE canonical_key_input AS
        SELECT *, 'ZZ1 1ZZ' AS postcode FROM (VALUES
            ('001', 'a1', 'MEADOW COTTAGE'),
            ('002', 'b1', 'ORCHARD HOUSE')
        ) addresses(unique_id, ukam_address_id, clean_full_address)
    """).fetchall()
    canonical = duck_con.table("canonical_key_input")
    prepared = prepare_canonical_local_keys(duck_con, canonical)
    columns = "ukam_address_id, local_key_index"
    expected = prepared.select(columns).order("ukam_address_id").fetchall()
    duck_con.execute(
        "UPDATE canonical_key_input SET clean_full_address = 'CHANGED NAME'"
    ).fetchall()
    assert prepared.select(columns).order("ukam_address_id").fetchall() == expected
    rebuilt = prepare_canonical_local_keys(duck_con, canonical)
    assert rebuilt.select(columns).order("ukam_address_id").fetchall() != expected


@pytest.mark.parametrize("numericless_only", [True, False])
def test_preparation_keys_preserve_numeric_gaps(duck_con, numericless_only):
    addresses = duck_con.sql("""
        SELECT * FROM (VALUES
            ('source', 'MEADOW COTTAGE', []),
            ('numbered', 'MEADOW 54 COTTAGE', ['54']),
            ('stopwords', 'THE OF', []),
            ('empty', '', []),
            ('missing', NULL, NULL)
        ) addresses(unique_id, clean_full_address, numeric_tokens)
    """)
    prepared = create_sql_pipeline(
        duck_con,
        input_rel=addresses,
        stage_specs=[_derive_local_key_tokens(numericless_only=numericless_only)],
    ).run()
    keys = dict(prepared.select("unique_id, local_key_tokens").fetchall())
    assert keys["source"] == [
        {"pos": 1, "kind": "word", "key": "MEADOW"},
        {"pos": 2, "kind": "word", "key": "COTTAGE"},
        {"pos": 1, "kind": "phrase", "key": "MEADOW COTTAGE"},
    ]
    assert keys["numbered"] == (
        []
        if numericless_only
        else [
            {"pos": 1, "kind": "word", "key": "MEADOW"},
            {"pos": 3, "kind": "word", "key": "COTTAGE"},
        ]
    )
    assert keys["stopwords"] == keys["empty"] == keys["missing"] == []


@pytest.mark.parametrize(
    "numeric_tokens,has_keys", [([], True), (["54"], False), (None, False)]
)
def test_source_key_eligibility_uses_numeric_tokens(duck_con, numeric_tokens, has_keys):
    source = duck_con.sql(
        """
        SELECT 'MEADOW 54 COTTAGE' AS clean_full_address,
            $tokens::VARCHAR[] AS numeric_tokens
        """,
        params={"tokens": numeric_tokens},
    )
    prepared = prepare_source_local_keys(duck_con, source)
    keys = prepared.select("local_key_tokens").fetchall()[0][0]
    assert bool(keys) is has_keys
    assert all(key["kind"] == "word" for key in keys)
    assert (
        prepare_source_local_keys(duck_con, prepared)
        .select("local_key_tokens")
        .fetchall()[0][0]
        == keys
    )


def _features(duck_con, text, canonical_rows):
    source = duck_con.sql(
        """
        SELECT 'query' AS unique_id, 'source-alias' AS ukam_address_id,
            'ZZ1 1ZZ' AS postcode, $text AS clean_full_address,
            regexp_extract_all($text, '[0-9]+') AS numeric_tokens,
            false AS has_flat_indicator, false AS has_business_unit,
            NULL::VARCHAR AS resolved_canonical_id
    """,
        params={"text": text},
    )
    canonical = duck_con.sql(
        """
        SELECT entry[1] AS unique_id, entry[2] AS ukam_address_id,
            entry[3] AS clean_full_address, 'ZZ1 1ZZ' AS postcode
        FROM UNNEST($rows::VARCHAR[][]) AS entries(entry)
    """,
        params={"rows": canonical_rows},
    )
    canonical = prepare_canonical_local_keys(duck_con, canonical)
    return add_local_key_features(duck_con, source, canonical)


def test_canonical_local_keys_do_not_materialise_unrelated_columns(duck_con):
    memory_limit, threads, spill_limit = next(
        iter(
            duck_con.execute("""
        SELECT current_setting('memory_limit'), current_setting('threads'),
            current_setting('max_temp_directory_size')
    """).fetchall()
        ),
        None,
    )
    try:
        duck_con.execute("SET memory_limit = '96MB'").fetchall()
        duck_con.execute("SET threads = 1").fetchall()
        duck_con.execute("SET max_temp_directory_size = '0B'").fetchall()
        canonical = duck_con.sql("""
            SELECT address_id::VARCHAR AS unique_id,
                address_id::VARCHAR AS ukam_address_id,
                'ZZ' || (address_id // 2)::VARCHAR || ' 1ZZ' AS postcode,
                CASE WHEN address_id % 2 = 0 THEN 'MEADOW COTTAGE'
                    ELSE 'ORCHARD HOUSE' END AS clean_full_address,
                repeat(md5(address_id::VARCHAR), 512) AS unrelated_payload
            FROM range(12000) addresses(address_id)
        """)
        prepared = prepare_canonical_local_keys(duck_con, canonical)
        assert (
            prepared.aggregate("count(*), sum(len(local_key_index))").limit(1).fetchall()
        )[0] == (
            12000,
            36000,
        )
        assert (
            prepared.filter("ukam_address_id = '0'")
            .select("length(unrelated_payload)")
            .limit(1)
            .fetchall()
        )[0] == (16384,)
    finally:
        duck_con.execute("SET memory_limit = ?", [memory_limit]).fetchall()
        duck_con.execute("SET threads = ?", [threads]).fetchall()
        duck_con.execute("SET max_temp_directory_size = ?", [spill_limit]).fetchall()


def test_sql_feature_views_keep_parameter_bound_calls_independent(duck_con):
    canonical_rows = [
        ["001", "a1", "MEADOW COTTAGE"],
        ["002", "b1", "LAUREL GROVE"],
    ]
    first, _ = _features(duck_con, "MEADOW COTTAGE", canonical_rows)
    second, _ = _features(duck_con, "LAUREL GROVE", canonical_rows)
    assert (first.select("lk_level_by_alias, lk_anchor_uprns").limit(1).fetchall())[
        0
    ] == (
        {"a1": 6},
        ["001"],
    )
    assert (second.select("lk_level_by_alias, lk_anchor_uprns").limit(1).fetchall())[
        0
    ] == (
        {"b1": 6},
        ["002"],
    )


@pytest.mark.parametrize("text", ["54 MEADOW COTTAGE", "MEADOW COTTAGE 54"])
def test_numbered_sources_skip_canonical_key_preparation(duck_con, monkeypatch, text):
    def unexpected_preparation(con, canonical):
        pytest.fail("Canonical keys must not be prepared without eligible sources")

    monkeypatch.setattr(
        "uk_address_matcher.cleaning.local_keys.prepare_canonical_local_keys",
        unexpected_preparation,
    )
    source, canonical = _features(
        duck_con,
        text,
        [
            ["001", "a1", "MEADOW COTTAGE"],
            ["002", "b1", "ORCHARD HOUSE"],
        ],
    )
    for relation in (source, canonical):
        assert all(
            row == ({}, [], False)
            for row in relation.select(
                "lk_level_by_alias, lk_anchor_uprns, lk_eligible"
            ).fetchall()
        )
    assert source.count("*").fetchall()[0][0] == 1
    assert canonical.count("*").fetchall()[0][0] == 2


def test_canonical_statistics_recompute_filtered_population(duck_con):
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('001', 'a1', 'MEADOW COTTAGE 54 TEST ROAD'),
            ('001', 'a2', 'MEADOW COTTAGE'),
            ('002', 'b1', 'MEADOW HOUSE'),
            ('003', 'c1', 'THE OF'),
            ('004', 'd1', NULL)
        ) addresses(unique_id, ukam_address_id, clean_full_address)
    """).select("*, 'ZZ1 1ZZ' AS postcode")
    prepared = prepare_canonical_local_keys(duck_con, canonical)
    assert prepared.count("*").fetchall()[0][0] == 5
    index = (
        prepared.filter("ukam_address_id = 'a1'")
        .select("local_key_index")
        .fetchall()[0][0]
    )
    meadow = next(
        key for key in index if key["kind"] == "word" and key["key"] == "MEADOW"
    )
    assert (meadow["df_uprns"], meadow["n_uprns"]) == (2, 4)
    filtered = prepared.filter("unique_id <> '002'")
    rebuilt = prepare_canonical_local_keys(duck_con, filtered)
    index = (
        rebuilt.filter("ukam_address_id = 'a1'")
        .select("local_key_index")
        .fetchall()[0][0]
    )
    meadow = next(
        key for key in index if key["kind"] == "word" and key["key"] == "MEADOW"
    )
    assert (meadow["df_uprns"], meadow["n_uprns"]) == (1, 3)
    changed = prepared.select("* REPLACE ('CHANGED NAME' AS clean_full_address)")
    assert prepare_canonical_local_keys(duck_con, changed) is not changed


def test_source_cleaning_defers_keys_and_uses_current_text(duck_con):
    source = duck_con.sql("""
        SELECT 'query' AS unique_id, 'MEADOW COTTAGE' AS address_concat,
            'ZZ1 1ZZ' AS postcode
    """)
    cleaned = prepare_data_for_matching(source, duck_con, num_of_chunks=1)
    assert "local_key_tokens" not in cleaned.columns
    changed = cleaned.select("* REPLACE ('ORCHARD HOUSE' AS clean_full_address)")
    prepared = prepare_source_local_keys(duck_con, changed)
    keys = prepared.select("local_key_tokens").fetchall()[0][0]
    assert any(key["key"] == "ORCHARD HOUSE" for key in keys)
    assert all("MEADOW" not in key["key"] for key in keys)
    changed_numbers = cleaned.select("* REPLACE (['54'] AS numeric_tokens)")
    assert (
        prepare_source_local_keys(duck_con, changed_numbers)
        .select("local_key_tokens")
        .limit(1)
        .fetchall()
    )[0] == ([],)


def test_literal_rarity_counts_numbered_properties(duck_con):
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('001', 'a1', 'ROSEBANK'),
            ('001', 'a2', 'ROSE BANK'),
            ('002', 'b1', 'THE OTHER PLACE ROSE BANK'),
            ('003', 'c1', '54 ROSEBANK'),
            ('004', 'd1', 'LAUREL GROVE')
        ) addresses(unique_id, ukam_address_id, clean_full_address)
    """).select("*, 'ZZ1 1ZZ' AS postcode")
    prepared = prepare_canonical_local_keys(duck_con, canonical)
    index = (
        prepared.filter("ukam_address_id = 'a1'")
        .select("local_key_index")
        .fetchall()[0][0]
    )
    rosebank = next(key for key in index if key["key"] == "ROSEBANK")
    assert (rosebank["df_uprns"], rosebank["n_uprns"]) == (2, 4)
    filtered = prepared.filter("unique_id NOT IN ('002', '003')")
    rebuilt = prepare_canonical_local_keys(duck_con, filtered)
    index = (
        rebuilt.filter("ukam_address_id = 'a1'")
        .select("local_key_index")
        .fetchall()[0][0]
    )
    rosebank = next(key for key in index if key["key"] == "ROSEBANK")
    assert (rosebank["df_uprns"], rosebank["n_uprns"]) == (1, 2)


def test_canonical_index_keeps_only_evidential_prefix_keys(duck_con):
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('001', 'a1', 'MEADOW ROSEBANK'),
            ('002', 'b1', 'MEADOW LAUREL GROVE'),
            ('003', 'c1', 'MEADOW OTHER PLACE ROSE BANK'),
            ('004', 'd1', '54 MEADOW ROSE BANK')
        ) addresses(unique_id, ukam_address_id, clean_full_address)
    """).select("*, 'ZZ1 1ZZ' AS postcode")
    prepared = prepare_canonical_local_keys(duck_con, canonical)
    assert "local_key_tokens" not in prepared.columns
    indexes = prepared.select("local_key_index").fetchall()
    for (index,) in indexes:
        for key in index:
            assert key["pos"] <= 3
            assert key["n_uprns"] == 4
            assert key["key"] != "MEADOW"
            assert key["df_uprns"] <= 3
            assert key["df_uprns"] / key["n_uprns"] <= 0.5


def test_aliases_count_once_and_numbered_targets_remain(duck_con):
    source, canonical = _features(
        duck_con,
        "MEADOW COTTAGE",
        [
            ["001", "a1", "MEADOW COTTAGE 54 TEST ROAD"],
            ["001", "a2", "MEADOW COTTAGE"],
            ["002", "b1", "ORCHARD HOUSE"],
        ],
    )
    assert (
        source.select("lk_level_by_alias, lk_anchor_uprns, lk_eligible")
        .limit(1)
        .fetchall()
    )[0] == (
        {"a1": 6, "a2": 6},
        ["001"],
        True,
    )
    assert canonical.select("lk_eligible").fetchall() == [(False,), (False,), (False,)]


def test_identical_text_uprns_are_not_unique(duck_con):
    source, _ = _features(
        duck_con,
        "MEADOW COTTAGE",
        [
            ["001", "a1", "MEADOW COTTAGE"],
            ["002", "a2", "MEADOW COTTAGE"],
            ["003", "b1", "ORCHARD HOUSE"],
            ["004", "b2", "PINE LODGE"],
        ],
    )
    assert (source.select("lk_level_by_alias, lk_anchor_uprns").limit(1).fetchall())[
        0
    ] == (
        {"a1": 4, "a2": 4},
        [],
    )


def test_phrase_does_not_bridge_numeric_gap(duck_con):
    source, _ = _features(
        duck_con,
        "MEADOW COTTAGE",
        [
            ["001", "a1", "MEADOW 54 COTTAGE"],
            ["002", "b1", "ORCHARD HOUSE"],
        ],
    )
    assert (source.select("lk_level_by_alias").limit(1).fetchall())[0] == ({"a1": 5},)


@pytest.mark.parametrize("text", ["54 MEADOW COTTAGE", "THE OF", ""])
def test_no_evidence_is_neutral(duck_con, text):
    source, _ = _features(
        duck_con,
        text,
        [
            ["001", "a1", "MEADOW COTTAGE"],
            ["002", "b1", "ORCHARD HOUSE"],
        ],
    )
    assert (source.select("lk_level_by_alias, lk_eligible").limit(1).fetchall())[0] == (
        {},
        False,
    )


@pytest.mark.parametrize(
    "column",
    [
        "has_flat_indicator",
        "has_business_unit",
        "resolved_canonical_id",
    ],
)
def test_guard_excludes_units_and_resolved_rows(duck_con, column):
    source, canonical = _features(
        duck_con,
        "MEADOW COTTAGE",
        [
            ["001", "a1", "MEADOW COTTAGE"],
            ["002", "b1", "ORCHARD HOUSE"],
        ],
    )
    source = source.select(
        "* EXCLUDE ("
        + ", ".join(
            [
                "lk_level_by_alias",
                "lk_anchor_uprns",
                "lk_eligible",
            ]
        )
        + ")"
    )
    value = "'001'" if column == "resolved_canonical_id" else "true"
    source = source.select(f"* REPLACE ({value} AS {column})")
    canonical = canonical.select(
        "* EXCLUDE ("
        + ", ".join(
            [
                "lk_level_by_alias",
                "lk_anchor_uprns",
                "lk_eligible",
            ]
        )
        + ")"
    )
    source, _ = add_local_key_features(duck_con, source, canonical)
    assert (source.select("lk_eligible").limit(1).fetchall())[0] == (False,)


def test_canonical_position_gate_preserves_full_background(duck_con):
    source, _ = _features(
        duck_con,
        "MEADOW COTTAGE",
        [
            ["001", "a1", "ORCHARD HOUSE OFF MEADOW COTTAGE"],
            ["002", "b1", "PINE LODGE"],
        ],
    )
    assert (source.select("lk_eligible").limit(1).fetchall())[0] == (False,)


def test_late_canonical_hits_still_count_towards_frequency(duck_con):
    source, _ = _features(
        duck_con,
        "MEADOW",
        [
            ["001", "a1", "MEADOW HOUSE"],
            ["002", "b1", "ORCHARD HOUSE OFF MEADOW"],
        ],
    )
    assert (source.select("lk_eligible").limit(1).fetchall())[0] == (False,)


def test_model_includes_local_key_comparison_and_block():
    model = _get_model_settings_dict()
    comparisons = {
        comparison["output_column_name"]: comparison
        for comparison in model["comparisons"]
    }
    comparison = comparisons["postcode_distinguishing_name"]
    assert "additional_columns_to_retain" not in model
    assert all(
        "coalesce" not in level["sql_condition"].lower()
        for level in comparison["comparison_levels"]
    )
    assert any(
        "map_contains(r.lk_level_by_alias" in rule["blocking_rule"]
        for rule in model["blocking_rules_to_generate_predictions"]
    )
    other_property, leading_phrase, leading_word, rare_phrase, rare_word, spacing, *_ = [
        level["m_probability"] / level["u_probability"]
        for level in comparison["comparison_levels"][1:]
    ]
    assert other_property < 1 < rare_word < rare_phrase < leading_word < leading_phrase
    assert 1 < spacing < leading_word
    joint = comparisons["joint_local_evidence"]
    assert any(
        "lk_word_support_by_uprn_r" in level["sql_condition"]
        for level in joint["comparison_levels"]
    )
    assert "local_name_already_in_joint" in comparisons
    numeric_levels = comparisons["numeric_token_1"]["comparison_levels"]
    assert any(
        level.get("disable_tf_exact_match_detection") is True for level in numeric_levels
    )
    assert {
        "Strong postcode name with different lexical fallback words",
        "Unique leading spacing name with different lexical fallback words",
    } <= {level.get("label_for_charts") for level in numeric_levels}


@pytest.mark.parametrize("prepared_index", [False, True])
def test_stage_executes_local_key_comparison(duck_con, tmp_path, prepared_index):
    source = duck_con.sql("""
        SELECT * FROM (VALUES
            ('phrase', 'MEADOW COTTAGE TEST VILLAGE', 'ZZ1 1ZZ', '001'),
            ('spacing', 'ROSE BANK TEST VILLAGE', 'ZZ2 1ZZ', '003')
        ) AS queries(unique_id, address_concat, postcode, ukam_label)
    """)
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('001', 'MEADOW COTTAGE 54 TEST ROAD', 'ZZ1 1ZZ'),
            ('002', 'MEADOW HOUSE 56 TEST ROAD', 'ZZ1 1ZZ'),
            ('001', 'MEADOW COTTAGE 58 TEST ROAD', 'ZZ1 1ZZ'),
            ('003', 'ROSEBANK 54 TEST ROAD', 'ZZ2 1ZZ'),
            ('004', 'MEADOW HOUSE 56 TEST ROAD', 'ZZ2 1ZZ'),
            ('003', 'ROSE BANK 58 TEST ROAD', 'ZZ2 1ZZ')
        ) AS addresses(unique_id, address_concat, postcode)
    """)
    if prepared_index:
        folder = tmp_path / "canonical"
        prepare_canonical_folder(
            canonical, con=duck_con, output_folder=folder, show_progress="off"
        )
        canonical = folder
    stage = SplinkStage(
        retain_intermediate_calculation_columns=True,
    )
    stage._include_full_postcode_block = True
    stage._include_outside_postcode_block = False
    stage._predict_threshold_match_weight = -100
    duck_con.execute("CREATE TEMP TABLE __ukam__name_existing AS SELECT 42 AS value")
    result = AddressMatcher(
        con=duck_con,
        addresses_to_match=source,
        canonical_addresses=canonical,
        stages=[stage],
    ).match()
    raw = result._splink_predictions()
    comparison = next(
        comparison
        for comparison in _get_model_settings_dict()["comparisons"]
        if comparison["output_column_name"] == "postcode_distinguishing_name"
    )
    for source_id, canonical_id, expected_level in (
        ("phrase", "001", "Unique leading property-name phrase"),
        ("spacing", "003", "Unique joined split property name in postcode"),
    ):
        level = next(
            level
            for level in comparison["comparison_levels"]
            if level["label_for_charts"] == expected_level
        )
        expected_bf = (
            level["m_probability"] / level["u_probability"] if prepared_index else 1
        )
        (actual,) = (
            raw.filter(
                f"unique_id_r = '{source_id}' AND unique_id_l = '{canonical_id}' "
                "AND clean_full_address_l LIKE '% 54 TEST ROAD'"
            )
            .select("pow(2, mw_postcode_distinguishing_name)")
            .fetchall()
        )
        assert actual == pytest.approx((expected_bf,)), source_id
    assert not any(column.startswith("lk_") for column in raw.columns)
    improved = duck_con.table(stage.improved_predictions_table)
    assert not any(column.startswith("lk_") for column in improved.columns)
    assert (
        duck_con.sql("""
        SELECT view_name FROM duckdb_views()
        WHERE temporary AND (
            starts_with(view_name, '__ukam__name_')
            OR starts_with(view_name, '__ukam_source_local_keys_')
        )
    """).fetchall()
        == []
    )
    assert duck_con.sql("""
        SELECT table_name FROM duckdb_tables()
    WHERE temporary AND starts_with(table_name, '__ukam__name_')
    """).fetchall() == [("__ukam__name_existing",)]


@pytest.mark.parametrize(
    "text,expected_level",
    [
        ("MEADOW COTTAGE", 6),
        ("THE TEST PLACE MEADOW COTTAGE", 1),
    ],
)
def test_leading_names_receive_stronger_evidence(duck_con, text, expected_level):
    source, _ = _features(
        duck_con,
        text,
        [
            ["001", "a1", "MEADOW COTTAGE"],
            ["002", "b1", "ORCHARD HOUSE"],
        ],
    )
    assert (source.select("lk_level_by_alias").limit(1).fetchall())[0] == (
        {"a1": expected_level},
    )


@pytest.mark.parametrize("populated_side", ["source", "canonical"])
def test_missing_postcode_name_columns_are_typed_and_neutral(duck_con, populated_side):
    blank = duck_con.sql("SELECT 'query' AS unique_id")
    populated = duck_con.sql("""
        SELECT '001' AS unique_id,
            MAP(['a1'], [6]) AS lk_level_by_alias,
            ['001'] AS lk_anchor_uprns, true AS lk_eligible
    """)
    inputs = (populated, blank) if populated_side == "source" else (blank, populated)
    aligned = _align_postcode_name_columns(*inputs)
    neutral = aligned[1] if populated_side == "source" else aligned[0]
    preserved = aligned[0] if populated_side == "source" else aligned[1]
    projection = "lk_level_by_alias, lk_anchor_uprns, lk_eligible"
    assert (neutral.select(projection).limit(1).fetchall())[0] == (
        {},
        [],
        False,
    )
    assert (preserved.select(projection).limit(1).fetchall())[0] == (
        {"a1": 6},
        ["001"],
        True,
    )
    assert [str(column_type) for column_type in neutral.select(projection).types] == [
        "MAP(VARCHAR, INTEGER)",
        "VARCHAR[]",
        "BOOLEAN",
    ]


@pytest.mark.parametrize("column", ["has_flat_indicator", "has_business_unit"])
def test_missing_unit_metadata_has_no_postcode_name_evidence(duck_con, column):
    source, canonical = _features(
        duck_con,
        "MEADOW COTTAGE",
        [["001", "a1", "MEADOW COTTAGE"], ["002", "b1", "ORCHARD HOUSE"]],
    )
    source = source.select(
        f"* EXCLUDE (lk_level_by_alias, lk_anchor_uprns, lk_eligible, {column})"
    )
    canonical = canonical.select(
        "* EXCLUDE (lk_level_by_alias, lk_anchor_uprns, lk_eligible)"
    )
    prepared, _ = add_local_key_features(duck_con, source, canonical)
    assert (
        prepared.select(f"{column}, lk_level_by_alias, lk_eligible").limit(1).fetchall()
    )[0] == (
        None,
        {},
        False,
    )


def test_shared_word_does_not_override_unique_phrase_anchor(duck_con):
    source, _ = _features(
        duck_con,
        "MEADOW COTTAGE",
        [
            ["001", "a1", "MEADOW HOUSE"],
            ["002", "b1", "MEADOW COTTAGE"],
            ["003", "c1", "ORCHARD LODGE"],
            ["004", "d1", "PINE LODGE"],
        ],
    )
    assert (source.select("lk_anchor_uprns").limit(1).fetchall())[0] == (["002"],)


@pytest.mark.parametrize(
    "eligible,postcode,entity,evidence_level,expected_level",
    [
        (False, "ZZ1 1ZZ", "002", 6, None),
        (None, "ZZ1 1ZZ", "002", 6, None),
        (True, None, "002", 6, None),
        (True, "ZZ1 2ZZ", "002", 6, None),
        (True, "ZZ1 1ZZ", "001", None, "No supporting postcode-distinguishing name"),
        (True, "ZZ1 1ZZ", "001", 6, "Unique leading property-name phrase"),
        (True, "ZZ1 1ZZ", "001", 5, "Unique leading property-name word"),
        (True, "ZZ1 1ZZ", "001", 4, "Rare property-name phrase in the postcode"),
        (True, "ZZ1 1ZZ", "001", 3, "Rare property-name word in the postcode"),
        (True, "ZZ1 1ZZ", "001", 2, "Unique joined split property name in postcode"),
        (True, "ZZ1 1ZZ", "001", 0, "No supporting postcode-distinguishing name"),
        (True, "ZZ1 1ZZ", "001", 1, "Context key outside the leading property name"),
        (
            True,
            "ZZ1 1ZZ",
            "002",
            6,
            "Name identifies a different property in the postcode",
        ),
        (
            True,
            "ZZ1 1ZZ",
            "002",
            2,
            "Name identifies a different property in the postcode",
        ),
    ],
)
def test_postcode_name_comparison_levels(
    duck_con,
    eligible,
    postcode,
    entity,
    evidence_level,
    expected_level,
):
    comparison = next(
        comparison
        for comparison in SettingsCreator.from_path_or_dict(
            _get_model_settings_dict()
        ).create_settings_dict("duckdb")["comparisons"]
        if comparison["output_column_name"] == "postcode_distinguishing_name"
    )
    pair = duck_con.sql(
        """
        SELECT false AS lk_eligible_l, $eligible::BOOLEAN AS lk_eligible_r,
            'ZZ1 1ZZ' AS postcode_l, $postcode::VARCHAR AS postcode_r,
            []::VARCHAR[] AS lk_anchor_uprns_l, ['001'] AS lk_anchor_uprns_r,
            $entity AS unique_id_l, 'query' AS unique_id_r,
            'omitting-alias' AS ukam_address_id_l, 'source-alias' AS ukam_address_id_r,
            MAP([]::VARCHAR[], []::INTEGER[]) AS lk_level_by_alias_l,
            MAP(['omitting-alias'], [$evidence_level::INTEGER]) AS lk_level_by_alias_r
    """,
        params={
            "eligible": eligible,
            "postcode": postcode,
            "entity": entity,
            "evidence_level": evidence_level,
        },
    )
    for level in comparison["comparison_levels"]:
        condition = level["sql_condition"]
        if condition == "ELSE" or pair.filter(condition).count("*").fetchall()[0][0]:
            assert (
                None if level.get("is_null_level") else level["label_for_charts"]
            ) == expected_level
            break


@pytest.mark.parametrize(
    "text,target,expected",
    [
        ("ROSE BANK", "ROSEBANK", {"a1": 2}),
        ("ROSEBANK", "ROSE BANK", {"a1": 2}),
        ("ROSE BANK", "54 ROSEBANK", {"a1": 2}),
        ("THE OTHER PLACE ROSE BANK", "ROSEBANK", {}),
        ("ROSE BANK", "THE OTHER PLACE ROSEBANK", {}),
        ("ROSE 54 BANK", "ROSEBANK", {}),
        ("OAK EL", "OAKEL", {}),
    ],
)
def test_spacing_support_is_weak_and_near_start(duck_con, text, target, expected):
    source, _ = _features(
        duck_con, text, [["001", "a1", target], ["002", "b1", "LAUREL GROVE"]]
    )
    assert source.select("lk_level_by_alias").fetchall()[0][0] == expected
    assert source.select("lk_anchor_uprns").fetchall()[0][0] == []
    assert source.select("lk_eligible").fetchall()[0][0] == bool(expected)


@pytest.mark.parametrize("collision", ["THE OTHER PLACE ROSE BANK", "54 ROSE BANK"])
def test_spacing_collisions_block_support_across_positions_and_kinds(duck_con, collision):
    source, _ = _features(
        duck_con, "ROSE BANK", [["001", "a1", "ROSEBANK"], ["002", "b1", collision]]
    )
    assert "a1" not in source.select("lk_level_by_alias").fetchall()[0][0]


def test_spacing_aliases_count_once_and_preserve_literal_anchors(duck_con):
    source, _ = _features(
        duck_con,
        "ROSE BANK",
        [
            ["001", "a1", "ROSEBANK"],
            ["001", "a2", "ROSEBANK"],
            ["002", "b1", "LAUREL GROVE"],
        ],
    )
    assert source.select("lk_level_by_alias").fetchall()[0][0] == {"a1": 2, "a2": 2}
    source, _ = _features(
        duck_con,
        "HEATH ROSE BANK",
        [["001", "a1", "MEADOW ROSEBANK"], ["002", "b1", "HEATH GROVE"]],
    )
    assert (source.select("lk_level_by_alias, lk_anchor_uprns").limit(1).fetchall())[
        0
    ] == (
        {"b1": 5},
        ["002"],
    )
    source, _ = _features(
        duck_con,
        "HEATH ROSE BANK",
        [["001", "a1", "HEATH ROSEBANK"], ["002", "b1", "LAUREL GROVE"]],
    )
    assert (source.select("lk_level_by_alias, lk_anchor_uprns").limit(1).fetchall())[
        0
    ] == (
        {"a1": 5},
        ["001"],
    )


@pytest.mark.parametrize(
    "anchors,other_weight,expected",
    [
        (["001"], -0.3, [1]),
        (["001"], 0.0, [1]),
        (["001"], -1.5, [1, 2]),
        ([], -0.3, [1, 2]),
        (["002"], -0.3, [1, 2]),
        (["001", "002"], -0.3, [1, 2]),
        (None, -0.3, [1, 2]),
    ],
)
def test_spacing_alias_cannot_displace_better_exact_anchored_alias(
    duck_con, anchors, other_weight, expected
):
    predictions = duck_con.sql(
        """
        SELECT aliases.*, 1 AS ukam_address_id_r,
            '001' AS unique_id_l, 'query' AS unique_id_r,
            MAP(['1', '2'], [5, 2]) AS lk_level_by_alias_r,
            $anchors::VARCHAR[] AS lk_anchor_uprns_r,
            1.0 AS mw_postcode_distinguishing_name
        FROM (VALUES (1, $other_weight::DOUBLE), (2, 0.0))
            aliases(ukam_address_id_l, match_weight)
    """,
        params={"anchors": anchors, "other_weight": other_weight},
    )
    source = predictions.select(
        "ukam_address_id_r AS ukam_address_id, "
        "lk_level_by_alias_r AS lk_level_by_alias, lk_anchor_uprns_r AS lk_anchor_uprns"
    ).distinct()
    predictions = predictions.select("* EXCLUDE (lk_level_by_alias_r, lk_anchor_uprns_r)")
    preserved = preserve_anchored_name_aliases(duck_con, predictions, source)
    assert preserved.columns == predictions.columns
    assert (
        preserved.order("ukam_address_id_l").select("ukam_address_id_l").fetchall()
    ) == [(alias,) for alias in expected]
    assert (
        (
            preserved.filter("ukam_address_id_l = 1")
            .select("match_weight")
            .limit(1)
            .fetchall()
        )[0]
    ) == (other_weight,)


def test_spacing_only_alias_and_unfeatured_predictions_are_preserved(duck_con):
    predictions = duck_con.sql("""
        SELECT 2 AS ukam_address_id_l, 1 AS ukam_address_id_r,
            '001' AS unique_id_l, 'query' AS unique_id_r,
            0.0 AS match_weight, MAP(['2'], [2]) AS lk_level_by_alias_r,
            ['001'] AS lk_anchor_uprns_r, 1.0 AS mw_postcode_distinguishing_name
    """)
    source = predictions.select(
        "ukam_address_id_r AS ukam_address_id, lk_level_by_alias_r AS lk_level_by_alias, "
        "lk_anchor_uprns_r AS lk_anchor_uprns"
    )
    predictions = predictions.select("* EXCLUDE (lk_level_by_alias_r, lk_anchor_uprns_r)")
    assert preserve_anchored_name_aliases(duck_con, predictions, source).fetchall() == (
        predictions.fetchall()
    )
    plain = predictions.select("* EXCLUDE (mw_postcode_distinguishing_name)")
    assert preserve_anchored_name_aliases(duck_con, plain, source) is plain


@pytest.mark.parametrize(
    "factor,spacing_weight,expected",
    [
        (None, 0.0, [1, 2]),
        (0.5, 0.0, [1, 2]),
        (1.0, 0.0, [1, 2]),
        (1.5, 0.0, [1, 2]),
        (2.0, 0.0, [1]),
        (4.0, 1.0, [1]),
    ],
)
def test_alias_preservation_uses_actual_spacing_contribution(
    duck_con, factor, spacing_weight, expected
):
    predictions = duck_con.sql(
        """
        SELECT aliases.*, 1 AS ukam_address_id_r,
            '001' AS unique_id_l, 'query' AS unique_id_r,
            MAP(['1', '2'], [5, 2]) AS lk_level_by_alias_r,
            ['001'] AS lk_anchor_uprns_r,
            log2($factor::DOUBLE) AS mw_postcode_distinguishing_name
        FROM (VALUES (1, -0.75::DOUBLE), (2, $spacing_weight::DOUBLE))
            aliases(ukam_address_id_l, match_weight)
    """,
        params={"factor": factor, "spacing_weight": spacing_weight},
    )
    source = predictions.select(
        "ukam_address_id_r AS ukam_address_id, "
        "lk_level_by_alias_r AS lk_level_by_alias, lk_anchor_uprns_r AS lk_anchor_uprns"
    ).distinct()
    predictions = predictions.select("* EXCLUDE (lk_level_by_alias_r, lk_anchor_uprns_r)")
    preserved = preserve_anchored_name_aliases(duck_con, predictions, source)
    assert preserved.order("ukam_address_id_l").select(
        "ukam_address_id_l"
    ).fetchall() == [(alias,) for alias in expected]
    without_contribution = predictions.select(
        "* EXCLUDE (mw_postcode_distinguishing_name)"
    )
    assert preserve_anchored_name_aliases(duck_con, without_contribution, source) is (
        without_contribution
    )


@pytest.mark.parametrize(
    "factor,tf_factor,expected",
    [
        (2.0, 0.5, [1, 2]),
        (1.5, 2.0, [1]),
        (2.0, None, [1]),
    ],
)
def test_alias_preservation_includes_custom_tf_contribution(
    duck_con, factor, tf_factor, expected
):
    predictions = duck_con.sql(
        """
        SELECT aliases.*, 1 AS ukam_address_id_r,
            '001' AS unique_id_l, 'query' AS unique_id_r,
            MAP(['1', '2'], [5, 2]) AS lk_level_by_alias_r,
            ['001'] AS lk_anchor_uprns_r,
            log2($factor::DOUBLE) AS mw_postcode_distinguishing_name,
            log2($tf_factor::DOUBLE) AS mw_tf_adj_postcode_distinguishing_name
        FROM (VALUES (1, -0.75::DOUBLE), (2, 0.0::DOUBLE))
            aliases(ukam_address_id_l, match_weight)
    """,
        params={"factor": factor, "tf_factor": tf_factor},
    )
    source = predictions.select(
        "ukam_address_id_r AS ukam_address_id, "
        "lk_level_by_alias_r AS lk_level_by_alias, lk_anchor_uprns_r AS lk_anchor_uprns"
    ).distinct()
    predictions = predictions.select("* EXCLUDE (lk_level_by_alias_r, lk_anchor_uprns_r)")
    preserved = preserve_anchored_name_aliases(duck_con, predictions, source)
    assert preserved.columns == predictions.columns
    assert preserved.order("ukam_address_id_l").select(
        "ukam_address_id_l"
    ).fetchall() == [(alias,) for alias in expected]


def test_alias_preservation_uses_other_source_aliases_without_retaining_maps(duck_con):
    predictions = duck_con.sql("""
        SELECT * FROM (VALUES
            (1, 10, '001', 'query', -0.3::DOUBLE, 3.0),
            (2, 11, '001', 'query', 0.0, 1.0),
            (2, 12, '001', 'other', 0.0, 1.0)
        ) predictions(ukam_address_id_l, ukam_address_id_r, unique_id_l,
            unique_id_r, match_weight, mw_postcode_distinguishing_name)
    """)
    source = duck_con.sql("""
        SELECT * FROM (VALUES
            (10, MAP(['1'], [5]), []::VARCHAR[]),
            (11, MAP(['2'], [2]), ['001']),
            (12, MAP(['2'], [2]), ['001'])
        ) source(ukam_address_id, lk_level_by_alias, lk_anchor_uprns)
    """)
    existing_tables = {
        name
        for (name,) in duck_con.sql("SELECT table_name FROM duckdb_tables()").fetchall()
    }
    preserved = preserve_anchored_name_aliases(duck_con, predictions, source)
    assert preserved.columns == predictions.columns
    assert preserved.order("ukam_address_id_r").select(
        "ukam_address_id_l, ukam_address_id_r, match_weight"
    ).fetchall() == [(1, 10, -0.3), (2, 12, 0.0)]
    created_tables = {
        name
        for (name,) in duck_con.sql("SELECT table_name FROM duckdb_tables()").fetchall()
    } - existing_tables
    assert len(created_tables) == 1
    assert duck_con.table(created_tables.pop()).columns == [
        "ukam_address_id_l",
        "ukam_address_id_r",
    ]


def test_name_lookup_reuse_preserves_each_source_relation(duck_con):
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('001', 'a1', 'MEADOW COTTAGE', 'ZZ1 1ZZ'),
            ('002', 'b1', 'LAUREL GROVE', 'ZZ1 1ZZ')
        ) canonical(unique_id, ukam_address_id, clean_full_address, postcode)
    """)
    canonical = prepare_canonical_local_keys(duck_con, canonical)
    source = duck_con.sql("""
        SELECT 'query' AS unique_id, 'q1' AS ukam_address_id,
            'MEADOW COTTAGE' AS clean_full_address, 'ZZ1 1ZZ' AS postcode,
            []::VARCHAR[] AS numeric_tokens, false AS has_flat_indicator,
            false AS has_business_unit, NULL::VARCHAR AS resolved_canonical_id
    """)
    first, _ = add_local_key_features(duck_con, source, canonical)
    second, _ = add_local_key_features(
        duck_con,
        source.select("* REPLACE ('LAUREL GROVE' AS clean_full_address)"),
        canonical,
    )
    assert (first.select("clean_full_address, lk_level_by_alias").limit(1).fetchall())[
        0
    ] == (
        "MEADOW COTTAGE",
        {"a1": 6},
    )
    assert (second.select("clean_full_address, lk_level_by_alias").limit(1).fetchall())[
        0
    ] == (
        "LAUREL GROVE",
        {"b1": 6},
    )
    lookups = duck_con.sql("""
        SELECT table_name FROM duckdb_tables()
        WHERE table_name LIKE '__ukam__name_source_features_%'
    """).fetchall()
    assert len(lookups) == 2
    for (lookup_name,) in lookups:
        assert duck_con.table(lookup_name).columns == [
            "alias_id",
            "lk_level_by_alias",
            "lk_anchor_uprns",
            "lk_word_support_by_uprn",
        ]
        assert (duck_con.table(lookup_name).count("*").limit(1).fetchall())[0] == (1,)


@pytest.mark.parametrize("exclusion", ["EXCLUDING", "EXCEPT", "EXCL"])
def test_excluded_components_do_not_create_name_evidence(duck_con, exclusion):
    source, _ = _features(
        duck_con,
        f"HOUSE {exclusion} SECOND FLOOR ALDER HOUSE",
        [
            ["001", "a1", "SECOND FLOOR ALDER HOUSE"],
            ["002", "b1", "ALDER HOUSE"],
        ],
    )
    assert source.select("lk_level_by_alias, lk_anchor_uprns, lk_eligible").fetchall()[
        0
    ] == ({}, [], False)


def test_late_locality_phrase_does_not_override_shared_leading_name(duck_con):
    source, _ = _features(
        duck_con,
        "NEW UPPER MEADOW TESTVILLE",
        [
            ["001", "a1", "NEW UPPER MEADOW FARM TESTVILLE"],
            ["002", "b1", "NEW UPPER MEADOW COTTAGE TESTVILLE"],
            ["003", "c1", "OLD UPPER MEADOW TESTVILLE"],
            ["004", "d1", "PINE LODGE TESTVILLE"],
        ],
    )
    levels, anchors = source.select("lk_level_by_alias, lk_anchor_uprns").fetchall()[0]
    assert levels["a1"] == levels["b1"] == 4
    assert levels["c1"] == 1
    assert anchors == []


def test_descriptor_locality_phrase_is_context_not_unique_name(duck_con):
    source, _ = _features(
        duck_con,
        "BIRCH COTTAGE TESTVILLE",
        [
            ["001", "a1", "BIRCH COTTAGES TESTVILLE"],
            ["001", "a2", "BIRCH COTTAGE LONG ROAD"],
            ["002", "b1", "LITTLE BIRCH COTTAGE TESTVILLE"],
            ["003", "c1", "PINE LODGE TESTVILLE"],
            ["004", "d1", "ALDER HOUSE TESTVILLE"],
        ],
    )
    levels, anchors = source.select("lk_level_by_alias, lk_anchor_uprns").fetchall()[0]
    assert levels["a2"] == 4
    assert levels["b1"] == 1
    assert anchors == []


def test_late_context_anchor_cannot_veto_leading_spacing_name(duck_con):
    source, _ = _features(
        duck_con,
        "SUNNY SIDE BUNGALOW TEST ROAD TESTVILLE",
        [
            ["001", "a1", "SUNNYSIDE TEST ROAD TESTVILLE"],
            ["002", "b1", "LINDEN TREE BUNGALOW TEST ROAD TESTVILLE"],
            ["003", "c1", "PINE LODGE TEST ROAD TESTVILLE"],
            ["004", "d1", "ALDER HOUSE TEST ROAD TESTVILLE"],
        ],
    )
    levels, anchors = source.select("lk_level_by_alias, lk_anchor_uprns").fetchall()[0]
    assert levels["a1"] == 2
    assert levels["b1"] == 1
    assert anchors == []


def test_leading_stopword_does_not_hide_the_name(duck_con):
    source, _ = _features(
        duck_con,
        "THE ALDER COTTAGE",
        [["001", "a1", "ALDER COTTAGE"], ["002", "b1", "PINE LODGE"]],
    )
    assert source.select("lk_level_by_alias, lk_anchor_uprns").fetchall()[0] == (
        {"a1": 6},
        ["001"],
    )


def test_leading_canonical_qualifier_can_anchor_after_shared_building_name(duck_con):
    source, _ = _features(
        duck_con,
        "ALDER HALL EAST WING TESTVILLE",
        [
            ["001", "a1", "EAST WING ALDER HALL TESTVILLE"],
            ["002", "b1", "WEST WING ALDER HALL TESTVILLE"],
            ["003", "c1", "ALDER HALL TESTVILLE"],
            ["004", "d1", "PINE LODGE TESTVILLE"],
        ],
    )
    assert source.select("lk_level_by_alias, lk_anchor_uprns").fetchall()[0][1] == ["001"]


@pytest.mark.parametrize(
    "numbers_l,numbers_r,eligible,anchors,postcode,expected",
    [
        ([], [], True, ["001"], "ZZ1 1ZZ", True),
        (["7"], [], True, ["001"], "ZZ1 1ZZ", False),
        ([], ["7"], True, ["001"], "ZZ1 1ZZ", False),
        ([], [], False, ["001"], "ZZ1 1ZZ", False),
        ([], [], True, ["002"], "ZZ1 1ZZ", False),
        ([], [], True, ["001", "002"], "ZZ1 1ZZ", False),
        ([], [], True, ["001"], "ZZ1 2ZZ", False),
    ],
)
def test_lexical_fallback_relief_requires_anchored_unnumbered_property(
    duck_con, numbers_l, numbers_r, eligible, anchors, postcode, expected
):
    comparison = next(
        item
        for item in _get_model_settings_dict()["comparisons"]
        if item["output_column_name"] == "numeric_token_1"
    )
    level = next(
        item
        for item in comparison["comparison_levels"]
        if item["label_for_charts"]
        == "Strong postcode name with different lexical fallback words"
    )
    pair = duck_con.sql(
        """
        SELECT $numbers_l::VARCHAR[] AS numeric_tokens_l,
            $numbers_r::VARCHAR[] AS numeric_tokens_r,
            $eligible::BOOLEAN AS lk_eligible_r,
            $anchors::VARCHAR[] AS lk_anchor_uprns_r,
            '001' AS unique_id_l, 'ZZ1 1ZZ' AS postcode_l,
            $postcode::VARCHAR AS postcode_r,
            'WING' AS numeric_token_1_l, 'ALDER' AS numeric_token_1_r
        """,
        params={
            "numbers_l": numbers_l,
            "numbers_r": numbers_r,
            "eligible": eligible,
            "anchors": anchors,
            "postcode": postcode,
        },
    )
    assert (
        bool(pair.filter(level["sql_condition"]).count("*").fetchall()[0][0]) == expected
    )
    assert level["m_probability"] < level["u_probability"]
    assert comparison["comparison_levels"].index(level) < next(
        index
        for index, item in enumerate(comparison["comparison_levels"])
        if item["label_for_charts"] == "Primary numbers both present but differ"
    )


def test_lookup_work_tables_are_released_before_pair_scoring(duck_con):
    source, canonical = _features(
        duck_con,
        "MEADOW COTTAGE",
        [["001", "a1", "MEADOW COTTAGE"], ["002", "b1", "ORCHARD HOUSE"]],
    )
    assert source.select("lk_level_by_alias, lk_anchor_uprns").fetchall()[0] == (
        {"a1": 6},
        ["001"],
    )
    assert canonical.count("*").fetchall()[0][0] == 2
    assert (
        duck_con.sql("""
        SELECT count(*) FROM duckdb_tables()
        WHERE table_name LIKE '__ukam__name_source_keys_%'
            OR table_name LIKE '__ukam__name_spacing_candidates_%'
            OR table_name LIKE '__ukam__name_canonical_%_keys'
    """).fetchall()[0][0]
        == 0
    )


def test_aligned_three_word_name_can_anchor_on_second_phrase(duck_con):
    source, _ = _features(
        duck_con,
        "MILL OF BIRCH TESTVILLE",
        [
            ["001", "a1", "MILL OF BIRCH TESTVILLE"],
            ["002", "b1", "MILL OF ALDER TESTVILLE"],
            ["003", "c1", "PINE LODGE TESTVILLE"],
            ["004", "d1", "ALDER HOUSE TESTVILLE"],
        ],
    )
    assert source.select("lk_anchor_uprns").fetchall()[0][0] == ["001"]


@pytest.mark.parametrize("prefix", ["THE", "GROUND", "12", "12A"])
def test_canonical_article_floor_or_number_prefix_keeps_name_support(duck_con, prefix):
    source, _ = _features(
        duck_con,
        "MEADOW COTTAGE",
        [
            ["001", "a1", f"{prefix} MEADOW COTTAGE"],
            ["002", "b1", "ORCHARD HOUSE"],
        ],
    )
    assert source.select("lk_level_by_alias, lk_anchor_uprns").fetchall()[0] == (
        {"a1": 6},
        ["001"],
    )


@pytest.mark.parametrize(
    "tokens_l,tokens_r,level,numbers,expected",
    [
        (["SUNNYSIDE", "ROAD"], ["SUNNY", "SIDE", "ROAD"], 2, [], True),
        (["SUNNY", "SIDE", "ROAD"], ["SUNNYSIDE", "ROAD"], 2, [], True),
        (["ALDER", "SUNNYSIDE"], ["ALDER", "SUNNY", "SIDE"], 2, [], False),
        (["SUNNYSIDE", "ROAD"], ["SUNNY", "SIDE", "ROAD"], 3, [], False),
        (["SUNNYSIDE", "ROAD"], ["SUNNY", "SIDE", "ROAD"], 2, ["7"], False),
    ],
)
def test_spacing_fallback_relief_requires_an_exact_leading_name(
    duck_con, tokens_l, tokens_r, level, numbers, expected
):
    comparison = next(
        item
        for item in _get_model_settings_dict()["comparisons"]
        if item["output_column_name"] == "numeric_token_1"
    )
    rule = next(
        item
        for item in comparison["comparison_levels"]
        if item["label_for_charts"]
        == "Unique leading spacing name with different lexical fallback words"
    )
    pair = duck_con.sql(
        """
        SELECT $tokens_l::VARCHAR[] AS clean_full_address_tokens_l,
            $tokens_r::VARCHAR[] AS clean_full_address_tokens_r,
            $numbers::VARCHAR[] AS numeric_tokens_l, []::VARCHAR[] AS numeric_tokens_r,
            true AS lk_eligible_r, 'ZZ1 1ZZ' AS postcode_l, 'ZZ1 1ZZ' AS postcode_r,
            MAP(['alias'], [$level::INTEGER]) AS lk_level_by_alias_r,
            'alias' AS ukam_address_id_l,
            'SUNNYSIDE' AS numeric_token_1_l, 'SUNNY' AS numeric_token_1_r
        """,
        params={
            "tokens_l": tokens_l,
            "tokens_r": tokens_r,
            "numbers": numbers,
            "level": level,
        },
    )
    assert (
        bool(pair.filter(rule["sql_condition"]).count("*").fetchall()[0][0]) == expected
    )
    assert rule["m_probability"] < rule["u_probability"]


def test_recover_only_unclaimed_unambiguous_postcode_keys(duck_con):
    canonical = duck_con.sql("""
        SELECT *, string_split(clean_full_address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            ('a', 1, 'BLACKBERRY HOUSE', 'ZZ1 1AA'),
            ('a', 2, 'BLACKBERRY HOUSE HILL ROAD', 'ZZ1 1AA'),
            ('b', 3, 'MILL BLUE MEWS', 'ZZ1 1AA'),
            ('c', 4, 'FLAT 7 COFFEE HOUSE', 'ZZ1 1AA'),
            ('d', 5, 'GLENWOOD COTTAGE', 'ZZ1 1AA'),
            ('e', 6, 'GLENWOD LODGE', 'ZZ1 1AA'),
            ('f', 7, 'ROSEBANK VILLA', 'ZZ1 1AA'),
            ('g', 8, 'ROSEBARK EAST FARM', 'ZZ1 1AA'),
            ('h', 9, 'BLACKBERRY HOUSE', 'ZZ1 1BB')
        ) AS t(unique_id, ukam_address_id, clean_full_address, postcode)
    """)
    reference = prepare_canonical_local_keys(duck_con, canonical)
    source = duck_con.sql("""
        SELECT *, 'ZZ1 1AA' AS postcode, false AS has_business_unit,
            starts_with(clean_full_address, 'FLAT ') AS has_flat_indicator
        FROM (VALUES
            (1, 'BLACKBARY HOUSE'), (2, 'MILL OLD BLUE'),
            (3, '7 COFFEE HOUSE'), (4, 'BLACKBARY LODGE'),
            (5, 'GLENWOOD COTTAGE'), (6, 'FLAT 7 COFFEE HOUSE 12'),
            (7, 'BLACKBERY HOUSE EXCLUDING GARAGE'), (8, 'ROSEBARK VILLA'),
            (9, 'BLACKBERY HOUSE'), (10, 'MILL MILL')
        ) AS t(ukam_address_id, clean_full_address)
    """)
    duck_con.execute("CREATE TEMP TABLE claims (resolved_canonical_id VARCHAR)")
    duck_con.execute("INSERT INTO claims VALUES (NULL), ('d')")
    matches = run_sql_pipeline(
        duck_con, [_local_key_recovery("claims")], "local_key", source, reference
    )
    assert matches.order("ukam_address_id").fetchall() == [
        (1, "a", 1, MatchReason.LOCAL_KEY.value),
        (2, "b", 3, MatchReason.LOCAL_KEY.value),
        (3, "c", 4, MatchReason.LOCAL_KEY.value),
        (9, "a", 1, MatchReason.LOCAL_KEY.value),
    ]
    duck_con.execute("INSERT INTO claims VALUES ('a'), ('b'), ('c')")
    assert matches.fetchall() == []
