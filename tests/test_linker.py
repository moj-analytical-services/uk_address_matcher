import math

import pytest
from splink import DuckDBAPI, SettingsCreator, block_on
from splink.comparison_level_library import CustomLevel
from splink.internals.testing import is_in_level

from uk_address_matcher import AddressMatcher, SplinkStage
from uk_address_matcher.cleaning.chunking_strategies import prepare_data_for_matching
from uk_address_matcher.cleaning.local_keys import _lettered_flat_aliases
from uk_address_matcher.cleaning.steps.roadlike_places import add_road_blocking_features
from uk_address_matcher.cleaning.steps.unseen_tokens import _with_unseen_words
from uk_address_matcher.linking_model.splink_model import (
    _align_address_structure_feature_columns,
    _align_clean_address_token_columns,
    _align_distinguishing_token_columns,
    _align_name_words_columns,
    _align_numeric_range_columns,
    _align_road_key_columns,
    _get_linker,
    _get_model_settings_dict,
    _get_production_model_settings,
    _sanitise_null_comparison_levels,
)
from uk_address_matcher.linking_model.training import array_reduce_by_freq
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason


@pytest.mark.parametrize(
    "removed_level, expected",
    [
        (None, [32, -1, -1, 31, 30, 30, 31]),
        (0, [-1, -1, -1, 31, 30, 30, 31]),
        (2, [31, -1, -1, 30, 30, 30, 30]),
    ],
)
def test_inline_histogram_keeps_guards_and_strict_thresholds(
    duck_con, removed_level, expected
):
    histogram = next(
        comparison
        for comparison in _get_model_settings_dict()["comparisons"]
        if comparison.get("output_column_name") == "token_rel_freq_arr_hist"
    )
    product = "".join(array_reduce_by_freq("token_rel_freq_arr_hist").split())
    for level in histogram["comparison_levels"]:
        condition = level["sql_condition"]
        if condition != "ELSE":
            assert product in "".join(condition.split())
    if removed_level is not None:
        del histogram["comparison_levels"][removed_level]
    settings = SettingsCreator(link_type="link_only", comparisons=[histogram])
    case_statement = settings.get_settings("duckdb").comparisons[0]._case_statement
    vectors = f"""
        SELECT id, {case_statement}
        FROM (
            SELECT id, lk_eligible_r, postcode_l, postcode_r,
                CASE WHEN left_present
                    THEN map([struct_pack(rel_freq := frequency)], [1])
                END AS token_rel_freq_arr_hist_l,
                CASE WHEN right_present
                    THEN map([struct_pack(rel_freq := frequency)], [1])
                END AS token_rel_freq_arr_hist_r
            FROM (VALUES
                (1, true,  'AB1', 'AB1', false, false, 1e-29::DOUBLE),
                (2, true,  'AB1', 'AB2', false, true,  1e-29::DOUBLE),
                (3, false, 'AB1', 'AB1', true,  false, 1e-29::DOUBLE),
                (4, false, 'AB1', 'AB1', true,  true,  1e-30::DOUBLE),
                (5, false, 'AB1', 'AB1', true,  true,  1e-29::DOUBLE),
                (6, false, 'AB1', 'AB1', true,  true,  1.1e-29::DOUBLE),
                (7, true,  'AB1', NULL,  true,  true,  1e-30::DOUBLE)
            ) AS t(id, lk_eligible_r, postcode_l, postcode_r,
                   left_present, right_present, frequency)
        )
    """
    assert [
        gamma for _, gamma in duck_con.sql(vectors + " ORDER BY id").fetchall()
    ] == expected
    plan = duck_con.sql("EXPLAIN (FORMAT JSON) " + vectors).fetchall()[0][1]
    assert plan.lower().count("list_reduce(") == 1


def test_histogram_product_uses_shared_counts_and_exact_keys(duck_con):
    product = array_reduce_by_freq("hist")
    assert duck_con.sql(f"""
        WITH keys AS (
            SELECT struct_pack(tok := 'A', rel_freq := 0.25::DOUBLE) AS a,
                   struct_pack(tok := 'B', rel_freq := 0.25::DOUBLE) AS b,
                   struct_pack(tok := 'A', rel_freq := 0.5::DOUBLE) AS other
        ), pairs AS (
            SELECT map([a, b], [3, 4]) AS hist_l, map([other, a], [1, 2]) AS hist_r
            FROM keys
            UNION ALL SELECT map(), map([a], [1]) FROM keys
        )
        SELECT {product} AS score FROM pairs ORDER BY score
    """).fetchall() == [(0.25**2,), (1.0,)]


@pytest.fixture
def resolved_only_matches(duck_con):
    reason = MatchReason.EXACT.value
    return duck_con.sql(
        f"""
        SELECT *
        FROM (
            VALUES
                (
                    1::BIGINT,
                    'ADDRESS 1'::VARCHAR,
                    'POSTCODE 1'::VARCHAR,
                    '{reason}'::VARCHAR,
                    100::BIGINT,
                    NULL::BIGINT
                )
        ) AS t(
            unique_id,
            original_address_concat,
            postcode,
            match_reason,
            resolved_canonical_id,
            canonical_ukam_address_id
        )
        """
    )


@pytest.fixture
def unresolved_matches(duck_con):
    reason = MatchReason.EXACT.value
    return duck_con.sql(
        f"""
        SELECT *
        FROM (
            VALUES
                (
                    2::BIGINT,
                    'ADDRESS 2'::VARCHAR,
                    'POSTCODE 2'::VARCHAR,
                    'ADDRESS 2'::VARCHAR,
                    ['ADDRESS', '2']::VARCHAR[],
                    '{reason}'::VARCHAR,
                    NULL::BIGINT,
                    NULL::BIGINT
                )
        ) AS t(
            unique_id,
            original_address_concat,
            postcode,
            clean_full_address,
            clean_full_address_tokens,
            match_reason,
            resolved_canonical_id,
            canonical_ukam_address_id
        )
        """
    )


@pytest.fixture
def canonical_non_empty(duck_con):
    return duck_con.sql(
        """
        SELECT *
        FROM (
            VALUES
                (100::BIGINT, 'CANONICAL 1'::VARCHAR, 'POSTCODE 1'::VARCHAR)
        ) AS t(unique_id, original_address_concat, postcode)
        """
    )


@pytest.fixture
def canonical_empty(duck_con):
    return duck_con.sql(
        """
        SELECT *
        FROM (
            SELECT
                CAST(NULL AS BIGINT) AS unique_id,
                CAST(NULL AS VARCHAR) AS original_address_concat,
                CAST(NULL AS VARCHAR) AS postcode
        )
        WHERE 1 = 0
        """
    )


@pytest.fixture
def canonical_without_raw_address(duck_con):
    return duck_con.sql(
        """
        SELECT *
        FROM (
            VALUES (
                100::BIGINT,
                'CANONICAL 1'::VARCHAR,
                ['CANONICAL', '1']::VARCHAR[],
                'POSTCODE 1'::VARCHAR
            )
        ) AS t(unique_id, clean_full_address, clean_full_address_tokens, postcode)
        """
    )


def test_get_linker_raises_when_no_unresolved_rows(
    duck_con,
    resolved_only_matches,
    canonical_non_empty,
):
    with pytest.raises(ValueError, match="No unresolved records remain"):
        _get_linker(
            df_addresses_to_match=resolved_only_matches,
            df_addresses_to_search_within=canonical_non_empty,
            con=duck_con,
        )


def test_get_linker_raises_when_canonical_empty(
    duck_con,
    unresolved_matches,
    canonical_empty,
):
    with pytest.raises(ValueError, match="Canonical relation is empty"):
        _get_linker(
            df_addresses_to_match=unresolved_matches,
            df_addresses_to_search_within=canonical_empty,
            con=duck_con,
        )


def test_align_distinguishing_tokens_adds_typed_empty_and_preserves_values(duck_con):
    messy = duck_con.sql("SELECT 1 AS unique_id")
    canonical = duck_con.sql(
        "SELECT 2 AS unique_id, ['FLAT', 'A']::VARCHAR[] "
        "AS distinguishing_adj_start_tokens"
    )

    aligned_messy, aligned_canonical = _align_distinguishing_token_columns(
        messy,
        canonical,
    )

    assert (aligned_messy.project("distinguishing_adj_start_tokens").limit(1).fetchall())[
        0
    ] == ([],)
    assert str(aligned_messy.types[-1]) == "VARCHAR[]"
    assert (
        aligned_canonical.project("distinguishing_adj_start_tokens").limit(1).fetchall()
    )[0] == (["FLAT", "A"],)


def test_comparison_text_preserves_ranges_and_nulls(duck_con):
    rows = duck_con.sql("""
        SELECT addr AS clean_full_address,
               string_split(addr, ' ') AS clean_full_address_tokens
        FROM (VALUES ('12-14 PINE LANE'), ('2B'), (NULL)) AS t(addr)
    """)
    messy, canonical = _align_clean_address_token_columns(rows, rows)
    for relation in (messy, canonical):
        assert relation.project(
            "ukam_numeric_shape, ukam_non_numeric_text"
        ).fetchall() == [("# # PINE LANE", "PINE LANE"), ("#B", None), (None, None)]


def test_fuzzy_first_word_offers_only_an_unambiguous_unnumbered_property(duck_con):
    canonical = duck_con.sql("""
        SELECT id AS unique_id, txt AS address_concat, 'ZZ1 1AA' AS postcode
        FROM (VALUES ('1', 'LANTERN COTTAGE'), ('2', 'LANFERN COTTAGE'),
                     ('3', 'OAKWOOD COTTAGE 2'), ('4', 'PANTERN FARM')) AS t(id, txt)
        UNION ALL SELECT '5', 'LANTERNS HOUSE', 'ZZ1 1BB'
    """)
    source = duck_con.sql("""
        SELECT * FROM (VALUES
            ('typo', 'LANTREN COTTAGE', 'ZZ1 1AA'),
            ('ambiguous', 'LANSERN COTTAGE', 'ZZ1 1AA'),
            ('exact', 'PANTERN COTTAGE', 'ZZ1 1AA'),
            ('district', 'LANTERNS COTTAGE', 'ZZ1 1AA'),
            ('numbered', 'LANTREN COTTAGE 9', 'ZZ1 1AA'),
            ('lost', 'OAKWODO COTTAGE', 'ZZ1 1AA'),
            ('second', 'LANTREN FARM', 'ZZ1 1AA'),
            ('other', 'LANTREN COTTAGE', 'ZZ1 1BB'),
            ('blank', 'LANTREN COTTAGE', NULL)
        ) AS t(unique_id, address_concat, postcode)
    """)
    matcher = AddressMatcher(
        canonical, source, con=duck_con, stages=[SplinkStage()], run_mode="low"
    )
    with matcher.match() as result:
        pairs = result._splink_predictions().select(
            "unique_id_r, unique_id_l, clean_full_address_r"
        )
        assert pairs.fetchall() == [("typo", "1", "LANTREN COTTAGE")]


def test_lettered_flat_aliases_require_one_property_on_the_same_road(duck_con):
    source = duck_con.sql("""
        SELECT *, 'A' AS flat_letter, '23' AS numeric_token_1,
            string_split(clean_full_address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            (1, 'ZZ1 1AA', 'SAMPLE ROAD', '23A SAMPLE ROAD', ['23A']),
            (2, 'ZZ1 1AB', 'SAMPLE ROAD', '23A SAMPLE ROAD', ['23A']),
            (3, 'ZZ1 1AA', 'OTHER ROAD', '23A OTHER ROAD', ['23A']),
            (4, 'ZZ1 1AA', 'SAMPLE ROAD', '23A SAMPLE ROAD 5', ['23A', '5']),
            (5, 'ZZ1', 'SAMPLE ROAD', '23A SAMPLE ROAD', ['23A']),
            (6, 'ZZ1 1AA', 'SAMPLE ROAD', '23A UNIT SAMPLE ROAD', ['23A']),
            (7, 'ZZ1 1AA', NULL, '23A SAMPLE ROAD', ['23A'])
        ) s(ukam_address_id, postcode, road_1_norm, clean_full_address, numeric_tokens)
    """)
    canonical = duck_con.sql("""
        SELECT *, 'A' AS flat_letter, '23' AS numeric_token_1, ['23'] AS numeric_tokens,
            'SAMPLE ROAD' AS road_1_norm,
            string_split(address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            (1, 'ZZ1 1AA', 'FLAT A 23 SAMPLE ROAD'),
            (1, 'ZZ1 1AA', 'FLAT A 23 SAMPLE ROAD TESTVILLE'),
            (2, 'ZZ1 1AB', 'FLAT A 23 SAMPLE ROAD'),
            (3, 'ZZ1 1AB', 'FLAT A 23 SAMPLE ROAD'),
            (4, 'ZZ1', 'FLAT A 23 SAMPLE ROAD')
        ) c(unique_id, postcode, address)
    """)
    aliases = _lettered_flat_aliases(duck_con, source, canonical)
    assert aliases.fetchall() == [(1, "FLAT A 23 SAMPLE ROAD")]


def test_unpostcoded_flat_comparison_requires_unique_support_across_postcodes(duck_con):
    source = duck_con.sql("""
        SELECT *, 'A' AS flat_letter, '23' AS numeric_token_1, ['23A'] AS numeric_tokens,
            '23A ' || road_1_norm AS clean_full_address,
            string_split(clean_full_address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            (1, NULL, 'SAMPLE ROAD', 'FLAT', 'A'),
            (2, '', 'OTHER ROAD', 'FLAT', 'A'),
            (3, NULL, 'SAMPLE ROAD', 'BUSINESS_UNIT', 'A'),
            (4, 'ZZ1', 'SAMPLE ROAD', 'FLAT', 'A'),
            (5, NULL, 'SAMPLE ROAD', 'FLAT', 'B'),
            (6, NULL, 'LAST ROAD', 'FLAT', 'A')
        ) s(ukam_address_id, postcode, road_1_norm, sub_premise_role,
            sub_premise_identifier)
    """)
    canonical = duck_con.sql("""
        SELECT *, 'A' AS flat_letter, '23' AS numeric_token_1, ['23'] AS numeric_tokens,
            string_split(address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            (11, 'ZZ1 1AA', 'SAMPLE ROAD', 'FLAT A 23 SAMPLE ROAD'),
            (11, 'ZZ1 1AA', 'SAMPLE ROAD', '23A SAMPLE ROAD'),
            (12, 'ZZ1 1AA', 'OTHER ROAD', 'FLAT A 23 OTHER ROAD'),
            (13, 'ZZ2 2BB', 'OTHER ROAD', '23A OTHER ROAD'),
            (14, 'ZZ1 1AA', 'LAST ROAD', '23A LAST ROAD')
        ) c(unique_id, postcode, road_1_norm, address)
    """)
    assert _lettered_flat_aliases(duck_con, source, canonical).fetchall() == []
    aliases = _lettered_flat_aliases(duck_con, source, canonical, missing_postcode=True)
    assert aliases.fetchall() == [(1, "FLAT A 23 SAMPLE ROAD")]


def test_splink_compares_lettered_flats_without_replacing_literal_addresses(duck_con):
    canonical = duck_con.sql("""
        SELECT unique_id, address_concat, 'ZZ1 1AA' AS postcode FROM (VALUES
            ('flat', 'FLAT A 23 SAMPLE ROAD TESTVILLE'),
            ('house', '23 SAMPLE ROAD TESTVILLE'),
            ('other', 'FLAT B 23 SAMPLE ROAD TESTVILLE'),
            ('rival', 'FLAT A 25 SAMPLE ROAD TESTVILLE'),
            ('literal', '25A SAMPLE ROAD TESTVILLE')
        ) t(unique_id, address_concat)
    """)
    messy = duck_con.sql("""
        SELECT unique_id, address_concat, 'ZZ1 1AA' AS postcode FROM (VALUES
            ('m1', '23a sample road testville'),
            ('m2', '25a sample road testville')
        ) t(unique_id, address_concat)
    """)
    with AddressMatcher(
        canonical,
        messy,
        con=duck_con,
        stages=[SplinkStage(retain_intermediate_calculation_columns=True)],
        show_progress="off",
    ).match() as result:
        weights = {
            (source, candidate): weight
            for source, candidate, weight in result._splink_predictions()
            .select("unique_id_r, unique_id_l, mw_address_without_numbers")
            .fetchall()
        }
        assert weights["m1", "flat"] > weights["m1", "house"]
        assert weights["m2", "literal"] > weights["m2", "rival"]
        assert result.matches(all_columns=True).order("address_id").select(
            "canonical_address_id, original_address_concat, clean_full_address"
        ).fetchall() == [
            ("flat", "23a sample road testville", "23A SAMPLE ROAD TESTVILLE"),
            ("literal", "25a sample road testville", "25A SAMPLE ROAD TESTVILLE"),
        ]


def test_align_clean_address_tokens_rejects_string_only_inputs(duck_con):
    messy = duck_con.sql("SELECT 'FLAT A 1 HIGH STREET' AS clean_full_address")
    canonical = duck_con.sql("SELECT 'HOUSE 2 HIGH STREET' AS clean_full_address")

    with pytest.raises(ValueError, match="clean_full_address_tokens"):
        _align_clean_address_token_columns(messy, canonical)


def test_align_clean_address_tokens_rejects_token_only_inputs(duck_con):
    messy = duck_con.sql(
        "SELECT ['FLAT', 'A', '1', 'HIGH', 'STREET']::VARCHAR[] "
        "AS clean_full_address_tokens"
    )
    canonical = duck_con.sql(
        "SELECT ['HOUSE', '2', 'HIGH', 'STREET']::VARCHAR[] AS clean_full_address_tokens"
    )

    with pytest.raises(ValueError, match="clean_full_address"):
        _align_clean_address_token_columns(messy, canonical)


def test_align_name_words_uses_first_six_cleaned_tokens_and_preserves_values(
    duck_con,
):
    messy = duck_con.sql(
        "SELECT ['WEST', 'ALPHA', 'HOUSE', '1', 'HIGH', 'STREET', 'CAMDEN']::VARCHAR[] "
        "AS clean_full_address_tokens"
    )
    canonical = duck_con.sql(
        "SELECT ['ALPHA', 'HOUSE', '2', 'HIGH', 'STREET', 'LONDON', 'EXTRA']::VARCHAR[] "
        "AS clean_full_address_tokens, ['PRECOMPUTED']::VARCHAR[] AS name_words"
    )

    aligned_messy, aligned_canonical = _align_name_words_columns(messy, canonical)

    assert aligned_messy.project("name_words").fetchall() == [
        (["WEST", "ALPHA", "HOUSE", "1", "HIGH", "STREET"],)
    ]
    assert aligned_canonical.project("name_words").fetchall() == [(["PRECOMPUTED"],)]


def test_align_address_structure_features_unpacks_compact_token_parts(duck_con):
    parts = "[struct_pack(token := 'FLAT', is_lexical := false)]"
    messy = duck_con.sql(f"SELECT 1 AS unique_id, {parts} AS distinguishing_token_parts")
    canonical = duck_con.sql(
        f"SELECT 2 AS unique_id, {parts} AS distinguishing_token_parts"
    )

    aligned_messy, aligned_canonical = _align_address_structure_feature_columns(
        messy,
        canonical,
    )

    assert (
        aligned_messy.project(
            "distinguishing_adj_start_tokens, distinguishing_lexical_tokens"
        )
        .limit(1)
        .fetchall()
    )[0] == (["FLAT"], [])
    assert (
        aligned_canonical.project(
            "distinguishing_adj_start_tokens, distinguishing_lexical_tokens"
        )
        .limit(1)
        .fetchall()
    )[0] == (["FLAT"], [])
    assert "distinguishing_token_parts" not in aligned_messy.columns


def test_align_numeric_range_columns_adds_typed_null_struct(duck_con):
    messy = duck_con.sql("SELECT 1 AS unique_id")
    canonical = duck_con.sql(
        """
        SELECT
            2 AS unique_id,
            struct_pack(
                raw := '20-23',
                lower := 20::UINTEGER,
                upper := 23::UINTEGER,
                width := 3::UINTEGER,
                lower_suffix := NULL::VARCHAR,
                upper_suffix := NULL::VARCHAR,
                role := 1::UTINYINT,
                flags := 0::UTINYINT,
                lower_tf := NULL::DOUBLE
            ) AS numeric_range
        """
    )

    aligned_messy, aligned_canonical = _align_numeric_range_columns(
        messy,
        canonical,
    )

    assert (aligned_messy.project("numeric_range").limit(1).fetchall())[0] == (None,)
    assert (
        aligned_messy.project("numeric_range_lower, numeric_range_upper")
        .limit(1)
        .fetchall()
    )[0] == (
        None,
        None,
    )
    assert (
        aligned_canonical.project("numeric_range.lower, numeric_range.upper")
        .limit(1)
        .fetchall()
    )[0] == (
        20,
        23,
    )
    assert (
        aligned_canonical.project("numeric_range_lower, numeric_range_upper")
        .limit(1)
        .fetchall()
    )[0] == (
        20,
        23,
    )
    range_type = aligned_messy.types[aligned_messy.columns.index("numeric_range")]
    assert "lower UINTEGER" in str(range_type)
    assert "lower_tf DOUBLE" in str(range_type)


def test_packaged_distinguishing_token_comparison_rewards_ordered_evidence():
    settings = _get_model_settings_dict()
    assert "additional_columns_to_retain" not in settings
    comparison = next(
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] == "distinguishing_ordered_signature"
    )
    levels = comparison["comparison_levels"]

    assert [level["label_for_charts"] for level in levels] == [
        "No distinguishing tokens",
        "Existing ordered distinguishing signature",
        "No ordered distinguishing signature",
    ]
    assert levels[0] == {
        "sql_condition": (
            "distinguishing_adj_start_tokens_l IS NULL OR "
            "len(distinguishing_adj_start_tokens_l) = 0"
        ),
        "label_for_charts": "No distinguishing tokens",
        "is_null_level": True,
    }
    assert levels[1]["sql_condition"].startswith(
        "postcode_l = postcode_r AND list_slice("
    )
    assert levels[1]["m_probability"] > levels[1]["u_probability"]
    assert levels[2]["m_probability"] <= levels[2]["u_probability"]
    assert all(
        level["fix_m_probability"] and level["fix_u_probability"] for level in levels[1:]
    )


def test_packaged_name_agreement_comparison_has_merged_levels():
    settings = _get_model_settings_dict()
    comparison = next(
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] == "name_agreement"
    )

    assert [level["label_for_charts"] for level in comparison["comparison_levels"]] == [
        "No usable name words",
        "Strong agreement; local name support",
        "Strong agreement; same postcode without local name support",
        "Strong agreement; different or missing postcode",
        "Whole input phrase after extra canonical words",
        "Shifted prefix or partial agreement; local name support",
        "Shifted prefix or partial agreement; same postcode without local name support",
        "Shifted prefix or partial agreement; different or missing postcode",
        "Weak name agreement; local name support",
        "Weak name agreement; same postcode without local name support",
        "Role-normalised partial name agreement; different or missing postcode",
        "Weak name agreement; different or missing postcode",
    ]


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        pytest.param({}, "Whole input phrase after extra canonical words", id="whole"),
        pytest.param(
            {"clean_full_address_l": "WEST FABLE HUT QUILL ROAD"},
            None,
            id="unnumbered-terminal-phrase",
        ),
        pytest.param(
            {
                "clean_full_address_l": "ZORVIA 27 QUILL ROAD",
                "clean_full_address_r": "27 QUILL ROAD",
                "numeric_tokens_l": ["27"],
                "numeric_tokens_r": ["27"],
            },
            "Whole input phrase after extra canonical words",
            id="numbered-terminal-phrase",
        ),
        pytest.param(
            {"clean_full_address_l": "FABLE HUT QUILL ROAD NORTHVALE"},
            None,
            id="trailing-locality-only",
        ),
        pytest.param(
            {"clean_full_address_l": "ZORVIA UNFABLE HUT QUILL ROAD NORTHVALE"},
            None,
            id="partial-token",
        ),
        pytest.param({"clean_full_address_r": "QUILL ROAD"}, None, id="two-tokens"),
        pytest.param({"numeric_tokens_l": ["1"]}, None, id="different-numbers"),
        pytest.param({"has_flat_indicator_l": True}, None, id="canonical-flat"),
        pytest.param({"has_flat_indicator_r": True}, None, id="input-flat"),
        pytest.param({"has_flat_indicator_r": None}, None, id="unknown-flat-flag"),
        pytest.param({"business_unit_type_l": "UNIT"}, None, id="canonical-unit"),
        pytest.param({"business_unit_type_r": "UNIT"}, None, id="input-unit"),
        pytest.param({"sub_premise_role_l": "FLAT"}, None, id="canonical-role"),
        pytest.param({"sub_premise_role_r": "FLAT"}, None, id="input-role"),
        pytest.param({"postcode_r": None}, None, id="missing-postcode"),
        pytest.param({"postcode_r": "AB1 2CE"}, None, id="different-postcode"),
        pytest.param(
            {
                "clean_full_address_l": "FABLE HUT QUILL ROAD",
                "clean_full_address_r": "ZORVIA FABLE HUT QUILL ROAD NORTHVALE",
            },
            None,
            id="reversed",
        ),
        pytest.param(
            {"name_words_l_override": []},
            "No usable name words",
            id="null-level-priority",
        ),
        pytest.param(
            {"name_words_l_override": ["FABLE", "HUT", "QUILL", "ROAD"]},
            "Strong agreement; same postcode without local name support",
            id="strong-level-priority",
        ),
    ],
)
def test_whole_input_phrase_name_agreement(duck_con, overrides, expected):
    comparison = next(
        comparison
        for comparison in _get_model_settings_dict()["comparisons"]
        if comparison["output_column_name"] == "name_agreement"
    )
    levels = comparison["comparison_levels"]
    whole_phrase = "Whole input phrase after extra canonical words"
    trial_condition = next(
        level["sql_condition"]
        for level in levels
        if level["label_for_charts"] == whole_phrase
    )
    columns = {
        "clean_full_address_l": "ZORVIA FABLE HUT QUILL ROAD NORTHVALE",
        "clean_full_address_r": "FABLE HUT QUILL ROAD",
        "postcode_l": "AB1 2CD",
        "postcode_r": "AB1 2CD",
        "numeric_tokens_l": [],
        "numeric_tokens_r": [],
        "has_flat_indicator_l": False,
        "has_flat_indicator_r": False,
        "sub_premise_role_l": None,
        "sub_premise_role_r": None,
        "business_unit_type_l": None,
        "business_unit_type_r": None,
        "name_words_l_override": None,
    }
    columns.update(overrides)

    def selected_level(*, include_trial: bool) -> tuple[bool, str]:
        branches = " ".join(
            f"WHEN ({level['sql_condition']}) THEN {index}"
            for index, level in enumerate(levels)
            if level["sql_condition"] != "ELSE"
            and (include_trial or level["label_for_charts"] != whole_phrase)
        )
        ((eligible, level_index),) = duck_con.sql(
            f"""
            SELECT ({trial_condition}) IS TRUE, CASE {branches} ELSE {len(levels) - 1} END
            FROM (
                SELECT *,
                    string_split(clean_full_address_r, ' ')
                        AS clean_full_address_tokens_r,
                    clean_full_address_tokens_r AS name_words_r,
                    coalesce(name_words_l_override,
                             string_split(clean_full_address_l, ' ')) AS name_words_l,
                    FALSE AS lk_eligible_r, MAP {{}} AS lk_level_by_alias_r,
                    1 AS ukam_address_id_l, []::VARCHAR[] AS role_name_words_l,
                    []::VARCHAR[] AS role_name_words_r
                FROM (SELECT {", ".join(f"${key} AS {key}" for key in columns)})
            )
            """,
            params=columns,
        ).fetchall()
        return eligible, levels[level_index]["label_for_charts"]

    eligible, label = selected_level(include_trial=True)
    assert eligible is (expected is not None)
    assert label == (expected if eligible else selected_level(include_trial=False)[1])


def test_ordered_text_support_needs_matching_numbers(duck_con):
    strong, other = next(
        c["comparison_levels"]
        for c in _get_model_settings_dict()["comparisons"]
        if c["output_column_name"] == "ordered_address_text"
    )
    assert strong["m_probability"] / strong["u_probability"] == 4
    assert other["m_probability"] == other["u_probability"]
    pairs = duck_con.sql("""
        SELECT * FROM (VALUES
            ('ORCHARD ROAD', 'ORCHRAD ROAD', ['7'], ['7'], true),
            ('ASH END NORTH', 'ASH END SOUTHERN FARMHOUSE', ['7'], ['7'], true),
            ('ASH END', 'ASH ENDING WEST', ['7'], ['7'], false),
            ('ASH', 'ASH COTTAGE', ['7'], ['7'], false),
            ('ORCHARD ROAD', 'ORCHARD ROAD', ['7'], ['7', '2'], false),
            ('ORCHARD ROAD', 'ORCHARD ROAD', [], [], false),
            (NULL, 'ORCHARD ROAD', ['7'], ['7'], false)
        ) AS t(ukam_non_numeric_text_l, ukam_non_numeric_text_r,
               numeric_tokens_l, numeric_tokens_r, supported)
    """)
    assert not pairs.filter(
        f"(({strong['sql_condition']}) IS TRUE) <> supported"
    ).fetchall()


def test_packaged_inferred_road_comparison_rewards_agreement(duck_con):
    settings = _get_model_settings_dict()
    comparison = next(
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] == "inferred_road"
    )
    levels = comparison["comparison_levels"]

    assert [level["label_for_charts"] for level in levels] == [
        "Inferred road unavailable",
        "Exact inferred road agreement",
        "One edit in road name, same road type",
        "No exact inferred road agreement",
    ]
    assert levels[0]["is_null_level"]
    exact, near, other = [
        math.log2(level["m_probability"] / level["u_probability"]) for level in levels[1:]
    ]
    assert exact > near > 0 > other
    assert near - other == pytest.approx(2)

    roads = duck_con.sql("""
        SELECT * FROM (VALUES
            ('ORCHARD ROAD', 'ORCHRAD ROAD'),
            ('ORCHARD ROAD', 'ORCHAD ROAD'),
            ('ORCHARD ROAD', 'ORCHARD ROAD'),
            ('ORCHARD ROAD', 'ORCHARD ROADS'),
            ('ORCHARD ROAD', 'ORCHESTRAL ROAD'),
            ('OAK ROAD', 'OAT ROAD'),
            ('ORCHARD ROAD', NULL)
        ) AS t(road_1_norm_l, road_1_norm_r)
    """)
    assert roads.filter(levels[2]["sql_condition"]).select(
        "road_1_norm_r"
    ).fetchall() == [
        ("ORCHRAD ROAD",),
        ("ORCHAD ROAD",),
    ]


def test_legacy_canonical_gets_neutral_inferred_road_columns(duck_con):
    messy = duck_con.sql("SELECT 1 AS unique_id, '12 HIGH STREET' AS address_concat")
    canonical = duck_con.sql("SELECT 2 AS unique_id, '12 HIGH STREET' AS address_concat")

    aligned_messy, aligned_canonical = _align_road_key_columns(messy, canonical)

    assert (aligned_messy.project("road_1_norm").limit(1).fetchall())[0] == (None,)
    assert (aligned_canonical.project("road_1_norm").limit(1).fetchall())[0] == (None,)
    assert str(aligned_messy.types[-1]) == "VARCHAR"
    assert str(aligned_canonical.types[-1]) == "VARCHAR"


def test_packaged_numberless_comparison_omits_reordered_token_level():
    settings = _get_model_settings_dict()
    comparison = next(
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] == "address_without_numbers"
    )
    assert all(
        level["label_for_charts"] != "Exact alphabetic token set, reordered"
        for level in comparison["comparison_levels"]
    )


def test_primary_numeric_comparison_neutralises_numericless_source_evidence(duck_con):
    production = _get_model_settings_dict()
    production_comparison = next(
        comparison
        for comparison in production["comparisons"]
        if comparison["output_column_name"] == "numeric_token_1"
    )
    experiment = _get_production_model_settings().create_settings_dict("duckdb")
    experiment_comparison = next(
        comparison
        for comparison in experiment["comparisons"]
        if comparison["output_column_name"] == "numeric_token_1"
    )

    production_level = production_comparison["comparison_levels"][0]
    experiment_level = experiment_comparison["comparison_levels"][0]
    assert production_level["sql_condition"] == experiment_level["sql_condition"]
    assert production_level["label_for_charts"] == experiment_level["label_for_charts"]
    assert experiment_level["sql_condition"].startswith(
        "is_numericless_r AND "
        "NOT COALESCE(REGEXP_MATCHES(numeric_token_1_r, '[0-9]'), FALSE)\nAND NOT "
    )
    assert production_level["is_null_level"] is experiment_level["is_null_level"] is True
    assert (
        sum(
            level["sql_condition"].startswith("is_numericless_r AND")
            for level in experiment_comparison["comparison_levels"]
        )
        == 1
    )

    condition = production_level["sql_condition"]
    assert duck_con.sql(f"""
        SELECT case_id FROM (VALUES
            (1, TRUE, 'WILLOW', 'OAKLEY', 'N1 1AA'),
            (2, TRUE, NULL, 'OAKLEY', 'N1 1AA'),
            (3, TRUE, 'A12', 'OAKLEY', 'N1 1AA'),
            (4, FALSE, 'WILLOW', 'OAKLEY', 'N1 1AA'),
            -- Exact lexical agreement in the same postcode keeps its own level.
            (5, TRUE, 'WILLOW', 'WILLOW', 'N1 1AA')
        ) AS cases(case_id, is_numericless_r, numeric_token_1_r, numeric_token_1_l,
            postcode)
        CROSS JOIN (SELECT [] AS numeric_tokens_l, [] AS numeric_tokens_r,
            postcode AS postcode_l, postcode AS postcode_r)
        WHERE {condition} ORDER BY case_id
    """).fetchall() == [(1,), (2,)]


def test_primary_numeric_comparison_refines_plain_and_bare_suffix_scores(duck_con):
    comparison = next(
        comparison
        for comparison in _get_model_settings_dict()["comparisons"]
        if comparison["output_column_name"] == "numeric_token_1"
    )
    levels = comparison["comparison_levels"]
    labels = [level.get("label_for_charts") for level in levels]
    generic_label = "Exact primary token or matching numeric part"
    generic_index = labels.index(generic_label)
    assert labels[generic_index - 2 : generic_index] == [
        "Exact plain property number",
        "Bare number versus letter suffix",
    ]

    levels_by_label = {
        level["label_for_charts"]: level
        for level in levels
        if level.get("label_for_charts")
    }
    generic_level = levels_by_label[generic_label]
    weights = {
        label: math.log2(level["m_probability"] / level["u_probability"])
        for label, level in levels_by_label.items()
        if "m_probability" in level and "u_probability" in level
    }
    plain_number_delta = weights["Exact plain property number"] - weights[generic_label]
    bare_suffix_delta = (
        weights["Bare number versus letter suffix"] - weights[generic_label]
    )
    assert plain_number_delta == pytest.approx(1.0)
    assert bare_suffix_delta == pytest.approx(-1.0)
    for label in ("Exact plain property number", "Bare number versus letter suffix"):
        level = levels_by_label[label]
        assert level["tf_adjustment_column"] == generic_level["tf_adjustment_column"]
        assert level["tf_adjustment_weight"] == generic_level["tf_adjustment_weight"]
        assert (
            level["disable_tf_exact_match_detection"]
            == generic_level["disable_tf_exact_match_detection"]
        )

    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('plain_canonical', '37 HIGH STREET', 'AA1 1AA'),
            ('suffix_canonical', '37A HIGH STREET', 'BB1 1BB'),
            ('range_canonical', '37-39 HIGH STREET', 'CC1 1CC')
        ) AS t(unique_id, address_concat, postcode)
    """)
    messy = duck_con.sql("""
        SELECT * FROM (VALUES
            ('plain_input', '37 HIGH STREET', 'AA1 1AA'),
            ('bare_input', '37 HIGH STREET', 'BB1 1BB'),
            ('range_input', '37-39 HIGH STREET', 'CC1 1CC')
        ) AS t(unique_id, address_concat, postcode)
    """)
    canonical_clean = prepare_data_for_matching(
        canonical,
        con=duck_con,
        num_of_chunks=1,
        dataset_role="canonical",
        show_progress=False,
    )
    messy_clean = prepare_data_for_matching(
        messy,
        con=duck_con,
        num_of_chunks=1,
        dataset_role="messy",
        show_progress=False,
    )
    linker = _get_linker(
        messy_clean,
        canonical_clean,
        con=duck_con,
        include_full_postcode_block=True,
        include_outside_postcode_block=False,
        retain_intermediate_calculation_columns=True,
    )
    predictions = linker.inference.predict(threshold_match_weight=-100)
    prediction_rows = predictions.as_pandas_dataframe()

    expected_weights = {
        frozenset(("plain_canonical", "plain_input")): weights[
            "Exact plain property number"
        ],
        frozenset(("suffix_canonical", "bare_input")): weights[
            "Bare number versus letter suffix"
        ],
        frozenset(("range_canonical", "range_input")): weights[generic_label],
    }
    actual_weights = {}
    for _, row in prediction_rows.iterrows():
        pair = frozenset((row["unique_id_l"], row["unique_id_r"]))
        if pair in expected_weights:
            actual_weights[pair] = float(row["mw_numeric_token_1"])

    assert actual_weights == pytest.approx(expected_weights)


def test_packaged_address_model_reuses_address_signatures():
    settings = _get_model_settings_dict()
    blocking_rules = settings["blocking_rules_to_generate_predictions"]
    assert not any(
        rule["blocking_rule"]
        == "regexp_replace(l.clean_full_address, '[^A-Z0-9]', '', 'g') = "
        "regexp_replace(r.clean_full_address, '[^A-Z0-9]', '', 'g')"
        for rule in blocking_rules
    )

    numberless = next(
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] == "address_without_numbers"
    )
    for level in numberless["comparison_levels"]:
        condition = level["sql_condition"]
        if condition != "ELSE":
            assert "ukam_non_numeric_text_l" in condition
            assert "ukam_non_numeric_text_r" in condition
            assert "regexp_replace" not in condition


@pytest.mark.parametrize(
    ("messy_address", "messy_postcode", "expected"),
    [
        ("FLAT A 1 HIGH STREET CAMDEN", "N1 1AA", True),
        ("FLAT A NORTH SOUTH 1 HIGH STREET CAMDEN", "N1 1AA", True),
        ("FLAT A NORTH 1 SOUTH HIGH STREET CAMDEN", "N1 1AA", True),
        ("FLAT A 1 HIGH STREET CAMDEN", "N1 1AB", False),
        ("FLAT A 9 1 HIGH STREET CAMDEN", "N1 1AA", False),
        ("FLAT A HOUSE 1 HIGH STREET CAMDEN", "N1 1AA", False),
        ("FLAT A NORTH SOUTH EAST 1 HIGH STREET", "N1 1AA", False),
        ("FLAT A HIGH 1 STREET CAMDEN", "N1 1AA", False),
        ("1 HIGH STREET FLAT A CAMDEN", "N1 1AA", False),
    ],
)
def test_postcode_exact_safe_gap_level_matches_expected_rows(
    duck_con,
    messy_address,
    messy_postcode,
    expected,
):
    settings = _get_model_settings_dict()
    comparison = next(
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] == "distinguishing_ordered_signature"
    )
    safe_gap_level = CustomLevel(
        comparison["comparison_levels"][1]["sql_condition"],
        base_dialect_str="duckdb",
    )

    actual = is_in_level(
        safe_gap_level,
        {
            "postcode_l": "N1 1AA",
            "postcode_r": messy_postcode,
            "distinguishing_adj_start_tokens_l": ["FLAT", "A"],
            "clean_full_address_l": "FLAT A 1 HIGH STREET CAMDEN LONDON",
            "clean_full_address_r": messy_address,
            "clean_full_address_tokens_l": ("FLAT A 1 HIGH STREET CAMDEN LONDON".split()),
            "clean_full_address_tokens_r": messy_address.split(),
        },
        DuckDBAPI(connection=duck_con),
    )

    assert actual is expected


def test_unseen_initials_use_only_unknown_keys(duck_con):
    source = duck_con.sql("""
        SELECT 1 AS ukam_address_id, 'C C N DOWNIING ROAD' AS original_address_concat,
               string_split(original_address_concat, ' ') AS clean_full_address_tokens
    """)
    evidence = _with_unseen_words(
        duck_con,
        source,
        duck_con.sql("""
            SELECT token, rel_freq FROM (VALUES
                ('ROAD', 0.3::DOUBLE),
                ('SINGLE', 0.01::DOUBLE),
                ('OTHER', 0.69::DOUBLE)
            ) AS vocabulary(token, rel_freq)
        """),
    )
    comparison = next(
        c
        for c in _get_model_settings_dict()["comparisons"]
        if c["output_column_name"] == "unseen_token_evidence"
    )
    pair = evidence.project(
        "_unseen AS _unseen_r, clean_full_address_tokens AS clean_full_address_tokens_r,"
        " ['CAMDEN','COMMUNITY','NURSERY','DOWNING'] AS clean_full_address_tokens_l"
    )
    conditions = ", ".join(
        level["sql_condition"] for level in comparison["comparison_levels"][1:3]
    )
    assert pair.project(f"list_sort(_unseen_r.keys), {conditions}").fetchall() == [
        (["CCN", "DOWNIING"], True, True)
    ]


def test_unseen_token_frequency_cutoff_uses_twenty_occurrences(duck_con):
    source = duck_con.sql("""
        SELECT 1 AS ukam_address_id, 'CCN COMMON' AS original_address_concat,
               ['CCN', 'COMMON'] AS clean_full_address_tokens
    """)
    vocabulary = duck_con.sql("""
        SELECT token, rel_freq FROM (VALUES
            ('SINGLE', 1.0 / 463583460),
            ('CCN', 12.0 / 463583460),
            ('COMMON', 20.0 / 463583460),
            ('OTHER', 1.0 - 33.0 / 463583460)
        ) AS vocabulary(token, rel_freq)
    """)

    evidence = _with_unseen_words(duck_con, source, vocabulary)
    comparison = next(
        c
        for c in _get_model_settings_dict()["comparisons"]
        if c["output_column_name"] == "unseen_token_evidence"
    )
    acronym_condition = comparison["comparison_levels"][1]["sql_condition"]
    pair = evidence.project(
        "_unseen AS _unseen_r, "
        "['CAMDEN', 'COMMUNITY', 'NURSERY'] AS clean_full_address_tokens_l"
    )

    assert pair.project(f"list_sort(_unseen_r.keys), {acronym_condition}").fetchall() == [
        (["CCN"], True)
    ]


def test_default_runner_scores_unseen_acronym_and_neutral_blank(duck_con):
    canonical = duck_con.sql("""
        SELECT 'c1' AS unique_id, '12 CEDAR CRESCENT NURSERY' AS address_concat,
               'AB1 2CD' AS postcode
    """)
    messy = duck_con.sql("""
        SELECT unique_id, address_concat, 'AB1 2CD' AS postcode
        FROM (VALUES ('m1', '12 CCN'), ('m2', '12 CEDAR NURSERY'))
        AS rows(unique_id, address_concat)
    """)
    with AddressMatcher(
        canonical,
        messy,
        con=duck_con,
        stages=[SplinkStage(retain_intermediate_calculation_columns=True)],
        show_progress="off",
    ).match() as result:
        predictions = result._splink_predictions()
        assert predictions.order("unique_id_r").select(
            "unique_id_r, mw_unseen_token_evidence"
        ).fetchall() == [("m1", 3.0), ("m2", 0.0)]
        assert "_unseen" not in result.matches().columns


def test_sanitise_null_comparison_level_removes_probabilities():
    settings = {
        "comparisons": [
            {
                "comparison_levels": [
                    {
                        "is_null_level": True,
                        "m_probability": 1.0,
                        "u_probability": 1.0,
                    }
                ]
            }
        ]
    }

    sanitised = _sanitise_null_comparison_levels(settings)

    assert sanitised["comparisons"][0]["comparison_levels"][0] == {"is_null_level": True}


@pytest.mark.parametrize(
    "empty_side,expected_message",
    [
        ("messy", "No unresolved records remain"),
        ("canonical", "Canonical relation is empty"),
    ],
)
def test_linker_rejects_empty_inputs(
    duck_con, unresolved_matches, canonical_non_empty, empty_side, expected_message
):
    messy = unresolved_matches.limit(0) if empty_side == "messy" else unresolved_matches
    canonical = (
        canonical_non_empty.limit(0) if empty_side == "canonical" else canonical_non_empty
    )

    with pytest.raises(ValueError, match=expected_message):
        _get_linker(messy, canonical, con=duck_con)


def test_linker_keeps_inferred_road_scoring_with_additional_blocking_rules(duck_con):
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('c1', '12 HIGH STREET', 'AB1 2CD')
        ) AS rows(unique_id, address_concat, postcode)
    """)
    messy = duck_con.sql("""
        SELECT * FROM (VALUES
            ('m1', '12 HIGH STREET', 'AB1 2CD')
        ) AS rows(unique_id, address_concat, postcode)
    """)
    canonical_clean = add_road_blocking_features(
        duck_con,
        prepare_data_for_matching(canonical, duck_con, num_of_chunks=1),
    )
    messy_clean = add_road_blocking_features(
        duck_con,
        prepare_data_for_matching(messy, duck_con, num_of_chunks=1),
    )

    linker = _get_linker(
        messy_clean,
        canonical_clean,
        con=duck_con,
        include_full_postcode_block=True,
        include_outside_postcode_block=False,
        additional_blocking_rules=[
            "l.road_1_norm = r.road_1_norm AND l.numeric_token_1 = r.numeric_token_1"
        ],
    )

    rule_text = " ".join(
        str(rule) for rule in linker._settings_obj._blocking_rules_to_generate_predictions
    )
    comparison_columns = {
        comparison["output_column_name"]
        for comparison in linker._settings_obj.as_dict()["comparisons"]
    }

    assert "l.road_1_norm = r.road_1_norm" in rule_text
    assert "inferred_road" in comparison_columns
    assert "inferred_road_top_2" not in comparison_columns


@pytest.mark.parametrize("run_mode", ["medium", "high"])
@pytest.mark.parametrize("legacy_settings", [False, True])
def test_splink_stage_preserves_postcode_only_custom_blocking(
    duck_con, run_mode, legacy_settings
):
    canonical = duck_con.sql("""
        SELECT * FROM (VALUES
            ('same-postcode', '12 HIGH STREET', 'AB1 2CD'),
            ('different-postcode', '12 HIGH STREET', 'XY1 2CD')
        ) AS rows(unique_id, address_concat, postcode)
    """)
    messy = duck_con.sql("""
        SELECT 'source' AS unique_id, '12 HIGH ST' AS address_concat,
            'AB1 2CD' AS postcode,
            struct_pack(keys := ['HIGH'], raw := '12 HIGH ST') AS _unseen
    """)
    settings = _get_production_model_settings().create_settings_dict("duckdb")
    settings["blocking_rules_to_generate_predictions"] = [
        block_on("postcode").get_blocking_rule("duckdb").as_dict()
    ]
    settings["comparisons"] = [
        comparison
        for comparison in settings["comparisons"]
        if comparison["output_column_name"] != "name_agreement"
        and not (
            legacy_settings
            and comparison["output_column_name"] == "unseen_token_evidence"
        )
    ]
    stage = SplinkStage(
        custom_splink_settings=SettingsCreator.from_path_or_dict(settings),
        retain_intermediate_calculation_columns=True,
    )

    with AddressMatcher(
        canonical,
        messy,
        con=duck_con,
        stages=[stage],
        run_mode=run_mode,
        show_progress="off",
    ).match() as result:
        assert result._splink_predictions().select("unique_id_l").fetchall() == [
            ("same-postcode",)
        ]
        assert result.matches().select("canonical_address_id").fetchall() == [
            ("same-postcode",)
        ]
        assert (
            "mw_unseen_token_evidence" in result._splink_predictions().columns
        ) is not legacy_settings


def test_packaged_model_includes_postcode_district_recovery_rules():
    settings = _get_model_settings_dict()
    packaged_rules = [
        rule["blocking_rule"]
        for rule in settings["blocking_rules_to_generate_predictions"]
    ]

    assert any("map_contains(r.lk_level_by_alias" in rule for rule in packaged_rules)
    assert any(
        "l.road_1_norm = r.road_1_norm" in rule
        and "split_part(l.postcode, ' ', 1)" in rule
        and "list_extract(l.unusual_tokens_arr, 1)" not in rule
        for rule in packaged_rules
    )
    assert sum("left(l.road_1_norm, 4)" in rule for rule in packaged_rules) == 1
    assert not any("split_part(l.postcode, ' ', 2)" in rule for rule in packaged_rules)
    assert "l.numeric_token_1 = r.numeric_token_1 and l.postcode = r.postcode" not in (
        packaged_rules
    )
    assert any(
        "l.road_1_norm = r.road_1_norm" in rule
        and "list_extract(l.unusual_tokens_arr, 1)" in rule
        for rule in packaged_rules
    )


def test_packaged_r28_rule_matches_synthetic_road_variants(duck_con):
    settings = _get_model_settings_dict()
    r28_rules = [
        rule["blocking_rule"]
        for rule in settings["blocking_rules_to_generate_predictions"]
        if "left(l.road_1_norm, 4)" in rule["blocking_rule"]
    ]
    assert len(r28_rules) == 1

    matches = duck_con.sql(
        f"""
        WITH cases AS (
            SELECT
                test_id,
                postcode_l,
                numeric_token_l,
                road_l,
                postcode_r,
                numeric_token_r,
                road_r
            FROM (VALUES
                (1, 'ZZ1 1AA', '88', 'example road', 'ZZ1 9ZZ', '88', 'examply road'),
                (2, 'ZZ1 1AA', '88', 'river view', 'ZZ1 9ZZ', '88', 'river view north'),
                (3, 'ZZ1 1AA', '88', 'river view', 'ZZ1 9ZZ', '88', 'river xview'),
                (4, 'ZZ1 1AA', '88', 'river xview', 'ZZ1 9ZZ', '88', 'river view'),
                (5, 'ZZ1 1AA', '88', 'example road', 'YY1 9ZZ', '88', 'examply road'),
                (6, 'ZZ1 1AA', '88', 'example road', 'ZZ1 9ZZ', '89', 'examply road')
            ) AS values_table(
                test_id,
                postcode_l,
                numeric_token_l,
                road_l,
                postcode_r,
                numeric_token_r,
                road_r
            )
        ),
        left_rows AS (
            SELECT
                test_id,
                postcode_l AS postcode,
                numeric_token_l AS numeric_token_1,
                road_l AS road_1_norm
            FROM cases
        ),
        right_rows AS (
            SELECT
                test_id,
                postcode_r AS postcode,
                numeric_token_r AS numeric_token_1,
                road_r AS road_1_norm
            FROM cases
        )
        SELECT l.test_id, ({r28_rules[0]}) AS is_match
        FROM left_rows AS l
        JOIN right_rows AS r USING (test_id)
        ORDER BY l.test_id
        """
    ).fetchall()

    assert matches == [
        (1, True),
        (2, True),
        (3, True),
        (4, True),
        (5, False),
        (6, False),
    ]


def test_distinguishing_token_comparison_contributes_expected_match_weights(duck_con):
    canonical = duck_con.sql(
        """
        SELECT * FROM (VALUES
            ('c_all', 'FLAT A 1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            ('c_all_base', '1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            (
                'c_some',
                'OLD STATION HOUSE RAINBOW LANE TAUNTON',
                'TA1 1AA'
            ),
            ('c_some_neighbour', 'NEW RAINBOW LANE TAUNTON', 'TA1 1AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    )
    messy = duck_con.sql(
        """
        SELECT * FROM (VALUES
            ('m_all', 'FLAT A 1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            ('m_some', 'OLD RAINBOW LANE TAUNTON', 'TA1 1AA'),
            ('m_none', 'RAINBOW LANE TAUNTON', 'TA1 1AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    )
    canonical_clean = prepare_data_for_matching(
        canonical,
        con=duck_con,
        num_of_chunks=1,
        derive_distinguishing_wrt_adjacent_records=True,
        dataset_role="canonical",
        show_progress=False,
    )
    messy_clean = prepare_data_for_matching(
        messy,
        con=duck_con,
        num_of_chunks=1,
        dataset_role="messy",
        show_progress=False,
    )

    assert "clean_full_address_tokens" in canonical_clean.columns
    assert "clean_full_address_tokens" in messy_clean.columns
    assert (
        canonical_clean.filter("unique_id = 'c_some'")
        .project("distinguishing_adj_start_tokens")
        .limit(1)
        .fetchall()
    )[0] == (["OLD", "STATION", "HOUSE"],)

    linker = _get_linker(
        messy_clean,
        canonical_clean,
        con=duck_con,
        include_full_postcode_block=True,
        include_outside_postcode_block=False,
        additional_columns_to_retain=["missing_optional_diagnostic"],
        retain_intermediate_calculation_columns=True,
    )
    predictions = linker.inference.predict(threshold_match_weight=-100)
    prediction_rows = predictions.as_pandas_dataframe()

    expected_pairs = {
        frozenset(("c_all", "m_all")),
        frozenset(("c_some", "m_some")),
        frozenset(("c_some", "m_none")),
    }
    actual_weights = {}
    for _, row in prediction_rows.iterrows():
        pair = frozenset((row["unique_id_l"], row["unique_id_r"]))
        if pair in expected_pairs:
            actual_weights[pair] = float(row["mw_distinguishing_ordered_signature"])

    levels = next(
        comparison["comparison_levels"]
        for comparison in _get_model_settings_dict()["comparisons"]
        if comparison["output_column_name"] == "distinguishing_ordered_signature"
    )
    ordered, fallback = [
        math.log2(level["m_probability"] / level["u_probability"]) for level in levels[1:]
    ]
    assert actual_weights == pytest.approx(
        {
            frozenset(("c_all", "m_all")): ordered,
            frozenset(("c_some", "m_some")): fallback,
            frozenset(("c_some", "m_none")): fallback,
        }
    )


def test_splink_scores_shared_semantic_types_independently_of_postcode(duck_con):
    addresses = duck_con.sql("""
        SELECT * FROM (VALUES
            ('c1', 'ACORN SCHOOL',   'ZZ1 1AA'),
            ('c2', 'ACORN HOSPITAL', 'ZZ1 1AA'),
            ('c3', 'ACORN CHURCH',   'ZZ1 1AA'),
            ('m1', 'ACORN NURSERY',  'ZZ1 1AA'),
            ('m2', 'ALDER HOSPITAL', 'ZZ1 1AA'),
            ('m3', 'ALDER CHAPEL',   'ZZ1 1AA'),
            ('m4', '18 CHURCH ROAD', 'ZZ1 1AA'),
            ('m5', 'ACORN SCHOOL',   'ZZ1 1AB'),
            ('m6', 'SCHOOLHOUSE',    'ZZ1 1AA'),
            ('m7', 'ALDER HOSPITAL', NULL)
        ) AS t(unique_id, address_concat, postcode)
    """)
    messy, canonical = (
        prepare_data_for_matching(
            addresses.filter(f"starts_with(unique_id, '{prefix}')"),
            con=duck_con,
            num_of_chunks=1,
            dataset_role=role,
            show_progress=False,
        )
        for prefix, role in (("m", "messy"), ("c", "canonical"))
    )
    linker = _get_linker(
        messy,
        canonical,
        con=duck_con,
        include_full_postcode_block=True,
        include_outside_postcode_block=False,
        additional_blocking_rules=["1 = 1"],
        project_input_columns=True,
        retain_intermediate_calculation_columns=True,
    )
    scored = linker.inference.predict().as_duckdbpyrelation()
    weights = {
        tuple(sorted((left, right))): weight
        for left, right, weight in scored.select(
            "unique_id_l, unique_id_r, mw_address_semantic_types"
        ).fetchall()
    }
    assert len(weights) == 21
    uplift = 3.0
    assert {
        pair: weight for pair, weight in weights.items() if weight != 0.0
    } == pytest.approx(
        {
            ("c1", "m1"): uplift,
            ("c1", "m5"): uplift,
            ("c2", "m2"): uplift,
            ("c2", "m7"): uplift,
            ("c3", "m3"): uplift,
        }
    )


def test_address_matcher_derives_distinguishing_tokens_only_for_canonical(duck_con):
    canonical = duck_con.sql(
        """
        SELECT * FROM (VALUES
            ('c_flat', 'FLAT A 1 HIGH STREET CAMDEN LONDON', 'N1 1AA'),
            ('c_base', '1 HIGH STREET CAMDEN LONDON', 'N1 1AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    )
    messy = duck_con.sql(
        """
        SELECT * FROM (VALUES
            ('m_flat', 'FLAT A 1 HIGH STREET CAMDEN LONDON', 'N1 1AA')
        ) AS t(unique_id, address_concat, postcode)
        """
    )
    matcher = AddressMatcher(
        canonical_addresses=canonical,
        addresses_to_match=messy,
        con=duck_con,
        show_progress=False,
    )

    matcher._resolve_canonical_data()
    matcher._resolve_messy_data()

    assert "distinguishing_adj_start_tokens" in matcher._canonical_clean.columns
    assert (
        matcher._canonical_clean.filter("unique_id = 'c_flat'")
        .project("distinguishing_adj_start_tokens")
        .limit(1)
        .fetchall()
    )[0] == (["FLAT", "A"],)
    assert "distinguishing_adj_start_tokens" not in matcher._messy_clean.columns


def test_get_linker_accepts_canonical_without_raw_address(
    duck_con,
    unresolved_matches,
    canonical_without_raw_address,
):
    linker = _get_linker(
        df_addresses_to_match=unresolved_matches,
        df_addresses_to_search_within=canonical_without_raw_address,
        con=duck_con,
    )

    retained_columns = linker._settings_obj.as_dict()["additional_columns_to_retain"]
    assert "original_address_concat" not in retained_columns
    for frame in linker._input_tables_dict.values():
        assert duck_con.table(frame.physical_name).select(
            "lk_level_by_alias, lk_anchor_uprns, lk_eligible"
        ).distinct().fetchall() == [({}, [], False)]
    messy, canonical = (
        duck_con.table(frame.physical_name)
        for frame in linker._input_tables_dict.values()
    )
    assert (
        messy.filter(
            "is_numericless IS DISTINCT FROM COALESCE(LEN(numeric_tokens) = 0, FALSE)"
        ).fetchall()
        == []
    )
    assert canonical.filter("is_numericless").fetchall() == []
    assert (
        duck_con.sql("""
        SELECT view_name FROM duckdb_views()
        WHERE view_name LIKE 'local_key_source%'
            OR view_name LIKE 'local_key_canonical%'
    """).fetchall()
        == []
    )


@pytest.mark.parametrize(
    ("retain_intermediate", "additional_columns", "custom_settings", "expected"),
    [
        (False, None, False, False),
        (True, None, False, True),
        (
            False,
            ["signature_score_map", "signature_unique_hits_map"],
            False,
            True,
        ),
        (False, None, True, True),
    ],
)
def test_bundled_linker_only_retains_signature_maps_when_requested(
    duck_con,
    unresolved_matches,
    canonical_without_raw_address,
    retain_intermediate,
    additional_columns,
    custom_settings,
    expected,
):
    messy = unresolved_matches.select(
        "*, map(['100'], [40.0::DOUBLE]) AS signature_score_map, "
        "map(['100'], [1::BIGINT]) AS signature_unique_hits_map, "
        "'unused' AS unused_runtime_payload"
    )
    canonical = canonical_without_raw_address.select(
        "*, 'unused' AS unused_runtime_payload"
    )
    settings = (
        SettingsCreator.from_path_or_dict(_get_model_settings_dict())
        if custom_settings
        else None
    )

    linker = _get_linker(
        messy,
        canonical,
        con=duck_con,
        additional_columns_to_retain=additional_columns,
        retain_intermediate_calculation_columns=retain_intermediate,
        settings=settings,
        project_input_columns=True,
    )

    retained = linker._settings_obj.as_dict()["additional_columns_to_retain"]
    signature_maps = {"signature_score_map", "signature_unique_hits_map"}
    assert signature_maps.issubset(retained) is expected
    for frame in linker._input_tables_dict.values():
        input_relation = duck_con.table(frame.physical_name)
        assert signature_maps.issubset(input_relation.columns)
        assert "unused_runtime_payload" not in input_relation.columns
