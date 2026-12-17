from __future__ import annotations

from duckdb import DuckDBPyConnection, DuckDBPyRelation

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab

_RELATION_MARKERS_SQL = vocab.alternation("relation_markers")
_RELATION_STOP_TOKENS_SQL = "('AND', 'AT', 'FOR', 'IN', 'NR', 'OF', 'ON', 'THE', 'TO')"
_WEAK_RELATION_TARGETS_SQL = f"({vocab.sql_values('weak_relation_targets')})"
_WEAK_RELATION_TARGET_PREFIXES_SQL = vocab.alternation("weak_relation_targets")

TARGET_PHRASE_BOOST = 12.0
TARGET_ALL_TOKENS_BOOST = 8.0
ANCHOR_ONLY_WITH_TARGET_RIVAL_PENALTY = -10.0
ANCHOR_NUMBER_NO_TARGET_PENALTY = -6.0
ANCHOR_STREET_NO_TARGET_PENALTY = -4.0
LEADING_ROLE_BOOST = 3.0
LEADING_ROLE_ABSENT_PENALTY = -2.0
UNREQUESTED_ROLE_PENALTY = -3.0


def improve_predictions_using_relation_markers(
    *,
    df_predict: DuckDBPyRelation,
    con: DuckDBPyConnection,
) -> DuckDBPyRelation:
    """Prefer target-property evidence over relation-marker anchor evidence."""

    return con.sql(f"""
        WITH input_predictions AS (
            SELECT * FROM ({df_predict.sql_query()})
        ),
        source_addresses AS (
            SELECT DISTINCT
                unique_id_r,
                clean_full_address_r
            FROM input_predictions
        ),
        possible_relation_sources AS (
            SELECT
                unique_id_r,
                clean_full_address_r
            FROM source_addresses
            WHERE regexp_matches(
                upper(clean_full_address_r),
                'ADJ|OPP|REAR|BEHIND|NEXT|R[^A-Z0-9]*O'
            )
        ),
        normalised_relation_sources AS (
            SELECT
                unique_id_r,
                clean_full_address_r,
                trim(
                    regexp_replace(
                        upper(clean_full_address_r), '[^A-Z0-9]+', ' ', 'g'
                    )
                ) AS source_address
            FROM possible_relation_sources
        ),
        source_relation_parts AS (
            SELECT
                unique_id_r,
                clean_full_address_r,
                source_address,
                regexp_extract(
                    source_address,
                    '(?:^| )({_RELATION_MARKERS_SQL})(?: |$)',
                    1
                ) AS relation_marker
            FROM normalised_relation_sources
        ),
        relation_parts AS (
            SELECT
                candidates.*,
                source_relation_parts.source_address,
                COALESCE(source_relation_parts.relation_marker, '') AS relation_marker
            FROM input_predictions AS candidates
            LEFT JOIN source_relation_parts USING (unique_id_r, clean_full_address_r)
        ),
        normalised AS (
            SELECT
                *,
                trim(
                    regexp_replace(
                        upper(clean_full_address_l), '[^A-Z0-9]+', ' ', 'g'
                    )
                ) AS candidate_address
            FROM relation_parts
            WHERE relation_marker != ''
        ),
        split_addresses AS (
            SELECT
                *,
                trim(split_part(source_address, relation_marker, 1)) AS target_address,
                trim(split_part(source_address, relation_marker, 2)) AS anchor_address
            FROM normalised
            WHERE relation_marker != ''
        ),
        tokenised AS (
            SELECT
                *,
                list_filter(
                    string_split(target_address, ' '),
                    lambda token: len(token) > 1
                        AND token NOT IN {_RELATION_STOP_TOKENS_SQL}
                ) AS target_tokens,
                string_split(candidate_address, ' ') AS candidate_tokens,
                string_split(anchor_address, ' ') AS anchor_tokens,
                list_filter(
                    string_split(anchor_address, ' '),
                    lambda token: regexp_full_match(token, '[0-9]+')
                ) AS anchor_number_tokens
            FROM split_addresses
        ),
        features AS (
            SELECT
                *,
                CASE
                    WHEN target_address != ''
                        AND contains(
                            concat(' ', candidate_address, ' '),
                            concat(' ', target_address, ' ')
                        )
                    THEN TRUE
                    ELSE FALSE
                END AS target_phrase_match,
                CASE
                    WHEN len(target_tokens) > 0
                        AND list_has_all(candidate_tokens, target_tokens)
                    THEN TRUE
                    ELSE FALSE
                END AS target_all_tokens_match,
                len(list_intersect(candidate_tokens, target_tokens))
                    AS target_token_overlap_count,
                list_has_any(candidate_tokens, anchor_number_tokens)
                    AS anchor_number_match,
                len(list_intersect(candidate_tokens, anchor_tokens))
                    AS anchor_token_overlap_count,
                (
                    target_address IN {_WEAK_RELATION_TARGETS_SQL}
                    OR regexp_matches(
                        target_address,
                        '^({_WEAK_RELATION_TARGET_PREFIXES_SQL}) '
                    )
                ) AS weak_target
            FROM tokenised
        ),
        classified AS (
            SELECT
                *,
                (target_phrase_match OR target_all_tokens_match)
                    AS candidate_preserves_target,
                (
                    target_token_overlap_count = 0
                    AND (anchor_number_match OR anchor_token_overlap_count >= 3)
                ) AS candidate_is_anchor_only
            FROM features
        ),
        scored AS (
            SELECT
                *,
                bool_or(candidate_preserves_target) OVER (
                    PARTITION BY unique_id_r
                ) AS target_rival_exists
            FROM classified
        ),
        adjusted AS (
            SELECT
                *,
                CASE
                    WHEN weak_target THEN 0.0
                    ELSE
                        CASE
                            WHEN target_phrase_match THEN {TARGET_PHRASE_BOOST}
                            ELSE 0.0
                        END
                        + CASE
                            WHEN target_all_tokens_match THEN {TARGET_ALL_TOKENS_BOOST}
                            ELSE 0.0
                        END
                        + CASE
                            WHEN candidate_is_anchor_only AND target_rival_exists
                            THEN {ANCHOR_ONLY_WITH_TARGET_RIVAL_PENALTY}
                            ELSE 0.0
                          END
                        + CASE
                            WHEN anchor_number_match AND target_token_overlap_count = 0
                            THEN {ANCHOR_NUMBER_NO_TARGET_PENALTY}
                            ELSE 0.0
                          END
                        + CASE
                            WHEN anchor_token_overlap_count >= 3
                                AND target_token_overlap_count = 0
                            THEN {ANCHOR_STREET_NO_TARGET_PENALTY}
                            ELSE 0.0
                          END
                END AS relation_marker_adjustment
            FROM scored
        )
        SELECT
            adjusted.* EXCLUDE (
                source_address,
                candidate_address,
                relation_marker,
                target_address,
                anchor_address,
                target_tokens,
                candidate_tokens,
                anchor_tokens,
                anchor_number_tokens,
                target_phrase_match,
                target_all_tokens_match,
                target_token_overlap_count,
                anchor_number_match,
                anchor_token_overlap_count,
                weak_target,
                candidate_preserves_target,
                candidate_is_anchor_only,
                target_rival_exists,
                relation_marker_adjustment,
                match_weight
            ),
            match_weight + relation_marker_adjustment AS match_weight
        FROM adjusted

        UNION ALL

        SELECT
            relation_parts.* EXCLUDE (source_address, relation_marker, match_weight),
            match_weight
        FROM relation_parts
        WHERE relation_marker = ''
    """)


def _normalise_role_words(column: str) -> str:
    forms = {form: vocab.annexe_forms[0] for form in vocab.annexe_forms[1:]}
    forms |= {f"{role}S": role for role in vocab.property_roles}
    cases = " ".join(f"WHEN '{form}' THEN '{role}'" for form, role in forms.items())
    return f"list_transform({column}, lambda w: CASE w {cases} ELSE w END)"


def improve_predictions_using_property_roles(
    *,
    df_predict: DuckDBPyRelation,
    con: DuckDBPyConnection,
) -> DuckDBPyRelation:
    """Prefer candidates whose property role agrees with the source.

    A source that leads with a role (``THE ANNEXE 12 HIGH STREET``) prefers a
    supported candidate carrying that role over its role-free parent. A source
    with no role (``AULTON INSCH``) prefers a supported role-free candidate over
    a sibling that adds one (``AULTON COTTAGE``). Adjustments only apply when
    both kinds of supported candidate are shortlisted for the same source.
    """
    roles = vocab.sql_values("property_roles")
    road_suffixes = vocab.sql_values("road_suffixes")
    columns = set(df_predict.columns)
    range_bits = (
        "coalesce(numeric_range_adjustment, 0)"
        if "numeric_range_adjustment" in columns
        else "0.0"
    )
    same_road = (
        "road_1_norm_l = road_1_norm_r AND nullif(road_1_norm_l, '') IS NOT NULL"
        if {"road_1_norm_l", "road_1_norm_r"}.issubset(columns)
        else "FALSE"
    )
    return con.sql(f"""
        WITH tokens AS (
            SELECT *,
                {_normalise_role_words("string_split(clean_full_address_r, ' ')")}
                    AS wr,
                {_normalise_role_words("string_split(clean_full_address_l, ' ')")}
                    AS wl,
                abs(match_weight - match_weight_original - {range_bits}
                    - mw_adjustment - coalesce(learned_reranker_adjustment, 0))
                    > 1e-7 OR {range_bits} <> 0 AS protected
            FROM ({df_predict.sql_query()})
        ), evidence AS (
            SELECT *,
                CASE WHEN wr[1] = 'THE' THEN wr[2] ELSE wr[1] END AS lead_word,
                CASE WHEN wr[1] = 'THE' THEN wr[3] ELSE wr[2] END AS after_lead,
                list_has_any(wr, [{roles}]) AS source_has_role,
                list_filter(list_intersect(wl, wr), lambda w:
                    regexp_full_match(w, '[A-Z0-9]{{3,}}')
                    AND w NOT IN ({roles}, 'THE', {road_suffixes},
                        'FLAT', 'UNIT')
                ) AS context,
                list_filter(wl, lambda w: regexp_full_match(w, '[0-9]+[A-Z]?'))
                    AS nums_l,
                list_filter(wr, lambda w: regexp_full_match(w, '[0-9]+[A-Z]?'))
                    AS nums_r
            FROM tokens
        ), classified AS (
            SELECT *,
                CASE WHEN lead_word IN ({roles})
                    AND coalesce(after_lead, '') NOT IN ({road_suffixes})
                    THEN lead_word END AS source_role,
                coalesce(nums_l = nums_r AND (
                    (({same_road}) AND len(nums_r) > 0) OR len(context) >= 3
                ), false) AS context_ok,
                coalesce(nums_l = nums_r AND (
                    ({same_road}) OR len(context) >= 2
                ), false) AS loose_context_ok
            FROM evidence
        ), roles AS (
            SELECT *,
                list_contains(list_slice(wl, 1, 5), source_role) AS has_role,
                NOT source_has_role
                    AND list_has_any(list_slice(wl, 1, 5), [{roles}])
                    AS adds_role
            FROM classified
        ), rivals AS (
            SELECT *,
                bool_or(has_role AND context_ok)
                    OVER (PARTITION BY ukam_address_id_r) AS valid_role,
                bool_or(NOT has_role AND context_ok)
                    OVER (PARTITION BY ukam_address_id_r) AS other_role,
                bool_or(adds_role AND loose_context_ok)
                    OVER (PARTITION BY ukam_address_id_r) AS added_role_rival,
                bool_or(NOT adds_role AND loose_context_ok)
                    OVER (PARTITION BY ukam_address_id_r) AS role_free_rival,
                bool_or(protected)
                    OVER (PARTITION BY ukam_address_id_r) AS protected_query
            FROM roles
        ), adjustments AS (
            SELECT * EXCLUDE (
                wr, wl, lead_word, after_lead, source_has_role, source_role,
                context, nums_l, nums_r, protected, has_role, adds_role,
                context_ok, loose_context_ok, valid_role, other_role,
                added_role_rival, role_free_rival, protected_query
            ),
            CASE
                WHEN protected_query THEN 0.0
                WHEN source_role IS NOT NULL AND valid_role AND other_role
                    AND context_ok
                    THEN CASE WHEN has_role THEN {LEADING_ROLE_BOOST}
                        ELSE {LEADING_ROLE_ABSENT_PENALTY} END
                WHEN adds_role AND loose_context_ok AND role_free_rival
                    THEN {UNREQUESTED_ROLE_PENALTY}
                ELSE 0.0
            END AS property_role_adjustment
            FROM rivals
        )
        SELECT * REPLACE (
            match_weight + property_role_adjustment AS match_weight
        ) FROM adjustments
    """)
