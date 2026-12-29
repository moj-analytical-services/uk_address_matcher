from __future__ import annotations

from typing import Literal

from duckdb import DuckDBPyConnection, DuckDBPyRelation

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.steps.token_parsing import _guarded_premise_name_sql
from uk_address_matcher.post_linkage.distinguishing_features.context import (
    contextual_evidence,
)
from uk_address_matcher.post_linkage.distinguishing_features.numeric_range import (
    NumericRangeRerankerConfig,
    build_numeric_range_candidate_pool,
)
from uk_address_matcher.post_linkage.distinguishing_features.runner_up_acceptance import (
    _acceptance_sql,
)
from uk_address_matcher.sql_pipeline.helpers import (
    _drop_table_and_registered_aliases,
    _uid,
)

_POSITIONAL_TOKENS_SQL = f"({vocab.sql_values('rerank_position_words')})"
_DEPTH_POSITIONS_SQL = f"({vocab.sql_values('depth_evidence')})"
_RerankerProjection = Literal["full", "lean"]


def _locality_tokens_sql(
    addr_col: str,
    road_col: str,
    *,
    require_road: bool = False,
    max_tokens: int | None = None,
    strict: bool = False,
) -> str:
    if strict:
        road_match_sql = f"instr(' ' || {addr_col} || ' ', ' ' || {road_col} || ' ') > 0"
        locality_source_sql = f"""
            CASE
                WHEN nullif({road_col}, '') IS NULL THEN CAST([] AS VARCHAR[])
                WHEN {road_match_sql}
                THEN string_split(
                    trim(substr(
                        {addr_col},
                        instr({addr_col}, {road_col}) + length({road_col})
                    )),
                    ' '
                )
                ELSE CAST([] AS VARCHAR[])
            END
        """
    else:
        null_branch = (
            f"WHEN nullif({road_col}, '') IS NULL THEN CAST([] AS VARCHAR[])"
            if require_road
            else ""
        )
        locality_source_sql = f"""
            CASE
                {null_branch}
                WHEN nullif({road_col}, '') IS NOT NULL
                     AND instr({addr_col}, {road_col}) > 0
                THEN string_split(
                    trim(substr(
                        {addr_col},
                        instr({addr_col}, {road_col}) + length({road_col})
                    )),
                    ' '
                )
                ELSE list_slice(string_split({addr_col}, ' '), -2, -1)
            END
        """
    filtered = f"""
        list_filter(
            {locality_source_sql},
            lambda tok: length(tok) >= 3 AND NOT regexp_matches(tok, '[0-9]')
        )
    """
    return (
        f"list_slice({filtered}, -{max_tokens}, -1)"
        if max_tokens is not None
        else filtered
    )


def _active_locality_disagreement_sql(r_only_col: str, top_only_col: str) -> str:
    return f"""(
        len({r_only_col}) > 0
        AND len({top_only_col}) > 0
        AND len(list_intersect({r_only_col}, __cand_toks_l)) > 0
        AND len(list_filter(
            {top_only_col},
            lambda tok: instr(__compact_cand_l, tok) > 0
        )) = 0
    )"""


def _sibling_location_join_sql(
    shortlist: str,
    messy: DuckDBPyRelation,
    canonical: DuckDBPyRelation,
) -> str:
    return f"""
        LEFT JOIN (
            WITH positioned_pairs AS (
                SELECT candidate.ukam_address_id_r, candidate.unique_id_l,
                    messy.sub_premise_location AS messy_location
                FROM {shortlist} AS candidate
                JOIN ({messy.sql_query()}) AS messy
                    ON messy.ukam_address_id = candidate.ukam_address_id_r
                WHERE messy.sub_premise_location IN {_DEPTH_POSITIONS_SQL}
            ),
            canonical_locations AS (
                SELECT candidate.unique_id_l,
                    min(canonical.parentuprn) AS parentuprn,
                    min(canonical.sub_premise_location) AS canonical_location
                FROM (SELECT DISTINCT unique_id_l FROM positioned_pairs) AS candidate
                JOIN ({canonical.sql_query()}) AS canonical
                    ON canonical.unique_id::VARCHAR = candidate.unique_id_l::VARCHAR
                GROUP BY candidate.unique_id_l
                HAVING count(DISTINCT canonical.parentuprn) = 1
                    AND count(DISTINCT canonical.sub_premise_location) = 1
                    AND min(canonical.sub_premise_location) IN {_DEPTH_POSITIONS_SQL}
            )
            SELECT ukam_address_id_r, unique_id_l,
                canonical_location <> messy_location
                    AND bool_or(canonical_location = messy_location) OVER (
                        PARTITION BY ukam_address_id_r, parentuprn
                    ) AS sibling_location_conflict
            FROM positioned_pairs
            JOIN canonical_locations USING (unique_id_l)
        ) AS positions USING (ukam_address_id_r, unique_id_l)
    """


def _improve_predictions_using_distinguishing_tokens(
    *,
    df_predict: DuckDBPyRelation,
    con: DuckDBPyConnection,
    match_weight_threshold: float = -20,
    top_n_matches: int = 5,
    use_bigrams: bool = True,
    additional_columns_to_retain: list[str] | None = None,
    histogram_eligibility_column: str | None = None,
    REWARD_MULTIPLIER: float = 3.0,
    PUNISHMENT_MULTIPLIER: float = 1.65,
    BIGRAM_REWARD_MULTIPLIER: float = 2.2,
    BIGRAM_PUNISHMENT_MULTIPLIER: float = 1.15,
    MISSING_TOKEN_PENALTY: float = 0.0,
    POSITIONAL_CONFLICT_PENALTY: float = 6.0,
    numeric_range_reranker: NumericRangeRerankerConfig | None = None,
    df_addresses_to_match: DuckDBPyRelation | None = None,
    df_addresses_to_search_within: DuckDBPyRelation | None = None,
    _projection: _RerankerProjection,
    _retain_acceptance_features: bool = False,
) -> DuckDBPyRelation:
    run_id = _uid()
    matches_table = f"__ukam__tmp_distinguishability_matches_{run_id}"
    good_match_keys_table = f"__ukam__tmp_good_match_keys_{run_id}"
    candidate_search_keys_table = f"__ukam__tmp_candidate_search_keys_{run_id}"
    good_matches_table = f"__ukam__tmp_good_matches_{run_id}"
    top_n_matches_table = f"__ukam__tmp_top_n_matches_{run_id}"
    token_addresses_table = f"__ukam__tmp_token_addresses_{run_id}"
    block_statistics_table = f"__ukam__tmp_block_statistics_{run_id}"
    alias_table = f"__rerank_uprn_evidence_{run_id}"
    canonical_token_lookup_table = f"__ukam__tmp_canonical_token_lookup_{run_id}"
    messy_token_lookup_table = f"__ukam__tmp_messy_token_lookup_{run_id}"

    if numeric_range_reranker is not None:
        required_range_columns = {
            "numeric_range_l",
            "numeric_range_r",
            "numeric_tokens_l",
            "numeric_tokens_r",
            "flat_identity_l",
            "flat_identity_r",
        }
        if not required_range_columns.issubset(df_predict.columns):
            numeric_range_reranker = None

    retained_column_names: list[str] = []
    if additional_columns_to_retain:
        for column in additional_columns_to_retain:
            if (
                f"{column}_l" in df_predict.columns
                and f"{column}_r" in df_predict.columns
            ):
                retained_column_names.extend((f"{column}_l", f"{column}_r"))
    if "ukam_label_r" in df_predict.columns:
        retained_column_names.append("ukam_label_r")
    retained_column_names = list(dict.fromkeys(retained_column_names))
    retained_columns = "".join(f"{column}, " for column in retained_column_names)

    eligibility_filter = ""
    if histogram_eligibility_column is not None:
        if histogram_eligibility_column not in df_predict.columns:
            raise ValueError(
                "histogram_eligibility_column must exist in df_predict: "
                f"{histogram_eligibility_column}"
            )
        eligibility_filter = f"WHERE COALESCE({histogram_eligibility_column}, FALSE)"

    fallback_full_address_tokens_l_sql = (
        "string_split(trim(upper(source.clean_full_address_l)), ' ')"
    )
    fallback_full_address_tokens_r_sql = (
        "string_split(trim(upper(source.clean_full_address_r)), ' ')"
    )
    token_lookup_joins = ""
    full_address_tokens_l_sql = fallback_full_address_tokens_l_sql
    full_address_tokens_r_sql = fallback_full_address_tokens_r_sql

    def tokens_with_postcode_sql(token_column: str, postcode_column: str) -> str:
        return f"""
            list_filter(
                list_transform(
                    list_concat(
                        {token_column},
                        CASE
                            WHEN {postcode_column} IS NULL OR {postcode_column} = ''
                                THEN CAST([] AS VARCHAR[])
                            ELSE string_split(trim(upper({postcode_column})), ' ')
                        END
                    ),
                    lambda token: upper(token)
                ),
                lambda token: token IS NOT NULL AND token != ''
            )
        """

    source_tokens_sql = tokens_with_postcode_sql("__token_address_tokens_r", "postcode_r")
    candidate_tokens_l_sql = tokens_with_postcode_sql(
        "__token_address_tokens_l", "postcode_l"
    )

    candidate_token_lists_sql = (
        """
        array_agg(list_intersect(candidate_tokens, tokens_r))
        """
        if _projection == "lean"
        else """
        array_agg(candidate_tokens).list_transform(
            lambda candidate_tokens: list_distinct(candidate_tokens)
        )
        """
    )
    source_bigrams_sql = (
        """
        list_transform(
            list_zip(
                list_slice(tokens_r, 1, length(tokens_r) - 1),
                list_slice(tokens_r, 2, length(tokens_r))
            ),
            lambda pair: ARRAY[pair[1], pair[2]]
        ) AS source_bigrams
        """
        if use_bigrams
        else "CAST([] AS VARCHAR[][]) AS source_bigrams"
    )
    if use_bigrams:
        canonical_bigrams_sql = (
            """
            flatten(array_agg(list_intersect(uprn_bigrams, source_bigrams)))
                AS bigrams_in_block_l,
            any_value(source_bigrams) AS source_bigrams,
            """
            if _projection == "lean"
            else """
            flatten(array_agg(uprn_bigrams)) AS bigrams_in_block_l,
            any_value(source_bigrams) AS source_bigrams,
            """
        )
        block_bigrams_sql = """
            list_aggregate(bigrams_in_block_l, 'histogram')
                AS hist_all_bigrams_in_block_l,
            source_bigrams AS bigrams_r
        """
    else:
        canonical_bigrams_sql = """
            CAST([] AS VARCHAR[][]) AS bigrams_in_block_l,
            any_value(source_bigrams) AS source_bigrams,
        """
        block_bigrams_sql = """
            MAP([]::VARCHAR[][], []::UBIGINT[])
                AS hist_all_bigrams_in_block_l,
            source_bigrams AS bigrams_r
        """

    if _projection == "lean":
        block_token_overlap_sql = (
            "hist_all_tokens_in_block_l AS hist_overlapping_tokens_r_block_l"
        )
        block_bigram_overlap_sql = (
            "hist_all_bigrams_in_block_l AS hist_overlapping_bigrams_r_block_l"
        )
    else:
        block_token_overlap_sql = """
            map_from_entries(
                list_filter(
                    map_entries(hist_all_tokens_in_block_l),
                    lambda entry: list_contains(tokens_r, entry.key)
                )
            ) AS hist_overlapping_tokens_r_block_l
        """
        block_bigram_overlap_sql = """
            map_from_entries(
                list_filter(
                    map_entries(hist_all_bigrams_in_block_l),
                    lambda entry: list_contains(bigrams_r, entry.key)
                )
            ) AS hist_overlapping_bigrams_r_block_l
        """

    completed = False
    try:
        con.sql(f"""
            WITH grouped AS (
                SELECT
                    unique_id_l,
                    unique_id_r,
                    max_by(
                        struct_pack(
                            ukam_address_id_l := ukam_address_id_l,
                            ukam_address_id_r := ukam_address_id_r,
                            match_weight := match_weight
                        ),
                        struct_pack(
                            match_weight := match_weight,
                            ukam_address_id_r := ukam_address_id_r,
                            ukam_address_id_l := ukam_address_id_l
                        )
                    ) AS best
                FROM df_predict
                WHERE match_weight > {match_weight_threshold}
                GROUP BY unique_id_l, unique_id_r, ukam_address_id_r
            )
            SELECT
                unique_id_l,
                unique_id_r,
                best.ukam_address_id_l AS ukam_address_id_l,
                best.ukam_address_id_r AS ukam_address_id_r,
                best.match_weight AS match_weight
            FROM grouped
        """).create(good_match_keys_table)

        candidate_search_depth = top_n_matches
        if numeric_range_reranker is not None:
            candidate_search_depth = max(
                top_n_matches,
                numeric_range_reranker.numeric_search_depth,
            )
        con.sql(f"""
            WITH grouped AS (
                SELECT
                    unique_id_r,
                    max_by(
                        struct_pack(
                            unique_id_l := unique_id_l,
                            ukam_address_id_l := ukam_address_id_l,
                            ukam_address_id_r := ukam_address_id_r
                        ),
                        struct_pack(
                            match_weight := match_weight,
                            unique_id_l := unique_id_l
                        ),
                        {candidate_search_depth}
                    ) AS candidates
                FROM {good_match_keys_table}
                GROUP BY unique_id_r, ukam_address_id_r
            )
            SELECT
                unique_id_r,
                unnest(candidates, recursive := true)
            FROM grouped
        """).create(candidate_search_keys_table)

        con.sql(f"""
            SELECT prediction.*
            FROM df_predict AS prediction
            INNER JOIN {candidate_search_keys_table} AS candidate
              ON candidate.unique_id_l = prediction.unique_id_l
             AND candidate.unique_id_r = prediction.unique_id_r
             AND candidate.ukam_address_id_l = prediction.ukam_address_id_l
             AND candidate.ukam_address_id_r = prediction.ukam_address_id_r
            WHERE prediction.match_weight > {match_weight_threshold}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY prediction.ukam_address_id_r, prediction.unique_id_l
                ORDER BY
                    prediction.match_weight DESC,
                    prediction.ukam_address_id_r DESC,
                    prediction.ukam_address_id_l DESC
            ) = 1
        """).create(good_matches_table)

        reranker_source = ""
        range_intermediate_columns = ""
        range_projection = ""
        range_adjustment_sql = ""
        token_adjustment_alias = "mw_adjustment"
        range_source_column_names: list[str] = []
        if numeric_range_reranker is not None:
            reranked = build_numeric_range_candidate_pool(
                con,
                con.table(good_matches_table),
                numeric_range_reranker,
                top_n_matches=top_n_matches,
                numeric_candidate_slots=(numeric_range_reranker.numeric_candidate_slots),
                numeric_search_depth=numeric_range_reranker.numeric_search_depth,
            )
            range_intermediate_columns = """
                candidate.legacy_numeric_bits,
                candidate.numeric_range_relationship,
                candidate.numeric_range_guard_passed,
                candidate.numeric_range_guard_reason,
                candidate.numeric_range_base_bits,
                candidate.numeric_range_tf_bits,
                candidate.numeric_range_adjustment,
            """
            range_projection = """
            legacy_numeric_bits,
            numeric_range_relationship,
            numeric_range_guard_passed,
            numeric_range_guard_reason,
            numeric_range_base_bits,
            numeric_range_tf_bits,
            numeric_range_adjustment,
            """
            range_adjustment_sql = " + numeric_range_adjustment"
            token_adjustment_alias = "distinguishing_token_adjustment"
            range_source_column_names = [
                "legacy_numeric_bits",
                "numeric_range_relationship",
                "numeric_range_guard_passed",
                "numeric_range_guard_reason",
                "numeric_range_base_bits",
                "numeric_range_tf_bits",
                "numeric_range_adjustment",
            ]
        else:
            con.sql(f"""
                SELECT *
                FROM {good_matches_table}
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY ukam_address_id_r
                    ORDER BY match_weight DESC, unique_id_l DESC
                ) <= {top_n_matches}
            """).create(top_n_matches_table)
            reranker_source = top_n_matches_table

        source_column_names = [
            "match_weight",
            "match_probability",
            "unique_id_l",
            "unique_id_r",
            "clean_full_address_l",
            "clean_full_address_r",
            "ukam_address_id_l",
            "ukam_address_id_r",
            "postcode_l",
            "postcode_r",
            *range_source_column_names,
            *retained_column_names,
        ]
        source_columns_available = set(
            reranked.columns if numeric_range_reranker is not None else df_predict.columns
        )
        if "common_end_tokens_hist_r" in source_columns_available:
            source_column_names.append("common_end_tokens_hist_r")
        has_road_columns = {"road_1_norm_l", "road_1_norm_r"}.issubset(
            source_columns_available
        )
        has_flat_columns = {"flat_identity_l", "flat_identity_r"}.issubset(
            source_columns_available
        )
        if has_road_columns:
            source_column_names.extend(("road_1_norm_l", "road_1_norm_r"))
        if has_flat_columns:
            source_column_names.extend(("flat_identity_l", "flat_identity_r"))
        source_column_names = list(dict.fromkeys(source_column_names))
        source_projection = ", ".join(
            f"source.{column}" for column in source_column_names
        )
        if numeric_range_reranker is not None:
            con.sql(f"""
                SELECT {source_projection}
                FROM ({reranked.sql_query()}) AS source
            """).create(top_n_matches_table)
            reranker_source = top_n_matches_table

        if (
            "clean_full_address_tokens_l" not in df_predict.columns
            and "clean_full_address_tokens_r" not in df_predict.columns
            and df_addresses_to_match is not None
            and df_addresses_to_search_within is not None
            and "clean_full_address_tokens" in df_addresses_to_match.columns
            and "clean_full_address_tokens" in df_addresses_to_search_within.columns
        ):
            canonical_tokens = df_addresses_to_search_within.select(
                "ukam_address_id, clean_full_address_tokens"
            )
            con.sql(f"""
                SELECT lookup.ukam_address_id, lookup.clean_full_address_tokens
                FROM ({canonical_tokens.sql_query()}) AS lookup
                INNER JOIN (
                    SELECT DISTINCT ukam_address_id_l
                    FROM {reranker_source}
                ) AS candidate_keys
                    ON candidate_keys.ukam_address_id_l = lookup.ukam_address_id
            """).create(canonical_token_lookup_table)

            messy_tokens = df_addresses_to_match.select(
                "ukam_address_id, clean_full_address_tokens"
            )
            con.sql(f"""
                SELECT lookup.ukam_address_id, lookup.clean_full_address_tokens
                FROM ({messy_tokens.sql_query()}) AS lookup
                INNER JOIN (
                    SELECT DISTINCT ukam_address_id_r
                    FROM {reranker_source}
                ) AS candidate_keys
                    ON candidate_keys.ukam_address_id_r = lookup.ukam_address_id
            """).create(messy_token_lookup_table)

            full_address_tokens_l_sql = (
                "COALESCE(canonical_lookup.clean_full_address_tokens, "
                f"{fallback_full_address_tokens_l_sql})"
            )
            full_address_tokens_r_sql = (
                "COALESCE(messy_lookup.clean_full_address_tokens, "
                f"{fallback_full_address_tokens_r_sql})"
            )
            token_lookup_joins = f"""
                LEFT JOIN {canonical_token_lookup_table} AS canonical_lookup
                    ON canonical_lookup.ukam_address_id = source.ukam_address_id_l
                LEFT JOIN {messy_token_lookup_table} AS messy_lookup
                    ON messy_lookup.ukam_address_id = source.ukam_address_id_r
            """
        else:
            full_address_tokens_l_sql = (
                "source.clean_full_address_tokens_l"
                if "clean_full_address_tokens_l" in df_predict.columns
                else fallback_full_address_tokens_l_sql
            )
            full_address_tokens_r_sql = (
                "source.clean_full_address_tokens_r"
                if "clean_full_address_tokens_r" in df_predict.columns
                else fallback_full_address_tokens_r_sql
            )

        common_end_tokens_expression = (
            "map_keys(source.common_end_tokens_hist_r)"
            if "common_end_tokens_hist_r" in df_predict.columns
            else "CAST([] AS VARCHAR[])"
        )
        sibling_location_join = ""
        sibling_location_conflict = "FALSE"
        if (
            df_addresses_to_match is not None
            and df_addresses_to_search_within is not None
            and {"ukam_address_id", "sub_premise_location"}.issubset(
                df_addresses_to_match.columns
            )
            and {"unique_id", "parentuprn", "sub_premise_location"}.issubset(
                df_addresses_to_search_within.columns
            )
        ):
            # The highest-scoring alias may omit the position. Only apply extra
            # evidence when another shortlisted UPRN at that parent agrees.
            sibling_location_join = _sibling_location_join_sql(
                reranker_source, df_addresses_to_match, df_addresses_to_search_within
            )
            sibling_location_conflict = "positions.sibling_location_conflict"
        con.sql(f"""
            WITH intermediate AS (
                SELECT
                    {source_projection},
                    {sibling_location_conflict} AS sibling_location_conflict,
                    {common_end_tokens_expression} AS common_end_tokens_r,
                    {full_address_tokens_l_sql} AS __full_address_tokens_l,
                    {full_address_tokens_r_sql} AS __full_address_tokens_r
                FROM {reranker_source} AS source
                {token_lookup_joins}
                {sibling_location_join}
            ),
            enriched AS (
                SELECT
                    *,
                    COALESCE(
                        common_end_tokens_r.list_transform(
                            lambda value: COALESCE(
                                struct_extract(
                                    TRY_CAST(value AS STRUCT(
                                        tok VARCHAR, rel_freq DOUBLE
                                    )),
                                    'tok'
                                ),
                                TRY_CAST(value AS VARCHAR)
                            )
                        ),
                        CAST([] AS VARCHAR[])
                    ) AS common_end_tokens_tok
                FROM intermediate
            )
            SELECT
                *,
                __full_address_tokens_l
                    .list_reverse()
                    .list_filter(lambda token, position: NOT (
                        position = 1 AND common_end_tokens_tok.list_contains(token)
                    ))
                    .list_filter(lambda token, position: NOT (
                        position = 1 AND common_end_tokens_tok.list_contains(token)
                    ))
                    .list_reverse() AS __token_address_tokens_l,
                __full_address_tokens_r
                    .list_reverse()
                    .list_filter(lambda token, position: NOT (
                        position = 1 AND common_end_tokens_tok.list_contains(token)
                    ))
                    .list_filter(lambda token, position: NOT (
                        position = 1 AND common_end_tokens_tok.list_contains(token)
                    ))
                    .list_reverse() AS __token_address_tokens_r
            FROM enriched
        """).create(token_addresses_table)

        alternate_unit_guard = (
            (
                "AND (nullif(p.flat_identity_l, '') IS NULL "
                "OR nullif(t.flat_identity_l, '') IS NULL "
                "OR p.flat_identity_l = t.flat_identity_l)"
            )
            if has_flat_columns
            else ""
        )
        alternate_tokens_sql = tokens_with_postcode_sql("alt_tokens", "postcode_l")
        uprn_bigrams_sql = (
            """
            list_distinct(list_concat(
                list_transform(list_zip(
                    list_slice(representative_tokens, 1, length(representative_tokens)-1),
                    list_slice(representative_tokens, 2, length(representative_tokens))
                ), lambda pair: ARRAY[pair[1], pair[2]]),
                CASE WHEN alias_selected THEN list_transform(list_zip(
                    list_slice(alternate_tokens, 1, length(alternate_tokens)-1),
                    list_slice(alternate_tokens, 2, length(alternate_tokens))
                ), lambda pair: ARRAY[pair[1], pair[2]])
                ELSE CAST([] AS VARCHAR[][]) END
            )) AS uprn_bigrams
            """
            if use_bigrams
            else "CAST([] AS VARCHAR[][]) AS uprn_bigrams"
        )
        con.sql(f"""
            WITH comparable AS (
                SELECT ukam_address_id_r,
                    coalesce(nullif(postcode_l, '') = nullif(postcode_r, ''), false)
                        AS same_postcode,
                    match_weight {range_adjustment_sql} AS score
                FROM {token_addresses_table}
            ), eligible AS (
                SELECT ukam_address_id_r
                FROM comparable
                GROUP BY ukam_address_id_r
                HAVING max(score) FILTER (WHERE same_postcode)
                    > coalesce(max(score) FILTER (WHERE NOT same_postcode), -1e6) + 10
            ), best_alternate AS (
                SELECT t.ukam_address_id_r, t.unique_id_l,
                    max_by(
                        struct_pack(address_text := p.clean_full_address_l),
                        struct_pack(mw := p.match_weight, alias_id := p.ukam_address_id_l)
                    ) AS best_alias,
                    any_value(t.common_end_tokens_tok) AS common_end_tokens_tok
                FROM {token_addresses_table} t
                JOIN eligible USING (ukam_address_id_r)
                JOIN df_predict p
                  ON p.ukam_address_id_r = t.ukam_address_id_r
                 AND p.unique_id_l = t.unique_id_l
                 AND p.ukam_address_id_l <> t.ukam_address_id_l
                 AND p.postcode_l IS NOT DISTINCT FROM t.postcode_l
                WHERE p.match_weight > {match_weight_threshold}
                  AND p.match_weight >= t.match_weight - 6
                  AND p.clean_full_address_l IS DISTINCT FROM t.clean_full_address_l
                  {alternate_unit_guard}
                GROUP BY t.ukam_address_id_r, t.unique_id_l
            ), alternatives AS (
                SELECT ukam_address_id_r, unique_id_l, common_end_tokens_tok,
                       string_split(
                           trim(upper(best_alias.address_text)), ' '
                       ) AS alternate
                FROM best_alternate
            ), trimmed AS (
                SELECT ukam_address_id_r, unique_id_l,
                   alternate.list_reverse()
                        .list_filter(lambda tok, pos: NOT (
                            pos=1 AND common_end_tokens_tok.list_contains(tok)
                        ))
                        .list_filter(lambda tok, pos: NOT (
                            pos=1 AND common_end_tokens_tok.list_contains(tok)
                        ))
                        .list_reverse() AS alt_tokens
                FROM alternatives
            ), tokens AS (
                SELECT t.*, {candidate_tokens_l_sql} AS representative_tokens,
                    CASE WHEN alt_tokens IS NOT NULL
                         THEN {alternate_tokens_sql} ELSE CAST([] AS VARCHAR[]) END
                         AS alternate_tokens,
                    alt_tokens IS NOT NULL AS alias_selected
                FROM {token_addresses_table} t
                LEFT JOIN trimmed USING (ukam_address_id_r, unique_id_l)
            )
            SELECT * EXCLUDE (representative_tokens, alternate_tokens),
                CASE WHEN alias_selected
                    THEN list_concat(
                        representative_tokens,
                        list_filter(
                            alternate_tokens,
                            lambda token, position:
                                NOT list_contains(representative_tokens, token)
                                AND list_position(alternate_tokens, token) = position
                        )
                    )
                    ELSE representative_tokens
                END AS uprn_tokens,
                {uprn_bigrams_sql}
            FROM tokens
        """).create(alias_table)

        con.sql(f"""
            WITH source_terms AS (
                SELECT DISTINCT
                    ukam_address_id_r,
                    {source_tokens_sql} AS tokens_r
                FROM {token_addresses_table}
            ), source_tokens AS (
                SELECT *, {source_bigrams_sql}
                FROM source_terms
            ), block_tokens AS (
                SELECT
                    source.ukam_address_id_r,
                    source.tokens_r,
                    source.source_bigrams,
                    candidate.uprn_tokens AS candidate_tokens,
                    candidate.uprn_bigrams
                FROM {alias_table} AS candidate
                JOIN source_tokens AS source USING (ukam_address_id_r)
                {eligibility_filter}
            ),
            block_histograms AS (
                SELECT
                    ukam_address_id_r,
                    ANY_VALUE(tokens_r) AS tokens_r,
                    list_aggregate(
                        {candidate_token_lists_sql}.flatten(),
                        'histogram'
                    ) AS hist_all_tokens_in_block_l,
                    {canonical_bigrams_sql}
                FROM block_tokens
                GROUP BY ukam_address_id_r
            ),
            block_overlap_statistics AS (
                SELECT
                    *,
                    {block_token_overlap_sql},
                    {block_bigrams_sql}
                FROM block_histograms
            )
            SELECT
                *,
                {block_bigram_overlap_sql}
            FROM block_overlap_statistics
        """).create(block_statistics_table)

        missing_token_penalty_sql = (
            f"COALESCE(len(missing_tokens), 0)::DOUBLE * {MISSING_TOKEN_PENALTY}"
            if MISSING_TOKEN_PENALTY != 0
            else "0.0"
        )
        candidate_diagnostics_projection = ""
        if _projection == "full":
            candidate_diagnostics_projection = """
                c.overlapping_tokens_this_l_and_r,
                c.tokens_elsewhere_in_block_but_not_this,
                c.hist_all_tokens_in_block_l,
                c.hist_overlapping_tokens_r_block_l,
                c.missing_tokens,
                c.positional_tokens_l,
                c.positional_tokens_r,
            """
            if use_bigrams:
                candidate_diagnostics_projection += """
                    c.bigrams_l,
                    c.bigrams_r,
                    c.overlapping_bigrams_this_l_and_r,
                    c.bigrams_elsewhere_in_block_but_not_this,
                    c.hist_all_bigrams_in_block_l,
                    c.hist_overlapping_bigrams_r_block_l,
                    c.overlapping_bigrams_this_l_and_r_filtered,
                    c.bigrams_elsewhere_in_block_but_not_this_filtered,
                """

        promotion_intermediate_columns = "".join(
            f"candidate.{column}, "
            for column in (
                *(("road_1_norm_l", "road_1_norm_r") if has_road_columns else ()),
                *(("flat_identity_l", "flat_identity_r") if has_flat_columns else ()),
            )
            if column not in retained_column_names
        )
        alias_projection = (
            "candidate.alias_selected," if _retain_acceptance_features else ""
        )
        acceptance_projection = (
            """
                c.alias_selected,
                COALESCE(p.__promoted_mw - c.__reranked_mw, 0.0) AS promotion_delta,
            """
            if _retain_acceptance_features
            else ""
        )

        con.sql(f"""
            WITH intermediate AS (
                SELECT
                    candidate.match_weight,
                    candidate.match_probability,
                    candidate.unique_id_l,
                    candidate.unique_id_r,
                    candidate.clean_full_address_l,
                    candidate.clean_full_address_r,
                    candidate.ukam_address_id_l,
                    candidate.ukam_address_id_r,
                    candidate.postcode_l,
                    candidate.postcode_r,
                    candidate.uprn_tokens AS tokens_l,
                    candidate.uprn_bigrams AS bigrams_l,
                    statistics.tokens_r,
                    statistics.hist_all_tokens_in_block_l,
                    statistics.hist_overlapping_tokens_r_block_l,
                    statistics.hist_all_bigrams_in_block_l,
                    statistics.hist_overlapping_bigrams_r_block_l,
                    statistics.bigrams_r,
                    {range_intermediate_columns}
                    {retained_columns}
                    {promotion_intermediate_columns}
                    {alias_projection}
                    candidate.sibling_location_conflict,
                    list_distinct(
                        list_filter(
                            {candidate_tokens_l_sql},
                                lambda token: token IN {_POSITIONAL_TOKENS_SQL}
                        )
                    ) AS positional_tokens_l,
                    list_distinct(
                        list_filter(
                            statistics.tokens_r,
                                lambda token: token IN {_POSITIONAL_TOKENS_SQL}
                        )
                    ) AS positional_tokens_r
                FROM {alias_table} AS candidate
                LEFT JOIN {block_statistics_table} AS statistics USING (ukam_address_id_r)
            ),
            candidate_features AS (
                SELECT
                    *,
                    map_from_entries(
                        list_filter(
                            map_entries(hist_overlapping_tokens_r_block_l),
                            lambda entry: list_contains(tokens_l, entry.key)
                        )
                    ) AS overlapping_tokens_this_l_and_r,
                    list_filter(tokens_l, lambda token: token NOT IN tokens_r)
                        AS missing_tokens
                FROM intermediate
            ),
            evidence AS (
                SELECT
                    *,
                    map_from_entries(
                        list_filter(
                            map_entries(hist_overlapping_tokens_r_block_l),
                            lambda entry: NOT list_contains(tokens_l, entry.key)
                        )
                    ) AS tokens_elsewhere_in_block_but_not_this
                FROM candidate_features
            ),
            adjusted_evidence AS (
                SELECT
                    *,
                    map_from_entries(
                        list_filter(
                            map_entries(hist_overlapping_bigrams_r_block_l),
                            lambda entry: NOT list_contains(bigrams_l, entry.key)
                        )
                    ) AS bigrams_elsewhere_in_block_but_not_this
                FROM evidence
            ),
            components AS (
                SELECT
                    *,
                    map_from_entries(
                        list_filter(
                            map_entries(hist_overlapping_bigrams_r_block_l),
                            lambda entry: list_contains(bigrams_l, entry.key)
                        )
                    ) AS overlapping_bigrams_this_l_and_r,
                    COALESCE(list_sum(list_transform(
                        map_values(overlapping_tokens_this_l_and_r),
                        lambda value: 1.0 / (value * value)
                    )), 0.0) * {REWARD_MULTIPLIER} AS token_reward,
                    COALESCE(len(map_entries(
                        tokens_elsewhere_in_block_but_not_this
                    )), 0)::DOUBLE
                        * {PUNISHMENT_MULTIPLIER} AS token_absence_penalty,
                    {missing_token_penalty_sql} AS missing_token_penalty,
                    CASE
                        WHEN sibling_location_conflict OR (
                            COALESCE(len(positional_tokens_l), 0) > 0
                            AND COALESCE(len(positional_tokens_r), 0) > 0
                            AND COALESCE(len(list_intersect(
                                positional_tokens_l, positional_tokens_r
                            )), 0) = 0
                        )
                        THEN {POSITIONAL_CONFLICT_PENALTY}
                        ELSE 0.0
                    END AS positional_conflict_penalty
                FROM adjusted_evidence
            ),
            scored_components AS (
                SELECT
                    *,
                    map_from_entries(
                        list_filter(
                            map_entries(overlapping_bigrams_this_l_and_r),
                            lambda entry: NOT (
                                map_contains(
                                    overlapping_tokens_this_l_and_r, entry.key[1]
                                )
                                AND overlapping_tokens_this_l_and_r[entry.key[1]]
                                    <= entry.value
                                AND map_contains(
                                    overlapping_tokens_this_l_and_r, entry.key[2]
                                )
                                AND overlapping_tokens_this_l_and_r[entry.key[2]]
                                    <= entry.value
                            )
                        )
                    ) AS overlapping_bigrams_this_l_and_r_filtered,
                    map_from_entries(
                        list_filter(
                            map_entries(bigrams_elsewhere_in_block_but_not_this),
                            lambda entry: NOT (
                                map_contains(
                                    tokens_elsewhere_in_block_but_not_this,
                                    entry.key[1]
                                )
                                AND tokens_elsewhere_in_block_but_not_this[entry.key[1]]
                                    <= entry.value
                                AND map_contains(
                                    tokens_elsewhere_in_block_but_not_this,
                                    entry.key[2]
                                )
                                AND tokens_elsewhere_in_block_but_not_this[entry.key[2]]
                                    <= entry.value
                            )
                        )
                    ) AS bigrams_elsewhere_in_block_but_not_this_filtered
                FROM components
            ),
            scored_candidates AS (
                SELECT
                    *,
                    COALESCE(list_sum(list_transform(
                        map_values(overlapping_bigrams_this_l_and_r_filtered),
                        lambda value: 1.0 / (value * value)
                    )), 0.0) * {BIGRAM_REWARD_MULTIPLIER} AS bigram_reward,
                    COALESCE(len(map_entries(
                        bigrams_elsewhere_in_block_but_not_this_filtered
                    )), 0)::DOUBLE
                        * {BIGRAM_PUNISHMENT_MULTIPLIER} AS bigram_absence_penalty
                FROM scored_components
            ),
            reranked_candidates AS (
                SELECT
                    *,
                    token_reward
                        - token_absence_penalty
                        + bigram_reward
                        - bigram_absence_penalty
                        - missing_token_penalty
                        - positional_conflict_penalty AS __token_adj,
                    match_weight + (
                        token_reward
                        - token_absence_penalty
                        + bigram_reward
                        - bigram_absence_penalty
                        - missing_token_penalty
                        - positional_conflict_penalty
                    ){range_adjustment_sql} AS __reranked_mw
                FROM scored_candidates
            ),
            wrong_postcode_promoted AS (
                {
            f'''
                WITH ranked AS (
                    SELECT
                        ukam_address_id_r,
                        unique_id_l,
                        ukam_address_id_l,
                        __reranked_mw,
                        clean_full_address_l,
                        clean_full_address_r,
                        postcode_l,
                        postcode_r,
                        postcode_l = postcode_r AS __same_pc,
                        road_1_norm_l,
                        road_1_norm_r,
                        sibling_location_conflict,
                        {
                "flat_identity_l, flat_identity_r,"
                if has_flat_columns
                else (
                    "NULL::VARCHAR AS flat_identity_l, NULL::VARCHAR AS flat_identity_r,"
                )
            }
                        row_number() OVER (
                            PARTITION BY ukam_address_id_r
                            ORDER BY __reranked_mw DESC, unique_id_l
                        ) AS __rnk
                    FROM reranked_candidates
                ),
                top1 AS (
                    SELECT
                        ukam_address_id_r,
                        __reranked_mw AS __top_mw,
                        clean_full_address_l AS __top_addr_l,
                        clean_full_address_r AS __top_addr_r,
                        road_1_norm_l AS __top_road_l,
                        road_1_norm_r AS __top_road_r,
                        nullif(road_1_norm_l, '')
                            IS DISTINCT FROM nullif(road_1_norm_r, '')
                            AS __top_road_diff
                    FROM ranked
                    WHERE __rnk = 1
                      AND __same_pc
                      AND __reranked_mw < 35.0
                ),
                contenders AS (
                    SELECT
                        r.ukam_address_id_r,
                        r.unique_id_l,
                        r.ukam_address_id_l,
                        r.__reranked_mw,
                        t.__top_mw,
                        t.__top_road_diff,
                        r.clean_full_address_l,
                        t.__top_addr_l,
                        t.__top_addr_r,
                        t.__top_road_l,
                        t.__top_road_r,
                        split_part(upper(trim(r.postcode_l)), ' ', 1)
                            = split_part(upper(trim(r.postcode_r)), ' ', 1)
                            AS __same_dist,
                        jaro_winkler_similarity(
                            r.clean_full_address_r, r.clean_full_address_l
                        ) AS __jw,
                        jaro_winkler_similarity(
                            t.__top_addr_r, t.__top_addr_l
                        ) AS __top_jw,
                        jaro_winkler_similarity(
                            regexp_replace(r.clean_full_address_r, '[0-9]+', '!', 'g'),
                            regexp_replace(r.clean_full_address_l, '[0-9]+', '!', 'g')
                        ) AS __mask_jw,
                        jaro_winkler_similarity(
                            regexp_replace(t.__top_addr_r, '[0-9]+', '!', 'g'),
                            regexp_replace(t.__top_addr_l, '[0-9]+', '!', 'g')
                        ) AS __top_mask_jw,
                        regexp_extract_all(r.clean_full_address_l, '[0-9]+') AS __nums_l,
                        regexp_extract_all(r.clean_full_address_r, '[0-9]+') AS __nums_r
                    FROM ranked r
                    JOIN top1 t USING (ukam_address_id_r)
                    WHERE r.__rnk > 1
                      AND NOT r.__same_pc
                      AND (
                          (
                              t.__top_road_diff
                              AND t.__top_mw < 25.0
                              AND r.__reranked_mw >= 0.0
                              AND (t.__top_mw - r.__reranked_mw) <= 12.0
                          )
                          OR (
                              t.__top_road_diff
                              AND t.__top_mw < 12.0
                              AND r.__reranked_mw >= -8.0
                              AND (t.__top_mw - r.__reranked_mw) <= 10.0
                          )
                          OR (
                              r.__reranked_mw >= 0.0
                              AND (t.__top_mw - r.__reranked_mw) <= 10.0
                              AND split_part(upper(trim(r.postcode_l)), ' ', 1)
                                  = split_part(upper(trim(r.postcode_r)), ' ', 1)
                          )
                      )
                      AND NOT (
                          nullif(r.flat_identity_l, '')
                              IS DISTINCT FROM nullif(r.flat_identity_r, '')
                          AND (
                              nullif(r.flat_identity_l, '') IS NOT NULL
                              OR nullif(r.flat_identity_r, '') IS NOT NULL
                          )
                      )
                ),
                text_passed AS (
                    SELECT
                        ukam_address_id_r,
                        unique_id_l,
                        ukam_address_id_l,
                        __reranked_mw,
                        __top_mw,
                        __top_road_diff,
                        __same_dist,
                        __jw,
                        (
                            __top_road_diff
                            AND __top_mw < 25.0
                            AND __reranked_mw >= 0.0
                        ) AS __base_eligible,
                        {_locality_tokens_sql("__top_addr_r", "__top_road_r")}
                            AS __tail_r,
                        {_locality_tokens_sql("__top_addr_l", "__top_road_l")}
                            AS __top_tail_l,
                        {
                _locality_tokens_sql(
                    "__top_addr_r", "__top_road_r", require_road=True, max_tokens=2
                )
            } AS __end_r,
                        {
                _locality_tokens_sql(
                    "__top_addr_l", "__top_road_l", require_road=True, max_tokens=2
                )
            } AS __top_end_l,
                        replace(__top_addr_r, ' ', '') AS __compact_r,
                        replace(__top_addr_l, ' ', '') AS __compact_top_l,
                        replace(clean_full_address_l, ' ', '') AS __compact_cand_l,
                        string_split(clean_full_address_l, ' ') AS __cand_toks_l
                    FROM contenders
                    WHERE __jw >= 0.85
                      AND __jw >= __top_jw + 0.05
                      AND __mask_jw >= __top_mask_jw + 0.08
                      AND NOT (
                          len(__nums_r) > 0
                          AND len(__nums_l) > 0
                          AND __nums_r <> __nums_l
                      )
                ),
                locality_checked AS (
                    SELECT
                        ukam_address_id_r,
                        unique_id_l,
                        ukam_address_id_l,
                        __reranked_mw,
                        __top_mw,
                        __top_road_diff,
                        __same_dist,
                        __jw,
                        __base_eligible,
                        __compact_cand_l,
                        __cand_toks_l,
                        list_filter(
                            __tail_r,
                            lambda tok: instr(__compact_top_l, tok) = 0
                        ) AS __r_only_tail,
                        list_filter(
                            __top_tail_l,
                            lambda tok: instr(__compact_r, tok) = 0
                        ) AS __top_only_tail,
                        list_filter(
                            __end_r,
                            lambda tok: instr(__compact_top_l, tok) = 0
                        ) AS __r_only_end,
                        list_filter(
                            __top_end_l,
                            lambda tok: instr(__compact_r, tok) = 0
                        ) AS __top_only_end
                    FROM text_passed
                ),
                road_promoted AS (
                    SELECT
                        ukam_address_id_r,
                        unique_id_l,
                        ukam_address_id_l,
                        __top_mw + 1.0 AS __promoted_mw,
                        0 AS __promotion_priority
                    FROM locality_checked
                    WHERE __base_eligible
                      OR (
                          __top_road_diff
                          AND __top_mw < 12.0
                          AND __reranked_mw >= -8.0
                          AND {
                _active_locality_disagreement_sql("__r_only_tail", "__top_only_tail")
            }
                      )
                      OR (
                          __reranked_mw >= 0.0
                          AND __same_dist
                          AND {
                _active_locality_disagreement_sql("__r_only_end", "__top_only_end")
            }
                      )
                    QUALIFY row_number() OVER (
                        PARTITION BY ukam_address_id_r
                        ORDER BY
                            __same_dist DESC,
                            __jw DESC,
                            __reranked_mw DESC,
                            unique_id_l
                    ) = 1
                ),
                locality_top1 AS (
                    SELECT
                        ukam_address_id_r,
                        __reranked_mw AS __top_mw,
                        clean_full_address_l AS __top_addr_l,
                        clean_full_address_r AS __top_addr_r,
                        road_1_norm_l AS __top_road_l,
                        road_1_norm_r AS __top_road_r,
                        nullif(trim(postcode_r), '') IS NULL
                            AS __input_postcode_missing
                    FROM ranked
                    WHERE __rnk = 1
                      AND (
                          __same_pc
                          OR nullif(trim(postcode_r), '') IS NULL
                      )
                      AND __reranked_mw < 35.0
                ),
                locality_contenders AS (
                    SELECT
                        r.ukam_address_id_r,
                        r.unique_id_l,
                        r.ukam_address_id_l,
                        r.__reranked_mw,
                        t.__top_mw,
                        t.__top_addr_l,
                        t.__top_addr_r,
                        r.clean_full_address_l AS __contender_addr_l,
                        t.__top_road_l,
                        t.__top_road_r,
                        r.road_1_norm_l AS __contender_road_l,
                        t.__input_postcode_missing,
                        COALESCE(
                            split_part(upper(trim(r.postcode_l)), ' ', 1)
                                = split_part(upper(trim(r.postcode_r)), ' ', 1),
                            FALSE
                        ) AS __same_dist
                    FROM ranked r
                    JOIN locality_top1 t USING (ukam_address_id_r)
                    WHERE r.__rnk > 1
                      AND (
                          t.__input_postcode_missing
                          OR NOT r.__same_pc
                      )
                      AND r.__reranked_mw >= 10.0
                      AND (t.__top_mw - r.__reranked_mw) <= 8.0
                      AND nullif(r.road_1_norm_l, '') IS NOT NULL
                      AND r.road_1_norm_l = r.road_1_norm_r
                      AND nullif(t.__top_road_l, '') IS NOT NULL
                      AND t.__top_road_l = t.__top_road_r
                      AND len(list_filter(
                          string_split(r.road_1_norm_l, ' '),
                          lambda tok: length(tok) = 1
                      )) = 0
                      AND NOT COALESCE(r.sibling_location_conflict, FALSE)
                      AND NOT (
                          nullif(r.flat_identity_l, '')
                              IS DISTINCT FROM nullif(r.flat_identity_r, '')
                          AND (
                              nullif(r.flat_identity_l, '') IS NOT NULL
                              OR nullif(r.flat_identity_r, '') IS NOT NULL
                          )
                      )
                      AND len(regexp_extract_all(
                          r.clean_full_address_r, '[0-9]+'
                      )) > 0
                      AND regexp_extract_all(
                          r.clean_full_address_l, '[0-9]+'
                      ) = regexp_extract_all(
                          r.clean_full_address_r, '[0-9]+'
                      )
                ),
                locality_features AS (
                    SELECT
                        *,
                        list_distinct({
                _locality_tokens_sql("__top_addr_r", "__top_road_r", strict=True)
            }) AS __input_locality,
                        list_distinct({
                _locality_tokens_sql("__top_addr_l", "__top_road_l", strict=True)
            }) AS __winner_locality,
                        list_distinct({
                _locality_tokens_sql(
                    "__contender_addr_l", "__contender_road_l", strict=True
                )
            }) AS __contender_locality
                    FROM locality_contenders
                ),
                locality_compacted AS (
                    SELECT
                        *,
                        replace(
                            array_to_string(__input_locality, ' '), ' ', ''
                        ) AS __input_locality_compact,
                        replace(
                            array_to_string(__winner_locality, ' '), ' ', ''
                        ) AS __winner_locality_compact,
                        replace(
                            array_to_string(__contender_locality, ' '), ' ', ''
                        ) AS __contender_locality_compact
                    FROM locality_features
                ),
                locality_evidence AS (
                    SELECT
                        *,
                        list_distinct(list_filter(
                            __input_locality,
                            lambda tok:
                                list_contains(__contender_locality, tok)
                                AND NOT list_contains(__winner_locality, tok)
                                AND instr(__winner_locality_compact, tok) = 0
                        )) AS __supported_locality,
                        list_distinct(list_filter(
                            __winner_locality,
                            lambda tok:
                                NOT list_contains(__input_locality, tok)
                                AND NOT list_contains(__contender_locality, tok)
                                AND instr(__input_locality_compact, tok) = 0
                                AND instr(__contender_locality_compact, tok) = 0
                        )) AS __unsupported_winner_locality
                    FROM locality_compacted
                    WHERE len(__input_locality) > 0
                      AND len(__winner_locality) > 0
                      AND len(__contender_locality) > 0
                ),
                locality_promoted AS (
                    SELECT
                        ukam_address_id_r,
                        unique_id_l,
                        ukam_address_id_l,
                        __top_mw + 1.0 AS __promoted_mw,
                        1 AS __promotion_priority
                    FROM locality_evidence
                    WHERE len(__supported_locality) > 0
                      AND len(__unsupported_winner_locality) > 0
                    QUALIFY row_number() OVER (
                        PARTITION BY ukam_address_id_r
                        ORDER BY
                            __input_postcode_missing DESC,
                            __same_dist DESC,
                            __reranked_mw DESC,
                            unique_id_l
                    ) = 1
                ),
                promotion_candidates AS (
                    SELECT
                        ukam_address_id_r,
                        unique_id_l,
                        ukam_address_id_l,
                        __promoted_mw,
                        __promotion_priority
                    FROM road_promoted
                    UNION ALL
                    SELECT
                        ukam_address_id_r,
                        unique_id_l,
                        ukam_address_id_l,
                        __promoted_mw,
                        __promotion_priority
                    FROM locality_promoted
                )
                SELECT
                    ukam_address_id_r,
                    unique_id_l,
                    ukam_address_id_l,
                    __promoted_mw
                FROM promotion_candidates
                QUALIFY row_number() OVER (
                    PARTITION BY ukam_address_id_r
                    ORDER BY
                        __promotion_priority,
                        __promoted_mw DESC,
                        unique_id_l
                ) = 1
                '''
            if has_road_columns
            else '''
                SELECT
                    NULL::BIGINT AS ukam_address_id_r,
                    NULL::VARCHAR AS unique_id_l,
                    NULL::BIGINT AS ukam_address_id_l,
                    NULL::DOUBLE AS __promoted_mw
                WHERE FALSE
                '''
        }
            )
            SELECT
                c.unique_id_l,
                c.unique_id_r,
                c.ukam_address_id_r,
                c.ukam_address_id_l,
                c.match_weight AS match_weight_original,
                {range_projection}
                c.token_reward,
                c.token_absence_penalty,
                c.bigram_reward,
                c.bigram_absence_penalty,
                c.missing_token_penalty,
                c.positional_conflict_penalty,
                c.__token_adj AS {token_adjustment_alias},
                c.__token_adj AS mw_adjustment,
                COALESCE(p.__promoted_mw, c.__reranked_mw) AS match_weight,
                {acceptance_projection}
                {candidate_diagnostics_projection}
                c.clean_full_address_l,
                c.postcode_l,
                c.clean_full_address_r,
                c.postcode_r,
                {retained_columns}
            FROM reranked_candidates c
            LEFT JOIN wrong_postcode_promoted p
              ON c.ukam_address_id_r = p.ukam_address_id_r
             AND c.unique_id_l = p.unique_id_l
             AND c.ukam_address_id_l = p.ukam_address_id_l
        """).create(matches_table)

        completed = True
    finally:
        if not completed:
            _drop_table_and_registered_aliases(con, matches_table)
        for table_name in (
            good_match_keys_table,
            candidate_search_keys_table,
            good_matches_table,
            top_n_matches_table,
            token_addresses_table,
            block_statistics_table,
            alias_table,
            canonical_token_lookup_table,
            messy_token_lookup_table,
        ):
            _drop_table_and_registered_aliases(con, table_name)

    return con.table(matches_table)


_LEADING_ROLES = vocab.words(
    ("premise_roles", "farm_secondary_roles", "weak_relation_targets")
) + ("FARM", "BARNS", "BUNGALOWS", "COTTAGES", "HOUSES")
_LEADING_ROLES_SQL = vocab._sql_values(_LEADING_ROLES)
_LEADING_GENERIC_SQL = vocab._sql_values(
    vocab.words(("generic_premise_words", "weak_site_words", "road_suffixes"))
    + _LEADING_ROLES
)
_LEADING_UNIT = (
    vocab.alternation(("flat_forms", "residential_sub_premises", "business_sub_premises"))
    + "|ROOMS?"
)
_LEADING_NUMBER = r"[0-9]+[A-Z]?(?:[-/][0-9]+[A-Z]?)?"
_EXPLICIT_UNIT = rf"(?:{_LEADING_UNIT}) (?:{_LEADING_NUMBER}|[A-Z](?: [0-9]+[A-Z]?)?)"
_LEADING_UNIT_PREFIX = rf"{_EXPLICIT_UNIT}(?: |$)"
_LEADING_CIVIC_PREFIX = rf"(?:AT )?(?:(?:NO|NUMBER) )?({_LEADING_NUMBER})(?: |$)"
_LEADING_QUALIFIER = "THE|GROUND|" + vocab.alternation(
    ("directions", "floor_prefixes", "rerank_position_words")
)
_RELATION_OR_ROUTE = vocab.alternation("relation_markers") + "|ROAD (?:FROM|TO)"


def _leading_name_rows_sql() -> str:
    # Keep identifier tokens as text: casting to numbers loses lettered units and ranges.
    return rf"""
        WITH addresses AS (
            SELECT *,
                trim(regexp_replace(upper(address), '\s{{2,}}|[\t\n\f\r]', ' ', 'g'))
                    AS text
            FROM leading_addresses
        ),
        prefixes AS (
            SELECT * EXCLUDE (text), regexp_extract(
                text, '^({_LEADING_UNIT_PREFIX})?(?:{_LEADING_CIVIC_PREFIX})?(.*)$',
                ['unit', 'civic', 'name_start']
            ) AS prefix
            FROM addresses
        ),
        names AS (
            SELECT * EXCLUDE (prefix),
                trim(prefix.unit) AS unit, prefix.civic, prefix.name_start
            FROM prefixes
        ),
        parts AS (
            SELECT *,
                regexp_extract(name_start, '^(?:(?:{_LEADING_QUALIFIER})(?: |$))+')
                    AS qualifiers,
                trim(regexp_replace(
                    regexp_replace(name_start, '^(?:THE|GROUND)(?: |$)', ''),
                    '\b(?:{_RELATION_OR_ROUTE})\b.*$', ''
                )) AS tail
            FROM names
        ),
        words AS (
            SELECT *,
                string_split(tail, ' ') AS words,
                regexp_extract_all(name_start, '\b{_LEADING_NUMBER}\b') AS later_numbers,
                regexp_extract_all(name_start, '\b{_EXPLICIT_UNIT}\b') AS later_units
            FROM parts
        ),
        lengths AS (
            SELECT *,
                coalesce(list_position(list_transform(words, lambda word:
                    NOT regexp_full_match(word, '[A-Z]+')
                    OR word IN ({vocab.sql_values("road_suffixes")}, {_LEADING_ROLES_SQL})
                ), true) - 1, len(words)) AS name_length
            FROM words
        ),
        roles AS (
            SELECT *,
                list_filter(words[name_length + 1:name_length + 2],
                    lambda word, position: word IN ({_LEADING_ROLES_SQL})
                        AND (position = 1 OR words[name_length + 1]
                            IN ({_LEADING_ROLES_SQL}))) AS roles,
                list_position(list_transform(words[:least(name_length, 4)], lambda word:
                    word NOT IN ({_LEADING_GENERIC_SQL})), true) AS meaningful_start,
                list_transform(words, lambda word:
                    CASE WHEN regexp_full_match(word, '[A-Z]{{4,}}')
                        AND word NOT IN ({_LEADING_GENERIC_SQL}) THEN word END
                ) AS context
            FROM lengths
            WHERE name_length > 0
        ),
        spans AS (
            SELECT ukam_address_id_r, ukam_address_id_l, postcode,
                unit, civic, qualifiers, later_numbers, later_units, roles, context,
                list_transform(
                    range(meaningful_start, least(name_length, 4) + 1), lambda n:
                    struct_pack(
                        word_count := n,
                        name := array_to_string(words[:n], ' '),
                        key := array_to_string(words[:n], ''),
                        next_words := CASE WHEN n + 2 <= len(words)
                            THEN array_to_string(words[n + 1:n + 2], ' ') END
                    )
                ) AS spans
            FROM roles
            WHERE meaningful_start IS NOT NULL
                AND (len(roles) = 0 OR words[name_length + len(roles) + 1] IS NULL
                    OR words[name_length + len(roles) + 1] NOT IN (
                        {vocab.sql_values("road_suffixes")}))
        )
        SELECT * REPLACE (list_filter(spans, lambda span: len(span.key) >= 5) AS spans)
        FROM spans
    """


def _rerank_guarded_premise_names(
    con: DuckDBPyConnection,
    predictions: DuckDBPyRelation,
    source: DuckDBPyRelation,
) -> DuckDBPyRelation:
    """Apply one final name adjustment, retaining the guarded bonus as fallback."""
    adjacent = "s.next_words = c.next_words"
    s_context = "source_context[s.word_count + 1:]"
    c_context = "candidate_context[c.word_count + 1:]"
    shared = f"list_has_any({s_context}, {c_context})"
    return con.sql(f"""
        WITH predictions AS MATERIALIZED (
            SELECT * FROM ({predictions.sql_query()})
        ),
        representatives AS MATERIALIZED (
            SELECT ukam_address_id_r, ukam_address_id_l, unique_id_l,
                clean_full_address_l, postcode_l
            FROM predictions
            QUALIFY row_number() OVER (
                PARTITION BY ukam_address_id_r, unique_id_l
                ORDER BY match_weight DESC, ukam_address_id_l
            ) = 1
        ),
        leading_inputs AS MATERIALIZED (
            SELECT ukam_address_id_r
            FROM representatives
            JOIN ({source.sql_query()}) AS source ON ukam_address_id = ukam_address_id_r
            WHERE nullif(trim(source.postcode), '') IS NOT NULL
                AND nullif(trim(unique_id_l::VARCHAR), '') IS NOT NULL
            GROUP BY ukam_address_id_r
            HAVING count(*) >= 2 AND bool_or(trim(postcode_l) = trim(source.postcode))
        ),
        leading_addresses AS (
            SELECT ukam_address_id_r, ukam_address_id_l,
                clean_full_address_l AS address, trim(postcode_l) AS postcode
            FROM representatives JOIN leading_inputs USING (ukam_address_id_r)
            WHERE nullif(trim(unique_id_l::VARCHAR), '') IS NOT NULL
            UNION ALL
            SELECT ukam_address_id_r, NULL, clean_full_address, trim(postcode)
            FROM ({source.sql_query()}) AS source
            JOIN leading_inputs ON ukam_address_id = ukam_address_id_r
        ),
        leading_names AS MATERIALIZED (
            {_leading_name_rows_sql()}
        ),
        compatible_aliases AS (
            SELECT candidate.ukam_address_id_r, candidate.ukam_address_id_l,
                candidate.postcode = source.postcode AS same_postcode,
                source.context AS source_context, candidate.context AS candidate_context,
                source.spans AS source_spans, candidate.spans AS candidate_spans
            FROM leading_names AS source
            JOIN leading_names AS candidate USING (ukam_address_id_r)
            WHERE source.ukam_address_id_l IS NULL
                AND candidate.ukam_address_id_l IS NOT NULL
                AND len(source.spans) > 0 AND len(candidate.spans) > 0
                AND source.qualifiers = candidate.qualifiers
                AND source.roles = candidate.roles
                AND (source.unit = '' OR source.unit = candidate.unit)
                AND (source.civic = '' OR source.civic = candidate.civic)
                AND (source.later_numbers = []
                    OR source.later_numbers = candidate.later_numbers)
                AND (source.later_units = []
                    OR source.later_units = candidate.later_units)
        ),
        alias_evidence AS (
            -- Compare the bounded span lists without expanding the shortlist into rows.
            SELECT ukam_address_id_r, ukam_address_id_l,
                flatten(list_transform(source_spans, lambda s:
                    list_transform(candidate_spans, lambda c: CASE
                        WHEN abs(len(s.key) - len(c.key)) > 1 THEN 0
                        WHEN s.name = c.name THEN
                            CASE WHEN ({adjacent}) OR {shared} THEN 3 ELSE 0 END
                        WHEN same_postcode IS NOT TRUE THEN 0
                        WHEN s.key = c.key THEN
                            CASE WHEN ({adjacent}) OR {shared} THEN 2 ELSE 0 END
                        WHEN damerau_levenshtein(s.key, c.key) <> 1 THEN 0
                        WHEN ({adjacent}) OR CASE
                            WHEN len(s.key) >= 7 THEN {shared}
                            ELSE len(list_intersect({s_context}, {c_context})) >= 2
                        END THEN 1 ELSE 0
                    END)
                )) AS grades
            FROM compatible_aliases
        ),
        evidence AS (
            SELECT ukam_address_id_r, ukam_address_id_l,
                list_contains(grades, 3) AS exact,
                list_max(list_filter(grades, lambda grade: grade < 3)) AS tier
            FROM alias_evidence
        ),
        support_summary AS (
            SELECT ukam_address_id_r,
                count_if(tier = 2) AS spacing_count,
                count_if(tier = 1) AS edit_count,
                count_if(exact) AS exact_count,
                max_by(struct_pack(alias_id := ukam_address_id_l, exact := exact), tier)
                    FILTER (WHERE tier > 0) AS strongest
            FROM evidence
            GROUP BY ukam_address_id_r
        ),
        supporters AS MATERIALIZED (
            SELECT ukam_address_id_r, strongest.alias_id AS ukam_address_id_l
            FROM support_summary
            WHERE (spacing_count = 1 OR (spacing_count = 0 AND edit_count = 1))
                AND exact_count <= CASE WHEN strongest.exact THEN 1 ELSE 0 END
        ),
        source_premises AS MATERIALIZED (
            SELECT ukam_address_id AS ukam_address_id_r,
                {_guarded_premise_name_sql("clean_full_address")} AS premise
            FROM ({source.sql_query()}) AS source
            WHERE is_numericless
        ),
        shortlisted_aliases AS MATERIALIZED (
            SELECT candidate.ukam_address_id_r, candidate.ukam_address_id_l,
                candidate.clean_full_address_l, source.premise
            FROM representatives AS candidate
            JOIN source_premises AS source USING (ukam_address_id_r)
            ANTI JOIN supporters USING (ukam_address_id_r)
            WHERE len(source.premise.name) >= 5
        ),
        canonical_premises AS MATERIALIZED (
            SELECT ukam_address_id_l,
                {_guarded_premise_name_sql("clean_full_address_l")} AS premise
            FROM (
                SELECT DISTINCT ukam_address_id_l, clean_full_address_l
                FROM shortlisted_aliases
            ) AS aliases
        ),
        bonuses AS (
            SELECT ukam_address_id_r, ukam_address_id_l,
                CASE
                    WHEN source.premise.name = canonical.premise.name THEN 2.0
                    WHEN len(source.premise.name) >= 7 AND damerau_levenshtein(
                        source.premise.name, canonical.premise.name
                    ) = 1 THEN 1.0
                    ELSE 0.0
                END AS bonus
            FROM shortlisted_aliases AS source
            JOIN canonical_premises AS canonical USING (ukam_address_id_l)
            WHERE len(canonical.premise.name) >= 5
                AND source.premise.role = canonical.premise.role
                AND list_has_any(source.premise.context, canonical.premise.context)
        )
        SELECT predictions.* REPLACE (
            predictions.match_weight + CASE
                WHEN supporters.ukam_address_id_r IS NULL
                    THEN coalesce(bonuses.bonus, 0.0)
                WHEN predictions.ukam_address_id_l = supporters.ukam_address_id_l THEN 8.0
                ELSE 0.0
            END AS match_weight
        )
        FROM predictions
        LEFT JOIN bonuses USING (ukam_address_id_r, ukam_address_id_l)
        LEFT JOIN supporters USING (ukam_address_id_r)
    """)


def improve_predictions_using_distinguishing_tokens(
    *,
    df_predict: DuckDBPyRelation,
    con: DuckDBPyConnection,
    match_weight_threshold: float = -20,
    top_n_matches: int = 5,
    use_bigrams: bool = True,
    additional_columns_to_retain: list[str] | None = None,
    histogram_eligibility_column: str | None = None,
    REWARD_MULTIPLIER: float = 3.0,
    PUNISHMENT_MULTIPLIER: float = 1.65,
    BIGRAM_REWARD_MULTIPLIER: float = 2.2,
    BIGRAM_PUNISHMENT_MULTIPLIER: float = 1.15,
    MISSING_TOKEN_PENALTY: float = 0.0,
    POSITIONAL_CONFLICT_PENALTY: float = 6.0,
    numeric_range_reranker: NumericRangeRerankerConfig | None = None,
    df_addresses_to_match: DuckDBPyRelation | None = None,
    df_addresses_to_search_within: DuckDBPyRelation | None = None,
) -> DuckDBPyRelation:
    return _improve_predictions_using_distinguishing_tokens(
        df_predict=df_predict,
        con=con,
        match_weight_threshold=match_weight_threshold,
        top_n_matches=top_n_matches,
        use_bigrams=use_bigrams,
        additional_columns_to_retain=additional_columns_to_retain,
        histogram_eligibility_column=histogram_eligibility_column,
        REWARD_MULTIPLIER=REWARD_MULTIPLIER,
        PUNISHMENT_MULTIPLIER=PUNISHMENT_MULTIPLIER,
        BIGRAM_REWARD_MULTIPLIER=BIGRAM_REWARD_MULTIPLIER,
        BIGRAM_PUNISHMENT_MULTIPLIER=BIGRAM_PUNISHMENT_MULTIPLIER,
        MISSING_TOKEN_PENALTY=MISSING_TOKEN_PENALTY,
        POSITIONAL_CONFLICT_PENALTY=POSITIONAL_CONFLICT_PENALTY,
        numeric_range_reranker=numeric_range_reranker,
        df_addresses_to_match=df_addresses_to_match,
        df_addresses_to_search_within=df_addresses_to_search_within,
        _projection="full",
    )


def _contextual_reranking_features(
    con: DuckDBPyConnection,
    shortlist: DuckDBPyRelation,
    first_pass: DuckDBPyRelation,
    *,
    prediction_floor: float,
) -> DuckDBPyRelation:
    """Use frozen first-pass support, leaving unreported rows without support."""
    candidates = con.sql(f"""
        SELECT b.ukam_address_id_r AS input_id, b.unique_id_l AS property_id,
            b.candidate_rank AS original_rank, b.match_weight AS weight,
            b.address_concat_r AS source_text, b.clean_full_address_l AS candidate_text,
            split_part(b.postcode_r, ' ', 1) AS district,
            nullif(b.postcode_r, '') = nullif(b.postcode_l, '') AS postcode_match,
            p.support
        FROM ({shortlist.sql_query()}) b
        LEFT JOIN ({first_pass.sql_query()}) p
            ON b.ukam_address_id_r = p.id AND b.unique_id_l = p.emitted
        WHERE b.candidate_rank <= 3
    """)
    return contextual_evidence(con, candidates, prediction_floor)


def _apply_contextual_acceptance(
    con: DuckDBPyConnection,
    shortlist: DuckDBPyRelation,
    reports: DuckDBPyRelation,
    eligibility: DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
    prediction_floor: float,
) -> DuckDBPyRelation:
    evidence = _contextual_reranking_features(
        con,
        shortlist,
        reports.project(
            "ukam_address_id_r AS id, unique_id_l AS emitted, "
            "first_pass_support AS support"
        ),
        prediction_floor=prediction_floor,
    )
    # Bind the exported model once, before ranking and returning the winning rows.
    scored = f"__ukam__tmp_context_{_uid()}"
    con.execute(f"""
        CREATE TEMP TABLE "{scored}" AS
        SELECT input_id, original_rank, weight, support, rival_count, allowed,
            ({_acceptance_sql("context")}) AS selection_score
        FROM ({evidence.sql_query()}) features
        JOIN ({eligibility.sql_query()}) gates USING (input_id, original_rank)
    """).fetchall()
    decisions = _contextual_decisions(con, con.table(scored))
    return _contextual_reports(con, shortlist, reports, decisions, profile)


def _contextual_decisions(
    con: DuckDBPyConnection, scored: DuckDBPyRelation
) -> DuckDBPyRelation:
    """Keep one decision per reviewed input, even if both candidates fail."""
    return con.sql(f"""
        WITH checked AS (
            SELECT input_id, original_rank, weight, support, rival_count,
                allowed AND isfinite(weight) AND weight >= -3 AS eligible,
                CASE WHEN isfinite(selection_score) AND selection_score BETWEEN 0 AND 1
                     THEN selection_score
                     ELSE error('Missing or invalid contextual score') END AS score
            FROM ({scored.sql_query()})
        ),
        strengths AS (
            SELECT *, greatest(0.000001, least(0.999999, score)) AS p,
                IF(eligible, exp(0.4991232871 + 0.9060746527 * ln(p / (1 - p))), 0)
                    AS strength
            FROM checked
        ),
        winners AS (
            SELECT *, lead(strength, 1, 0) OVER ranked AS rival
            FROM strengths
            WINDOW ranked AS (
                PARTITION BY input_id
                ORDER BY eligible DESC NULLS LAST, score DESC, original_rank
            )
            QUALIFY row_number() OVER ranked = 1
        )
        SELECT input_id, IF(strength > rival, original_rank, NULL) AS winning_rank,
            IF(eligible, score, NULL) AS selection_score,
            -- One unit of evidence allows for neither candidate being correct.
            strength / (1 + strength + rival) AS match_confidence,
            winning_rank IS NOT NULL AND match_confidence >= 0.50 AS report_balanced,
            report_balanced AND (match_confidence >= 0.94 OR (
                original_rank = 1 AND score >= 0.50 AND weight >= 8
                AND support >= 0.95 AND rival_count = 0
            )) IS TRUE AS report_precision
        FROM winners
    """)


def _contextual_reports(
    con: DuckDBPyConnection,
    shortlist: DuckDBPyRelation,
    reports: DuckDBPyRelation,
    decisions: DuckDBPyRelation,
    profile: Literal["balanced", "precision"],
) -> DuckDBPyRelation:
    """Keep bypassed reports and return the winning alias for reviewed inputs."""
    report_column = {"balanced": "report_balanced", "precision": "report_precision"}[
        profile
    ]
    return con.sql(f"""
        WITH reviewed AS MATERIALIZED ({decisions.sql_query()}),
        retained AS (
            SELECT r.* EXCLUDE (first_pass_support),
                least(0.999999, first_pass_support) AS p
            FROM ({reports.sql_query()}) r
            ANTI JOIN reviewed d ON r.ukam_address_id_r = d.input_id
        )
        SELECT * EXCLUDE (p),
            1 / (1 + exp(0.2582516604 - 1.1756923116 * ln(p / (1 - p))))
                AS match_confidence
        FROM retained
        UNION ALL BY NAME
        SELECT b.*, d.match_confidence FROM ({shortlist.sql_query()}) b
        JOIN reviewed d ON b.ukam_address_id_r = d.input_id
            AND b.candidate_rank = d.winning_rank
        WHERE d.{report_column}
    """)


def _relative_support_replay(
    con: DuckDBPyConnection, candidates: DuckDBPyRelation, model_sql: str
) -> DuckDBPyRelation:
    """Replay a fitted lexical model on distinct pairs using its own retrieval gaps."""
    return con.sql(f"""
        WITH candidate_evidence AS NOT MATERIALIZED ({candidates.sql_query()}),
        eligible AS (
            SELECT pair_id,
                coalesce(max(lexical_score) FILTER (candidate_rank = 1)
                    OVER rival, -1) AS rival_score,
                coalesce(max(leader_edge) FILTER (candidate_rank = 1)
                    OVER rival, -1) AS rival_edge,
                coalesce(max(trigram_fit) FILTER (candidate_rank = 1)
                    OVER rival, -1) AS rival_trigram,
                trigram_fit - coalesce(max(trigram_fit) OVER rival, -1) AS trigram_gap,
                coverage - coalesce(max(coverage) OVER rival, -1) AS coverage_gap,
                premise_fit - coalesce(max(premise_fit) OVER rival, -1) AS premise_gap
            FROM candidate_evidence
            WINDOW rival AS (
                PARTITION BY uprn ORDER BY description_key
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP
            )
            QUALIFY candidate_rank <= 2 OR lexical_gap <= 0.35
        ), predictions AS (
            SELECT source_key, uprn, candidate_rank, marked, ({model_sql}) AS raw_score
            FROM candidate_evidence JOIN eligible USING (pair_id)
        ), scored AS MATERIALIZED (
            SELECT DISTINCT source_key, uprn, candidate_rank, marked,
                CASE WHEN isfinite(raw_score) AND raw_score BETWEEN 0 AND 1
                     THEN least(0.9999, greatest(0.0001, raw_score))
                     ELSE error('Invalid support in lexical replay') END AS support
            FROM predictions
        ), claims AS (
            SELECT *, support / (0.08 + sum(support) OVER (PARTITION BY source_key)
                - support) AS claim
            FROM scored
        ), discounted AS (
            SELECT *, support * (0.05 + 0.95 /
                (1 + sum(claim) OVER (PARTITION BY uprn) - claim)) AS available
            FROM claims
        ), relative AS (
            SELECT *, available / (0.08 + sum(available) OVER (PARTITION BY source_key))
                AS share
            FROM discounted
        ), winners AS (
            SELECT source_key, uprn, marked,
                CASE WHEN marked THEN 0.5 * (support + share)
                     ELSE 0.25 * support + 0.75 * share END AS score
            FROM relative
            QUALIFY row_number() OVER (
                PARTITION BY source_key ORDER BY score DESC, candidate_rank, uprn
            ) = 1
        )
        SELECT source_key, uprn, score,
            score >= IF(marked, 0.500, 0.515) AS balanced,
            score >= IF(marked, 0.912, 0.891) AS precision_mode
        FROM winners
    """)
