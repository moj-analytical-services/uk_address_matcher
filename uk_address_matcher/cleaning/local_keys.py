from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.steps.regexes import has_full_postcode
from uk_address_matcher.cleaning.steps.token_parsing import _derive_local_key_tokens
from uk_address_matcher.sql_pipeline.helpers import _quote_identifier, _uid
from uk_address_matcher.sql_pipeline.runner import create_sql_pipeline
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage

if TYPE_CHECKING:
    from collections.abc import Iterator

    import duckdb


@contextmanager
def _local_key_workspace(con: duckdb.DuckDBPyConnection) -> Iterator[None]:
    """Keep local-name intermediates alive until candidate scores are materialised."""

    def temporary_names() -> set[tuple[str, str]]:
        return set(
            con.sql("""
            SELECT 'VIEW', view_name FROM duckdb_views()
            WHERE temporary AND (
                starts_with(view_name, '__ukam__name_')
                OR starts_with(view_name, '__ukam_source_local_keys_')
            )
            UNION ALL
            SELECT 'TABLE', table_name FROM duckdb_tables()
            WHERE temporary AND starts_with(table_name, '__ukam__name_')
        """).fetchall()
        )

    existing = temporary_names()
    try:
        yield
    finally:
        for kind, name in temporary_names() - existing:
            con.execute(f"DROP {kind} temp.main.{_quote_identifier(name)}").fetchall()


def _fuzzy_name_candidates(
    con: duckdb.DuckDBPyConnection,
    source: duckdb.DuckDBPyRelation,
    canonical: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Offer one local property only if the district lacks the original spelling."""
    return con.sql(f"""
        WITH names AS (
            SELECT ukam_address_id, postcode, clean_full_address_tokens[1] AS word,
                clean_full_address_tokens[2] AS second_word,
                split_part(postcode, ' ', 1) AS district
            FROM ({source.sql_query()}) s
            WHERE {has_full_postcode("postcode")} AND second_word IS NOT NULL
                AND regexp_full_match(word, '[A-Z]{{4,}}')
                AND NOT regexp_matches(clean_full_address, '[0-9]')
        ), aliases AS (
            SELECT unique_id, postcode, clean_full_address_tokens[1] AS word,
                clean_full_address_tokens[2] AS second_word, clean_full_address,
                split_part(postcode, ' ', 1) AS district
            FROM ({canonical.sql_query()}) c
            WHERE district IN (SELECT district FROM names)
        ), unresolved AS (
            SELECT n.* FROM names n ANTI JOIN aliases USING (district, word)
        )
        SELECT n.ukam_address_id, min(c.unique_id) AS fuzzy_id
        FROM unresolved n JOIN aliases c USING (postcode)
        WHERE abs(len(n.word) - len(c.word)) <= 1
            AND damerau_levenshtein(n.word, c.word) = 1
        GROUP BY n.ukam_address_id
        HAVING count(DISTINCT c.unique_id) = 1
            AND bool_or(n.second_word = c.second_word
                AND regexp_full_match(c.word, '[A-Z]{{4,}}')
                AND NOT regexp_matches(c.clean_full_address, '[0-9]'))
    """)


def _lettered_flat_aliases(
    con: duckdb.DuckDBPyConnection,
    source: duckdb.DuckDBPyRelation,
    canonical: duckdb.DuckDBPyRelation,
    *,
    missing_postcode: bool = False,
) -> duckdb.DuckDBPyRelation:
    """Expand 23A for comparison only where one property supports FLAT A 23."""
    keys = "road_1_norm, numeric_token_1, flat_letter"
    if missing_postcode:
        eligible = """nullif(trim(postcode), '') IS NULL
            AND sub_premise_role = 'FLAT' AND sub_premise_identifier = flat_letter"""
    else:
        eligible = has_full_postcode("postcode")
        keys = "postcode, " + keys
    return con.sql(f"""
        WITH compact AS (
            SELECT ukam_address_id, postcode, road_1_norm, numeric_token_1, flat_letter,
                concat_ws(' ', '{vocab.flat_forms[0]}', flat_letter, numeric_token_1,
                    array_to_string(clean_full_address_tokens[2:], ' ')) AS flat_text
            FROM ({source.sql_query()}) s
            WHERE {eligible} AND road_1_norm <> ''
                AND numeric_tokens = [clean_full_address_tokens[1]]
                AND clean_full_address_tokens[1] = numeric_token_1 || flat_letter
                AND starts_with(clean_full_address || ' ',
                    clean_full_address_tokens[1] || ' ' || road_1_norm || ' ')
        )
        SELECT s.ukam_address_id, s.flat_text
        FROM compact s JOIN ({canonical.sql_query()}) c
            USING ({keys})
        WHERE len(c.numeric_tokens) = 1
        GROUP BY s.ukam_address_id, s.flat_text
        -- Count literal suffix properties too, even when a flat spelling exists.
        HAVING count(DISTINCT c.unique_id) = 1 AND bool_or(
            c.clean_full_address_tokens[1] IN ({vocab.sql_values("flat_forms")})
            AND c.clean_full_address_tokens[2:3] = [s.flat_letter, s.numeric_token_1])
    """)


def _premises_suffix_sql(canonical: duckdb.DuckDBPyRelation) -> str:
    """Find unique local aliases for the numberless names in premises_inputs."""
    protected = vocab.alternation(
        [
            "premise_roles",
            "property_roles",
            "business_sub_premises",
            "residential_sub_premises",
            "depth_positions",
            "directions",
            "relation_markers",
            "weak_relation_targets",
            "floor_prefixes",
        ]
    )
    return f"""
        WITH inputs AS (
            SELECT id, postcode, string_split(clean_full_address, ' ') AS words
            FROM premises_inputs
            WHERE NOT regexp_matches(clean_full_address, '[0-9]')
        ), splits AS (
            SELECT id, postcode, words[:n] AS prefix_words,
                array_to_string(prefix_words, ' ') AS organisation,
                array_to_string(words[n+1:], ' ') AS premises
            FROM inputs CROSS JOIN range(3, 7) AS positions(n)
            WHERE len(words) - n >= 4
                AND regexp_full_match(organisation, '[A-Z]+( [A-Z]+)*')
                AND NOT regexp_matches(organisation, '(^| )({protected})( |$)')
                AND len({vocab.semantic_types_sql("prefix_words")}) > 0
        ), aliases AS MATERIALIZED (
            SELECT unique_id, postcode, clean_full_address, classificationcode
            FROM ({canonical.sql_query()}) addresses
            WHERE postcode IN (SELECT postcode FROM splits)
        ), supported AS (
            SELECT s.id, s.postcode, s.organisation,
                a.unique_id, a.classificationcode
            FROM splits s
            JOIN aliases a ON a.postcode = s.postcode
                AND a.clean_full_address = s.premises
        )
        SELECT s.id, min(s.unique_id) AS uprn,
            bool_and(coalesce(starts_with(s.classificationcode, 'C')
                OR starts_with(s.classificationcode, 'ZW'), false)) AS is_venue
        FROM supported s
        LEFT JOIN aliases rival ON rival.postcode = s.postcode
            AND rival.unique_id <> s.unique_id
            AND starts_with(rival.clean_full_address || ' ', s.organisation || ' ')
        GROUP BY s.id
        HAVING count(rival.unique_id) = 0 AND count(DISTINCT s.unique_id) = 1
    """


def _canonical_local_key_gate(prefix: str) -> str:
    return (
        f"{prefix}pos <= 3 AND {prefix}n_uprns >= 2 AND "
        f"{prefix}df_uprns <= 3 AND "
        f"{prefix}df_uprns::DOUBLE / {prefix}n_uprns <= 0.5"
    )


@pipeline_stage(name="canonical_local_key_statistics", materialized=True)
def _canonical_local_key_statistics():
    return [
        CTEStep(
            "background",
            """
            SELECT postcode, count(DISTINCT unique_id) AS n_uprns
            FROM {input} GROUP BY postcode
            """,
        ),
        CTEStep(
            "occurrences",
            """
            SELECT input.ukam_address_id, input.unique_id, input.postcode,
                occurrence.pos, occurrence.kind, occurrence.key
            FROM {input} input, UNNEST(local_key_tokens) entries(occurrence)
        """,
        ),
        CTEStep(
            "frequencies",
            """
            SELECT postcode, kind, key, count(DISTINCT unique_id) AS df_uprns
            FROM {occurrences} GROUP BY postcode, kind, key
        """,
        ),
        CTEStep(
            "indexed_aliases",
            f"""
            SELECT ukam_address_id, list_sort(list(struct_pack(
                kind := kind, key := key, pos := pos,
                df_uprns := df_uprns::UTINYINT, n_uprns := n_uprns::UINTEGER
            )))::STRUCT(pos INTEGER, kind VARCHAR, key VARCHAR,
                df_uprns UTINYINT, n_uprns UINTEGER)[]
                AS local_key_index
            FROM {{occurrences}} occurrences
            JOIN {{frequencies}} frequencies USING (postcode, kind, key)
            JOIN {{background}} background USING (postcode)
            WHERE {_canonical_local_key_gate("")}
            GROUP BY ukam_address_id
        """,
        ),
        CTEStep(
            "final",
            """
            SELECT input.* EXCLUDE (local_key_tokens),
                coalesce(indexed.local_key_index, []::STRUCT(
                    pos INTEGER, kind VARCHAR, key VARCHAR,
                    df_uprns UTINYINT, n_uprns UINTEGER
                )[]) AS local_key_index
            FROM {input} input
            LEFT JOIN {indexed_aliases} indexed USING (ukam_address_id)
        """,
        ),
    ]


def prepare_source_local_keys(
    con: duckdb.DuckDBPyConnection,
    source: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    table_name = f"__ukam_source_local_keys_{_uid()}"
    input_name = f"{table_name}_input"
    con.register(input_name, source)
    existing = [
        column
        for column in ("local_key_tokens", "local_key_index")
        if column in source.columns
    ]
    exclude = f" EXCLUDE ({', '.join(existing)})" if existing else ""
    con.execute(f"""
        CREATE TEMP VIEW "{table_name}_base" AS
        SELECT *{exclude} FROM "{input_name}"
    """).fetchall()
    prepared = create_sql_pipeline(
        con,
        input_rel=con.table(f"{table_name}_base"),
        stage_specs=[_derive_local_key_tokens()],
        pipeline_name="Prepare numericless source keys",
    ).run()
    con.execute(f'CREATE TEMP VIEW "{table_name}" AS {prepared.sql_query()}').fetchall()
    return con.table(table_name)


def prepare_canonical_local_keys(
    con: duckdb.DuckDBPyConnection,
    canonical: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    table_name = f"__ukam_canonical_local_keys_{_uid()}"
    input_name = f"{table_name}_input"
    con.register(input_name, canonical)
    existing = [
        column
        for column in ("local_key_tokens", "local_key_index")
        if column in canonical.columns
    ]
    exclude = f" EXCLUDE ({', '.join(existing)})" if existing else ""
    con.execute(f"""
        CREATE TEMP VIEW "{table_name}_base" AS
        SELECT ukam_address_id, unique_id, postcode, clean_full_address
        FROM "{input_name}"
    """).fetchall()
    prepared = create_sql_pipeline(
        con,
        input_rel=con.table(f"{table_name}_base"),
        stage_specs=[
            _derive_local_key_tokens(numericless_only=False),
            _canonical_local_key_statistics,
        ],
        pipeline_name="Prepare canonical postcode-wide keys",
    ).run()
    con.execute(
        f'CREATE TEMP TABLE "{table_name}_index" AS {prepared.sql_query()}'
    ).fetchall()
    con.execute(f"""
        CREATE TEMP VIEW "{table_name}" AS
        SELECT canonical.*{exclude}, features.local_key_index
        FROM "{input_name}" canonical
        LEFT JOIN "{table_name}_index" features USING (ukam_address_id)
    """).fetchall()
    return con.table(table_name)


def _ensure_local_key_evidence(
    relation: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    defaults = [
        f"{expression} AS {column}"
        for column, expression in (
            ("lk_level_by_alias", "MAP([]::VARCHAR[], []::INTEGER[])"),
            ("lk_anchor_uprns", "[]::VARCHAR[]"),
            ("lk_eligible", "false"),
            ("lk_word_support_by_uprn", "MAP([]::VARCHAR[], []::INTEGER[])"),
        )
        if column not in relation.columns
    ]
    return relation.project(f"*, {', '.join(defaults)}") if defaults else relation


def add_local_key_features(
    con: duckdb.DuckDBPyConnection,
    source: duckdb.DuckDBPyRelation,
    canonical: duckdb.DuckDBPyRelation,
) -> tuple[duckdb.DuckDBPyRelation, duckdb.DuckDBPyRelation]:
    uid = _uid()
    raw_source = f"__ukam__name_raw_source_{uid}"
    canonical_input = f"__ukam__name_canonical_{uid}"
    source_input = f"__ukam__name_source_{uid}"
    feature_table = f"__ukam__name_source_features_{uid}"
    source_table = f"__ukam__name_featured_source_{uid}"
    canonical_table = f"__ukam__name_featured_canonical_{uid}"
    source_keys_table = f"__ukam__name_source_keys_{uid}"
    spacing_table = f"__ukam__name_spacing_candidates_{uid}"
    defaults = [
        f", NULL::{data_type} AS {column}"
        for column, data_type in (
            ("postcode", "VARCHAR"),
            ("resolved_canonical_id", "VARCHAR"),
            ("has_flat_indicator", "BOOLEAN"),
            ("has_business_unit", "BOOLEAN"),
        )
        if column not in source.columns
    ]
    con.register(raw_source, source)
    con.execute(f"""
        CREATE TEMP VIEW "{source_input}" AS
        SELECT * {"".join(defaults)} FROM "{raw_source}"
    """).fetchall()
    source = prepare_source_local_keys(con, con.table(source_input))
    gate = f"""
        clean_full_address IS NOT NULL
        AND NOT regexp_matches(clean_full_address, '[0-9]')
        AND NOT regexp_matches(
            clean_full_address, '(^| )({vocab.alternation("local_exclusions")})( |$)'
        )
        AND resolved_canonical_id IS NULL
        AND has_flat_indicator IS FALSE AND has_business_unit IS FALSE
    """
    con.execute(f"""
        CREATE TEMP TABLE "{feature_table}" (
            alias_id VARCHAR, lk_level_by_alias MAP(VARCHAR, INTEGER),
            lk_anchor_uprns VARCHAR[], lk_word_support_by_uprn MAP(VARCHAR, INTEGER)
        )
    """).fetchall()
    if (
        "local_key_index" in canonical.columns
        and next(
            iter(
                con.execute(
                    f"SELECT 1 FROM ({source.sql_query()}) WHERE {gate} LIMIT 1"
                ).fetchall()
            ),
            None,
        )
        is not None
    ):
        con.register(canonical_input, canonical)
        con.execute(f"""
            CREATE TEMP TABLE "{source_keys_table}" AS
            SELECT DISTINCT ukam_address_id::VARCHAR AS alias_id,
                postcode, occurrence.pos, occurrence.kind, occurrence.key,
                min(occurrence.pos) FILTER (WHERE occurrence.kind = 'word')
                    OVER (PARTITION BY source.ukam_address_id) AS first_word_position,
                regexp_extract(source.clean_full_address, '^[^ ]+( [^ ]+)?', 0)
                    AS leading_tokens
            FROM ({source.sql_query()}) source,
                UNNEST(local_key_tokens) entries(occurrence)
            WHERE {gate}
        """).fetchall()
        con.execute(f"""
            CREATE TEMP TABLE "{canonical_input}_keys" AS
            SELECT ukam_address_id, unique_id, postcode, local_key_index,
                regexp_extract(clean_full_address, '^[^ ]+( [^ ]+)?', 0)
                    AS leading_tokens
            FROM "{canonical_input}"
            WHERE postcode IN (SELECT postcode FROM "{source_keys_table}")
                AND len(local_key_index) > 0
        """).fetchall()
        con.execute(f"""
            CREATE TEMP TABLE "{spacing_table}" AS
            WITH spellings AS (
                SELECT alias_id, postcode, key AS compact_key,
                    'phrase' AS kind,
                    left(key, split_at::INTEGER) || ' ' ||
                        substr(key, split_at::INTEGER + 1) AS spelling
                FROM "{source_keys_table}",
                    UNNEST(range(2, length(key) - 1)) splits(split_at)
                WHERE kind = 'word' AND pos <= 3 AND length(key) >= 6
                UNION ALL
                SELECT alias_id, postcode, replace(key, ' ', '') AS compact_key,
                    'word' AS kind, replace(key, ' ', '') AS spelling
                FROM "{source_keys_table}"
                WHERE kind = 'phrase' AND pos <= 3
                    AND length(replace(key, ' ', '')) >= 6
            )
            SELECT DISTINCT source.alias_id AS query_alias_id,
                canonical.ukam_address_id::VARCHAR AS canonical_alias_id,
                canonical.unique_id::VARCHAR AS entity_id,
                canonical.postcode, source.compact_key
            FROM "{canonical_input}_keys" canonical,
                UNNEST(local_key_index) entries(occurrence)
            JOIN spellings source
                ON canonical.postcode = source.postcode
                AND occurrence.kind = source.kind AND occurrence.key = source.spelling
            WHERE {_canonical_local_key_gate("occurrence.")}
        """).fetchall()
        spacing_source = con.sql(f"""
            SELECT unique_id, postcode, clean_full_address
            FROM "{canonical_input}"
            WHERE postcode IN (SELECT postcode FROM "{spacing_table}")
        """).set_alias(f"__ukam__name_spacing_source_{uid}")
        spacing_tokens = create_sql_pipeline(
            con,
            input_rel=spacing_source,
            stage_specs=[_derive_local_key_tokens(numericless_only=False)],
            pipeline_name="Check reached messy spacing candidates",
        ).run()
        con.execute(f"""
            INSERT INTO "{feature_table}"
            WITH source_keys AS MATERIALIZED (
                SELECT * FROM "{source_keys_table}"
            ), canonical_keys AS MATERIALIZED (
                SELECT DISTINCT ukam_address_id::VARCHAR AS alias_id,
                    unique_id::VARCHAR AS entity_id, postcode, leading_tokens,
                    occurrence.*
                FROM "{canonical_input}_keys" canonical,
                    UNNEST(local_key_index) entries(occurrence)
                WHERE occurrence.pos <= 3
                    AND occurrence.key IN (SELECT key FROM source_keys)
            ), hits AS MATERIALIZED (
                SELECT DISTINCT source.alias_id AS query_alias_id,
                    canonical.alias_id AS canonical_alias_id,
                    canonical.entity_id AS uprn, source.pos AS source_position,
                    source.kind, source.key, canonical.df_uprns,
                    (source.pos <= 3 AND (
                        (source.pos = canonical.pos AND (
                            source.pos = 1
                            OR (source.pos = 2
                                AND split_part(source.leading_tokens, ' ', 1)
                                    = split_part(canonical.leading_tokens, ' ', 1))
                            OR (source.pos = 3
                                AND source.leading_tokens = canonical.leading_tokens)
                        ))
                        OR (source.pos <= source.first_word_position AND (
                            canonical.pos = 1 OR (canonical.pos = 2 AND (
                                split_part(canonical.leading_tokens, ' ', 1)
                                    IN ({vocab.sql_values("local_prefixes")})
                                OR regexp_full_match(
                                    split_part(canonical.leading_tokens, ' ', 1),
                                    '[0-9]+[A-Z]?'
                                )
                            ))
                        ))
                        OR (source.kind = 'phrase' AND canonical.pos = 1
                            AND split_part(source.key, ' ', 1) NOT IN (
                                'THE', 'OF', 'AT', 'NEAR', 'VIA', 'FROM', 'TO',
                                'AND', 'WITH', 'HOUSE', 'COTTAGE', 'COTTAGES',
                                'FARM', 'FARMHOUSE', 'BUNGALOW', 'LODGE', 'FLOOR',
                                'ROAD', 'STREET', 'LANE', 'TERRACE', 'FLAT', 'UNIT'
                            ))
                    )) AS is_name_key
                FROM source_keys source JOIN canonical_keys canonical
                    ON source.postcode = canonical.postcode
                    AND source.kind = canonical.kind AND source.key = canonical.key
                WHERE canonical.n_uprns >= 2 AND canonical.df_uprns <= 3
                    AND canonical.df_uprns::DOUBLE / canonical.n_uprns <= 0.5
            ), word_counts AS MATERIALIZED (
                SELECT query_alias_id, uprn, count(DISTINCT key)::INTEGER AS n_words
                FROM hits
                WHERE kind = 'word'
                GROUP BY query_alias_id, uprn
            ), word_support AS MATERIALIZED (
                SELECT query_alias_id,
                    map(list(uprn ORDER BY uprn), list(n_words ORDER BY uprn))
                        AS support_by_uprn
                FROM word_counts
                GROUP BY query_alias_id
            ), literal_levels AS MATERIALIZED (
                SELECT query_alias_id, canonical_alias_id, max(CASE
                    WHEN NOT is_name_key THEN 1
                    WHEN kind = 'phrase' AND df_uprns = 1
                        AND source_position <= 3 AND is_name_key THEN 6
                    WHEN kind = 'word' AND df_uprns = 1
                        AND source_position <= 3 AND is_name_key THEN 5
                    WHEN kind = 'phrase' THEN 4 ELSE 3 END)::INTEGER AS evidence_level
                FROM hits GROUP BY query_alias_id, canonical_alias_id
            ), anchors AS MATERIALIZED (
                SELECT query_alias_id, list(DISTINCT uprn ORDER BY uprn) AS anchor_uprns
                FROM (
                    SELECT *, min(source_position) OVER (PARTITION BY query_alias_id)
                        AS first_position
                    FROM hits WHERE df_uprns = 1 AND source_position <= 3
                        AND is_name_key
                ) candidates
                WHERE source_position = first_position GROUP BY query_alias_id
            ), compact_candidates AS MATERIALIZED (
                SELECT DISTINCT postcode, compact_key FROM "{spacing_table}"
            ), candidate_spellings AS (
                SELECT postcode, compact_key, compact_key AS spelling
                FROM compact_candidates
                UNION ALL
                SELECT postcode, compact_key,
                    left(compact_key, split_at::INTEGER) || ' ' ||
                        substr(compact_key, split_at::INTEGER + 1) AS spelling
                FROM compact_candidates,
                    UNNEST(range(2, length(compact_key) - 1)) splits(split_at)
            ), canonical_occurrences AS (
                SELECT postcode, unique_id, occurrence.key
                FROM ({spacing_tokens.sql_query()}) canonical,
                    UNNEST(local_key_tokens) entries(occurrence)
            ), spacing_frequencies AS (
                SELECT candidates.postcode, candidates.compact_key,
                    count(DISTINCT canonical.unique_id) AS n_uprns
                FROM candidate_spellings candidates JOIN canonical_occurrences canonical
                    ON candidates.postcode = canonical.postcode
                    AND candidates.spelling = canonical.key
                GROUP BY candidates.postcode, candidates.compact_key
            ), spacing_levels AS (
                SELECT DISTINCT source.query_alias_id,
                    source.canonical_alias_id, 2 AS evidence_level
                FROM "{spacing_table}" source
                JOIN spacing_frequencies USING (postcode, compact_key)
                LEFT JOIN anchors ON source.query_alias_id = anchors.query_alias_id
                WHERE spacing_frequencies.n_uprns = 1
                    AND NOT (len(coalesce(anchors.anchor_uprns, []::VARCHAR[])) = 1
                        AND NOT list_contains(anchors.anchor_uprns, source.entity_id))
                    AND NOT EXISTS (
                        SELECT 1 FROM literal_levels literal
                        WHERE literal.query_alias_id = source.query_alias_id
                            AND literal.canonical_alias_id = source.canonical_alias_id
                    )
            ), levels AS (
                SELECT * FROM literal_levels UNION ALL SELECT * FROM spacing_levels
            )
            SELECT query_alias_id AS alias_id,
                map(list(canonical_alias_id ORDER BY canonical_alias_id),
                    list(evidence_level ORDER BY canonical_alias_id))
                    AS lk_level_by_alias,
                coalesce(first(anchors.anchor_uprns), []::VARCHAR[]) AS lk_anchor_uprns,
                coalesce(first(word_support.support_by_uprn),
                    MAP([]::VARCHAR[], []::INTEGER[])) AS lk_word_support_by_uprn
            FROM levels LEFT JOIN anchors USING (query_alias_id)
            LEFT JOIN word_support USING (query_alias_id)
            GROUP BY query_alias_id
        """).fetchall()
        con.execute(f'DROP TABLE "{source_keys_table}"').fetchall()
        con.execute(f'DROP TABLE "{spacing_table}"').fetchall()
        con.execute(f'DROP TABLE "{canonical_input}_keys"').fetchall()
    con.execute(f"""
        CREATE TEMP VIEW "{source_table}" AS
        SELECT source.*,
            coalesce(features.lk_level_by_alias, MAP([]::VARCHAR[], []::INTEGER[]))
                AS lk_level_by_alias,
            coalesce(features.lk_anchor_uprns, []::VARCHAR[]) AS lk_anchor_uprns,
            features.alias_id IS NOT NULL AS lk_eligible,
            coalesce(features.lk_word_support_by_uprn,
                MAP([]::VARCHAR[], []::INTEGER[])) AS lk_word_support_by_uprn
        FROM ({source.sql_query()}) AS source
        LEFT JOIN "{feature_table}" AS features
            ON source.ukam_address_id::VARCHAR = features.alias_id
    """).fetchall()
    con.register(canonical_table, _ensure_local_key_evidence(canonical))
    return con.table(source_table), con.table(canonical_table)
