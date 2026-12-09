from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.materialisation import (
    _CanonicalIntermediates,
    _materialise_relation,
    _parquet_preserves_type,
)
from uk_address_matcher.cleaning.steps.inverted_index import _token_array_expression
from uk_address_matcher.sql_pipeline.helpers import _uid

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation

_WORD_MINHASH_SEED = 20261201
_WORD_MINHASH_BANDS = 4
_WORD_MINHASH_CAP = 5
_WORD_MINHASH_RELIABLE_DF = 3
_WORD_MINHASH_FORMAT_VERSION = 2
_MIN_FUZZY_WORD_LENGTH = 5
_MAX_FUZZY_SOURCE_DF = 25
_MIN_FUZZY_FREQUENCY_RATIO = 3
_MAX_FUZZY_ALTERNATIVES = 8
_MAX_FUZZY_VARIANTS = 16
_MAX_NEW_UPRNS = 2
_MIN_RETRIEVAL_SCORE = 1.5
_MINHASH_MATCH_KEY = "99"
_UNKNOWN_WORD_PENALTY = 0.15
_RARE_WORD_PENALTY = 0.25
_NUMERIC_AGREEMENT_BONUS = 0.4
_NUMERIC_CONFLICT_PENALTY = 0.35


def _word_minhash_config() -> dict[str, int | float | str | bool]:
    """Describe the exact stored representation and default query policy."""
    return {
        "format_version": _WORD_MINHASH_FORMAT_VERSION,
        "representation": "R07+R15",
        "token_column": "clean_full_address_tokens",
        "hash": "duckdb_hash",
        "seed": _WORD_MINHASH_SEED,
        "weighted_bands": _WORD_MINHASH_BANDS,
        "rows_per_band": 2,
        "weighting": "inverse_sqrt_uprn_df",
        "weight_document_frequency": "distinct_canonical_ids",
        "rare_band": _WORD_MINHASH_BANDS,
        "rare_document_frequency": "canonical_aliases",
        "rare_min_document_frequency": _WORD_MINHASH_RELIABLE_DF,
        "maximum_posting_size": _WORD_MINHASH_CAP,
        "minimum_fuzzy_word_length": _MIN_FUZZY_WORD_LENGTH,
        "maximum_fuzzy_source_df": _MAX_FUZZY_SOURCE_DF,
        "maximum_edit_distance": 1,
        "minimum_target_frequency_ratio": _MIN_FUZZY_FREQUENCY_RATIO,
        "maximum_fuzzy_alternatives_per_word": _MAX_FUZZY_ALTERNATIVES,
        "maximum_fuzzy_variants_per_query": _MAX_FUZZY_VARIANTS,
        "probe_second_hash_winner": True,
        "query_band_probes": "winner_winner,second_winner,winner_second",
        "oversized_postings": "discard",
        "novelty_unit": "query_canonical_id",
        "expand_all_canonical_aliases": True,
        "max_new_uprns_per_query": _MAX_NEW_UPRNS,
        "splink_match_key": _MINHASH_MATCH_KEY,
        "minimum_retrieval_score": _MIN_RETRIEVAL_SCORE,
        "retrieval_score": "2*containment+jaccard+numeric_agreement-fuzzy_penalty",
        "numeric_agreement_bonus": _NUMERIC_AGREEMENT_BONUS,
        "numeric_conflict_penalty": _NUMERIC_CONFLICT_PENALTY,
        "unknown_word_penalty": _UNKNOWN_WORD_PENALTY,
        "rare_word_penalty": _RARE_WORD_PENALTY,
    }


def _hash_fingerprint(con: DuckDBPyConnection) -> str:
    # DuckDB's hash implementation may change across versions.
    return str(
        con.sql(f"SELECT hash({_WORD_MINHASH_SEED}, 0, 0, 'UKAM_MINHASH')").fetchall()[0][
            0
        ]
    )


def _word_minhash_priorities_sql(words: str, word_id_bits: int) -> str:
    ranks = ", ".join(
        f"((row_number() OVER (ORDER BY races[{i}], word, word_id))::UBIGINT "
        f"<< {word_id_bits}) | word_id AS rank_{i}"
        for i in range(1, 2 * _WORD_MINHASH_BANDS + 1)
    )
    return f"""
        SELECT word, word_id, df, uprn_df, {ranks}
        FROM (
            SELECT *, list_transform(
                range({2 * _WORD_MINHASH_BANDS}), lambda seed:
                -ln(greatest(1e-15, hash({_WORD_MINHASH_SEED}, seed, 0, word)
                    ::DOUBLE / 18446744073709551615.0))
                * sqrt(uprn_df + 1.0)
            ) AS races
            FROM {words}
        )
    """


@dataclass(frozen=True)
class _WordMinHash:
    words: DuckDBPyRelation
    postings: DuckDBPyRelation
    word_id_bits: int


def _word_minhash_keys_sql(source: str, priorities: str, word_id_bits: int) -> str:
    word_id_mask = (1 << word_id_bits) - 1
    winners = ", ".join(
        f"(min(p.rank_{i}) & {word_id_mask})"
        for i in range(1, 2 * _WORD_MINHASH_BANDS + 1)
    )
    return f"""
        WITH signatures AS (
            SELECT d.unique_id, [{winners}] AS signature,
                (min(struct_pack(
                    fallback := p.df < {_WORD_MINHASH_RELIABLE_DF},
                    frequency := CASE WHEN p.df >= {_WORD_MINHASH_RELIABLE_DF}
                                      THEN p.df ELSE -p.df END,
                    "position" := d.position, word := p.word, id := p.word_id
                ))).id AS rare
            FROM (
                SELECT ukam_address_id, unique_id, unnest(words) AS word,
                    unnest(range(1, len(words) + 1)) AS position
                FROM {source}
                WHERE unique_id IS NOT NULL
            ) d
            JOIN {priorities} p ON d.word = p.word
            GROUP BY d.ukam_address_id, d.unique_id
        )
        SELECT unique_id, band::UTINYINT AS band,
            CASE WHEN band = {_WORD_MINHASH_BANDS} THEN rare::UBIGINT
                 ELSE (signature[2 * band + 1]::UBIGINT << {word_id_bits})
                      | signature[2 * band + 2]::UBIGINT END AS key
        FROM signatures, unnest(range({_WORD_MINHASH_BANDS + 1})) AS b(band)
    """


@contextmanager
def _build_word_minhash(
    cleaned_addresses: DuckDBPyRelation,
    con: DuckDBPyConnection,
    *,
    aliases: int,
    chunk_size: int,
    native_storage: bool,
) -> Iterator[tuple[DuckDBPyRelation, DuckDBPyRelation, dict[str, object]]]:
    """Build the compact R07+R15 sidecar from canonical token arrays."""
    token_column = (
        "clean_full_address_tokens"
        if "clean_full_address_tokens" in cleaned_addresses.columns
        else "clean_full_address"
    )
    id_type = cleaned_addresses.select("unique_id").types[0]
    unique_id = "unique_id" if _parquet_preserves_type(id_type) else "unique_id::VARCHAR"
    source = cleaned_addresses.project(
        f"ukam_address_id, {unique_id} AS unique_id, "
        f"{_token_array_expression(token_column)} AS words"
    )
    source_sql = f"({source.sql_query()})"
    chunks = max(1, (aliases + chunk_size - 1) // chunk_size)
    uid = _uid()
    with _CanonicalIntermediates(con) as storage:

        def materialise(
            relation: DuckDBPyRelation, name: str, *, append: bool = False
        ) -> DuckDBPyRelation:
            if native_storage:
                storage.retain_view(name)
            return _materialise_relation(
                con,
                relation,
                name,
                _storage=None if native_storage else storage,
                append=append,
                temporary=True,
            )

        words_name = f"__ukam_minhash_words_{uid}"
        # Expand tokens in the projection to avoid a corpus-wide lateral join.
        words = materialise(
            con.sql(f"""
                SELECT row_number() OVER (ORDER BY word)::UINTEGER AS word_id,
                    word, df, uprn_df
                FROM (
                    SELECT word, count(*) AS df, count(DISTINCT unique_id) AS uprn_df
                    FROM (
                        SELECT unique_id, unnest(list_distinct(words)) AS word
                        FROM {source_sql}
                    )
                    WHERE word <> ''
                    GROUP BY word
                )
            """),
            words_name,
        )
        word_id_bits = max(20, words.count("*").fetchall()[0][0].bit_length())
        priorities = f"__ukam_minhash_priorities_{uid}"
        # Rank once per word, including tie-breaks. The low bits carry the
        # winner's word ID so each alias only needs scalar minimums.
        materialise(
            con.sql(_word_minhash_priorities_sql(words_name, word_id_bits)),
            priorities,
        )
        cap_probe = _WORD_MINHASH_CAP + 1
        keys_name = f"__ukam_minhash_keys_{uid}"
        for batch in range(chunks):
            batch_source = (
                f"(FROM {source_sql} WHERE ukam_address_id BETWEEN "
                f"{batch * chunk_size + 1} AND {(batch + 1) * chunk_size})"
            )
            keys_sql = _word_minhash_keys_sql(batch_source, priorities, word_id_bits)
            # Keep one more than the cap so an oversized bucket stays oversized
            # when all batches are merged and duplicate IDs are removed.
            partial_keys_sql = f"""
                SELECT band, key, min(DISTINCT unique_id, {cap_probe}) AS ids,
                    hash(key) % {chunks} AS key_bucket
                FROM ({keys_sql})
                GROUP BY band, key
            """
            if native_storage:
                materialise(con.sql(partial_keys_sql), keys_name, append=batch > 0)
            else:
                path = str(storage.directory / f"keys_{batch}").replace("'", "''")
                con.execute(f"""
                    COPY ({partial_keys_sql}) TO '{path}'
                    (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 1,
                     PARTITION_BY (key_bucket))
                """).fetchall()
        storage.drop(priorities)

        index_name = f"__ukam_minhash_index_{uid}"
        index = None
        for bucket in range(chunks):
            paths = []
            if native_storage:
                partial = con.table(keys_name).filter(f"key_bucket = {bucket}")
            else:
                paths = sorted(
                    storage.directory.glob(f"keys_*/key_bucket={bucket}/*.parquet")
                )
                if not paths:
                    continue
                partial = con.read_parquet(
                    [str(p) for p in paths], hive_partitioning=False
                )
            postings = con.sql(f"""
                WITH capped AS (
                    SELECT band, key, min(DISTINCT unique_id, {cap_probe}) AS unique_ids
                    FROM ({partial.sql_query()}), unnest(ids) AS t(unique_id)
                    GROUP BY band, key
                    HAVING len(unique_ids) <= {_WORD_MINHASH_CAP}
                )
                SELECT key, bit_or(1 << band)::UTINYINT AS band_mask, unique_ids
                FROM capped
                GROUP BY key, unique_ids
            """)
            index = materialise(postings, index_name, append=index is not None)
            for path in paths:
                path.unlink()
        if index is None:
            index = source.limit(0).project(
                "0::UBIGINT AS key, 0::UTINYINT AS band_mask, [unique_id] AS unique_ids"
            )
        yield (
            words,
            index,
            _word_minhash_config()
            | {
                "canonical_aliases": aliases,
                "word_id_bits": word_id_bits,
                "hash_fingerprint": _hash_fingerprint(con),
            },
        )


def _word_minhash_new_blocked_pairs(
    con: DuckDBPyConnection,
    source: DuckDBPyRelation,
    canonical: DuckDBPyRelation,
    stock_pairs: DuckDBPyRelation,
    sidecar: _WordMinHash,
) -> DuckDBPyRelation:
    """Find novel UPRNs, rank their aliases, and emit only additional Splink pairs.

    Spelling variants and alternate hash winners affect retrieval only. Stock
    candidates and the original features used by Splink are left untouched.
    """
    bits = sidecar.word_id_bits
    mask = (1 << bits) - 1
    ranks = ", ".join(
        f"min(DISTINCT p.rank_{i}, 2) AS r{i}"
        for i in range(1, 2 * _WORD_MINHASH_BANDS + 1)
    )
    probes = []
    for band in range(_WORD_MINHASH_BANDS):
        a, b = f"r{2 * band + 1}", f"r{2 * band + 2}"
        for i, j in ((1, 1), (2, 1), (1, 2)):
            probes.append(
                f"SELECT q, variant, {band} AS band, "
                f"(({a}[{i}] & {mask})::UBIGINT << {bits}) "
                f"| ({b}[{j}] & {mask}) AS key FROM signatures"
            )
    probes.append(
        f"SELECT q, variant, {_WORD_MINHASH_BANDS} AS band, "
        "rare::UBIGINT AS key FROM signatures"
    )
    source_sql = source.project(
        "ukam_address_id AS q, clean_full_address_tokens AS words"
    )
    canonical_sql = canonical.project(
        "ukam_address_id AS aid, unique_id::VARCHAR AS candidate, "
        "clean_full_address_tokens AS words"
    )
    return con.sql(f"""
        WITH dictionary AS MATERIALIZED (
            SELECT * FROM ({sidecar.words.sql_query()})
        ), priorities AS MATERIALIZED (
            {_word_minhash_priorities_sql("dictionary", bits)}
        ), source AS MATERIALIZED (
            SELECT * FROM ({source_sql.sql_query()})
        ), query_words AS (
            SELECT DISTINCT q, unnest(words) AS word FROM source
        ), eligible_words AS (
            SELECT DISTINCT q.word, coalesce(d.uprn_df, 0) AS source_df
            FROM query_words q LEFT JOIN dictionary d USING (word)
            WHERE regexp_full_match(q.word, '[A-Z]{{{_MIN_FUZZY_WORD_LENGTH},}}')
                AND coalesce(d.uprn_df, 0) <= {_MAX_FUZZY_SOURCE_DF}
        ), query_deletions AS (
            SELECT word, source_df, unnest(list_concat([word],
                list_transform(range(1, length(word) + 1),
                    lambda i: word[:i-1] || word[i+1:]))) AS deletion
            FROM eligible_words
        ), target_deletions AS (
            SELECT word AS target, uprn_df AS target_df,
                unnest(list_concat([word], list_transform(range(1, length(word) + 1),
                    lambda i: word[:i-1] || word[i+1:]))) AS deletion
            FROM dictionary
            WHERE regexp_full_match(word, '[A-Z]{{{_MIN_FUZZY_WORD_LENGTH - 1},}}')
                AND length(word) IN (
                    SELECT unnest(range(length(word)-1, length(word)+2))
                    FROM eligible_words
                )
        ), expansions AS (
            SELECT DISTINCT q.word, t.target, q.source_df, t.target_df
            FROM query_deletions q JOIN target_deletions t USING (deletion)
            WHERE damerau_levenshtein(q.word, t.target) = 1
                AND (q.source_df = 0 OR
                    t.target_df >= {_MIN_FUZZY_FREQUENCY_RATIO} * q.source_df)
        ), bounded_expansions AS (
            SELECT * FROM expansions
            QUALIFY row_number() OVER (
                PARTITION BY word ORDER BY target_df DESC, target
            ) <= {_MAX_FUZZY_ALTERNATIVES}
        ), corrected_variants AS (
            SELECT q.q, row_number() OVER (
                PARTITION BY q.q
                ORDER BY e.source_df, e.target_df DESC, e.word, e.target
            ) AS variant,
                list_transform(s.words,
                    lambda w: CASE WHEN w = e.word THEN e.target ELSE w END
                ) AS words,
                CASE WHEN e.source_df = 0 THEN {_UNKNOWN_WORD_PENALTY}
                     ELSE {_RARE_WORD_PENALTY} END AS penalty
            FROM query_words q JOIN bounded_expansions e USING (word)
            JOIN source s ON q.q = s.q
            QUALIFY variant <= {_MAX_FUZZY_VARIANTS}
        ), variants AS MATERIALIZED (
            SELECT q, 0::BIGINT AS variant, words, 0.0 AS penalty FROM source
            UNION ALL SELECT q, variant, words, penalty FROM corrected_variants
        ), signatures AS MATERIALIZED (
            SELECT d.q, d.variant, {ranks},
                (min(struct_pack(
                    fallback := p.df < {_WORD_MINHASH_RELIABLE_DF},
                    frequency := CASE WHEN p.df >= {_WORD_MINHASH_RELIABLE_DF}
                        THEN p.df ELSE -p.df END,
                    position := d.position, word := p.word, id := p.word_id
                ))).id AS rare
            FROM (
                SELECT q, variant, unnest(words) AS word,
                    unnest(range(1, len(words) + 1)) AS position
                FROM variants
            ) d JOIN priorities p USING (word)
            GROUP BY d.q, d.variant
        ), probes AS (
            SELECT DISTINCT q, variant, band, key
            FROM ({" UNION ALL ".join(probes)}) WHERE key IS NOT NULL
        ), hits AS (
            SELECT DISTINCT q, variant, unnest(p.unique_ids)::VARCHAR AS candidate
            FROM probes k JOIN ({sidecar.postings.sql_query()}) p USING (key)
            WHERE (p.band_mask & (1 << k.band)) <> 0
                AND len(p.unique_ids) <= {_WORD_MINHASH_CAP}
        ), stock_uprns AS (
            SELECT DISTINCT try_cast(split_part(b.join_key_r, '-__-', 2) AS BIGINT)
                AS q, c.candidate
            FROM ({stock_pairs.sql_query()}) b
            JOIN ({canonical_sql.sql_query()}) c
                ON c.aid = try_cast(split_part(b.join_key_l, '-__-', 2) AS BIGINT)
        ), novel AS (
            SELECT h.* FROM hits h ANTI JOIN stock_uprns USING (q, candidate)
        ), alias_overlap AS (
            SELECT n.q, n.candidate, c.aid, v.penalty,
                list_distinct(v.words) AS query_words,
                list_distinct(c.words) AS canonical_words,
                len(list_intersect(query_words, canonical_words)) AS shared,
                list_filter(query_words,
                    lambda w: regexp_full_match(w, '[0-9]+[A-Z]?')) AS qnums,
                list_filter(canonical_words,
                    lambda w: regexp_full_match(w, '[0-9]+[A-Z]?')) AS cnums
            FROM novel n JOIN variants v USING (q, variant)
            JOIN ({canonical_sql.sql_query()}) c USING (candidate)
        ), scored AS (
            SELECT q, candidate, list(DISTINCT aid) AS alias_ids,
                max(2.0 * shared / greatest(1, len(query_words))
                    + shared::DOUBLE / greatest(1,
                        len(query_words) + len(canonical_words) - shared)
                    + CASE WHEN len(qnums) = 0 OR len(cnums) = 0 THEN 0
                        WHEN list_has_any(qnums, cnums) THEN {_NUMERIC_AGREEMENT_BONUS}
                        ELSE -{_NUMERIC_CONFLICT_PENALTY} END
                    - penalty) AS retrieval_score
            FROM alias_overlap GROUP BY q, candidate
        ), shortlisted AS (
            SELECT q, alias_ids FROM scored
            WHERE retrieval_score >= {_MIN_RETRIEVAL_SCORE}
            QUALIFY row_number() OVER (
                PARTITION BY q ORDER BY retrieval_score DESC, candidate
            ) <= {_MAX_NEW_UPRNS}
        )
        SELECT '{_MINHASH_MATCH_KEY}'::VARCHAR AS match_key,
            'c_-__-' || unnest(alias_ids)::VARCHAR AS join_key_l,
            'm_-__-' || q::VARCHAR AS join_key_r
        FROM shortlisted
    """)
