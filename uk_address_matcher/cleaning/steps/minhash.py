from __future__ import annotations

from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.materialisation import (
    _CanonicalIntermediates,
    _materialise_relation,
    _parquet_preserves_type,
)
from uk_address_matcher.cleaning.steps.inverted_index import _token_array_expression
from uk_address_matcher.run_modes import _DEFAULTS, _RunProfile
from uk_address_matcher.sql_pipeline.helpers import (
    _drop_table_and_registered_aliases,
    _uid,
)

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation


@dataclass(frozen=True)
class _WordMinHashConfig:
    format_version: int = 2
    seed: int = 20261201
    weighted_bands: int = _DEFAULTS.minhash_bands
    maximum_posting_size: int = 5
    rare_min_document_frequency: int = 3
    min_fuzzy_word_length: int = 5
    maximum_fuzzy_source_df: int = 25
    minimum_target_frequency_ratio: int = 3
    max_fuzzy_alternatives: int = 8
    maximum_fuzzy_variants_per_query: int = 16
    max_new_uprns_per_query: int = _DEFAULTS.minhash_candidates
    minimum_retrieval_score: float = 1.5
    splink_match_key: str = "99"
    unknown_word_penalty: float = 0.15
    rare_word_penalty: float = 0.25
    numeric_agreement_bonus: float = 0.4
    numeric_conflict_penalty: float = 0.35

    @property
    def manifest(self) -> dict[str, int | float | str | bool]:
        """Describe the stored representation and default query policy."""
        return {
            "format_version": self.format_version,
            "representation": "R07+R15",
            "token_column": "clean_full_address_tokens",
            "hash": "duckdb_hash",
            "seed": self.seed,
            "weighted_bands": self.weighted_bands,
            "rows_per_band": 2,
            "weighting": "inverse_sqrt_uprn_df",
            "weight_document_frequency": "distinct_canonical_ids",
            "rare_band": self.weighted_bands,
            "rare_document_frequency": "canonical_aliases",
            "rare_min_document_frequency": self.rare_min_document_frequency,
            "maximum_posting_size": self.maximum_posting_size,
            "minimum_fuzzy_word_length": self.min_fuzzy_word_length,
            "maximum_fuzzy_source_df": self.maximum_fuzzy_source_df,
            "maximum_edit_distance": 1,
            "minimum_target_frequency_ratio": self.minimum_target_frequency_ratio,
            "maximum_fuzzy_alternatives_per_word": self.max_fuzzy_alternatives,
            "maximum_fuzzy_variants_per_query": self.maximum_fuzzy_variants_per_query,
            "probe_second_hash_winner": True,
            "query_band_probes": "winner_winner,second_winner,winner_second",
            "oversized_postings": "discard",
            "novelty_unit": "query_canonical_id",
            "expand_all_canonical_aliases": True,
            "max_new_uprns_per_query": self.max_new_uprns_per_query,
            "splink_match_key": self.splink_match_key,
            "minimum_retrieval_score": self.minimum_retrieval_score,
            "retrieval_score": "2*containment+jaccard+numeric_agreement-fuzzy_penalty",
            "numeric_agreement_bonus": self.numeric_agreement_bonus,
            "numeric_conflict_penalty": self.numeric_conflict_penalty,
            "unknown_word_penalty": self.unknown_word_penalty,
            "rare_word_penalty": self.rare_word_penalty,
        }


_WORD_MINHASH_CONFIG = _WordMinHashConfig()


def _minhash_config(profile: _RunProfile) -> _WordMinHashConfig:
    return replace(
        _WORD_MINHASH_CONFIG,
        weighted_bands=profile.minhash_bands,
        max_new_uprns_per_query=profile.minhash_candidates,
    )


def _hash_fingerprint(
    con: DuckDBPyConnection, config: _WordMinHashConfig = _WORD_MINHASH_CONFIG
) -> str:
    # DuckDB's hash implementation may change across versions.
    seed = config.seed
    return str(con.sql(f"SELECT hash({seed}, 0, 0, 'UKAM_MINHASH')").fetchall()[0][0])


def _word_minhash_priorities_sql(
    words: str, word_id_bits: int, config: _WordMinHashConfig
) -> str:
    ranks = ", ".join(
        f"((row_number() OVER (ORDER BY races[{i}], word, word_id))::UBIGINT "
        f"<< {word_id_bits}) | word_id AS rank_{i}"
        for i in range(1, 2 * config.weighted_bands + 1)
    )
    return f"""
        SELECT word, word_id, df, uprn_df, {ranks}
        FROM (
            SELECT *, list_transform(
                range({2 * config.weighted_bands}), lambda seed:
                -ln(greatest(1e-15, hash({config.seed}, seed, 0, word)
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
    config: _WordMinHashConfig = _WORD_MINHASH_CONFIG
    priorities: str | None = None


def _cache_word_priorities(
    con: DuckDBPyConnection, sidecar: _WordMinHash, workspace: ExitStack
) -> _WordMinHash:
    """Rank the national dictionary once per match instead of once per batch."""
    name = f"__ukam_word_priorities_{_uid()}"
    workspace.callback(_drop_table_and_registered_aliases, con, name)
    words = f"({sidecar.words.sql_query()})"
    con.execute(
        f"CREATE TEMP TABLE {name} AS "
        + _word_minhash_priorities_sql(words, sidecar.word_id_bits, sidecar.config)
    ).fetchall()
    return replace(sidecar, priorities=name)


def _word_minhash_keys_sql(
    source: str, priorities: str, word_id_bits: int, config: _WordMinHashConfig
) -> str:
    word_id_mask = (1 << word_id_bits) - 1
    winners = ", ".join(
        f"(min(p.rank_{i}) & {word_id_mask})"
        for i in range(1, 2 * config.weighted_bands + 1)
    )
    return f"""
        WITH signatures AS (
            SELECT d.unique_id, [{winners}] AS signature,
                (min(struct_pack(
                    fallback := p.df < {config.rare_min_document_frequency},
                    frequency := CASE WHEN p.df >= {config.rare_min_document_frequency}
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
            CASE WHEN band = {config.weighted_bands} THEN rare::UBIGINT
                 ELSE (signature[2 * band + 1]::UBIGINT << {word_id_bits})
                      | signature[2 * band + 2]::UBIGINT END AS key
        FROM signatures, unnest(range({config.weighted_bands + 1})) AS b(band)
    """


@contextmanager
def _build_word_minhash(
    cleaned_addresses: DuckDBPyRelation,
    con: DuckDBPyConnection,
    *,
    aliases: int,
    chunk_size: int,
    native_storage: bool,
    config: _WordMinHashConfig = _WORD_MINHASH_CONFIG,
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
            con.sql(_word_minhash_priorities_sql(words_name, word_id_bits, config)),
            priorities,
        )
        cap_probe = config.maximum_posting_size + 1
        keys_name = f"__ukam_minhash_keys_{uid}"
        for batch in range(chunks):
            batch_source = (
                f"(FROM {source_sql} WHERE ukam_address_id BETWEEN "
                f"{batch * chunk_size + 1} AND {(batch + 1) * chunk_size})"
            )
            keys_sql = _word_minhash_keys_sql(
                batch_source, priorities, word_id_bits, config
            )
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
                    HAVING len(unique_ids) <= {config.maximum_posting_size}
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
            config.manifest
            | {
                "canonical_aliases": aliases,
                "word_id_bits": word_id_bits,
                "hash_fingerprint": _hash_fingerprint(con, config),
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
    config = sidecar.config
    bits = sidecar.word_id_bits
    mask = (1 << bits) - 1
    ranks = ", ".join(
        f"min(DISTINCT p.rank_{i}, 2) AS r{i}"
        for i in range(1, 2 * config.weighted_bands + 1)
    )
    probes = []
    for band in range(config.weighted_bands):
        a, b = f"r{2 * band + 1}", f"r{2 * band + 2}"
        for i, j in ((1, 1), (2, 1), (1, 2)):
            probes.append(
                f"SELECT q, variant, {band} AS band, "
                f"(({a}[{i}] & {mask})::UBIGINT << {bits}) "
                f"| ({b}[{j}] & {mask}) AS key FROM signatures"
            )
    probes.append(
        f"SELECT q, variant, {config.weighted_bands} AS band, "
        "rare::UBIGINT AS key FROM signatures"
    )
    source_sql = source.project(
        "ukam_address_id AS q, clean_full_address_tokens AS words"
    )
    canonical_sql = canonical.project(
        "ukam_address_id AS aid, unique_id::VARCHAR AS candidate, "
        "clean_full_address_tokens AS words"
    )
    if sidecar.priorities is None:
        dictionary = f"""dictionary AS MATERIALIZED (
            SELECT * FROM ({sidecar.words.sql_query()})
        ), priorities AS MATERIALIZED (
            {_word_minhash_priorities_sql("dictionary", bits, config)}
        )"""
    else:
        dictionary = (
            f"dictionary AS (FROM {sidecar.priorities}), "
            f"priorities AS (FROM {sidecar.priorities})"
        )
    return con.sql(f"""
        WITH {dictionary}, source AS MATERIALIZED (
            SELECT * FROM ({source_sql.sql_query()})
        ), query_words AS (
            SELECT DISTINCT q, unnest(words) AS word FROM source
        ), eligible_words AS (
            SELECT DISTINCT q.word, coalesce(d.uprn_df, 0) AS source_df
            FROM query_words q LEFT JOIN dictionary d USING (word)
            WHERE regexp_full_match(q.word, '[A-Z]{{{config.min_fuzzy_word_length},}}')
                AND coalesce(d.uprn_df, 0) <= {config.maximum_fuzzy_source_df}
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
            WHERE regexp_full_match(word, '[A-Z]{{{config.min_fuzzy_word_length - 1},}}')
                AND length(word) IN (
                    SELECT unnest(range(length(word)-1, length(word)+2))
                    FROM eligible_words
                )
        ), expansions AS (
            SELECT DISTINCT q.word, t.target, q.source_df, t.target_df
            FROM query_deletions q JOIN target_deletions t USING (deletion)
            WHERE damerau_levenshtein(q.word, t.target) = 1
                AND (q.source_df = 0 OR
                    t.target_df >= {config.minimum_target_frequency_ratio} * q.source_df)
        ), bounded_expansions AS (
            SELECT * FROM expansions
            QUALIFY row_number() OVER (
                PARTITION BY word ORDER BY target_df DESC, target
            ) <= {config.max_fuzzy_alternatives}
        ), corrected_variants AS (
            SELECT q.q, row_number() OVER (
                PARTITION BY q.q
                ORDER BY e.source_df, e.target_df DESC, e.word, e.target
            ) AS variant,
                list_transform(s.words,
                    lambda w: CASE WHEN w = e.word THEN e.target ELSE w END
                ) AS words,
                CASE WHEN e.source_df = 0 THEN {config.unknown_word_penalty}
                     ELSE {config.rare_word_penalty} END AS penalty
            FROM query_words q JOIN bounded_expansions e USING (word)
            JOIN source s ON q.q = s.q
            QUALIFY variant <= {config.maximum_fuzzy_variants_per_query}
        ), variants AS MATERIALIZED (
            SELECT q, 0::BIGINT AS variant, words, 0.0 AS penalty FROM source
            UNION ALL SELECT q, variant, words, penalty FROM corrected_variants
        ), signatures AS MATERIALIZED (
            SELECT d.q, d.variant, {ranks},
                (min(struct_pack(
                    fallback := p.df < {config.rare_min_document_frequency},
                    frequency := CASE WHEN p.df >= {config.rare_min_document_frequency}
                        THEN p.df ELSE -p.df END,
                    "position" := d.position, word := p.word, id := p.word_id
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
                AND len(p.unique_ids) <= {config.maximum_posting_size}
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
                        WHEN list_has_any(qnums, cnums)
                        THEN {config.numeric_agreement_bonus}
                        ELSE -{config.numeric_conflict_penalty} END
                    - penalty) AS retrieval_score
            FROM alias_overlap GROUP BY q, candidate
        ), shortlisted AS (
            SELECT q, alias_ids FROM scored
            WHERE retrieval_score >= {config.minimum_retrieval_score}
            QUALIFY row_number() OVER (
                PARTITION BY q ORDER BY retrieval_score DESC, candidate
            ) <= {config.max_new_uprns_per_query}
        )
        SELECT '{config.splink_match_key}'::VARCHAR AS match_key,
            'c_-__-' || unnest(alias_ids)::VARCHAR AS join_key_l,
            'm_-__-' || q::VARCHAR AS join_key_r
        FROM shortlisted
    """)
