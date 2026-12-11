from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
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
) -> Iterator[tuple[DuckDBPyRelation, DuckDBPyRelation, dict[str, int | str]]]:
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
                SELECT row_number() OVER (ORDER BY word)::UINTEGER AS word_id, word, df
                FROM (
                    SELECT word, count(*) AS df
                    FROM (SELECT unnest(list_distinct(words)) AS word FROM {source_sql})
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
        ranks = ", ".join(
            f"((row_number() OVER (ORDER BY races[{i}], word, word_id))::UBIGINT "
            f"<< {word_id_bits}) | word_id AS rank_{i}"
            for i in range(1, 2 * _WORD_MINHASH_BANDS + 1)
        )
        materialise(
            con.sql(f"""
                SELECT word, word_id, df, {ranks}
                FROM (
                    SELECT *, list_transform(
                        range({2 * _WORD_MINHASH_BANDS}), lambda seed:
                        -ln(greatest(1e-15, hash({_WORD_MINHASH_SEED}, seed, 0, word)
                            ::DOUBLE / 18446744073709551615.0))
                        / greatest(0.1, least(20.0, ln(({aliases} + 1.0) / (df + 1.0))))
                    ) AS races
                    FROM {words_name}
                )
            """),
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
            {
                "format_version": 1,
                "representation": "R07+R15",
                "canonical_aliases": aliases,
                "word_id_bits": word_id_bits,
                "hash": "duckdb_hash",
                "seed": _WORD_MINHASH_SEED,
                "weighted_bands": _WORD_MINHASH_BANDS,
                "rows_per_band": 2,
                "rare_band": _WORD_MINHASH_BANDS,
                "rare_min_document_frequency": _WORD_MINHASH_RELIABLE_DF,
                "maximum_posting_size": _WORD_MINHASH_CAP,
            },
        )
