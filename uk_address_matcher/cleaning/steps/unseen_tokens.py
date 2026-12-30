from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation


# 20 occurrences in the prepared NGD corpus of 463,583,460 token occurrences.
_UNSEEN_TOKEN_REL_FREQ_CUTOFF = 20 / 463_583_460


_VOCABULARY_TOKENS_SQL = """
list_concat(clean_full_address_tokens,
    list_filter(regexp_extract_all(array_to_string(list_transform(
        clean_full_address_tokens, lambda t:
        CASE WHEN regexp_full_match(t, '[A-Z]') THEN t ELSE '#' END
    ), ''), '[A-Z]+'), lambda k: length(k) BETWEEN 3 AND 6)
)
"""


def _with_unseen_words(
    con: DuckDBPyConnection, messy: DuckDBPyRelation, vocabulary: DuckDBPyRelation | None
) -> DuckDBPyRelation:
    if vocabulary is None or "_unseen" in messy.columns:
        return messy
    raw_column = "original_address_concat"
    raw = raw_column if raw_column in messy.columns else "NULL"
    return con.sql(f"""
        WITH common_vocabulary AS (
            SELECT token
            FROM vocabulary
            WHERE rel_freq >= {_UNSEEN_TOKEN_REL_FREQ_CUTOFF}
        ), missing AS (
            SELECT ukam_address_id, struct_pack(
                keys := list(DISTINCT token), raw := any_value(raw)
            ) AS _unseen
            FROM (
                SELECT ukam_address_id, {raw}::VARCHAR AS raw,
                    unnest({_VOCABULARY_TOKENS_SQL}) AS token
                FROM messy
            )
            ANTI JOIN common_vocabulary USING (token)
            WHERE regexp_full_match(token, '[A-Z]{{3,}}')
            GROUP BY ukam_address_id
        )
        SELECT messy.*, _unseen FROM messy LEFT JOIN missing USING (ukam_address_id)
    """)
