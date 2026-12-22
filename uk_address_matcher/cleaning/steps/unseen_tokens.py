from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation


def _with_unseen_words(
    con: DuckDBPyConnection, messy: DuckDBPyRelation, vocabulary: DuckDBPyRelation
) -> DuckDBPyRelation:
    raw_column = "original_address_concat"
    raw = raw_column if raw_column in messy.columns else "NULL"
    return con.sql(f"""
        WITH missing AS (
            SELECT ukam_address_id, struct_pack(
                keys := list(DISTINCT token), raw := any_value(raw)
            ) AS _unseen
            FROM (
                SELECT ukam_address_id, {raw}::VARCHAR AS raw,
                    unnest(list_concat(clean_full_address_tokens,
                        list_filter(regexp_extract_all(array_to_string(list_transform(
                            clean_full_address_tokens, lambda t:
                            CASE WHEN regexp_full_match(t, '[A-Z]') THEN t ELSE '#' END
                        ), ''), '[A-Z]+'), lambda k: length(k) BETWEEN 3 AND 6)
                    )) AS token
                FROM messy
            )
            ANTI JOIN vocabulary USING (token)
            WHERE regexp_full_match(token, '[A-Z]{{3,}}')
            GROUP BY ukam_address_id
        )
        SELECT messy.*, _unseen FROM messy LEFT JOIN missing USING (ukam_address_id)
    """)
