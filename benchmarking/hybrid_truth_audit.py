"""Isolated truth-key diagnostics; never used to generate live blocked pairs."""

from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _CHANNELS,
    _TEXT,
    _band_keys_sql,
    _h32,
    _prefix_probes_sql,
    _shortlist_sql,
)

if TYPE_CHECKING:
    import duckdb

    from uk_address_matcher.cleaning.steps.hybrid_blocking import _HybridSidecar


def _truth_audit(
    con: duckdb.DuckDBPyConnection,
    source: duckdb.DuckDBPyRelation,
    national: duckdb.DuckDBPyRelation,
    active: duckdb.DuckDBPyRelation,
    word: duckdb.DuckDBPyRelation,
    final: duckdb.DuckDBPyRelation,
    sidecar: _HybridSidecar,
) -> duckdb.DuckDBPyRelation:
    queries = source.project(
        f"ukam_address_id::BIGINT AS id, ukam_label::VARCHAR AS label, {_TEXT} AS t, "
        "regexp_extract(t, '[0-9]+') AS digits"
    )
    active_aliases = active.project(
        "ukam_address_id AS aid, unique_id AS u, unique_id::VARCHAR AS label, "
        f"{_TEXT} AS t, regexp_extract(t, '[0-9]+') AS digits"
    )
    national_aliases = national.project(
        "ukam_address_id AS id, unique_id AS u, unique_id::VARCHAR AS label, "
        f"{_TEXT} AS t"
    )
    weights = sidecar.priorities_sql
    config = sidecar.config
    probes, canonical_keys, retained = [], [], []
    for channel in _CHANNELS:
        if channel == "prefix":
            prefix = _h32(f"left(t, {config.prefix_length})")
            probes_sql = _prefix_probes_sql("misses", config)
            truth_sql = (
                f"SELECT id, {prefix} AS k FROM true_aliases "
                f"WHERE len(t) >= {config.prefix_length}"
            )
            postings = sidecar.prefix
            if postings is None:
                raise ValueError("The H32 truth audit requires the prefix index.")
        else:
            probes_sql = _band_keys_sql("misses", weights, query=True, config=config)
            truth_sql = _band_keys_sql(
                "true_aliases", weights, query=False, config=config
            )
            postings = sidecar.bands
        probes.append(f"SELECT '{channel}' AS channel, id, k FROM ({probes_sql})")
        canonical_keys.append(f"""
            SELECT DISTINCT '{channel}' AS channel, k, label, u
            FROM ({truth_sql}) JOIN true_aliases USING (id)
        """)
        retained.append(f"""
            SELECT '{channel}' AS channel, unnest(ks) AS k, ids
            FROM ({postings.sql_query()})
        """)

    def true_pairs(pairs: duckdb.DuckDBPyRelation) -> str:
        return f"""
            SELECT DISTINCT s.id
            FROM ({pairs.sql_query()}) b JOIN queries s
                ON s.id = try_cast(split_part(join_key_r, '-__-', 2) AS BIGINT)
            JOIN eligible a
                ON a.aid = try_cast(split_part(join_key_l, '-__-', 2) AS BIGINT)
                AND s.label = a.label
        """

    return con.sql(f"""
        WITH queries AS MATERIALIZED (FROM ({queries.sql_query()})),
        eligible AS MATERIALIZED (
            FROM ({active_aliases.sql_query()}) SEMI JOIN queries USING (label)
        ), misses AS MATERIALIZED (
            FROM queries ANTI JOIN ({true_pairs(word)}) USING (id)
        ), true_aliases AS MATERIALIZED (
            FROM ({national_aliases.sql_query()}) SEMI JOIN misses USING (label)
        ), probes AS MATERIALIZED ({" UNION ALL ".join(probes)}),
        shared AS MATERIALIZED (
            SELECT DISTINCT m.id, p.channel, p.k, c.u
            FROM probes p JOIN misses m USING (id)
            JOIN ({" UNION ALL ".join(canonical_keys)}) c USING (channel, k, label)
        ), found AS (
            SELECT DISTINCT id, u FROM shared s
            JOIN ({" UNION ALL ".join(retained)}) r USING (channel, k)
            WHERE list_contains(r.ids, s.u)
        ), eligible_hit AS (
            SELECT DISTINCT id AS q, u FROM found SEMI JOIN eligible USING (u)
        ), qualified AS ({_shortlist_sql("eligible_hit", "misses", "eligible", config)}),
        passed AS ({true_pairs(final)})
        SELECT id AS q,
            CASE WHEN id NOT IN (SELECT id FROM probes) THEN 'no_usable_probe'
                 WHEN id NOT IN (SELECT id FROM shared) THEN 'no_shared_true_key'
                 WHEN id NOT IN (SELECT id FROM found) THEN 'shared_keys_over_cap'
                 WHEN id NOT IN (SELECT q FROM eligible_hit) THEN 'property_ineligible'
                 WHEN id NOT IN (SELECT q FROM qualified) THEN 'below_score_floor'
                 WHEN id NOT IN (SELECT id FROM passed) THEN 'displaced_at_rank_one'
                 ELSE 'passed_to_splink' END AS outcome
        FROM misses
    """)
