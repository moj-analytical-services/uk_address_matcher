"""Experimental business rates proposals after contextual competition."""

from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.commercial import (
    _commercial_reference,
    _rates_features,
    _rates_sql,
)
from uk_address_matcher.post_linkage.distinguishing_features.commercial_anchor import (
    _commercial_candidates,
    _commercial_proposals,
)

if TYPE_CHECKING:
    import duckdb


def _properties_sql(reference: duckdb.DuckDBPyRelation) -> str:
    aliases = _commercial_reference(reference)
    parent = "parentuprn" if "parentuprn" in aliases.columns else "NULL::VARCHAR"
    prep = _rates_sql("prep")
    return f"""
        WITH canonical AS (
            SELECT unique_id, classificationcode, {parent} AS parentuprn,
                   postcode, clean_full_address_tokens
            FROM ({aliases.sql_query()})
        ) SELECT * FROM ({prep})
    """


def _pass_sql(rows: duckdb.DuckDBPyRelation) -> str:
    """A pass supplies one decision per input, including unmatched rows."""
    return f"""
        SELECT unique_id, answer::VARCHAR AS answer, alias, match_confidence,
               match_reason::VARCHAR AS match_reason
        FROM ({rows.sql_query()})
        QUALIFY CASE WHEN count(*) OVER (PARTITION BY unique_id) = 1 THEN true
                     ELSE error('Duplicate business-rates decision key') END
    """


def _rates_decisions(
    con: duckdb.DuckDBPyConnection,
    *,
    inputs: duckdb.DuckDBPyRelation,
    reference: duckdb.DuckDBPyRelation,
    expanded: duckdb.DuckDBPyRelation,
    original: duckdb.DuckDBPyRelation,
    full_pass: duckdb.DuckDBPyRelation,
    premises: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Compare independent short, full and explicit sub-premise passes.

    The deterministic premise pass can be sparse. Preserve an unmatched row
    for each input even if a rejected property was its only candidate.
    """
    return con.sql(f"""
        WITH props AS MATERIALIZED ({_properties_sql(reference)}),
        src AS (
            SELECT unique_id, original_short, raw_short, postcode
            FROM ({inputs.sql_query()})
            QUALIFY CASE WHEN count(*) OVER (PARTITION BY unique_id) = 1 THEN true
                         ELSE error('Duplicate business-rates input key') END
        ),
        trial AS ({_pass_sql(expanded)}),
        unexpanded AS ({_pass_sql(original)}),
        backup AS ({_pass_sql(full_pass)}),
        phrases AS ({_pass_sql(premises)}),
        protected AS ({_rates_sql("select_pass")})
        SELECT * FROM ({_rates_sql("check_premise")})
    """)


def _rates_recovery(
    con: duckdb.DuckDBPyConnection,
    *,
    inputs: duckdb.DuckDBPyRelation,
    reference: duckdb.DuckDBPyRelation,
    selected: duckdb.DuckDBPyRelation,
    full_pass: duckdb.DuckDBPyRelation,
    pairs: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Suggest at most one UPRN per rates input. Leave native confidence untouched.

    Takes normalised rates inputs, canonical aliases, prior decisions, the longer
    address pass and the original commercial shortlist. Missing proposals mean
    keep the existing decision. Callers opt in separately to any acceptance rule.
    """
    query = _rates_sql("propose").format(
        features=_rates_features(),
        use=_rates_sql("use"),
        floors=vocab.alternation("floor_prefixes"),
        positions=vocab.alternation(["commercial_positions", "depth_positions"]),
        units=vocab.alternation("commercial_unit_markers"),
    )
    return con.sql(f"""
        WITH props AS MATERIALIZED ({_properties_sql(reference)}),
        src AS (
            SELECT unique_id, vo, postcode, original_short FROM ({inputs.sql_query()})
            QUALIFY count(*) OVER (PARTITION BY unique_id) = 1
        ), decisions AS (
            SELECT unique_id, answer, alias, match_confidence
            FROM ({selected.sql_query()})
        ), backup AS (
            SELECT unique_id, answer, match_confidence FROM ({full_pass.sql_query()})
        ), shortlist AS (
            SELECT id, uprn, candidate_rank FROM ({pairs.sql_query()})
            WHERE candidate_rank BETWEEN 1 AND 2
        )
        SELECT * FROM ({query})
    """)


def _rates_review(
    con: duckdb.DuckDBPyConnection,
    *,
    inputs: duckdb.DuckDBPyRelation,
    reference: duckdb.DuckDBPyRelation,
    selected: duckdb.DuckDBPyRelation,
    full_pass: duckdb.DuckDBPyRelation,
    pairs: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Review use-code evidence first, then independent address and firm evidence.

    The input relation may also supply address_concat and organisation.

    Return changes only. The original prediction and its confidence stay together.
    """
    rates = _rates_recovery(
        con,
        inputs=inputs,
        reference=reference,
        selected=selected,
        full_pass=full_pass,
        pairs=pairs,
    )
    addresses = inputs
    if "address_concat" not in inputs.columns:
        addresses = inputs.project("*, original_short AS address_concat")
    candidates = _commercial_candidates(con, inputs=addresses, reference=reference)
    anchors = _commercial_proposals(
        con,
        candidates=candidates,
        selected=selected,
        reference=reference,
    )
    return con.sql(f"""
        WITH proposals AS MATERIALIZED ({rates.sql_query()}), suggestions AS (
            SELECT unique_id::VARCHAR AS id, proposed, proposed_alias, evidence,
                   review_group FROM proposals
            UNION ALL
            SELECT source_id, uprn, matched_alias, evidence, action
            FROM ({anchors.sql_query()}) a
            ANTI JOIN proposals r ON a.source_id=r.unique_id::VARCHAR
        )
        SELECT s.unique_id, s.answer, s.match_confidence, p.proposed,
               p.proposed_alias, p.evidence, p.review_group
        FROM ({selected.sql_query()}) s
        JOIN suggestions p ON p.id=s.unique_id::VARCHAR
    """)
