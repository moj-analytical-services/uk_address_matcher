"""Opt-in, source-independent commercial candidate evidence."""

from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.commercial import (
    _commercial_features_sql,
    _commercial_reference,
    _rates_sql,
)

if TYPE_CHECKING:
    import duckdb


def _commercial_candidates(
    con: duckdb.DuckDBPyConnection,
    *,
    inputs: duckdb.DuckDBPyRelation,
    reference: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Find one supported commercial UPRN or abstain for each source ID.

    Inputs contain unique_id, address_concat, postcode and optionally organisation.
    Use normalised UK addresses. Class and postcode come from the prepared reference.
    Duplicate source IDs are ineligible. Multiple spellings of one property are one
    vote. The result is evidence, never a confidence estimate.
    """
    org = "organisation::VARCHAR" if "organisation" in inputs.columns else "NULL::VARCHAR"
    query = _rates_sql("anchor")
    aliases = _commercial_reference(reference)
    return con.sql(f"""
        WITH requests AS (
            SELECT unique_id::VARCHAR AS source_id, address_concat AS address,
                   postcode, {org} AS organisation
            FROM ({inputs.sql_query()})
            WHERE unique_id IS NOT NULL
            QUALIFY count(*) OVER (PARTITION BY unique_id)=1
        ), eligible AS (
            SELECT DISTINCT unique_id::VARCHAR AS uprn, postcode,
                array_to_string(clean_full_address_tokens,' ') AS address
            FROM ({aliases.sql_query()})
            WHERE classificationcode LIKE 'C%'
        ), features AS MATERIALIZED ({_commercial_features_sql()})
        SELECT * FROM ({query})
    """)


def _commercial_proposals(
    con: duckdb.DuckDBPyConnection,
    *,
    candidates: duckdb.DuckDBPyRelation,
    selected: duckdb.DuckDBPyRelation,
    reference: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Offer a review queue, keeping the incumbent confidence on its original UPRN.

    Selected has unique_id, answer, alias and match_confidence. Set confidence
    to NULL on deterministic decisions and on any unscored earlier proposals.
    A reference without parentuprn cannot trigger the direct-link rule.
    supported_fill marks a same-postcode unit or numbered street for review.
    """
    parent = "parentuprn" if "parentuprn" in reference.columns else "NULL"
    return con.sql(f"""
        WITH hierarchy AS (
            SELECT DISTINCT unique_id::VARCHAR AS uid,
                   nullif(nullif(trim({parent}::VARCHAR),''),'0') AS parent
            FROM ({reference.sql_query()})
            WHERE {parent} IS NOT NULL
        ), links AS (
            SELECT uid, parent AS relative FROM hierarchy
            UNION SELECT parent, uid FROM hierarchy
        ), decisions AS (
            SELECT unique_id::VARCHAR AS source_id, answer::VARCHAR AS incumbent,
                   match_confidence AS confidence, alias AS incumbent_alias
            FROM ({selected.sql_query()})
            QUALIFY count(*) OVER (PARTITION BY unique_id)=1
        ), changed AS (
            SELECT c.*, d.incumbent, d.confidence, d.incumbent_alias,
                   h.uid IS NOT NULL AS direct_link
            FROM ({candidates.sql_query()}) c JOIN decisions d USING (source_id)
            LEFT JOIN links h ON h.uid=c.uprn AND h.relative=d.incumbent
            WHERE c.uprn IS DISTINCT FROM d.incumbent
        )
        SELECT source_id, uprn, matched_alias, evidence, same_postcode, rarest,
               shared_terms, common, total, street_match, numbered, explicit_unit,
               incumbent IS NULL AND same_postcode AND evidence<>'reverse'
                   AND (explicit_unit OR numbered AND street_match) AS supported_fill,
               CASE WHEN incumbent IS NULL THEN 'fill'
                    WHEN direct_link THEN 'direct_link'
                    ELSE 'replace' END AS action
        FROM changed
        WHERE incumbent IS NULL OR (
            evidence='organisation' AND confidence<0.975
            AND (confidence<0.90 OR direct_link AND numbered)
            AND street_match AND common>=4 AND common>=total-2
            AND incumbent_alias IS NOT NULL AND len(organisation_terms)>0
            AND NOT list_has_any(
                regexp_extract_all(upper(incumbent_alias),'[A-Z0-9]+'),organisation_terms
            )
        )
    """)
