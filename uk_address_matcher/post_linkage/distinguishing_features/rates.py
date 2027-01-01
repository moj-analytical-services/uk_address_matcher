"""Experimental contextual evidence for business-rates assessments."""

from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.commercial import (
    _commercial_reference,
    _numbered_sites_sql,
    _rates_sql,
    _sparse_premises_sql,
)

if TYPE_CHECKING:
    import duckdb


def _rates_evidence(
    con: duckdb.DuckDBPyConnection,
    scored: duckdb.DuckDBPyRelation,
    shortlist: duckdb.DuckDBPyRelation,
    canonical: duckdb.DuckDBPyRelation,
    codes: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Compare only eligible property pairs. The input key maps to a VO use code."""
    if "classificationcode" not in canonical.columns:
        return scored.project(
            "input_id, original_rank AS favoured, NULL::VARCHAR AS reason"
        ).filter("false")
    parent = "c.parentuprn" if "parentuprn" in canonical.columns else "NULL::VARCHAR"
    positions = vocab.alternation(["commercial_positions", "depth_positions"])
    markers = vocab.alternation("business_sub_premises")
    identifier = rf"\b({markers}|SHOP|ROOM) +([A-Z]|[A-Z]?[0-9]+[A-Z]?)\b"
    multiple = rf"{identifier} *(?:[-/&,]|AND |TO ) *[A-Z0-9]{{1,4}}\b"
    generic = vocab.alternation(
        ["generic_premise_words", "weak_site_words", "road_suffixes"]
    )
    ancillary = r"\b(CAR PARK|PARKING|CONTAINER|MAST|ADVERTISING|AD RIGHT|ADJACENT|R/O)\b"
    return con.sql(rf"""
        WITH rates AS (
            SELECT unique_id, CASE WHEN count(*) = 1 THEN upper(trim(min(vo)))
                ELSE error('Duplicate business-rates input key') END AS code
            FROM ({codes.sql_query()}) GROUP BY unique_id
        ),
        candidates AS MATERIALIZED (
            SELECT b.ukam_address_id_r AS input_id, b.candidate_rank AS original_rank,
                b.unique_id_l::VARCHAR AS uprn,
                nullif(nullif(trim({parent}::VARCHAR), ''), '0') AS parent,
                upper(trim(c.classificationcode)) AS cls, r.code,
                left(replace(b.postcode_r, ' ', ''), -3) AS district,
                upper(b.address_concat_r) AS src, upper(b.clean_full_address_l) AS addr,
                s.rival_count, s.input_id IS NULL AS bypassed
            FROM ({shortlist.sql_query()}) b
            JOIN rates r ON b.unique_id_r = r.unique_id
            JOIN ({canonical.sql_query()}) c ON b.ukam_address_id_l = c.ukam_address_id
            LEFT JOIN ({scored.sql_query()}) s
                ON s.input_id = b.ukam_address_id_r AND s.original_rank = b.candidate_rank
            WHERE b.candidate_rank <= 2 AND b.postcode_l = b.postcode_r
                AND len(replace(b.postcode_r, ' ', '')) > 3
                AND r.code <> ''
                AND NOT starts_with(upper(trim(c.classificationcode)), 'PP')
                AND (s.input_id IS NULL OR (s.allowed AND s.weight >= -3))
        ),
        -- Each unchallenged first-pass leader casts one vote outside its district.
        anchors AS (
            SELECT code, uprn, min(district) AS district, min(cls) AS cls
            FROM candidates
            WHERE bypassed AND original_rank = 1 AND cls LIKE 'C%'
            GROUP BY code, uprn
            HAVING count(DISTINCT district) = 1 AND count(DISTINCT cls) = 1
        ),
        votes AS (
            SELECT code, district, cls, count(*) AS n FROM anchors GROUP BY ALL
        ),
        cross_district AS (
            SELECT d.code, d.district, v.cls[:4] AS detail, v.cls[:2] AS sector,
                sum(v.n) OVER (PARTITION BY d.code, d.district, detail) AS details,
                sum(v.n) OVER (PARTITION BY d.code, d.district, sector) AS sectors,
                sum(v.n) OVER (PARTITION BY d.code, d.district) AS total
            FROM (SELECT DISTINCT code, district FROM candidates WHERE NOT bypassed) d
            JOIN votes v ON v.code = d.code AND v.district <> d.district
        ),
        preferences AS (
            SELECT code, district,
                max(detail) FILTER (details >= 0.65 * total) AS preferred_detail,
                max(sector) FILTER (sectors >= 0.65 * total) AS preferred_sector
            FROM cross_district WHERE total >= 10 GROUP BY code, district
        ),
        shared_sites AS (
            SELECT a.input_id, a.original_rank AS favoured, 'shared' AS reason,
                list_intersect(regexp_extract_all(a.src, '[A-Z]{{4,}}'),
                               regexp_extract_all(a.addr, '[A-Z]{{4,}}')) AS shared_words
            FROM candidates a
            JOIN ({scored.sql_query()}) s USING (input_id, original_rank)
            JOIN preferences p USING (code, district)
            WHERE a.original_rank = 1 AND a.cls LIKE 'C%' AND s.rival_count > 0
                AND s.support >= 0.95
                AND s.selection_score > 0 AND s.selection_score < 0.5
                AND NOT regexp_matches(a.src, '{ancillary}')
                AND NOT regexp_matches(a.src, '{multiple}')
                AND NOT regexp_matches(a.src, '\b({positions})\b')
                AND NOT EXISTS (
                    SELECT 1 FROM candidates b
                    WHERE a.input_id = b.input_id AND b.original_rank = 2
                )
                AND (NOT regexp_matches(a.addr, '{identifier}')
                    OR list_has_all(regexp_extract_all(a.src, '{identifier}'),
                                    regexp_extract_all(a.addr, '{identifier}')))
                AND len(shared_words) >= 2
                AND len(list_filter(shared_words,
                    lambda word: NOT regexp_full_match(word, '{generic}'))) > 0
        ),
        paired AS (
            SELECT a.input_id, a.original_rank, a.rival_count, a.src, a.addr,
                b.addr AS other_addr, a.cls, b.cls AS other_cls,
                a.parent = b.uprn OR b.parent = a.uprn AS direct,
                CASE WHEN a.cls[:2] <> b.cls[:2] THEN p.preferred_sector
                     WHEN a.cls[:4] <> b.cls[:4] THEN p.preferred_detail END AS wanted,
                list_distinct(regexp_extract_all(a.src, '{identifier}')) AS units,
                list_distinct(regexp_extract_all(a.addr, '{identifier}')) AS own_units,
                list_distinct(regexp_extract_all(b.addr, '{identifier}')) AS other_units,
                regexp_extract_all(a.src, '[A-Z0-9]+')[:6] AS tokens,
                regexp_extract_all(a.addr, '[A-Z0-9]+') AS own_words,
                regexp_extract_all(b.addr, '[A-Z0-9]+') AS other_words
            FROM candidates a JOIN candidates b
                ON a.input_id = b.input_id AND a.original_rank <> b.original_rank
            LEFT JOIN preferences p ON p.code = a.code AND p.district = a.district
            WHERE NOT a.bypassed AND NOT b.bypassed AND a.cls LIKE 'C%'
                AND NOT regexp_matches(a.src, '{multiple}')
        ),
        evidence AS (
            SELECT input_id, original_rank,
                CASE
                    WHEN len(units) > 0 THEN
                        CASE WHEN len(units) = 1 AND list_contains(own_units, units[1])
                            AND NOT list_contains(other_units, units[1])
                            AND list_contains(list_transform(other_units,
                                lambda x: split_part(x, ' ', 1)),
                                split_part(units[1], ' ', 1))
                            AND NOT regexp_matches(addr, '{multiple}')
                            AND NOT regexp_matches(other_addr, '{multiple}')
                        THEN 'unit' END
                    WHEN other_cls LIKE 'R%' THEN 'commercial'
                    WHEN direct AND other_cls LIKE 'C%' AND wanted IS NOT NULL
                        THEN IF(starts_with(cls, wanted), 'use', NULL)
                    WHEN direct AND other_cls LIKE 'C%' AND rival_count = 0
                        AND regexp_extract_all(src, '[0-9]+[A-Z]?')
                            = regexp_extract_all(addr, '[0-9]+[A-Z]?')
                        AND len(list_filter(list_intersect(tokens, own_words[:6]),
                            lambda x: len(x) >= 4 AND NOT list_contains(other_words, x)
                                AND NOT regexp_full_match(x, '{generic}'))) > 0
                        AND len(list_filter(list_intersect(tokens, other_words[:6]),
                            lambda x: len(x) >= 4
                                AND NOT list_contains(own_words, x))) = 0
                        THEN 'name'
                END AS reason
            FROM paired
        )
        SELECT input_id, original_rank AS favoured, reason
        FROM evidence WHERE reason IS NOT NULL
        QUALIFY count(*) OVER (PARTITION BY input_id) = 1
        UNION ALL SELECT input_id, favoured, reason FROM shared_sites
    """)


def _rates_scores(
    con: duckdb.DuckDBPyConnection,
    scored: duckdb.DuckDBPyRelation,
    evidence: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Soften competition at shared sites or apply one paired preference."""
    return con.sql(f"""
        WITH paired AS (
            SELECT s.*, CASE
                WHEN e.reason = 'shared' AND s.original_rank = e.favoured
                    THEN least(32.0, sqrt((s.support / greatest(1 - s.support, 1e-6))
                        * ((1 - s.selection_score) / nullif(s.selection_score, 0))))
                WHEN e.reason = 'shared' THEN 1.0
                ELSE IF(s.original_rank = e.favoured, 4.0, 0.25)
                END AS factor,
                e.favoured
            FROM ({scored.sql_query()}) s
            LEFT JOIN ({evidence.sql_query()}) e USING (input_id)
        )
        SELECT * EXCLUDE (factor, favoured) REPLACE (
            IF(favoured IS NULL OR selection_score NOT BETWEEN 0 AND 1, selection_score,
               selection_score * factor / (1 - selection_score + selection_score * factor)
            ) AS selection_score
        )
        FROM paired
    """)


def _rates_postcode_review(
    con: duckdb.DuckDBPyConnection,
    issued: duckdb.DuckDBPyRelation,
    shortlist: duckdb.DuckDBPyRelation,
    canonical: duckdb.DuckDBPyRelation,
    source: duckdb.DuckDBPyRelation,
    codes: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """Mark sparse reports for withdrawal or a fresh comparison of the same pair."""
    if "classificationcode" in canonical.columns:
        canonical = _commercial_reference(canonical)
    review = _rates_sql("postcode_review").format(
        sparse_premises=_sparse_premises_sql(),
        numbered_sites=_numbered_sites_sql(),
        postcode=r"(?:[A-Z]{1,2}[0-9][A-Z0-9]?|GIR)[0-9][A-Z]{2}",
    )
    return con.sql(f"""
        WITH issued AS MATERIALIZED ({issued.sql_query()}),
        source AS ({source.sql_query()}),
        shortlist AS ({shortlist.sql_query()}),
        codes AS ({codes.sql_query()}),
        aliases AS (
            SELECT unique_id AS property_id, ukam_address_id AS alias_id,
                upper(replace(postcode, ' ', '')) AS pc, clean_full_address AS address
            FROM ({canonical.sql_query()})
        ),
        review AS ({review})
        SELECT i.*, r.rescore FROM issued i
        LEFT JOIN review r ON r.input_id = i.ukam_address_id_r
    """)
