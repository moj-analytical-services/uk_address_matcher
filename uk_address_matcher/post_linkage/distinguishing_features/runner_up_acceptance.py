from __future__ import annotations

from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.pipelines import _classify_numericless

if TYPE_CHECKING:
    import duckdb


_BALANCED_NUMERICLESS_LEAD = 0.1
_DIRECTIONS = "NORTH|SOUTH|EAST|WEST|UPPER|LOWER|HIGHER"
_PLURAL_ROLES = "(STEADING|CABIN|CHALET|CARAVAN|STUDIO)S?"
_BOUNDARIES = {
    "balanced": (
        "IF(is_numericless, distinguishability + 0.06 * match_weight >= 0.75, "
        "match_weight + 2.5 * distinguishability >= 11.35)"
    ),
    "precision": "distinguishability >= GREATEST(0.0, 12.85 - 0.12 * match_weight)",
}


def _numericless_policy(
    profile: str, weight: float, lead: float | None
) -> dict[str, float | bool | None]:
    return {
        "minimum_match_weight": weight,
        "minimum_distinguishability": (
            max(lead or 0, _BALANCED_NUMERICLESS_LEAD) if profile == "balanced" else lead
        ),
        "premise_conflict_abstention": True,
    }


def _acceptance_conditions(
    profile: str, weight: float, lead: float | None
) -> list[tuple[str, str]]:
    conditions = [("minimum_match_weight", f"match_weight >= {weight}")]
    if lead is not None:
        conditions.append(
            (
                "minimum_distinguishability",
                f"distinguishability IS NULL OR distinguishability >= {lead}",
            )
        )
    if profile == "balanced" and (lead is None or lead < _BALANCED_NUMERICLESS_LEAD):
        conditions.append(
            (
                "minimum_numericless_distinguishability",
                "NOT is_numericless OR distinguishability IS NULL "
                f"OR distinguishability >= {_BALANCED_NUMERICLESS_LEAD}",
            )
        )
    conditions.append(
        (
            f"{profile}_acceptance_boundary",
            f"distinguishability IS NULL OR {_BOUNDARIES[profile]}",
        )
    )
    return conditions


def _acceptance_filter_sql(conditions: list[tuple[str, str]]) -> str:
    return " AND ".join(f"({condition})" for _, condition in conditions)


def _source_context(
    con: duckdb.DuckDBPyConnection, source: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    numericless = "FALSE"
    if "numeric_tokens" in source.columns:
        if "is_numericless" not in source.columns:
            source = _classify_numericless(con, source)
        numericless = "is_numericless"
    address = (
        "clean_full_address"
        if "clean_full_address" in source.columns
        else "NULL::VARCHAR"
    )
    return source.select(
        f"ukam_address_id, {address} AS clean_full_address, "
        f"postcode, {numericless} AS is_numericless"
    )


def _premise_features(side: str) -> str:
    words = f"{side}_words"
    return f"""
        {words}[:LEAST(6, COALESCE(LIST_POSITION(LIST_TRANSFORM(
            {words}, lambda word: REGEXP_FULL_MATCH(word,
                'AVENUE|CLOSE|COURT|CRESCENT|DRIVE|GARDENS|GREEN|GROVE|HILL|LANE|MEWS'
                '|PARADE|PLACE|ROAD|ROW|SQUARE|STREET|TERRACE|VIEW|WALK|WAY|WYND')
        ), TRUE) - 1, 6))] AS {side}_premise,
        LIST_DISTINCT(LIST_FILTER(LIST_TRANSFORM(
            {side}_premise[:5], lambda word: CASE
                WHEN word IN ('ANNEX', 'ANNEXE') THEN 'ANNEXE'
                WHEN word IN ('FFLAT', 'FLAT') THEN 'FLAT'
                WHEN REGEXP_FULL_MATCH(word, '{_PLURAL_ROLES}') THEN RTRIM(word, 'S')
                WHEN word = 'COTTAGE' THEN word
            END
        ), lambda role: role IS NOT NULL)) AS {side}_specific,
        LIST_FILTER({side}_specific, lambda role: role <> 'COTTAGE') AS {side}_types,
        IF(LEN({side}_specific) = 0 AND LIST_CONTAINS({side}_premise[:5], 'FARM'),
           ['FARM'], {side}_specific) AS {side}_roles,
        LIST_FILTER({side}_premise[:4], lambda word:
            REGEXP_FULL_MATCH(word, '{_DIRECTIONS}')) AS {side}_directions,
        LIST_FILTER({side}_premise, lambda word: NOT REGEXP_FULL_MATCH(word,
            'A|AN|AND|AT|BUILDING|COTTAGE|GREAT|HIGH|HOUSE|LITTLE|MAIN|NEW|OF|OLD|PROPERTY|THE|TO|UNIT|VIA'
            '|ANNEX|ANNEXE|FFLAT|FLAT|{_PLURAL_ROLES}|{_DIRECTIONS}'
        )) AS {side}_site
    """


def _premise_conflicts_sql() -> str:
    features = ", ".join(
        _premise_features(side) for side in ("source", "winner", "rival")
    )
    return f"""
        premise_inputs AS (
            SELECT winner.ukam_address_id_r,
                REGEXP_EXTRACT_ALL(UPPER(SPLIT_PART(winner.address_concat_r, ',', 1)),
                                   '[A-Z]+') AS source_prefix,
                IF(LEN(source_prefix) >= 2, source_prefix, REGEXP_EXTRACT_ALL(
                    UPPER(COALESCE(winner.clean_full_address_r, '')), '[A-Z]+')
                ) AS source_words,
                REGEXP_EXTRACT_ALL(UPPER(COALESCE(winner.clean_full_address_l, '')),
                                   '[A-Z]+') AS winner_words,
                REGEXP_EXTRACT_ALL(UPPER(COALESCE(rival.clean_full_address_l, '')),
                                   '[A-Z]+') AS rival_words
            FROM ordinary_winners AS winner
            JOIN shortlist AS rival
              ON rival.ukam_address_id_r = winner.ukam_address_id_r
             AND rival.unique_id_l <> winner.unique_id_l
            WHERE winner.is_numericless
              AND winner.source_key = winner.candidate_key
              AND winner.candidate_key = rival.candidate_key
        ),
        premise_features AS (
            SELECT ukam_address_id_r, {features},
                LIST_INTERSECT(LIST_INTERSECT(source_site, winner_site), rival_site)
                    AS shared_site,
                LIST_INTERSECT(source_directions, rival_directions)
                    AS supported_directions
            FROM premise_inputs
        ),
        premise_conflicts AS (
            SELECT DISTINCT ukam_address_id_r
            FROM premise_features
            WHERE LEN(shared_site) > 0 AND (
                (LEN(source_types) = 1 AND NOT LIST_HAS_ANY(winner_types, source_types)
                    AND LIST_HAS_ALL(rival_types, source_types))
                OR (LEN(source_roles) = 1 AND LEN(winner_roles) > 0
                    AND NOT LIST_HAS_ANY(winner_roles, source_roles)
                    AND LIST_HAS_ALL(rival_roles, source_roles)
                    AND LEN(LIST_FILTER(shared_site, lambda word:
                        word NOT IN ('FARM', 'WOOD', 'END', 'SIDE', 'HALL'))) > 0)
                OR LIST_HAS_ANY(winner_directions, FLATTEN(LIST_TRANSFORM(
                    supported_directions, lambda direction: CASE direction
                        WHEN 'NORTH' THEN ['SOUTH'] WHEN 'SOUTH' THEN ['NORTH']
                        WHEN 'EAST' THEN ['WEST'] WHEN 'WEST' THEN ['EAST']
                        WHEN 'UPPER' THEN ['LOWER'] WHEN 'HIGHER' THEN ['LOWER']
                        WHEN 'LOWER' THEN ['UPPER', 'HIGHER']
                    END
                )))
            )
        )
    """


def _accept_shortlist(
    con: duckdb.DuckDBPyConnection,
    shortlist: duckdb.DuckDBPyRelation,
    source: duckdb.DuckDBPyRelation,
    conditions: list[tuple[str, str]],
    *,
    third_contender_floor: float | None = None,
) -> duckdb.DuckDBPyRelation:
    ordinary_filter = _acceptance_filter_sql(conditions)
    lead_projection = ""
    raw_lead_projection = ""
    if third_contender_floor is not None:
        # The shortlist already ranks distinct UPRNs. Keep the public gap unadjusted.
        lead_projection = f""",
            best.distinguishability AS raw_distinguishability,
            MAX(best.match_weight) FILTER (best.candidate_rank = 3)
                OVER (PARTITION BY best.ukam_address_id_r) AS third_weight,
            CASE WHEN source.is_numericless AND best.candidate_rank = 1
                      AND third_weight >= {third_contender_floor}
                 THEN best.distinguishability - 0.5 * LOG2(
                     1 + POW(2, third_weight -
                         (best.match_weight - best.distinguishability))
                 )
                 ELSE best.distinguishability END AS distinguishability"""
        raw_lead_projection = (
            ", third_weight, raw_distinguishability) "
            "REPLACE (winner.raw_distinguishability AS distinguishability"
        )
    best_columns = "best.* EXCLUDE (distinguishability)" if lead_projection else "best.*"
    return con.sql(f"""
        WITH shortlist AS (
            SELECT {best_columns}, source.is_numericless, source.clean_full_address
                    AS clean_full_address_r,
                UPPER(REPLACE(NULLIF(source.postcode, ''), ' ', '')) AS source_key,
                UPPER(REPLACE(NULLIF(best.postcode_l, ''), ' ', '')) AS candidate_key
                {lead_projection}
            FROM ({shortlist.sql_query()}) AS best
            JOIN ({source.sql_query()}) AS source
              ON source.ukam_address_id = best.ukam_address_id_r
        ),
        ordinary_winners AS (
            SELECT * FROM shortlist
            WHERE candidate_rank = 1 AND unique_id_l IS NOT NULL AND {ordinary_filter}
        ),
        {_premise_conflicts_sql()}
        SELECT winner.* EXCLUDE (is_numericless, clean_full_address_r,
                                 source_key, candidate_key{raw_lead_projection})
        FROM ordinary_winners AS winner
        LEFT JOIN premise_conflicts AS conflict USING (ukam_address_id_r)
        WHERE conflict.ukam_address_id_r IS NULL
    """)
