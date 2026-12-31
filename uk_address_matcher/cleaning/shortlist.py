"""Component comparisons on the actual cleaned alias selected by the matcher."""

from __future__ import annotations

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab


def _components_sql() -> str:
    units = vocab.alternation(
        [
            "business_sub_premises",
            "commercial_unit_markers",
            "shortlist_units",
            "flat_forms",
        ]
    )
    levels = vocab.alternation(["floor_prefixes", "shortlist_levels"])
    road = vocab.alternation("road_suffixes")
    direction = vocab.alternation("directions")
    position = vocab.alternation(["depth_positions", "lateral_positions"])
    asset = vocab.alternation("ancillary_assets")
    weak = vocab.alternation(
        [
            "directions",
            "floor_prefixes",
            "shortlist_levels",
            "business_sub_premises",
            "shortlist_units",
            "flat_forms",
            "depth_positions",
            "lateral_positions",
            "road_suffixes",
            "generic_premise_words",
            "commercial_weak_words",
            "shortlist_weak_terms",
        ]
    )
    return rf"""
        SELECT uid, pid, side,
            regexp_replace(txt, '\b(LGND|LOWER GROUND)\b','LOWERGROUND','g') AS address,
            regexp_extract_all(address, '[A-Z0-9]+') AS tokens,
            list_distinct(tokens) AS words,
            list_filter(words, lambda w: len(w)>=3 AND regexp_full_match(w,'[A-Z]+')
                AND NOT regexp_full_match(w,'{weak}')) AS names,
            regexp_extract_all(address,'\b[0-9]+[A-Z]?\b') AS numbers,
            regexp_extract_all(address,'\b[0-9]+-[0-9]+\b') AS ranges,
            regexp_extract_all(address,
                '\b(?:{units}) ([A-Z]?[0-9]+[A-Z]?|[A-Z])\b',1) AS units,
            regexp_extract_all(address,
                '\b(?:{units}) (?:[A-Z]?[0-9]+[A-Z]?|[A-Z])\b') AS typed_units,
            regexp_extract_all(address,
                '\b({levels}) (?:FLOORS?|FLRS?)\b',1)
                || regexp_extract_all(address,'\b(?:BASEMENT|MEZZANINE)\b') AS levels,
            regexp_extract_all(address,'\b(?:{position})\b') AS positions,
            regexp_extract_all(address,
                '\b({direction}) (?:{units}|WING|OFFICES?)\b',1)
                || regexp_extract_all(address,
                '\b(?:FLOOR|{units}|WING) ({direction})\b',1) AS orientations,
            regexp_extract_all(address,'\b[A-Z]+ (?:{road})\b') AS roads,
            regexp_matches(address, '\b(?:{asset})\b') AS asset
        FROM texts
    """


def _comparison_sql() -> str:
    fields = (
        "numbers",
        "units",
        "typed_units",
        "levels",
        "positions",
        "orientations",
        "roads",
    )
    evidence = ",\n".join(
        f"""CASE WHEN len(i.{key})=0 AND len(p.{key})=0 THEN 0
            WHEN len(i.{key})=0 THEN -1 WHEN len(p.{key})=0 THEN -2
            WHEN NOT list_has_all(i.{key},p.{key})
                AND NOT list_has_all(p.{key},i.{key}) THEN -3
            WHEN list_has_all(i.{key},p.{key}) AND list_has_all(p.{key},i.{key})
                THEN 2 ELSE 1 END AS {key}_agreement"""
        for key in fields
    )

    def spans(a: str, b: str) -> str:
        return f"""len(list_filter({a}.numbers, lambda token:
            len(list_filter({b}.ranges, lambda span: try_cast(token AS BIGINT)
                BETWEEN try_cast(split_part(span,'-',1) AS BIGINT)
                    AND try_cast(split_part(span,'-',2) AS BIGINT)))>0))>0"""

    return f"""
        SELECT i.uid,i.pid,{evidence},
            ({spans("i", "p")} OR {spans("p", "i")}) AS in_range,
            p.asset AND NOT i.asset AS extra_asset,
            i.asset AND NOT p.asset AS missing_asset,
            i.address=p.address AS exact_text,
            contains(' '||p.address||' ', ' '||i.address||' ') AS contains_query,
            contains(' '||i.address||' ', ' '||p.address||' ') AS contains_candidate,
            jaro_winkler_similarity(i.address,p.address) AS text_similarity,
            levenshtein(left(i.address,16),left(p.address,16)) AS first_distance,
            len(i.words) AS input_words, len(p.words) AS property_words,
            len(list_intersect(i.words,p.words)) AS shared_words,
            shared_words/nullif(input_words,0) AS input_coverage,
            shared_words/nullif(property_words,0) AS property_coverage,
            len(list_intersect(i.tokens[:3],p.tokens[:3])) AS early_overlap,
            i.numbers[1]=p.numbers[1] AS first_number,
            len(i.numbers) AS input_numbers,len(p.numbers) AS property_numbers,
            len(list_intersect(i.names,p.names)) AS common_names,
            len(i.names)-common_names AS missing_names,
            len(p.names)-common_names AS extra_names
        FROM parts i JOIN parts p USING(uid,pid)
        WHERE i.side=0 AND p.side=1
    """
