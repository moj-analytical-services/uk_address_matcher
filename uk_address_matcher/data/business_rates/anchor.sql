WITH postings AS (
    SELECT sector, uprn, original, pc, token, count(DISTINCT uprn)
        OVER (PARTITION BY sector,token) AS frequency
    FROM (
        SELECT sector, uprn, original, pc, unnest(terms) AS token FROM features
        WHERE uprn IS NOT NULL
    )
), queries AS (
    SELECT source_id,sector,unnest(terms) AS token FROM features WHERE source_id IS NOT NULL
), shared AS (
    SELECT q.source_id, p.uprn, p.original,p.pc, min(p.frequency) AS rarest
    FROM queries q JOIN postings p USING (sector,token)
    GROUP BY q.source_id,p.uprn,p.original,p.pc
), evidence AS (
    SELECT i.source_id, p.uprn, p.original AS matched_alias,
        i.pc=p.pc AS same_postcode, s.rarest,
        len(list_intersect(i.terms,p.terms)) AS shared_terms,
        len(list_intersect(i.words,p.words)) AS common,
        len(list_distinct(i.words)) AS total,
        len(i.numbers)>0 AS numbered,
        len(i.units)>0 AS explicit_unit,
        list_has_all(p.words,i.numbers) AND list_has_all(p.units,i.units)
            AND list_has_all(p.floors,i.floors) AND list_has_all(p.positions,i.positions)
            AND list_has_all(p.sides,i.sides)
            AND (len(i.units)=0 OR list_has_all(i.units,p.units))
            AND (len(i.floors)=0 OR list_has_all(i.floors,p.floors))
            AND (len(i.positions)=0 OR list_has_all(i.positions,p.positions)) AS compatible,
        len(p.units)>0 AND len(i.units)=0 AND len(i.numbers)=0
          OR len(p.positions)>0 AND len(i.positions)=0
          OR NOT list_has_all(i.roles,p.roles) AS extra_detail,
        len(i.streets)>0 AS has_street,
        len(i.streets)>0 AND len(list_filter(i.streets,
            lambda street: NOT contains(' '||p.address||' ',' '||street||' ')))=0 AS street_match,
        contains(' '||p.address||' ',' '||i.address||' ') AS phrase_match,
        ends_with(' '||i.address,' '||p.address) AND i.address<>p.address
            AND list_has_all(p.roles,i.roles) AND len(p.words)>=3 AS contained_suffix,
        CASE WHEN len(i.compact)>=5 AND starts_with(p.compact,i.compact)
            AND len(list_filter(list_intersect(i.terms,p.terms),
                lambda w: NOT list_contains(i.parts,w)))>0
            THEN list_contains(list_transform(range(1,len(p.parts)+1),
                lambda j: array_to_string(p.parts[:j],'')),i.compact)
            ELSE false END AS organisation_match,
        list_filter(i.parts,lambda word: len(word)>=4) AS organisation_terms,
        regexp_matches(i.address,'\b(?:PARKING|CAR PARK|CAR SPACES?|ADJ|ADJACENT|TRANSMITTER|MAST|CONTAINERS?|ADVERTISING|BAYS?|LAND|PLOTS?|SPACES?)\b') AS ancillary
    FROM shared s
    JOIN features i ON i.source_id=s.source_id
    JOIN features p ON p.uprn=s.uprn AND p.original=s.original AND p.pc=s.pc
), supported AS (
    SELECT *, CASE
        WHEN organisation_match AND common>=3 AND (numbered OR street_match OR explicit_unit) AND
            (same_postcode OR common>=4 AND common>=total-2) THEN 1
        WHEN NOT extra_detail AND common=total AND total>=3
            AND (phrase_match OR street_match AND rarest=1)
            AND (same_postcode OR rarest=1 OR numbered AND street_match AND total>=4) THEN 2
        WHEN same_postcode AND NOT extra_detail AND rarest=1 AND shared_terms>=2 AND common>=3
            AND common>=total-1 AND street_match THEN 3
        WHEN same_postcode AND NOT extra_detail AND contained_suffix
            AND street_match AND (numbered OR rarest=1) THEN 4
    END AS priority
    FROM evidence WHERE compatible AND NOT ancillary AND (NOT has_street OR street_match)
), best AS (
    SELECT *,min(priority) OVER (PARTITION BY source_id) AS best_priority FROM supported
), winners AS (
    SELECT *, count(DISTINCT uprn) OVER (PARTITION BY source_id) AS n_winners
    FROM best WHERE priority=best_priority
)
SELECT source_id, uprn, matched_alias,
    CASE priority WHEN 1 THEN 'organisation' WHEN 2 THEN 'address' WHEN 3 THEN 'distinctive' ELSE 'reverse' END AS evidence,
    same_postcode, rarest, shared_terms, common, total, numbered, explicit_unit, street_match, phrase_match,
    CASE WHEN priority=1 THEN organisation_terms END AS organisation_terms
FROM winners WHERE n_winners=1
QUALIFY row_number() OVER(PARTITION BY source_id ORDER BY same_postcode DESC,common DESC,
    shared_terms DESC,phrase_match DESC,street_match DESC,len(matched_alias),matched_alias)=1
