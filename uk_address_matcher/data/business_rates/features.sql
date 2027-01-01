-- Votes are per UPRN, but every feature in a vote must come from one alias.
WITH records AS (
    SELECT source_id, NULL::VARCHAR AS uprn, postcode, address, organisation
    FROM requests
    UNION ALL
    SELECT NULL, uprn, postcode, address, NULL FROM eligible
), cleaned AS (
    SELECT source_id, uprn, address AS original, replace(upper(postcode),' ','') AS pc,
        trim(regexp_replace(replace(upper(address),'&',' AND '),'[^A-Z0-9]+',' ','g')) AS phrase,
        trim(regexp_replace(replace(upper(organisation),'&',' AND '),'[^A-Z0-9]+',' ','g')) AS org
    FROM records
), parsed AS (
    SELECT source_id, uprn, original, pc, left(pc,-2) AS sector,
        regexp_replace({expand_floors},'\b([A-Z])([0-9]+[A-Z]?)\b','\1 \2','g') AS address,
        regexp_extract_all(address,'[A-Z0-9]+') AS words,
        regexp_extract_all(address,'\b[0-9]+[A-Z]?\b') AS numbers,
        regexp_extract_all(address,'\b(?:{units}) (?:[A-Z] [0-9]+[A-Z]?|[A-Z]|[0-9]+[A-Z]?)\b') AS units,
        regexp_extract_all(address,'\b(?:{floors}) (?:FLOORS?|FLRS?)\b',0) AS levels,
        regexp_extract_all(address,'\b(?:{positions})\b') AS positions,
        regexp_extract_all(address,'\b(?:FLOOR|UNIT|ROOM) ({sides})\b',1) AS sides,
        regexp_extract_all(address,'\b(?:[0-9]+[A-Z]? )?[A-Z]+ (?:{roads})\b') AS streets,
        regexp_extract_all(address,'\b(?:{roles})\b') AS roles,
        regexp_extract_all(regexp_replace(if(uprn IS NULL,coalesce(org,''),phrase),
            '\b(?:LTD|LIMITED|PLC|LLP|THE|AND)\b','','g'),'[A-Z0-9]+') AS parts
    FROM cleaned
    WHERE regexp_full_match(pc,'[A-Z]{{1,2}}[0-9][A-Z0-9]?[0-9][A-Z]{{2}}')
)

    SELECT source_id, uprn, original, pc, sector, address, words, numbers, units,
        list_transform(levels,lambda t: split_part(t,' ',1)) AS floors, positions, sides,
        streets, roles, parts, array_to_string(parts,'') AS compact,
        list_filter(list_distinct(words),lambda t: len(t)>=3 AND regexp_full_match(t,'[A-Z]+')
            AND NOT regexp_full_match(t,'{weak}')) AS terms
    FROM parsed
