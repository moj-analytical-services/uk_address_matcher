-- A leading number alone might be a street number.
SELECT property_id, alias_id, pc, address,
    regexp_extract(address, '^(?:UNIT )?([0-9]+[A-Z]?)(?: |$)', 1) AS leading_no,
    regexp_extract(address, '^(?:UNIT )?[0-9]+[A-Z]? ([A-Z0-9]+ [A-Z0-9]+)(?: |$)', 1)
        AS site,
    starts_with(address, 'UNIT ') AS explicit_unit,
    regexp_matches(address, '\b({sites})\b') AS named_site
FROM aliases
SEMI JOIN disputed_units USING (pc)
