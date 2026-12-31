SELECT ukam_address_id AS input_id,
    regexp_extract(clean_full_address, '^UNIT ([0-9]+[A-Z]?)$', 1) AS unit_no,
    regexp_matches(clean_full_address, '\b({markers})\b')
        AND regexp_full_match(clean_full_address, '({descriptors})([ -]+({descriptors}))*')
        AS floor_only
FROM source
WHERE floor_only OR unit_no <> ''
