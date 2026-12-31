-- Only known disagreement across every alias is a postcode conflict.
WITH sparse AS MATERIALIZED (
    SELECT s.*, i.unique_id_l AS property_id, i.candidate_rank, i.match_weight,
        i.match_confidence, upper(replace(i.postcode_r, ' ', '')) AS pc
    FROM issued i JOIN ({sparse_premises}) s ON i.ukam_address_id_r = s.input_id
    SEMI JOIN codes c ON c.unique_id = i.unique_id_r
    WHERE regexp_full_match(pc, '{postcode}')
), conflicts AS (
    SELECT s.input_id
    FROM sparse s JOIN aliases a USING (property_id)
    GROUP BY s.input_id
    HAVING bool_and(a.pc IS NOT NULL AND regexp_full_match(a.pc, '{postcode}')
                    AND a.pc <> s.pc)
), disputed_units AS MATERIALIZED (
    SELECT s.input_id, s.pc, s.unit_no, b.ukam_address_id_l AS leader
    FROM sparse s JOIN conflicts USING (input_id)
    JOIN shortlist b ON b.ukam_address_id_r = s.input_id AND b.candidate_rank = 1
    WHERE s.unit_no <> '' AND s.candidate_rank = 2 AND s.property_id <> b.unique_id_l
        AND b.match_weight > s.match_weight AND b.match_weight >= -3
), local_sites AS MATERIALIZED ({numbered_sites}),
numbered AS (
    SELECT *, count(DISTINCT leading_no) OVER site_group AS numbers,
        count(DISTINCT property_id) OVER site_group AS properties
    FROM local_sites WHERE leading_no <> ''
    WINDOW site_group AS (PARTITION BY pc, site)
), peers AS (
    SELECT n.pc, n.site, n.property_id, n.leading_no
    FROM numbered n SEMI JOIN sparse s
        ON s.pc = n.pc AND s.property_id = n.property_id AND s.unit_no = n.leading_no
        AND s.match_confidence >= 0.85
), supported AS (
    SELECT u.input_id, u.pc, u.unit_no, n.property_id
    FROM disputed_units u JOIN numbered n
        ON n.alias_id = u.leader AND n.pc = u.pc AND n.leading_no = u.unit_no
    WHERE n.explicit_unit OR (n.site <> '' AND n.numbers >= 3 AND n.properties >= 3 AND (
        n.named_site OR EXISTS (
            SELECT 1 FROM peers p WHERE p.pc = n.pc AND p.site = n.site
                AND p.property_id <> n.property_id AND p.leading_no <> n.leading_no
        )
    ))
), competing AS (
    -- Search the whole postcode, even for properties outside the shortlist.
    SELECT u.input_id
    FROM supported u JOIN local_sites n ON n.pc = u.pc AND n.property_id <> u.property_id
    WHERE list_contains(string_split(n.address, ' '), u.unit_no)
        OR EXISTS (
            SELECT 1 FROM unnest(string_split(n.address, ' ')) AS words(token)
            WHERE regexp_full_match(token, '[0-9]+-[0-9]+')
                AND try_cast(u.unit_no AS BIGINT) BETWEEN
                    try_cast(split_part(token, '-', 1) AS BIGINT)
                    AND try_cast(split_part(token, '-', 2) AS BIGINT)
        )
)
SELECT input_id, false AS rescore FROM sparse JOIN conflicts USING (input_id)
WHERE floor_only
UNION ALL
SELECT input_id, NOT EXISTS (SELECT 1 FROM competing c WHERE c.input_id = u.input_id)
    AS rescore
FROM supported u
