-- Preserve competitors in the short-address run. Evaluate sub-premise evidence
-- separately, then apply the chosen policy on whole records.
WITH alternatives AS (
    SELECT unique_id,answer,match_reason::varchar AS match_reason,
           match_confidence,alias,3 AS priority FROM trial
    UNION ALL
    SELECT unique_id,answer,match_reason::varchar,match_confidence,alias,0
        FROM phrases WHERE starts_with(match_reason,'rates_premise')
    UNION ALL
    SELECT b.unique_id,b.answer,b.match_reason::varchar,b.match_confidence,b.alias,
        IF(regexp_matches(upper(s.original_short),'^FLAT [A-Z0-9]+ ')
            AND regexp_matches(upper(b.alias),'^FLAT [A-Z0-9]+ '),1,4)
        FROM backup b JOIN src s ON s.unique_id=b.unique_id
        WHERE starts_with(b.match_reason,'exact') OR starts_with(b.match_reason,'peeled_address')
    UNION ALL
    SELECT u.unique_id,u.answer,u.match_reason::varchar,u.match_confidence,u.alias,2
        FROM unexpanded u JOIN backup b ON b.unique_id=u.unique_id AND b.answer=u.answer
        JOIN trial t ON t.unique_id=u.unique_id
        WHERE u.match_confidence>=0.90 AND (t.answer IS NULL OR t.match_confidence<0.90)
)
SELECT unique_id,answer,match_reason,match_confidence,alias
FROM alternatives
WHERE answer IS NOT NULL AND answer IN (SELECT uid FROM props)
QUALIFY row_number() OVER (PARTITION BY unique_id ORDER BY priority)=1
