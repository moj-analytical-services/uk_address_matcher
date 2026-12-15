-- No promotion. Preserve one proposal per balanced-eligible case.
WITH scored AS (
    SELECT c.id, c.emitted, c.weight, s.support,
        CASE WHEN c.emitted IS NULL THEN 'no balanced decision'
             WHEN c.weight IS NULL OR NOT isfinite(c.weight) OR c.weight < -3 THEN 'below reporting floor'
             WHEN s.support IS NULL OR NOT isfinite(s.support) OR s.support NOT BETWEEN 0 AND 1 THEN 'missing or invalid score'
             ELSE 'scored' END AS status
    FROM cases c LEFT JOIN ukam_scores s USING (id)
)
SELECT *,
    CASE WHEN status='scored' AND support >= 0.30 THEN emitted END AS balanced_uprn,
    CASE WHEN status='scored' AND weight >= 8 AND support >= 0.90 THEN emitted END AS precision_uprn
FROM scored
