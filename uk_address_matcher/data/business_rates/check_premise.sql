-- Check the non-normalised and full passes against the actual premises requested.
WITH candidates AS (
    SELECT s.unique_id, upper(s.original_short) AS src, upper(s.raw_short) AS raw_src,
        regexp_extract(src, '\bUNIT [A-Z0-9]+ [A-Z]{2,} [A-Z]{2,}.*$') AS requested,
        replace(s.postcode,' ','') AS pc,
        d.answer,d.alias,d.match_confidence,d.match_reason
    FROM src s LEFT JOIN protected d USING(unique_id)
), alternatives AS (
    SELECT unique_id, answer, alias, match_confidence,match_reason, 1 AS ord FROM unexpanded
    UNION ALL
    SELECT unique_id, answer, alias, match_confidence,match_reason, 2 AS ord FROM backup
), unique_units AS (
    SELECT i.unique_id,min(r.uid) AS uprn
    FROM candidates i JOIN props r ON r.district=left(i.pc,-3)
    WHERE i.requested<>'' AND r.cls LIKE 'C%'
        AND contains(' '||r.raw_alias||' ',
                     ' '||i.requested||' ')
    GROUP BY i.unique_id HAVING count(DISTINCT r.uid)=1
), supported AS (
    SELECT i.unique_id,x.answer,x.match_reason,x.match_confidence,x.alias,x.ord
    FROM candidates i JOIN alternatives x USING(unique_id)
    LEFT JOIN unique_units k ON k.unique_id=i.unique_id
    LEFT JOIN backup b ON b.unique_id=i.unique_id
    WHERE x.answer IS DISTINCT FROM i.answer
      AND EXISTS (SELECT 1 FROM props r WHERE r.uid=x.answer AND x.alias=r.raw_alias AND r.cls LIKE 'C%'
      AND (
        (i.answer IS NULL AND x.ord=1 AND i.src=i.raw_src AND b.answer=x.answer)
        OR (x.answer=k.uprn AND NOT regexp_matches(i.requested,'\b(AND|TO|PART)\b|[/&-]')
            AND contains(' '||x.alias||' ',' '||i.requested||' ')
            AND NOT contains(' '||coalesce(i.alias,'')||' ',' '||i.requested||' ')
            AND (i.answer IS NULL OR x.match_confidence>=0.90)
            AND (r.rpc=i.pc
                 OR (x.match_confidence>=0.90 AND r.district=left(i.pc,-3))))
      ))
), preferred AS (
    SELECT unique_id,answer,match_reason,match_confidence,alias FROM (
        SELECT * FROM supported
        UNION ALL SELECT unique_id,answer,match_reason,match_confidence,alias,3 FROM candidates
    ) QUALIFY row_number() OVER (PARTITION BY unique_id ORDER BY ord)=1
), checked AS (
    SELECT p.*, (regexp_matches(i.src,'^[0-9]+ (CAR )?PARKING SPACES? [0-9]+[A-Z]? ')
        AND split_part(i.src,' ',1)=split_part(p.alias,' ',1)
        AND regexp_replace(i.src,'^[0-9]+ (CAR )?PARKING SPACES? ','')<>p.alias
        AND regexp_extract_all(i.src,'[0-9]+[A-Z]?')[2]<>split_part(p.alias,' ',1)
        AND NOT regexp_matches(p.alias,'PARKING|CAR PARK'))
        OR regexp_full_match(i.src,'[0-9]+[A-Z]? [A-Z ]+')
        AND regexp_full_match(p.alias,'[A-Z ]*[0-9]+[A-Z]? [A-Z ]+')
        AND regexp_extract(i.src,'[0-9]+') <> regexp_extract(p.alias,'[0-9]+')
        AND starts_with(regexp_replace(p.alias,'^[A-Z ]*[0-9]+[A-Z]? +',''),
            split_part(i.src,' ',2)||' '||split_part(i.src,' ',3)) AS conflict
    FROM preferred p JOIN candidates i USING(unique_id)
)
SELECT unique_id,IF(conflict,NULL,answer) answer,
       IF(conflict,NULL,match_reason) match_reason, IF(conflict,NULL,match_confidence) match_confidence,
       IF(conflict,NULL,alias) AS alias FROM checked
