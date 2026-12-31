-- A separate retrieval pass. Keep the original text for verification.
WITH records AS (
    SELECT unique_id, upper(trim(regexp_replace(original_short, '\s+', ' ', 'g'))) AS src,
           postcode, vo, original_short AS raw_short
    FROM source_rows
), fields AS (
    SELECT *, regexp_split_to_array(src,' +') AS words
    FROM records
), deduplicated AS (
    SELECT *, list_max(list_filter(range(1,least(13,len(words)//2 + 1)),
            lambda n: words[:n] = words[n+1:2*n])) AS repeated,
           array_to_string(words[coalesce(repeated,0)+1:],' ') AS head
    FROM fields
), expanded AS (
    SELECT *, regexp_replace(regexp_replace(regexp_replace(regexp_replace(
        regexp_replace(regexp_replace({head},'\bFLRS?\b','FLOOR','g'),
        '\bRMS? *([0-9])','ROOM \1','g'),'\bPUBLIC CONVENIENCES\b','PUBLIC TOILETS','g'),
        '\bPT\b','PART','g'),'\bRHS\b','RIGHT HAND SIDE','g'),
        '\bLHS\b','LEFT HAND SIDE','g') AS expanded_head
    FROM deduplicated
)
SELECT unique_id,postcode,vo,raw_short,lower(regexp_replace(
    regexp_replace(expanded_head,
      '\b(GROUND|FIRST|SECOND|THIRD|FOURTH)(?: FLOOR)? *(?:\(PART\))? *(?:&|AND) (?:PART )?(GROUND|FIRST|SECOND|THIRD|FOURTH) FLOORS?\b',
      '\1 AND \2 FLOORS','g'),' +',' ','g')) AS original_short
FROM expanded
