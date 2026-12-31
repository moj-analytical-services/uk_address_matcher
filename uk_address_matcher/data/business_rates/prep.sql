WITH base AS (
  SELECT unique_id::varchar AS uid,classificationcode AS cls,
    parentuprn::varchar parent,upper(replace(postcode,' ','')) rpc,
    array_to_string(clean_full_address_tokens,' ') AS raw_alias
  FROM canonical
), normalized AS (
  SELECT *, left(rpc,-3) district, left(rpc,-2) sector,
     trim(regexp_replace(upper(raw_alias),'[^A-Z0-9]+',' ','g')) AS addr
  FROM base WHERE regexp_full_match(rpc,'[A-Z]{1,2}[0-9][A-Z0-9]?[0-9][A-Z]{2}')
)
SELECT DISTINCT *,string_split(addr,' ') y FROM normalized
