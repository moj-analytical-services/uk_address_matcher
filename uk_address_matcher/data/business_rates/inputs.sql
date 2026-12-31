WITH fields AS (
 SELECT *, trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
   regexp_replace(regexp_replace(regexp_replace(regexp_replace(
   original,'\bGRND\b','GROUND','g'),'\bBST\b','BASEMENT','g'),'\bWKS\b','WORKS','g'),
   '\bPK\b','PARK','g'),'\bBUS (PARK|ESTATE)\b','BUSINESS \1','g'),
   '\bHSE\b','HOUSE','g'),'\bPCT\b','PRIMARY CARE TRUST','g'),
   '\bPUBLIC (CONVENIENCES?|CONS)\b','PUBLIC TOILETS','g'),
   '\bHQ\b','HEADQUARTERS','g'),'[^A-Z0-9]+',' ','g')) AS phrase
 FROM requests
)

 SELECT *, regexp_replace(phrase,'\b([A-Z])([0-9]+[A-Z]?)\b','\1 \2','g') AS txt,
   string_split(txt,' ') x, regexp_extract_all(txt,'\b[0-9]+[A-Z]?\b') numbers,
   regexp_extract_all(regexp_replace(txt,'\b(RECREATION|CRICKET|FOOTBALL|SPORTS|BURIAL) GROUND\b','', 'g'),'\b({floors})\b') floors,
   regexp_extract(txt,'\b({units}) (?:[A-Z] [0-9]+[A-Z]?|[A-Z]|[0-9]+[A-Z]?)\b') unit_id,
   regexp_extract(txt,'\b(TOILETS|TENNIS|BOWLING|BOWLS|STABLES|EQUESTRIAN|SCOUTS?|GUIDES?|GOLF|CRICKET|RIFLE|STADIUM|CEMETERY|BURIAL|POLICE|SURGERY|CLINIC|SCHOOL|NURSERY|CAFE|RESTAURANT)\b') purpose
 FROM fields WHERE len(phrase)>4
