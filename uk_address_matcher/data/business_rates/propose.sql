-- Generate suggestions for review. Never assign the incumbent confidence to a proposal.
WITH requests AS (
 SELECT s.unique_id,upper(trim(s.vo)) vo,replace(upper(s.postcode),' ','') pc, left(pc,-3) district, left(pc,-2) sector,
   upper(s.original_short) original, a.answer current_id,a.match_confidence current_conf,
   a.alias AS current_alias, upper(coalesce(t.cls,'')) current_type,t.parent current_parent,
   b.answer fallback, b.match_confidence fallback_conf
 FROM src s JOIN decisions a USING(unique_id) LEFT JOIN backup b USING(unique_id)
 LEFT JOIN (SELECT uid, min(cls) AS cls, min(parent) AS parent
            FROM props GROUP BY uid
            HAVING count(DISTINCT cls) = 1 AND count(DISTINCT parent) <= 1) t ON t.uid=a.answer
 WHERE s.vo IS NOT NULL AND trim(s.vo)<>'' AND regexp_full_match(pc,'[A-Z]{{1,2}}[0-9][A-Z0-9]?[0-9][A-Z]{{2}}')
   AND (a.answer IS NULL OR a.match_confidence < 0.975)
   AND left(pc,-3) IN (SELECT district FROM props WHERE cls LIKE 'C%')
), inputs AS MATERIALIZED ({features}
), pairs AS (
 SELECT id, uprn,min(candidate_rank) rk FROM shortlist GROUP BY 1,2
), postcode_hits AS (
 SELECT i.unique_id,p.uid,p.rpc,p.cls,p.parent,p.addr,p.raw_alias,p.y
 FROM inputs i JOIN props p ON p.rpc=i.pc AND p.cls LIKE 'C%'
), nearby AS (
 SELECT i.unique_id,p.uid,p.rpc,p.cls,p.parent,p.addr,p.raw_alias,p.y
 FROM inputs i JOIN props p ON p.sector=i.sector AND p.cls LIKE 'C%' AND p.rpc<>i.pc
 WHERE i.current_id IS NULL AND (i.x && p.y)
), evidence AS (
 SELECT i.unique_id,p.uid,p.rpc,p.cls,p.parent,p.addr,p.raw_alias,p.y
 FROM inputs i JOIN (SELECT id,uprn FROM pairs UNION SELECT unique_id,fallback FROM inputs UNION SELECT unique_id,current_id FROM inputs) k
 ON k.id=i.unique_id JOIN props p ON p.uid=k.uprn
 WHERE p.district=i.district AND (p.sector<>i.sector OR p.cls NOT LIKE 'C%' OR (i.current_id IS NOT NULL AND p.rpc<>i.pc))
), candidates AS (
 SELECT * FROM postcode_hits UNION ALL SELECT * FROM nearby UNION ALL SELECT * FROM evidence
), details AS (
 SELECT i.*,p.* exclude(unique_id),p.rpc=i.pc same_pc,coalesce(p.uid=i.fallback,false) corroborated,
   k.rk,
   len(list_intersect(i.x,p.y)) common,
   len(list_filter(list_intersect(i.x,p.y),lambda w: len(w)>=4 AND
    NOT regexp_full_match(w,'ROAD|STREET|LANE|DRIVE|PARK|BUSINESS|ESTATE|UNIT|SUITE|FLOOR|FLOORS|OFFICE|OFFICES|PART|GROUND|FIRST|SECOND|THIRD|FOURTH|HOUSE|LIMITED|NORTH|EAST|SOUTH|WEST|REAR|FRONT|FARM|HIGH|CENTRE|BUILDING|AND|INDUSTRIAL|PREMISES|COURT'))) details_n,
   len(list_distinct(i.x)) total,
   list_has_all(p.y,i.numbers) numbers_ok,
   coalesce(contains(' '||p.addr||' ',' '||i.txt||' '),false) phrase_match,
   i.unit_id<>'' AND contains(' '||p.addr||' ',' '||i.unit_id||' ') unit_match,
   len(i.floors)>0 AND (contains(p.addr,i.floors[1]||' FLOOR') OR (i.floors[1]='BASEMENT' AND list_contains(p.y,'BASEMENT'))) floor_match,
   coalesce(p.uid=i.current_id,false) is_current,
   ({use}) AS typed,
   CASE
        WHEN i.purpose IN ('BOWLS','BOWLING') THEN regexp_matches(p.addr,'\b(BOWLS|BOWLING)\b')
        WHEN i.purpose IN ('SCOUT','SCOUTS','GUIDE','GUIDES') THEN regexp_matches(p.addr,'\b'||rtrim(i.purpose,'S')||'S?\b')
        WHEN i.purpose='BURIAL' THEN regexp_matches(p.addr,'\b(BURIAL|CEMETERY)\b')
        ELSE i.purpose<>'' AND list_contains(p.y,i.purpose) END use_match
 FROM inputs i JOIN candidates p USING(unique_id)
 LEFT JOIN pairs k ON k.id=i.unique_id AND k.uprn=p.uid
), support AS (
 SELECT *,
    same_pc AND cls LIKE 'C%' AND phrase_match AND total>=3 AND (details_n>0 OR len(numbers)>0) phrase_ok,
    same_pc AND typed AND (common>=2 OR use_match OR (common>=1 AND details_n>=1))
       AND numbers_ok type_ok,
    same_pc AND cls LIKE 'C%' AND common>=3 AND details_n>=1 AND numbers_ok
       AND common>=total-1 AND (unit_id='' OR unit_match) AND (len(floors)=0 OR floor_match) tokens_ok
 FROM details
), counted AS (
 SELECT *,bool_or(is_current AND typed) over w chosen_type,
   bool_or(is_current AND same_pc) over w chosen_local,
   count(distinct uid) FILTER (type_ok) over w n_type,
   count(distinct uid) FILTER (phrase_ok) over w np,
   count(distinct uid) FILTER (phrase_ok AND cls LIKE 'CR%') over w n_retail
 FROM support WINDOW w AS (partition by unique_id)
)
-- A vote is per UPRN, never per alias. Require a unique winner within an evidence tier.
, signals AS (
 SELECT *,left(rpc,-2)=sector in_sector,
   regexp_extract_all(addr,'\b({floors})\b') other_floors,
   regexp_extract_all(addr,'\b({units}) (?:[A-Z] [0-9]+[A-Z]?|[A-Z]|[0-9]+[A-Z]?)\b') other_units,
   regexp_matches(txt,'\b({positions})\b') directional,
   regexp_extract(txt,'\b(?:FLOOR|UNIT|ROOM) ({positions})\b',1) src_position,
   regexp_extract(addr,'\b(?:FLOOR|UNIT|ROOM) ({positions})\b',1) dst_position,
   regexp_matches(addr,'\b[0-9]+M FROM\b|\bGRID REFERENCE\b') offset_address,
   regexp_extract(original,'^(?:UNITS?|SUITES?|ROOMS?|BLOCKS?)? *([A-Z]?[0-9]+[A-Z]?|[A-Z]) *(?:&|AND |-) *(?:UNITS? |SUITES? |ROOMS? |BLOCKS? )?([A-Z]?[0-9]+[A-Z]?|[A-Z])\b',
      ['first_part','next_part']) AS components,
   regexp_replace(original,'^(?:[0-9]+ (?:CAR )?(?:PARKING )?SPACES? |(?:CAR )?PARKING SPACES? [0-9]+(?:-[0-9]+)? (?:AT )?)','') parking_core,
   regexp_replace(txt,'^(?:UNITS? [0-9]+ (?:AND )?[0-9]+ |OFFICE [0-9]+ )','') building,
   regexp_extract(txt,'UNITS? ([0-9]+) (?:AND )?([0-9]+) ([A-Z]{{2,}} [A-Z]{{2,}})',['start_unit','end_unit','site_words']) span,
   regexp_extract(txt,'((?:{floors}) FLOOR (?:FRONT|REAR|NORTH|SOUTH|EAST|WEST) [A-Z]{{3,}} [A-Z]{{3,}})') AS floor_position,

   contains(' '||addr||' ',' '||regexp_replace(txt,'^THE ','')||' ') whole,
   contains(' '||addr||' ',' '||array_to_string(x[:2],' ')||' ') head2,

   regexp_matches(addr,'\b(REAR|BASEMENT|FLAT|MAISONETTE|ACCOMMODATION|ANNEXE)\b') secondary,
   len(list_filter(list_distinct(x),lambda w: len(w)>3 and not list_contains(y,w) and not regexp_full_match(w,'SUITE|FLOOR|FLOORS|PART|EAST|WEST|NORTH|SOUTH|FRONT|REAR|GROUND|FIRST|SECOND|THIRD|FOURTH|OFFICE|OFFICES|UNITS|BUILDING'))) missed_name
 FROM counted
), flags AS (
 SELECT *,
   (len(floors)=0 OR floor_match OR len(other_floors)=0) AS floor_safe,
   (unit_id='' OR unit_match) AS unit_safe,
   (cls LIKE 'C%' AND numbers_ok AND unit_safe AND floor_safe) text_safe,
   (type_ok AND len(floors)=0 AND vo NOT IN ('CH1','CH2') AND unit_safe
      AND common>=2 AND (purpose='' OR use_match OR (rk=1 AND common>=3) OR vo IN ('MH','MH1'))
      AND (vo<>'LC3' OR use_match OR common>=3 OR regexp_matches(txt,'\b(ROAD|LANE|HALL|CENTRE)\b'))
   ) AS local_use,
   typed AND use_match AND numbers_ok AND in_sector AND common>=2 AND purpose IN
     ('RIFLE','BOWLING','BOWLS','TENNIS','CRICKET','TOILETS','GOLF','POLICE','GUIDE','GUIDES','SCOUT','SCOUTS')
     AND (details_n>=1 OR common>=3) AND (purpose NOT IN ('SCOUT','SCOUTS','GUIDE','GUIDES') OR common>=3) AS activity,
   in_sector AND text_safe AND total>=3 AND details_n>0 AND (same_pc OR total>=4)
       AND whole AND (same_pc OR common>=4 AND (corroborated OR typed OR rk IS NOT NULL OR regexp_matches(txt,'\b(HOUSE|COURT|LODGE|WORKS|MILL|HALL|FARM)\b'))) AS named,
   in_sector AND text_safe AND floor_match AND common>=4 AND details_n>=1 AND
      len(list_distinct(other_floors))=1 AND (same_pc OR missed_name=0) AND
      (len(floors)=1 OR (len(floors)=2 AND contains(txt,'AND'))) AS floor_ok,
   tokens_ok AND NOT (unit_match AND regexp_matches(addr,'\b(REAR|FRONT)\b') AND NOT directional)
      AND (details_n>1 OR rk=1 OR corroborated)
      AND (NOT vo IN ('CH1','CH2') OR head2)
      AND NOT (unit_match AND len(other_units)>1)
      AND (len(floors)=0 OR len(list_distinct(other_floors))<=1) AS covered,
   same_pc AND text_safe AND common>=4 AND details_n>=2 AND total-common<=4
     AND (use_match OR common>=6) AND len(floors)=0 AND unit_id=''
      AND NOT starts_with(txt,'R O ') AND NOT regexp_matches(txt,'^([0-9]|UNITS )') AS site,
   corroborated AND (rk=1 OR phrase_match) AND text_safe AND common>=2 AND
     (same_pc OR floor_match OR phrase_match OR use_match) AND
     (len(other_units)=0 OR unit_match OR phrase_match) AND
     (len(floors)=0 OR floor_match OR len(other_floors)=0)
     AND (details_n>=1 OR phrase_match) AS dual,
   corroborated AND cls LIKE 'R%' AND floor_safe AND numbers_ok AND unit_id=''
      AND (fallback_conf>=0.90 OR (vo IN ('CH1','CH2') AND phrase_match)
         OR (same_pc AND common>=4 AND phrase_match) OR (same_pc AND details_n>=2 AND starts_with(addr,array_to_string(x[-4:],' '))))
      AND (vo IN ('CH1','CH2') AND (head2 OR common>=total-2)
         OR regexp_matches(txt,'\b(SHOWFLAT|ADJ|ADJACENT|COTTAGE|STABLES|MANOR)\b')
         OR (phrase_match AND common>=4 AND starts_with(addr,txt) AND NOT regexp_matches(txt,'^[0-9]'))
         OR (len(numbers)>0 AND NOT regexp_matches(txt,'^[0-9]|\b(PARKING|SPACES|UNITS)\b') AND details_n>=2))
      AND (common>=3 OR (len(numbers)>0 AND common>=2)) AS host
 FROM signals WHERE NOT offset_address
    AND NOT (regexp_matches(txt,'\b(LEFT|RIGHT) HAND SIDE\b') AND NOT contains(addr,regexp_extract(txt,'\b(LEFT|RIGHT) HAND SIDE\b'))
             AND NOT (unit_match AND floor_match))
    AND NOT (regexp_matches(txt,'\bCAR WASH\b') AND NOT contains(addr,'CAR WASH'))
    AND NOT (regexp_matches(txt,'\b(CONTAINER|CONTAINERS)\b') AND NOT regexp_matches(addr,'\b(CONTAINER|CONTAINERS)\b'))
    AND NOT (regexp_matches(txt,'\bLEFT HAND SIDE\b') AND regexp_matches(addr,'\bRIGHT HAND SIDE\b'))
    AND NOT (regexp_matches(txt,'\bRIGHT HAND SIDE\b') AND regexp_matches(addr,'\bLEFT HAND SIDE\b'))
    AND (src_position='' OR dst_position='' OR src_position=dst_position)
    AND NOT (list_contains(x,'FRONT') AND list_contains(y,'REAR') AND NOT list_contains(y,'FRONT'))
    AND NOT (list_contains(x,'REAR') AND list_contains(y,'FRONT') AND NOT list_contains(y,'REAR'))
    AND NOT (vo IN ('CP','CP1') AND regexp_matches(txt,'\b(?:CAR|PARKING) SPACES? [0-9]')
        AND regexp_matches(addr,'\b(?:OFFICES?|SUITES?|ROOMS?) [0-9]') AND NOT list_contains(y,'PARKING'))
), options AS (
 SELECT *, components.first_part AS first_part, components.next_part AS next_part, CASE
   -- An existing assignment needs independent evidence before replacement.
   WHEN current_id IS NOT NULL AND NOT is_current AND NOT chosen_type AND local_use
     AND (use_match OR n_type=1 AND (rk IS NOT NULL OR (parent=current_parent AND parent IS NOT NULL)))
     AND common>=3 AND (use_match OR NOT contains(' '||current_alias||' ',' '||txt||' ') OR phrase_match)
     AND (chosen_local OR use_match) THEN 10
   WHEN current_id IS NOT NULL AND current_conf < 0.9 AND NOT is_current AND typed AND same_pc AND rk=1
     AND common>=3 AND numbers_ok AND unit_safe AND floor_safe AND NOT chosen_local AND n_type=1 THEN 11
   WHEN current_id IS NOT NULL AND current_conf < 0.9 AND NOT is_current AND same_pc
     AND host AND phrase_match AND NOT contains(' '||current_alias||' ',' '||txt||' ') AND starts_with(addr||' ',txt||' ') AND total>=4 AND NOT secondary AND
       (fallback_conf>=.9 OR fallback_conf IS NULL) THEN 12
   WHEN current_id IS NOT NULL AND NOT is_current AND corroborated
     AND fallback_conf IS NULL AND phrase_match AND starts_with(addr||' ',txt||' ') AND total>=4 AND same_pc
     AND NOT secondary AND NOT contains(' '||current_alias||' ',' '||txt||' ') THEN 12
   WHEN current_id IS NOT NULL AND current_conf < 0.9 AND NOT is_current AND vo='LX' AND current_type LIKE 'CI%'
     AND cls='CN03' AND same_pc AND phrase_match AND total>=4 AND regexp_matches(addr,'\b(STABLES|LIVERY|EQUESTRIAN)\b') THEN 13
   WHEN current_id IS NOT NULL AND current_conf < 0.90 AND NOT is_current AND same_pc
     AND starts_with(txt,'UNITS ') AND building<>txt AND len(string_split(building,' '))>=4
     AND starts_with(building,'THE ') AND contains(' '||addr||' ',' '||building||' ')
     AND NOT contains(' '||current_alias||' ',' '||building||' ') THEN 14
   -- Composite assessments are proposed for review only, even when the two passes agree.
   WHEN current_id IS NOT NULL AND current_conf<0.95 AND NOT is_current AND same_pc
     AND NOT starts_with(txt,'BLOCKS ') AND first_part<>'' AND first_part<>next_part AND total>=4 AND details_n>0 AND rk IS NOT NULL
     AND list_contains(y,first_part) AND NOT list_contains(y,next_part)
     AND regexp_matches(current_alias,'\b'||next_part||'\b') AND NOT regexp_matches(current_alias,'\b'||first_part||'\b')
     AND (corroborated OR first_part=regexp_extract(next_part,'^([0-9]+)[A-Z]$',1)
          OR regexp_matches(original,'^(UNIT|SUITE) [A-Z] ')) THEN 15
   WHEN current_id IS NOT NULL THEN NULL
   -- The remaining rules can only fill blanks.
   WHEN local_use THEN 1
   WHEN same_pc AND len(floors)=2 AND floor_match AND rk=1 AND numbers_ok AND len(numbers)>0
      AND regexp_matches(txt,'\bFLOORS? (FRONT|REAR)\b')
      AND contains(addr,floors[1]||' FLOOR '||regexp_extract(txt,'\bFLOORS? (FRONT|REAR)\b',1)) THEN 22
   WHEN same_pc AND unit_match AND floor_match AND len(list_distinct(other_floors))=1 AND common>=6
      AND contains(addr,unit_id||' PART '||floors[1]||' FLOOR') AND contains(txt,'PART '||floors[1]||' FLOOR') THEN 20
   WHEN corroborated AND same_pc AND phrase_match AND cls LIKE 'CR%' AND vo='CS' AND n_retail=1 AND rk=2 THEN 21
   WHEN named AND (same_pc OR np=0) AND NOT (secondary AND NOT regexp_matches(txt,'\b(FLAT|REAR|BASEMENT|ANNEXE)\b')) THEN 2
   WHEN activity THEN 3
   WHEN covered AND NOT (secondary AND NOT regexp_matches(txt,'\b(FLAT|REAR|BASEMENT|ANNEXE)\b')) THEN 4
   WHEN floor_ok THEN 5
   WHEN dual AND vo NOT IN ('CA','CP','MT1','MTX','NX','IX')
       AND (vo<>'CP1' OR NOT regexp_matches(addr,'\b(OFFICE|ROOM|SUITE|UNIT)\b'))
       AND (len(other_units)=0 OR unit_match AND floor_match) THEN 6
   WHEN site THEN 7
   WHEN host THEN 8
   WHEN same_pc AND vo='CP1' AND rk=1 AND parking_core<>original AND
       regexp_matches(parking_core,'^(?:UNIT )?[0-9]+[A-Z]? [A-Z]{{2,}} [A-Z]{{2,}}') AND
       contains(' '||addr||' ',' '||array_to_string(string_split(parking_core,' ')[:3],' ')||' ') THEN 9
   WHEN rk=1 AND same_pc AND span.start_unit<>'' AND
       contains(' '||addr||' ',' UNIT '||span.start_unit||' AND '||span.end_unit||' '||span.site_words||' ') THEN 16
   WHEN (in_sector OR rk=1) AND (numbers_ok OR starts_with(txt,'OFFICE ') OR vo='CP1') AND floor_position<>'' AND (rk IS NOT NULL OR same_pc) AND
       contains(' '||addr||' ',' '||floor_position||' ') THEN 17
   WHEN same_pc AND rk=1 AND common>=3 AND details_n>=2
        AND numbers_ok AND regexp_matches(txt,'^(ADVERTISING RIGHT|STORAGE LAND|STORE ON LAND)\b') THEN 18
   WHEN same_pc AND vo IN ('CO','IFO') AND cls LIKE 'CI%' AND common>=3 AND details_n>=2 AND
      len(numbers)=0 AND len(other_units)=0 AND contains(txt,'BUILDING') AND contains(addr,'OFFICES') THEN 19
 END tier
 FROM flags
), priorities AS (
 -- Prefer explicit unit and retail evidence over generic text containment.
 SELECT *, CASE tier WHEN 20 THEN 1.5 WHEN 21 THEN 1.6 ELSE tier END AS priority FROM options
), grouped AS (
 SELECT *, min(priority) over w best
 FROM priorities WINDOW w AS (partition by unique_id)
), winners AS (
 SELECT *,count(distinct uid) over(partition by unique_id) winners FROM grouped WHERE priority=best
)
SELECT unique_id, uid AS proposed, raw_alias AS proposed_alias, cls AS proposed_class, tier,
   CASE WHEN tier IN (1,3,10,11,13) THEN 'use'
        WHEN tier IN (2,4,7,14,19,21) THEN 'premise'
        WHEN tier IN (5,16,17,20,22) THEN 'floor_or_unit'
        WHEN tier IN (8,12) THEN 'full_address'
        WHEN tier IN (9,18) THEN 'host'
        WHEN tier=15 THEN 'multi_property'
        ELSE 'two_pass' END AS evidence,
   CASE WHEN tier IN (9,18) OR vo IN ('CP','CP1','MT1','MTX','CA','FE','IX','NX') OR regexp_matches(txt,'\b(EV CHARGING|TRANSMITTER|CONTAINER)\b') THEN 'ancillary'
        WHEN tier IN (15,16,14) OR len(floors)>1 THEN 'multi_property'
        WHEN cls NOT LIKE 'C%' THEN 'non_commercial'
        ELSE 'standard' END AS review_group,
   same_pc AS postcode_agrees, corroborated, rk AS shortlist_rank, common, total, typed,
   phrase_match, floor_match, unit_match
FROM winners WHERE winners=1
QUALIFY row_number() over(partition by unique_id order by phrase_match desc, common desc,len(addr),raw_alias,cls,rpc)=1
