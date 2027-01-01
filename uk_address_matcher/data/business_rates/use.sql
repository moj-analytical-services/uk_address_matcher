-- UK business rates use codes supply supporting evidence only.
CASE WHEN i.vo='CG' THEN p.cls='CR05'
        WHEN i.vo IN ('CG1','CG3W') THEN p.cls='CI03GA'
        WHEN i.vo='CL' THEN p.cls='CR06'
        WHEN i.vo='CL2' THEN p.cls IN ('CR06','CL06','CC04')
        WHEN i.vo='LC3' THEN p.cls='CC04'
        WHEN i.vo='CC' THEN p.cls='CL02'
        WHEN i.vo IN ('CH1','CH2') THEN p.cls LIKE 'CH%'
        WHEN i.vo='IMX' THEN p.cls IN ('CI02','CI06','CC09')
        WHEN i.vo='EN1' THEN p.cls='CE02'
        WHEN i.vo='LS5' THEN p.cls LIKE 'CL11%' OR p.cls='CL06FB'
        WHEN i.vo='LS2' THEN p.cls='CL06GF'
        WHEN i.vo='LS' THEN p.cls='CL06CK'
        WHEN i.vo='MC' THEN p.cls LIKE 'CC06%'
        WHEN i.vo='MP' THEN p.cls='CX01'
        WHEN i.vo='MX' AND i.purpose='TOILETS' THEN p.cls='CC05'
        WHEN i.vo IN ('MH','MH1') THEN p.cls LIKE 'CM02%' OR p.cls='CM01'
        WHEN i.vo='LX' AND regexp_matches(i.txt,'\b(STABLES?|LIVERY|RIDING|EQUINE|STUD|EQUESTRIAN)\b') THEN p.cls='CN03'
        WHEN i.vo='LX' AND regexp_matches(i.txt,'\b(BOWLING|BOWLS|RIFLE|TENNIS)\b') THEN p.cls='CL06'
        WHEN i.vo='NW' THEN p.cls LIKE 'CU07%'
        WHEN i.vo IN ('CR','CR1') THEN p.cls IN ('CR07','CR10')
        ELSE false END
