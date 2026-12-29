from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab


def _premise_features(side: str) -> str:
    words = f"{side}_words"
    site_exclusions = vocab.alternation(
        ["generic_premise_words", "premise_roles", "directions"]
    )
    return f"""
        {words}[:LEAST(6, COALESCE(LIST_POSITION(LIST_TRANSFORM(
            {words}, lambda word: REGEXP_FULL_MATCH(word,
                '{vocab.alternation("road_suffixes")}')
        ), TRUE) - 1, 6))] AS {side}_premise,
        LIST_DISTINCT(LIST_FILTER(LIST_TRANSFORM(
            {side}_premise[:5], lambda word: {vocab.normalise_role_sql("word")}
        ), lambda role: role IS NOT NULL)) AS {side}_specific,
        LIST_FILTER({side}_specific, lambda role: role <> 'COTTAGE') AS {side}_types,
        IF(LEN({side}_specific) = 0 AND LIST_CONTAINS({side}_premise[:5], 'FARM'),
           ['FARM'], {side}_specific) AS {side}_roles,
        LIST_FILTER({side}_premise[:4], lambda word:
            REGEXP_FULL_MATCH(word, '{vocab.alternation("directions")}')
        ) AS {side}_directions,
        LIST_FILTER({side}_premise, lambda word:
            NOT REGEXP_FULL_MATCH(word, '{site_exclusions}')) AS {side}_site
    """


def _premise_conflicts_sql() -> str:
    features = ", ".join(
        _premise_features(side) for side in ("source", "winner", "rival")
    )
    return f"""
        premise_inputs AS (
            SELECT winner.ukam_address_id_r, winner.candidate_rank,
                REGEXP_EXTRACT_ALL(UPPER(SPLIT_PART(winner.address_concat_r, ',', 1)),
                                   '[A-Z]+') AS source_prefix,
                IF(LEN(source_prefix) >= 2, source_prefix, REGEXP_EXTRACT_ALL(
                    UPPER(COALESCE(winner.clean_full_address_r, '')), '[A-Z]+')
                ) AS source_words,
                REGEXP_EXTRACT_ALL(UPPER(COALESCE(winner.clean_full_address_l, '')),
                                   '[A-Z]+') AS winner_words,
                REGEXP_EXTRACT_ALL(UPPER(COALESCE(rival.clean_full_address_l, '')),
                                   '[A-Z]+') AS rival_words
            FROM ordinary_winners AS winner
            JOIN shortlist AS rival
              ON rival.ukam_address_id_r = winner.ukam_address_id_r
             AND rival.unique_id_l <> winner.unique_id_l
            WHERE winner.is_numericless
              AND winner.source_key = winner.candidate_key
              AND winner.candidate_key = rival.candidate_key
        ),
        premise_features AS (
            SELECT ukam_address_id_r, candidate_rank, {features},
                LIST_INTERSECT(LIST_INTERSECT(source_site, winner_site), rival_site)
                    AS shared_site,
                LIST_INTERSECT(source_directions, rival_directions)
                    AS supported_directions
            FROM premise_inputs
        ),
        premise_conflicts AS (
            SELECT DISTINCT ukam_address_id_r, candidate_rank
            FROM premise_features
            WHERE LEN(shared_site) > 0 AND (
                (LEN(source_types) = 1 AND NOT LIST_HAS_ANY(winner_types, source_types)
                    AND LIST_HAS_ALL(rival_types, source_types))
                OR (LEN(source_roles) = 1 AND LEN(winner_roles) > 0
                    AND NOT LIST_HAS_ANY(winner_roles, source_roles)
                    AND LIST_HAS_ALL(rival_roles, source_roles)
                    AND LEN(LIST_FILTER(shared_site, lambda word:
                        word NOT IN ({vocab.sql_values("weak_site_words")})
                    )) > 0)
                OR LIST_HAS_ANY(winner_directions, FLATTEN(LIST_TRANSFORM(
                    supported_directions, lambda direction:
                        {vocab.opposite_direction_sql("direction")}
                )))
            )
        )
    """
