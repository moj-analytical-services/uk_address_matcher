"""Prefer a property named in the input over rivals that only mention its site."""

from duckdb import DuckDBPyConnection, DuckDBPyRelation

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab

_ROLE = r"^(?:THE )?(ANNEXE?|CARAVAN) (?:AT )?"
_PLOT = r"^((?:[A-Z]+ ){1,5})PLOT ([0-9]+[A-Z]?) (.+)$"
_ROUTE = (
    r"^(.*?)(?:^| )((?:ROAD|LANE|TRACK|PATH) (?:FROM|TO|BETWEEN|VIA)"
    r"|ACCESS (?:TO|FROM|VIA))(?: |$)(.*)$"
)
_UNIT_OR_ROLE = (
    "^(?:THE )?(?:"
    + vocab.alternation(
        (
            "flat_forms",
            "residential_sub_premises",
            "business_sub_premises",
            "premise_roles",
        )
    )
    + "|CARAVAN|PLOT)(?: |$)"
)
_GENERIC = vocab.sql_values(
    (
        "generic_premise_words",
        "weak_site_words",
        "road_suffixes",
        "premise_roles",
        "directions",
    )
)
_ROAD_SUFFIXES = vocab.alternation("road_suffixes")
_NUMBERED_SITE = (
    r"^([A-Z]+(?: [A-Z]+)*) ([0-9]+[A-Z]?) "
    rf"([A-Z]+(?: [A-Z]+){{0,5}} (?:{_ROAD_SUFFIXES}))(?: |$)"
)
_VENUE_WORDS = "'NURSERY', 'SCHOOL', 'CHURCH', 'CENTRE', 'CLUB', 'HALL'"


def _meaningful(words: str) -> str:
    return (
        f"list_filter({words}, lambda w: regexp_full_match(w, '[A-Z]{{4,}}') "
        f"AND w NOT IN ({_GENERIC}))"
    )


def promote_named_properties(
    con: DuckDBPyConnection,
    predictions: DuckDBPyRelation,
    source: DuckDBPyRelation,
    *,
    _retain_acceptance_features: bool = False,
) -> DuckDBPyRelation:
    """Penalise same-postcode rivals that only share the site of an annexe, caravan or
    plot, or mention the property's name only in access directions, when the input
    text supports exactly one other shortlisted UPRN."""
    acceptance_projection = (
        ", coalesce(bonus, 0) AS property_bonus, coalesce(penalty, 0) AS property_penalty"
        if _retain_acceptance_features
        else ""
    )
    return con.sql(f"""
        WITH predictions AS MATERIALIZED (SELECT * FROM ({predictions.sql_query()})),
        pairs AS MATERIALIZED (
            SELECT *,
                CASE WHEN nav.route = '' THEN address ELSE trim(nav.head) END AS head,
                string_split(head, ' ') AS hw
            FROM (
                SELECT p.ukam_address_id_r AS r, p.ukam_address_id_l AS alias,
                    p.unique_id_l AS uprn, p.clean_full_address_l AS address,
                    s.clean_full_address AS source,
                    string_split(s.clean_full_address, ' ') AS sw,
                    regexp_extract(p.clean_full_address_l, '{_ROUTE}',
                        ['head', 'route', 'tail']) AS nav
                FROM predictions AS p
                JOIN ({source.sql_query()}) AS s
                    ON s.ukam_address_id = p.ukam_address_id_r
                WHERE trim(p.postcode_l) = trim(s.postcode) AND trim(s.postcode) <> ''
                    AND nullif(trim(p.unique_id_l::VARCHAR), '') IS NOT NULL
            )
        ),
        annexe AS (
            SELECT *,
                regexp_extract(head, '{_ROLE}', 1) <> ''
                    AND replace(regexp_extract(source, '{_ROLE}', 1), 'ANNEXE', 'ANNEX')
                        = replace(regexp_extract(head, '{_ROLE}', 1), 'ANNEXE', 'ANNEX')
                    AND string_split(regexp_replace(head, '{_ROLE}', ''), ' ')[:3]
                        = site_key
                    AS supported,
                NOT regexp_matches(head, '{_UNIT_OR_ROLE}') AND hw[:3] = site_key AS rival
            FROM (
                SELECT *,
                    string_split(regexp_replace(source, '{_ROLE}', ''), ' ')[:3]
                        AS site_key
                FROM pairs
                WHERE regexp_matches(source, '{_ROLE}')
            )
            WHERE len(site_key) = 3 AND (regexp_full_match(site_key[1], '[0-9]+[A-Z]?')
                OR len(list_distinct({_meaningful("site_key")})) >= 2)
        ),
        plot AS (
            SELECT *,
                list_contains(list_transform(range(1, 6), lambda k:
                    array_to_string(hw[:k], '')), replace(plot_name, ' ', ''))
                    AND list_has_any(site_words, hw) AS supported,
                regexp_extract(head, '^(?:NO )?([0-9]+[A-Z]?) ', 1) = plot_number
                    AND list_has_any(site_words, hw) AS rival
            FROM (
                SELECT *, parts.name AS plot_name, parts.number AS plot_number,
                    list_filter({_meaningful("string_split(parts.site, ' ')")},
                        lambda w: NOT contains(' ' || parts.name, ' ' || w || ' '))
                        AS site_words
                FROM (SELECT *, regexp_extract(source, '{_PLOT}',
                        ['name', 'number', 'site']) AS parts
                      FROM pairs WHERE contains(source, ' PLOT '))
                WHERE length(replace(parts.name, ' ', '')) >= 6
                    AND len({_meaningful("string_split(trim(parts.name), ' ')")}) > 0
            )
        ),
        route AS (
            SELECT *,
                hw[:k] = sw[:k] AND list_has_any(list_filter({_meaningful("sw[k + 1:]")},
                    lambda w: NOT list_contains(sw[:k], w)), hw[k + 1:]) AS supported,
                nav.route <> '' AND contains(' ' || nav.tail || ' ', ' ' || name || ' ')
                    AND NOT contains(' ' || head || ' ', ' ' || name || ' ')
                    -- Near spellings may be the genuine property, so keep their scores.
                    AND NOT list_bool_or(list_transform(range(1, 4), lambda n:
                        damerau_levenshtein(array_to_string(list_filter(hw, lambda w:
                            NOT regexp_full_match(w, 'THE|NO|[0-9]+[A-Z]?'))[:n], ''),
                            replace(name, ' ', '')) <= 1)) AS rival
            FROM (
                SELECT *, array_to_string(sw[:k], ' ') AS name
                FROM pairs CROSS JOIN range(1, 4) AS span(k)
                WHERE k < len(sw)
                QUALIFY bool_or(nav.route <> '') OVER (PARTITION BY r)
            )
            WHERE regexp_full_match(name, '[A-Z ]+')
                AND length(replace(name, ' ', '')) >= 7
                AND len({_meaningful("sw[:k]")}) > 0
        ),
        route_spans AS (
            SELECT r, k
            FROM route
            GROUP BY r, k
            HAVING count(DISTINCT uprn) FILTER (WHERE supported) = 1
                AND (count(DISTINCT uprn) FILTER (WHERE rival) = 1
                    OR bool_and(NOT starts_with(nav.route, 'ACCESS'))
                        FILTER (WHERE rival))
            QUALIFY k = max(k) OVER (PARTITION BY r)
        ),
        evidence AS (
            SELECT 'annexe' AS detector, r, alias, uprn, supported, rival,
                0 AS bonus, 24 AS penalty
            FROM annexe
            UNION ALL
            SELECT 'plot', r, alias, uprn, supported, rival, 8, 24 FROM plot
            UNION ALL
            SELECT 'route', r, alias, uprn, supported, rival, 0, 16
            FROM route SEMI JOIN route_spans USING (r, k)
        ),
        targets AS (
            SELECT r, detector, any_value(uprn) AS target
            FROM evidence
            WHERE supported
            GROUP BY r, detector
            HAVING count(DISTINCT uprn) = 1
        ),
        hits AS (
            SELECT r, alias, target,
                CASE WHEN uprn = target THEN bonus ELSE 0 END AS bonus,
                CASE WHEN uprn = target THEN 0 ELSE penalty END AS penalty
            FROM evidence JOIN targets USING (r, detector)
            WHERE (supported AND uprn = target) OR (rival AND uprn <> target)
            QUALIFY bool_or(rival AND uprn <> target) OVER (PARTITION BY r, detector)
        ),
        adjustments AS (
            SELECT r, alias, max(bonus) AS bonus, max(penalty) AS penalty
            FROM hits
            -- Detectors that nominate different properties cancel each other out.
            WHERE r IN (SELECT r FROM hits GROUP BY r HAVING count(DISTINCT target) = 1)
            GROUP BY r, alias
        )
        SELECT predictions.* REPLACE (
            match_weight + coalesce(bonus, 0) - coalesce(penalty, 0) AS match_weight)
            {acceptance_projection}
        FROM predictions
        LEFT JOIN adjustments
            ON adjustments.r = predictions.ukam_address_id_r
            AND adjustments.alias = predictions.ukam_address_id_l
    """)


def _rerank_guarded_initials(
    con: DuckDBPyConnection,
    predictions: DuckDBPyRelation,
    source: DuckDBPyRelation,
) -> DuckDBPyRelation:
    """Reward an unambiguous venue initialism when the numbered site agrees."""
    road_words = vocab.sql_values("road_suffixes")
    return con.sql(rf"""
        WITH predictions AS MATERIALIZED (SELECT * FROM ({predictions.sql_query()})),
        parsed_sources AS (
            SELECT ukam_address_id AS ukam_address_id_r, postcode,
                unusual_tokens_arr, extremely_unusual_tokens_arr,
                regexp_extract(clean_full_address, '{_NUMBERED_SITE}',
                    ['name', 'number', 'road']) AS site
            FROM ({source.sql_query()}) AS source
            WHERE regexp_matches(clean_full_address, '^[A-Z]{{3,5}} ')
                AND postcode <> ''
        ),
        source_initials AS (
            SELECT ukam_address_id_r, postcode, site.number AS civic,
                site.road AS road, initials,
                list_filter(words, lambda word, i:
                    i > 1 AND word IN ({_VENUE_WORDS})
                    AND coalesce(words[i + 1] NOT IN ({road_words}), TRUE)
                ) AS venue_words
            FROM parsed_sources
            CROSS JOIN LATERAL (SELECT string_split(site.name, ' ') AS words)
            CROSS JOIN LATERAL (SELECT words[1] AS initials)
            WHERE site.road <> '' AND len(venue_words) > 0
                AND initials NOT IN ({_GENERIC}, 'SAINT')
                AND (list_contains(unusual_tokens_arr, initials)
                    OR list_contains(extremely_unusual_tokens_arr, initials))
        ),
        candidates AS (
            SELECT p.ukam_address_id_r, p.ukam_address_id_l, p.unique_id_l,
                p.postcode_l, p.match_weight, s.postcode, s.civic, s.road,
                s.initials, s.venue_words,
                max(p.match_weight) OVER (PARTITION BY p.ukam_address_id_r) AS top,
                regexp_extract(p.clean_full_address_l, '{_NUMBERED_SITE}',
                    ['name', 'number', 'road']) AS site
            FROM predictions p JOIN source_initials s USING (ukam_address_id_r)
            QUALIFY top - p.match_weight <= 2
        ),
        evidence AS (
            SELECT ukam_address_id_r, ukam_address_id_l, unique_id_l, match_weight, top
            FROM candidates
            CROSS JOIN LATERAL (SELECT string_split(site.name, ' ') AS words)
            WHERE postcode_l = postcode AND site.number = civic AND site.road = road
                AND nullif(trim(unique_id_l::VARCHAR), '') IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM range(len(initials), len(words) + 1) AS span(last)
                    WHERE list_contains(venue_words, words[last])
                      AND coalesce(words[last + 1] NOT IN ({road_words}), TRUE)
                      AND array_to_string(list_transform(
                          words[last - len(initials) + 1:last],
                          lambda word: left(word, 1)), '') = initials
                )
        ),
        supported AS (
            SELECT ukam_address_id_r,
                first(ukam_address_id_l ORDER BY match_weight DESC, ukam_address_id_l)
                    AS ukam_address_id_l
            FROM evidence
            GROUP BY ukam_address_id_r
            HAVING count(DISTINCT unique_id_l) = 1 AND max(match_weight) < max(top)
        )
        SELECT p.* REPLACE (
            CASE WHEN s.ukam_address_id_r IS NOT NULL THEN p.match_weight + 1.0
                 ELSE p.match_weight END AS match_weight
        )
        FROM predictions p LEFT JOIN supported s
            USING (ukam_address_id_r, ukam_address_id_l)
    """)
