from __future__ import annotations

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.steps.regexes import has_full_postcode
from uk_address_matcher.sql_pipeline.helpers import _quote_identifier
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage


@pipeline_stage(name="local_key_recovery", tags=["matching"])
def _local_key_recovery(results_table: str) -> list[CTEStep]:
    """Recover unclaimed properties only when all decisive local keys agree."""
    excluded = vocab.alternation(["local_exclusions", "annexe_forms", "local_components"])
    flat = vocab.flat_forms[0]
    units = vocab.alternation(["flat_forms", "residential_sub_premises"])
    return [
        CTEStep(
            "inputs",
            f"""
            SELECT ukam_address_id AS id, postcode,
                string_split(regexp_replace(clean_full_address, '^{flat} ', ''), ' ')
                    AS s,
                regexp_matches(clean_full_address, '[0-9]') AS numbered
            FROM {{__ukam__tmp_messy_addresses}}
            WHERE {has_full_postcode("postcode")} AND NOT has_business_unit
                AND NOT regexp_matches(clean_full_address, '(^| )({excluded})( |$)')
                AND ((NOT numbered AND NOT has_flat_indicator
                    AND NOT regexp_matches(clean_full_address, '(^| )({units})( |$)'))
                    OR regexp_matches(clean_full_address,
                        '^({flat} )?[0-9]+[A-Z]? [A-Z]{{2,}} [A-Z]{{2,}}( |$)'))
            """,
        ),
        CTEStep(
            "aliases",
            """
            SELECT unique_id AS uprn, ukam_address_id AS alias_id, postcode,
                clean_full_address_tokens AS t,
                list_transform(list_filter(local_key_index, lambda k:
                    k.kind = 'word' AND k.pos <= 3), lambda k: k.key) AS rare_words,
                list_count(list_filter(local_key_index, lambda k:
                    k.kind = 'word' AND k.pos = 1 AND k.df_uprns = 1)) > 0 AS unique_start
            FROM {__ukam__tmp_canonical_addresses}
            WHERE postcode IN (SELECT postcode FROM {inputs}) AND unique_id IS NOT NULL
            """,
        ),
        CTEStep(
            "evidence",
            f"""
            SELECT id, uprn, alias_id, 'spelling' AS rule,
                unique_start AND (s[2] = t[2] OR length(s[1]) >= 9) AS supported
            FROM {{inputs}} JOIN {{aliases}} USING (postcode)
            WHERE NOT numbered AND length(s[1]) >= 6 AND s[1][1] = t[1][1]
                AND abs(length(s[1]) - length(t[1])) <= 2
                AND damerau_levenshtein(s[1], t[1]) <=
                    CASE WHEN length(s[1]) >= 9 AND s[2] = t[2] THEN 2 ELSE 1 END
            UNION ALL
            SELECT id, uprn, alias_id, 'words',
                list_contains(rare_words, s[1]) AND (s[1] = t[1]
                    OR (t[1] IN ({vocab.sql_values("local_prefixes")}) AND t[2] = s[1]))
            FROM {{inputs}} JOIN {{aliases}} USING (postcode)
            WHERE NOT numbered AND len(list_intersect(s[:4], rare_words)) >= 2
            UNION ALL
            SELECT id, uprn, alias_id, 'number',
                list_filter(s, lambda k: regexp_matches(k, '[0-9]')) =
                list_filter(t, lambda k: regexp_matches(k, '[0-9]'))
            FROM {{inputs}} JOIN {{aliases}} USING (postcode)
            WHERE numbered AND s[:3] =
                CASE WHEN t[1] = '{flat}' THEN t[2:4] ELSE t[:3] END
            """,
        ),
        CTEStep(
            "proposals",
            """
            -- Count rivals before requiring support or removing claimed properties.
            SELECT id, min(uprn) AS uprn,
                min(alias_id) FILTER (WHERE supported) AS alias_id
            FROM {evidence} GROUP BY id, rule
            HAVING count(DISTINCT uprn) = 1 AND bool_or(supported)
            """,
        ),
        CTEStep(
            "matches",
            f"""
            SELECT id AS ukam_address_id, min(uprn) AS resolved_canonical_id,
                min(alias_id) AS canonical_ukam_address_id,
                '{MatchReason.LOCAL_KEY.value}' AS match_reason
            FROM {{proposals}} GROUP BY id
            HAVING count(DISTINCT uprn) = 1 AND min(uprn) NOT IN (
                SELECT resolved_canonical_id FROM {_quote_identifier(results_table)}
                WHERE resolved_canonical_id IS NOT NULL
            )
            """,
        ),
    ]
