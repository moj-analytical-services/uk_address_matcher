from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

from uk_address_matcher.linking_model.matching.input_filters import (
    _restrict_canonical_to_messy_postcodes,
)
from uk_address_matcher.linking_model.matching.stages.base_stage import MatchingStage
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage

if TYPE_CHECKING:
    import duckdb

    from uk_address_matcher.sql_pipeline.runner import DebugOptions


@dataclass(frozen=True, repr=False)
class UniqueTrigramStage(MatchingStage):
    """Match a distinctive opening phrase within a postcode.

    The first word or number must identify one UPRN. Both addresses must
    start with the same n-gram and share at least one more word. All words
    in the shorter address must appear in order in the longer one.
    Conflicting evidence leaves the address for the next stage.

    Args:
        ngram_size: Number of words in the opening phrase.
        min_unique_hits: Minimum number of unique n-grams that must support the
            same canonical address before a match is accepted.
        include_conflicts: When ``True``, keep an intermediate conflicts table
            for debugging ambiguous n-gram matches.
        include_trigram_text: When ``True``, retain supporting trigram text in
            the intermediate output for inspection.
    """

    ngram_size: int = 3
    min_unique_hits: int = 1
    include_conflicts: bool = False
    include_trigram_text: bool = True

    def find_matches(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        debug_options: Optional[DebugOptions] = None,
        explain: bool = False,
    ) -> Optional[duckdb.DuckDBPyRelation]:
        from uk_address_matcher.linking_model.matching.stages._sql_helpers import (
            run_sql_pipeline,
        )

        return run_sql_pipeline(
            con=con,
            pipeline_stages=[
                _restrict_canonical_to_messy_postcodes("exact"),
                _resolve_with_trigrams(
                    ngram_size=self.ngram_size,
                    min_unique_hits=self.min_unique_hits,
                    include_conflicts=self.include_conflicts,
                    include_trigram_text=self.include_trigram_text,
                ),
            ],
            stage_name=stage_name,
            df_unmatched=df_unmatched,
            df_canonical=df_canonical,
            debug_options=debug_options,
            explain=explain,
        )


@pipeline_stage(
    name="resolve_with_trigrams",
    description="Resolve records using unique trigram matches",
    tags=["phase_1", "trigram", "matching"],
)
def _resolve_with_trigrams(
    ngram_size: int = 3,
    min_unique_hits: int = 1,
    include_conflicts: bool = False,
    include_trigram_text: bool = False,
) -> list[CTEStep]:
    """Check the opening first, then look for competing evidence in the postcode."""
    if ngram_size <= 0:
        raise ValueError("n must be greater than zero.")

    same_structure = """
        m.numeric_tokens = c.numeric_tokens
        AND m.has_flat_indicator IS NOT DISTINCT FROM c.has_flat_indicator
        AND m.flat_positional IS NOT DISTINCT FROM c.flat_positional
        AND m.flat_letter IS NOT DISTINCT FROM c.flat_letter
        AND m.flat_number IS NOT DISTINCT FROM c.flat_number
        AND m.has_business_unit IS NOT DISTINCT FROM c.has_business_unit
        AND m.business_unit_type IS NOT DISTINCT FROM c.business_unit_type
        AND m.business_unit_id IS NOT DISTINCT FROM c.business_unit_id
    """

    # Advance through the shorter address only when the next word matches.
    openings_sql = f"""
        WITH pairs AS (
            SELECT m.ukam_address_id AS id, m.postcode, c.canonical_unique_id AS uid,
                   c.ukam_address_id AS cid,
                   string_split(m.clean_full_address, ' ') AS input_words,
                   string_split(c.clean_full_address, ' ') AS canonical_words
            FROM {{__ukam__tmp_messy_addresses}} m
            JOIN {{canonical_addresses_restricted}} c
              ON m.postcode = c.postcode
             AND split_part(m.clean_full_address, ' ', 1)
               = split_part(c.clean_full_address, ' ', 1)
             AND {same_structure}
        ), aligned AS (
            SELECT id, postcode, uid, cid, input_words,
                   IF(len(input_words) <= len(canonical_words),
                      input_words, canonical_words) AS shorter,
                   IF(len(input_words) <= len(canonical_words),
                      canonical_words, input_words) AS longer
            FROM pairs
            WHERE input_words[:{ngram_size}] = canonical_words[:{ngram_size}]
              AND least(len(input_words), len(canonical_words)) > {ngram_size}
        )
        SELECT id, postcode, uid, input_words, min(cid) AS cid
        FROM aligned
        WHERE list_reduce(
            range({ngram_size + 1}, len(longer) + 1),
            lambda n, i: n + IF(shorter[n + 1] = longer[i], 1, 0),
            {ngram_size}::BIGINT
        ) = len(shorter)
        GROUP BY id, postcode, uid, input_words
    """

    # Count UPRNs across every variant, including rows ruled out by the opening.
    candidates_sql = """
        WITH words AS (
            SELECT postcode, canonical_unique_id AS uid,
                   unnest(string_split(clean_full_address, ' ')) AS word
            FROM {canonical_addresses_restricted}
            SEMI JOIN {trigram_openings} USING (postcode)
        ), owners AS (
            SELECT postcode, word, min(uid) AS owner
            FROM words
            GROUP BY postcode, word HAVING min(uid) = max(uid)
        ), inputs AS (
            SELECT id, postcode, uid, cid, input_words, unnest(input_words) AS word
            FROM {trigram_openings}
        )
        SELECT id, postcode, uid, cid, input_words
        FROM inputs JOIN owners USING (postcode, word)
        GROUP BY id, postcode, uid, cid, input_words
        HAVING bool_or(word = input_words[1]) AND bool_and(owner = uid)
    """

    requested_sql = f"""
        SELECT DISTINCT id, postcode, unnest(list_transform(
                   range(1, len(input_words) - {ngram_size} + 2),
                   lambda i: array_to_string(input_words[i:i + {ngram_size - 1}], ' ')
               )) AS trigram_text
        FROM {{trigram_candidates}}
    """

    # Check uniqueness before applying the number and unit filters.
    unique_index_sql = """
        SELECT c.postcode, t.trigram_text, c.ukam_address_id AS cid
        FROM (SELECT DISTINCT postcode, trigram_text FROM {requested_trigrams}) t
        JOIN {canonical_addresses_restricted} c ON t.postcode = c.postcode
         AND contains(' ' || c.clean_full_address || ' ', ' ' || t.trigram_text || ' ')
        WINDOW w AS (PARTITION BY c.postcode, t.trigram_text)
        QUALIFY min(c.canonical_unique_id) OVER w = max(c.canonical_unique_id) OVER w
    """

    links_sql = f"""
        SELECT t.id AS messy_ukam_address_id, t.postcode,
               c.ukam_address_id AS canonical_ukam_address_id, c.canonical_unique_id,
               hash(t.trigram_text) AS trigram_hash, t.trigram_text
        FROM {{requested_trigrams}} t
        JOIN {{unique_trigram_index}} u USING (postcode, trigram_text)
        JOIN {{__ukam__tmp_messy_addresses}} m ON t.id = m.ukam_address_id
        JOIN {{canonical_addresses_restricted}} c ON u.cid = c.ukam_address_id
         AND {same_structure}
    """

    supporting_text = (
        ", list(DISTINCT trigram_text) AS supporting_trigram_texts"
        if include_trigram_text
        else ""
    )
    matches_sql = f"""
        SELECT a.id AS ukam_address_id, a.cid AS canonical_ukam_address_id,
               a.uid AS resolved_canonical_id,
               count(DISTINCT trigram_hash) AS trigram_hit_count,
               list(DISTINCT trigram_hash) AS supporting_trigram_hashes,
               '{MatchReason.UNIQUE_TRIGRAM.value}'::ENUM {MatchReason.enum_values()}
                   AS match_reason
               {supporting_text}
        FROM {{trigram_candidates}} a
        JOIN {{trigram_candidate_links}} l ON a.id = l.messy_ukam_address_id
        GROUP BY a.id, a.cid, a.uid
        HAVING bool_and(l.canonical_unique_id = a.uid)
           AND count(DISTINCT trigram_hash) >= {min_unique_hits}
    """

    steps = [
        CTEStep("trigram_openings", openings_sql),
        CTEStep("trigram_candidates", candidates_sql),
        CTEStep("requested_trigrams", requested_sql),
        CTEStep("unique_trigram_index", unique_index_sql),
        CTEStep("trigram_candidate_links", links_sql),
    ]

    if include_conflicts:
        conflicts_text_projection = (
            ", list(DISTINCT links.trigram_text) AS conflicting_trigram_texts"
            if include_trigram_text
            else ""
        )
        trigram_conflicts_sql = f"""
            SELECT
                links.messy_ukam_address_id,
                links.postcode,
                COUNT(DISTINCT links.canonical_unique_id) AS candidate_canonical_count,
                LIST(DISTINCT links.canonical_ukam_address_id) AS
                    candidate_canonical_ukam_address_ids,
                LIST(DISTINCT links.trigram_hash) AS conflicting_trigram_hashes
                {conflicts_text_projection}
            FROM {{trigram_candidate_links}} AS links
            GROUP BY links.messy_ukam_address_id, links.postcode
            HAVING COUNT(DISTINCT links.canonical_unique_id) > 1
        """
        steps.append(CTEStep("trigram_conflicts", trigram_conflicts_sql))

    steps.append(CTEStep("trigram_matches", matches_sql))
    return steps
