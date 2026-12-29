from __future__ import annotations

import json
import re
from dataclasses import dataclass
from functools import lru_cache
from importlib.resources import files
from typing import TYPE_CHECKING, Optional

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY
from uk_address_matcher.linking_model.matching.input_filters import (
    _restrict_canonical_to_messy_postcodes,
    _validate_inward_postcode_levenshtein,
)
from uk_address_matcher.linking_model.matching.stages.base_stage import MatchingStage
from uk_address_matcher.linking_model.matching.stages.exact_match import _postcode_join
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage

if TYPE_CHECKING:
    import duckdb

    from uk_address_matcher.sql_pipeline.runner import DebugOptions


@dataclass(frozen=True, repr=False)
class PeeledAddressStage(MatchingStage):
    """Match a unique property after peeling locality names.

    Ignore spaces but preserve numbers and unit markers. For unfamiliar endings,
    accept short additions or changes repeated across nearby postcodes.
    """

    inward_postcode_levenshtein: int = 0

    def __post_init__(self) -> None:
        _validate_inward_postcode_levenshtein(self.inward_postcode_levenshtein)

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
                _restrict_canonical_to_messy_postcodes(
                    "outward" if self.inward_postcode_levenshtein > 0 else "exact"
                ),
                _peeled_address_matches(
                    inward_postcode_levenshtein=self.inward_postcode_levenshtein,
                ),
            ],
            stage_name=stage_name,
            df_unmatched=df_unmatched,
            df_canonical=df_canonical,
            debug_options=debug_options,
            explain=explain,
        )


_MAX_TAIL = 5


def _national_keys(source: str, canonical: bool) -> str:
    pattern = _build_suffix_peel_regex_sql_literal()
    uid = ", canonical_unique_id AS uid" if canonical else ""
    return rf"""
        WITH initial AS (
            SELECT ukam_address_id AS id, postcode {uid},
                regexp_replace(upper(trim(clean_full_address)), '\s+', ' ', 'g') raw_text
            FROM {{{source}}}
        ), peeled AS (
            SELECT *, trim(regexp_replace(raw_text, '{pattern}', '')) AS txt
            FROM initial WHERE trim(postcode)<>''
        )
        SELECT *, {_compacted_address_sql("txt")} AS compact_key,
               replace(raw_text,' ','') AS raw_key, raw_text<>txt AS did_peel
        FROM peeled
    """


def _national_hits(cap: int) -> str:
    # Keep ambiguous hits so they cannot fall through to a weaker match.
    return f"""
        WITH pairs AS (
            SELECT m.id,c.id AS cid,c.uid,m.postcode<>c.postcode AS partial_pc,
                   m.did_peel OR c.did_peel AS used_peel,m.txt=c.txt AS literal_hit
            FROM {{national_input}} m JOIN {{national_canon}} c
                ON {_postcode_join(cap)}
               AND m.compact_key=c.compact_key
               AND regexp_extract_all(m.txt,'[0-9]+')=regexp_extract_all(c.txt,'[0-9]+')
            WHERE m.compact_key<>''
        )
        SELECT *, min(uid) OVER w <> max(uid) OVER w AS collision
        FROM pairs
        WINDOW w AS (PARTITION BY id,partial_pc)
        QUALIFY row_number() OVER (
            PARTITION BY id ORDER BY partial_pc,used_peel DESC,literal_hit DESC,cid
        )=1
    """


def _suffix_keys(source: str) -> str:
    return f"""
        WITH cuts AS (
            SELECT id, pc, n, array_to_string(words[:len(words)-n],' ') AS head,
                   array_to_string(words[len(words)-n+1:],' ') AS tail
            FROM {{{source}}} CROSS JOIN range({_MAX_TAIL + 1}) AS k(n)
            WHERE len(words)>=n+2
        )
        SELECT *,replace(head,' ','') AS stem FROM cuts
    """


def _suffix_winners() -> str:
    protected = _ADDRESS_VOCABULARY.alternation(
        ("flat_forms", "annexe_forms", "protected_endings")
    )
    # Check all ties on the longest stem before rejecting unsafe endings.
    return f"""
        WITH longest AS (
            SELECT m.id, c.id AS cid, m.pc, m.head AS m_head, c.head AS c_head,
                   m.tail AS m_tail, c.tail AS c_tail, m.n AS m_len, c.n AS c_len
            FROM {{input_cuts}} m JOIN {{canonical_cuts}} c USING (pc,stem)
            QUALIFY length(m.stem)=max(length(m.stem)) OVER (PARTITION BY m.id)
        ), unique_entity AS (
            SELECT l.*,c.uid FROM longest l JOIN {{national_canon}} c ON c.id=l.cid
            WINDOW w AS (PARTITION BY l.id)
            QUALIFY min(c.uid) OVER w = max(c.uid) OVER w
        ), eligible AS (
            SELECT *, split_part(pc,' ',1) AS district,
                ((m_len=0 OR c_len=0) AND m_len+c_len<=3) AS one_sided
            FROM unique_entity
            WHERE m_len+c_len>0 AND regexp_matches(m_head,'[A-Z]')
              AND regexp_extract_all(m_head,'[0-9]+')
                  = regexp_extract_all(c_head,'[0-9]+')
              AND regexp_full_match(m_tail||' '||c_tail,'[A-Z ]+')
              AND NOT regexp_matches(m_tail||' '||c_tail,
                                     '(^| )([A-Z]|{protected})( |$)')
            QUALIFY one_sided OR count(DISTINCT pc) OVER (
                PARTITION BY district, m_tail, c_tail
            ) >= 4
        )
        SELECT id AS ukam_address_id, cid AS canonical_ukam_address_id,
               uid AS resolved_canonical_id,
               '{MatchReason.PEELED_ADDRESS_SUFFIX.value}'
                   ::ENUM {MatchReason.enum_values()} AS match_reason
        FROM eligible
        QUALIFY row_number() OVER (
            PARTITION BY id ORDER BY one_sided DESC, (m_head=c_head) DESC,
                                     m_len+c_len, cid
        )=1
    """


@pipeline_stage(
    name="peeled_address_matching",
    description="Resolve unique national and bounded suffix matches",
    tags=["phase_1", "matching"],
    depends_on=["restrict_canonical_to_messy_postcodes"],
)
def _peeled_address_matches(*, inward_postcode_levenshtein: int = 0) -> list[CTEStep]:
    # A split locality can hide a collision after peeling.
    conflict_sql = f"""
        SELECT m.id FROM {{national_input}} m JOIN {{national_canon}} c
            ON {_postcode_join(inward_postcode_levenshtein)} AND m.raw_key=c.raw_key
            AND regexp_extract_all(m.raw_text,'[0-9]+')
                = regexp_extract_all(c.raw_text,'[0-9]+')
        GROUP BY m.id HAVING min(c.uid)<>max(c.uid)
    """
    residual_sql = """
        SELECT m.id,m.postcode AS pc,string_split(m.txt,' ') AS words
        FROM {national_input} m
        ANTI JOIN {national_hits} h USING(id)
        ANTI JOIN {conflicts} x USING(id)
        WHERE regexp_full_match(m.postcode,
            '(GIR 0AA|[A-Z][A-Z]?[0-9][A-Z0-9]? [0-9][A-Z][A-Z])')
    """
    # Only expand canonical rows that start with a possible input stem.
    reference_sql = f"""
        WITH needed AS (
            SELECT DISTINCT pc,
                array_to_string(words[:greatest(2,len(words)-{_MAX_TAIL})],'') AS anchor
            FROM {{suffix_input}} WHERE len(words)>=2
        )
        SELECT c.id,c.postcode AS pc,string_split(c.txt,' ') AS words
        FROM {{national_canon}} c SEMI JOIN needed n
          ON c.postcode=n.pc
         AND left(replace(c.txt,' ',''),2)=left(n.anchor,2)
         AND starts_with(replace(c.txt,' ',''),n.anchor)
    """
    final_sql = f"""
        SELECT h.id AS ukam_address_id,h.cid AS canonical_ukam_address_id,
               h.uid AS resolved_canonical_id,
               (CASE WHEN h.partial_pc
                         THEN '{MatchReason.PEELED_ADDRESS_PARTIAL_POSTCODE.value}'
                     WHEN h.literal_hit THEN '{MatchReason.PEELED_ADDRESS.value}'
                     ELSE '{MatchReason.PEELED_ADDRESS_STRIPPED.value}' END)
                   ::ENUM {MatchReason.enum_values()} AS match_reason
        FROM {{national_hits}} h ANTI JOIN {{conflicts}} x USING(id)
        WHERE NOT h.collision AND h.used_peel
        UNION ALL SELECT * FROM {{suffix_winners}}
    """
    return [
        CTEStep("national_input", _national_keys("__ukam__tmp_messy_addresses", False)),
        CTEStep("national_canon", _national_keys("canonical_addresses_restricted", True)),
        CTEStep("conflicts", conflict_sql),
        CTEStep("national_hits", _national_hits(inward_postcode_levenshtein)),
        CTEStep("suffix_input", residual_sql),
        CTEStep("suffix_canon", reference_sql),
        CTEStep("input_cuts", _suffix_keys("suffix_input")),
        CTEStep("canonical_cuts", _suffix_keys("suffix_canon")),
        CTEStep("suffix_winners", _suffix_winners()),
        CTEStep("peeled_address_matches", final_sql),
    ]


def _normalise_end_token(token: str) -> str:
    return " ".join(token.strip().upper().split())


@lru_cache(maxsize=1)
def _load_end_tokens_for_regex() -> tuple[str, ...]:
    data_path = files("uk_address_matcher.data").joinpath("common_uk_end_tokens.json")
    data = json.loads(data_path.read_text(encoding="utf-8"))

    aliases = data.get("aliases", {}) or {}
    candidates = (
        list(data.get("single_tokens", []) or [])
        + list(data.get("multi_tokens", []) or [])
        + list(aliases.keys())
        + list(aliases.values())
    )

    seen: set[str] = set()
    ordered: list[str] = []
    for value in candidates:
        if not isinstance(value, str):
            continue
        token = _normalise_end_token(value)
        if not token or token in seen:
            continue
        seen.add(token)
        ordered.append(token)

    ordered.sort(key=lambda token: (-len(token.split()), -len(token), token))
    return tuple(ordered)


@lru_cache(maxsize=1)
def _build_suffix_peel_regex_sql_literal() -> str:
    tokens = _load_end_tokens_for_regex()
    escaped = "|".join(re.escape(token).replace(r"\ ", " ") for token in tokens)
    pattern = rf"(?:^|\s+)(?:{escaped})(?:\s+(?:{escaped}))*\s*$"
    return pattern.replace("'", "''")


def _compacted_address_sql(expression: str) -> str:
    return rf"regexp_replace({expression}, '[^A-Z0-9]+', '', 'g')"
