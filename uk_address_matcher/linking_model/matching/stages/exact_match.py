from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Optional

from uk_address_matcher.linking_model.matching.input_filters import (
    _restrict_canonical_to_messy_postcodes,
    _validate_inward_postcode_levenshtein,
)
from uk_address_matcher.linking_model.matching.stages.base_stage import MatchingStage
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason
from uk_address_matcher.sql_pipeline.steps import CTEStep, pipeline_stage

if TYPE_CHECKING:
    import duckdb

    from uk_address_matcher.sql_pipeline.runner import DebugOptions

MessyInputName = Literal["__ukam__tmp_messy_addresses", "unmatched_records"]


@dataclass(frozen=True, repr=False)
class ExactMatchStage(MatchingStage):
    """Match one property by address and postcode, ignoring whitespace."""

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
                _exact_matches(
                    inward_postcode_levenshtein=self.inward_postcode_levenshtein,
                ),
            ],
            stage_name=stage_name,
            df_unmatched=df_unmatched,
            df_canonical=df_canonical,
            debug_options=debug_options,
            explain=explain,
        )


def _postcode_join(cap: int) -> str:
    _validate_inward_postcode_levenshtein(cap)
    if not cap:
        return "m.postcode=c.postcode"
    return f"""split_part(m.postcode,' ',1)=split_part(c.postcode,' ',1)
        AND (m.postcode=c.postcode OR (
            split_part(m.postcode,' ',2)<>'' AND split_part(c.postcode,' ',2)<>''
            AND levenshtein(split_part(m.postcode,' ',2),
                            split_part(c.postcode,' ',2)) <= {cap}
        ))"""


@pipeline_stage(
    name="exact_matches",
    description="Require a unique compact address and postcode",
    tags=["phase_1", "matching"],
    depends_on=["restrict_canonical_to_messy_postcodes"],
)
def _exact_matches(
    messy_input_name: MessyInputName = "__ukam__tmp_messy_addresses",
    *,
    inward_postcode_levenshtein: int = 0,
) -> list[CTEStep]:
    # A literal hit only breaks ties between aliases of the same property.
    sql = rf"""
        WITH hits AS (
            SELECT m.ukam_address_id AS id, c.ukam_address_id AS cid,
                   c.canonical_unique_id AS uid, m.postcode<>c.postcode AS partial_pc,
                   m.clean_full_address=c.clean_full_address AS literal_hit
            FROM {{{messy_input_name}}} m JOIN {{canonical_addresses_restricted}} c
              ON {_postcode_join(inward_postcode_levenshtein)}
             AND regexp_replace(m.clean_full_address,'\s+','','g')
                 =regexp_replace(c.clean_full_address,'\s+','','g')
             AND regexp_extract_all(m.clean_full_address,'[0-9]+')
                 =regexp_extract_all(c.clean_full_address,'[0-9]+')
            WHERE regexp_matches(m.clean_full_address,'\S') AND trim(m.postcode)<>''
        )
        SELECT id AS ukam_address_id, cid AS canonical_ukam_address_id,
            uid AS resolved_canonical_id,
            (CASE WHEN partial_pc THEN '{MatchReason.EXACT_PARTIAL_POSTCODE.value}'
                  WHEN literal_hit THEN '{MatchReason.EXACT.value}'
                  ELSE '{MatchReason.EXACT_NO_WHITESPACE.value}' END)
                ::ENUM {MatchReason.enum_values()} AS match_reason
        FROM hits
        WINDOW tier AS (PARTITION BY id, partial_pc)
        QUALIFY min(uid) OVER tier = max(uid) OVER tier AND row_number() OVER (
            PARTITION BY id ORDER BY partial_pc, literal_hit DESC, cid
        ) = 1
    """
    return [CTEStep("exact_matches", sql)]
