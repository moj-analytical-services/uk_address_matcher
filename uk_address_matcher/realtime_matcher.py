"""Small, independent requests against a local prepared canonical snapshot."""

from __future__ import annotations

from copy import copy
from dataclasses import fields
from pathlib import Path
from typing import TYPE_CHECKING

import duckdb
from duckdb import ColumnExpression, ConstantExpression

from uk_address_matcher.address_matcher import AddressMatcher, _default_stages
from uk_address_matcher.cleaning.chunking_strategies import (
    clean_data_pre_term_frequencies,
    prepare_data_for_matching,
)
from uk_address_matcher.cleaning.materialisation import _materialise_relation
from uk_address_matcher.cleaning.steps.inverted_index import _messy_lookup_strategies
from uk_address_matcher.cleaning.steps.unseen_tokens import _VOCABULARY_TOKENS_SQL
from uk_address_matcher.helpers.canonical_inputs import (
    _normalise_and_validate_address_input,
)
from uk_address_matcher.linking_model.matching.stages import (
    ExactMatchStage,
    PeeledAddressStage,
    SplinkStage,
    UniqueTrigramStage,
)
from uk_address_matcher.linking_model.matching.stages.base_stage import _StageList
from uk_address_matcher.linking_model.matching.stages.realtime_splink import (
    _RealTimeSplinkStage,
)
from uk_address_matcher.preparation.prepare_canonical import (
    MANIFEST_FILENAME,
    _read_manifest,
    _read_preparation_options,
    load_prepared_canonical_data,
)
from uk_address_matcher.preparation.prepare_realtime import _local_folder, _lookup_folder
from uk_address_matcher.sql_pipeline.helpers import _uid
from uk_address_matcher.sql_pipeline.runner import _request_aliases

if TYPE_CHECKING:
    from contextlib import ExitStack

    from uk_address_matcher.linking_model.address_record import AddressRecord
    from uk_address_matcher.linking_model.matching.stages import MatchingStage
    from uk_address_matcher.logging.progress import ShowProgress
    from uk_address_matcher.post_linkage.match_result import MatchResult
    from uk_address_matcher.sql_pipeline.runner import DebugOptions


def _probe(column: str, keys: duckdb.DuckDBPyRelation):
    """Use literals to prune Parquet row groups for small lookups only."""
    key = ColumnExpression(column)
    values = [row[0] for row in keys.distinct().fetchall()]
    literals = [ConstantExpression(v) for v in values if v is not None]
    match = key.isin(*literals) if literals else ConstantExpression(False)
    return match | key.isnull() if None in values else match


def _splink_options(stage: SplinkStage) -> dict:
    return {f.name: getattr(stage, f.name) for f in fields(SplinkStage) if f.init}


def _realtime_stage(stage: MatchingStage, prepare_scoring: bool) -> MatchingStage:
    if isinstance(stage, UniqueTrigramStage):
        return stage
    if (
        isinstance(stage, (ExactMatchStage, PeeledAddressStage))
        and not stage.inward_postcode_levenshtein
    ):
        return stage
    if (
        type(stage) is SplinkStage
        and stage.custom_splink_settings is None
        and not stage.retain_intermediate_calculation_columns
    ):
        return _RealTimeSplinkStage(
            prepare_scoring=prepare_scoring, **_splink_options(stage)
        )
    raise ValueError(
        "Use ExactMatchStage(), PeeledAddressStage(), UniqueTrigramStage() or "
        "SplinkStage() with the bundled model and no intermediate columns "
        "for realtime matching. Use AddressMatcher for other stages."
    )


class RealTimeAddressMatcher(AddressMatcher):
    """Reuse a local snapshot for requests of up to 100 records.

    Small requests use postcode and signature retrieval, local name evidence
    where available, and the batch scoring defaults. Larger requests run
    through AddressMatcher on the same snapshot.

    Prepared scoring needs a dedicated DuckDB instance in autocommit mode. Reuse
    sequentially, close each result and call close() before disconnecting.
    Set prepare_scoring=False to run without cached plans.
    """

    def __init__(
        self,
        canonical_addresses: str | Path,
        addresses_to_match: duckdb.DuckDBPyRelation | list[AddressRecord] | list[dict],
        *,
        con: duckdb.DuckDBPyConnection,
        canonical_address_filter: str | None = None,
        stages: list[MatchingStage] | None = None,
        debug_options: DebugOptions | None = None,
        cleaning_num_chunks: int = 1,
        prepare_scoring: bool = True,
    ):
        root = _local_folder(canonical_addresses)
        self._batch_stages = stages
        stages = _default_stages() if stages is None else stages
        prepare_scoring = prepare_scoring and debug_options is None
        super().__init__(
            root,
            addresses_to_match,
            con=con,
            canonical_address_filter=canonical_address_filter,
            stages=[_realtime_stage(stage, prepare_scoring) for stage in stages],
            debug_options=debug_options,
            cleaning_num_chunks=cleaning_num_chunks,
            run_mode="low",
            show_progress="off",
        )
        prepared = load_prepared_canonical_data(
            root,
            con,
            canonical_address_filter=canonical_address_filter,
            _include_postcode_features=False,
        )
        self._addresses = prepared.addresses
        self._scorers = [s for s in self.stages if isinstance(s, _RealTimeSplinkStage)]
        if not self._scorers:
            return
        self._tf_table = prepared.term_frequencies
        self._postings = prepared.inverted_index
        self._locations = self._addresses.project("unique_id, postcode")
        if (root / MANIFEST_FILENAME).exists() and (
            lookup := _lookup_folder(root)
        ).is_dir():
            self._postings = con.read_parquet(str(lookup / "postings.parquet"))
            self._tf_table = con.read_parquet(str(lookup / "frequencies.parquet"))
            self._locations = con.read_parquet(str(lookup / "locations.parquet"))
        self._canonical_count = self._addresses.count("*").fetchall()[0][0]
        for stage in self._scorers:
            stage._local_keys_enabled = "local_key_index" in self._addresses.columns

    def close(self) -> None:
        """Release prepared scoring plans without closing the caller's connection."""
        for stage in self._scorers:
            stage.close()

    @classmethod
    def available_stages(cls) -> list[type[MatchingStage]]:
        """Supported stages. Splink uses the bundled model."""
        return _StageList(
            [ExactMatchStage, PeeledAddressStage, UniqueTrigramStage, SplinkStage]
        )

    def _register_messy(
        self, relation: duckdb.DuckDBPyRelation
    ) -> duckdb.DuckDBPyRelation:
        # A long-lived worker must not cache one registered view per request.
        return relation

    def match(
        self,
        addresses_to_match: duckdb.DuckDBPyRelation
        | list[AddressRecord]
        | list[dict]
        | None = None,
    ) -> MatchResult:
        if addresses_to_match is not None:
            self._raw_messy = self._coerce_addresses_to_match(addresses_to_match)
        with _request_aliases(self.con):
            if self._raw_messy.limit(101).count("*").fetchall()[0][0] <= 100:
                return super().match()
            return self._match_batch()

    def lookup(
        self,
        addresses_to_match: duckdb.DuckDBPyRelation
        | list[AddressRecord]
        | list[dict]
        | None = None,
        *,
        top_n: int = 5,
    ) -> duckdb.DuckDBPyRelation:
        """Return up to top_n distinct properties per input, in score order.

        Score every input with Splink, including exact addresses. Each row includes
        the candidate's rank, weight and acceptance decision. Group by
        ukam_address_id when input IDs repeat. Inputs without candidates add no rows.
        """
        if isinstance(top_n, bool) or not isinstance(top_n, int):
            raise TypeError("top_n must be an integer.")
        if top_n < 1:
            raise ValueError("top_n must be positive.")
        if len(self._scorers) != 1:
            raise ValueError("lookup requires exactly one SplinkStage.")

        # Share the snapshot and prepared plans without changing the match pipeline.
        worker = copy(self)
        scorer = self._scorers[0]
        worker.stages = [scorer]
        batch = SplinkStage(**_splink_options(scorer))
        worker._batch_stages = [batch]
        # Keep runner-up evidence for acceptance even when requesting one choice.
        depth = scorer._improve_top_n_matches
        batch._improve_top_n_matches = max(depth, top_n)
        scorer._improve_top_n_matches = batch._improve_top_n_matches
        try:
            with worker.match(addresses_to_match) as result:
                shortlist = result._require_splink_stage().best_matches_table
                candidates = self.con.sql(
                    f"""
                    SELECT
                        unique_id_r AS address_id,
                        ukam_address_id_r AS ukam_address_id,
                        candidate_rank,
                        unique_id_l AS canonical_address_id,
                        ukam_address_id_l AS canonical_ukam_address_id,
                        clean_full_address_l AS clean_full_address_canonical,
                        postcode_l AS postcode_canonical,
                        c.match_weight,
                        coalesce(unique_id_l = m.canonical_address_id, false)
                            AS is_accepted
                    FROM {shortlist} c
                    JOIN ({result.matches().sql_query()}) m
                      ON c.ukam_address_id_r = m.ukam_address_id
                    WHERE candidate_rank <= ?
                    ORDER BY ukam_address_id_r, candidate_rank
                    """,
                    params=[top_n],
                )
                # Snapshot the shortlist before MatchResult drops its tables.
                # DuckDB 1.5 already materialises parameterised queries.
                if hasattr(candidates, "materialize"):
                    return candidates.materialize()
                return candidates
        finally:
            scorer._improve_top_n_matches = depth

    def _match_batch(self) -> MatchResult:
        options = _read_preparation_options(_read_manifest(self._raw_canonical, self.con))
        return AddressMatcher(
            self._raw_canonical,
            self._raw_messy,
            con=self.con,
            canonical_address_filter=self.canonical_address_filter,
            stages=self._batch_stages,
            debug_options=self.debug_options,
            cleaning_num_chunks=self.cleaning_num_chunks,
            show_progress="off",
            run_mode="low" if options.get("preparation_mode") == "low" else "medium",
        ).match()

    def _resolve_canonical_data(self, workspace: ExitStack | None = None) -> None:
        self._canonical_clean = None

    def _resolve_messy_data(self, *, show_progress: ShowProgress | None = None) -> None:
        con = self.con
        source = super()._register_messy(self._raw_messy)
        raw = _normalise_and_validate_address_input(source, dataset="messy")
        cleaned = clean_data_pre_term_frequencies(
            raw,
            con,
            num_of_chunks=self.cleaning_num_chunks,
            debug_options=self.debug_options,
            show_progress="off",
        )
        self._messy_clean = self._add_signatures(cleaned) if self._scorers else cleaned
        addresses = self._addresses
        codes = self._messy_clean.project("postcode").filter("postcode IS NOT NULL")
        if self._scorers:
            ids = self._messy_clean.project("unnest(exploding_unique_ids) AS id")
            hits = _probe("unique_id", ids)
            # Locate row groups for off-postcode hits, retaining only the actual
            # properties there. A variant may have a null postcode.
            addresses = addresses.filter(_probe("postcode", codes) | hits)
            codes = codes.union(self._locations.filter(hits).project("postcode"))
        candidates = addresses.filter(_probe("postcode", codes))
        self._canonical_clean = _materialise_relation(
            con, candidates, f"__ukam_realtime_candidates_{_uid()}", temporary=True
        )

    def _add_signatures(
        self, cleaned: duckdb.DuckDBPyRelation
    ) -> duckdb.DuckDBPyRelation:
        keys = ", ".join(
            s.source_key_generator.keys_sql_expr
            for s in _messy_lookup_strategies(self._profile)
        )
        requests = cleaned.project("clean_full_address_tokens AS __tokens").project(
            f"unnest(list_concat({keys})) AS key"
        )
        words = cleaned.project(
            "unnest(list_concat(address_without_numbers_tokenised, "
            f"{_VOCABULARY_TOKENS_SQL})) AS token"
        )
        postings = self._postings.filter(_probe("key", requests))
        frequencies = self._tf_table.filter(_probe("token", words))
        result = prepare_data_for_matching(
            cleaned,
            self.con,
            num_of_chunks=self.cleaning_num_chunks,
            dataset_role="messy",
            term_frequency_lookup=frequencies,
            inverted_index=postings,
            inverted_index_n=self._canonical_count,
            _profile=self._profile,
            _precleaned_addresses=True,
            debug_options=self.debug_options,
            show_progress="off",
        )
        # Cleaning already materialised this request's vocabulary.
        for stage in self._scorers:
            stage._unseen_vocabulary = self.con.table("__ukam__tmp_rel_tok_freq")
        return result
