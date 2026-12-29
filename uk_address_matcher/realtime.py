"""Small, independent requests against a local prepared canonical snapshot."""

from __future__ import annotations

from dataclasses import fields
from pathlib import Path
from tempfile import TemporaryDirectory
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
from uk_address_matcher.helpers.path_parsing import is_remote_folder_reference
from uk_address_matcher.linking_model.matching.stages import (
    ExactMatchStage,
    SplinkStage,
    UniqueTrigramStage,
)
from uk_address_matcher.linking_model.matching.stages.base_stage import _StageList
from uk_address_matcher.linking_model.matching.stages.prepared_splink import (
    _PreparedRealTimeSplinkStage,
)
from uk_address_matcher.linking_model.matching.stages.realtime_splink import (
    _RealTimeSplinkStage,
)
from uk_address_matcher.prepare_canonical import (
    MANIFEST_FILENAME,
    _ParquetArtefactSettings,
    _sha256_file,
    _write_parquet_artefact,
    load_prepared_canonical_data,
)
from uk_address_matcher.sql_pipeline.helpers import _register_relation, _uid
from uk_address_matcher.sql_pipeline.runner import _request_aliases

if TYPE_CHECKING:
    from contextlib import ExitStack

    from uk_address_matcher.linking_model.address_record import AddressRecord
    from uk_address_matcher.linking_model.matching.stages import MatchingStage
    from uk_address_matcher.logging.progress import ShowProgress
    from uk_address_matcher.post_linkage.match_result import MatchResult
    from uk_address_matcher.sql_pipeline.runner import DebugOptions


def _local_folder(folder: str | Path) -> Path:
    if not isinstance(folder, (str, Path)) or is_remote_folder_reference(folder):
        raise ValueError("Realtime matching requires a local prepared folder.")
    return Path(folder)


def _lookup_folder(folder: Path) -> Path:
    # Bind lookups to a specific snapshot, including all canonical chunks.
    return folder / "ukam_realtime_v1" / _sha256_file(folder / MANIFEST_FILENAME)


def prepare_realtime_index(folder: str | Path, *, con: duckdb.DuckDBPyConnection) -> None:
    """Optionally accelerate an existing local snapshot without re-cleaning it.

    Write sorted, narrow Parquets so equality probes can skip row groups.
    Sorting can spill to DuckDB's temp directory. The original files stay intact.
    """
    root = _local_folder(folder)
    if not (root / MANIFEST_FILENAME).is_file():
        raise ValueError("A prepared manifest is required to build realtime lookups.")
    target = _lookup_folder(root)
    if target.is_dir():
        return
    prepared = load_prepared_canonical_data(root, con, _include_postcode_features=False)
    target.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as tmp:
        for name, relation, column in (
            ("postings", prepared.inverted_index, "key"),
            ("frequencies", prepared.term_frequencies, "token"),
            ("locations", prepared.addresses.project("unique_id, postcode"), "unique_id"),
        ):
            _write_parquet_artefact(
                con,
                relation,
                Path(tmp) / f"{name}.parquet",
                settings=_ParquetArtefactSettings(
                    row_group_size=8192,
                    sort_columns=(column,),
                    max_threads=2,
                    compression_level=1,
                ),
            )
        Path(tmp).rename(target)


def _probe(column: str, keys: duckdb.DuckDBPyRelation):
    """Use literals to prune Parquet row groups for small lookups only."""
    key = ColumnExpression(column)
    values = [row[0] for row in keys.distinct().fetchall()]
    literals = [ConstantExpression(v) for v in values if v is not None]
    match = key.isin(*literals) if literals else ConstantExpression(False)
    return match | key.isnull() if None in values else match


def _realtime_stage(stage: MatchingStage, prepare_scoring: bool = False) -> MatchingStage:
    if isinstance(stage, UniqueTrigramStage):
        return stage
    if isinstance(stage, ExactMatchStage) and not stage.inward_postcode_levenshtein:
        return stage
    if (
        type(stage) is SplinkStage
        and stage.custom_splink_settings is None
        and not stage.retain_intermediate_calculation_columns
    ):
        options = {f.name: getattr(stage, f.name) for f in fields(SplinkStage) if f.init}
        if prepare_scoring:
            return _PreparedRealTimeSplinkStage(**options)
        return _RealTimeSplinkStage(**options)
    raise ValueError(
        "Use ExactMatchStage(), UniqueTrigramStage() or "
        "SplinkStage() with the bundled model and no intermediate columns "
        "for realtime matching. Use AddressMatcher for other stages."
    )


class RealTimeAddressMatcher(AddressMatcher):
    """Match up to 100 records per call against one immutable local snapshot.

    Uses postcode and signature retrieval without hybrid or local context.
    Uses the batch defaults for exact matching, Splink, reranking and
    learned acceptance. Close results after use and pass new inputs to match().

    Experimental prepare_scoring=True needs a dedicated DuckDB 1.5.6 database
    in autocommit mode. Reuse sequentially and close before disconnecting.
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
        prepare_scoring: bool = False,
    ):
        if prepare_scoring and duckdb.__version__ != "1.5.6":
            raise ValueError("Experimental prepared scoring requires DuckDB 1.5.6.")
        root = _local_folder(canonical_addresses)
        if stages is None:
            stages = _default_stages()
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
        self._scorers = [s for s in self.stages if isinstance(s, SplinkStage)]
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
            stage._local_keys_enabled = False

    def close(self) -> None:
        """Release prepared scoring plans without closing the caller's connection."""
        for stage in self._scorers:
            if isinstance(stage, _PreparedRealTimeSplinkStage):
                stage.close()

    @classmethod
    def available_stages(cls) -> list[type[MatchingStage]]:
        """Supported stages. Splink uses the bundled model."""
        return _StageList([ExactMatchStage, UniqueTrigramStage, SplinkStage])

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
            return super().match()

    def _resolve_canonical_data(self, workspace: ExitStack | None = None) -> None:
        self._canonical_clean = None

    def _resolve_messy_data(self, *, show_progress: ShowProgress | None = None) -> None:
        if self._raw_messy.limit(101).count("*").fetchall()[0][0] > 100:
            raise ValueError(
                "RealTimeAddressMatcher accepts up to 100 records per call. "
                "Use AddressMatcher for larger batches."
            )
        con = self.con
        source = f"__ukam__tmp_realtime_input_{_uid()}"
        _register_relation(con, source, self._raw_messy)
        raw = _normalise_and_validate_address_input(con.table(source), dataset="messy")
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
        for stage in self._scorers:
            stage._unseen_vocabulary = frequencies
        return prepare_data_for_matching(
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
