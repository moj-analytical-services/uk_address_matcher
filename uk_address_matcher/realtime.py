"""Small, independent requests against a local prepared canonical snapshot."""

from __future__ import annotations

from dataclasses import fields
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import duckdb
from duckdb import ColumnExpression, ConstantExpression

from uk_address_matcher.address_matcher import AddressMatcher
from uk_address_matcher.cleaning.chunking_strategies import (
    prepare_data_for_matching,
)
from uk_address_matcher.cleaning.materialisation import _materialise_relation
from uk_address_matcher.cleaning.pipelines import (
    QUEUE_CLEAN_FULL_ADDRESS,
    QUEUE_PRE_TF,
    _ensure_postcode_column,
)
from uk_address_matcher.cleaning.steps.inverted_index import (
    _messy_lookup_strategies,
    _token_array_expression,
)
from uk_address_matcher.cleaning.steps.token_parsing import (
    _parse_out_numbers,
    _parse_out_sub_premise,
    _parse_out_sub_premise_location,
)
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
    prepare_canonical_folder,
)
from uk_address_matcher.sql_pipeline.helpers import _register_relation, _uid
from uk_address_matcher.sql_pipeline.runner import _request_aliases, create_sql_pipeline

if TYPE_CHECKING:
    from contextlib import ExitStack

    from uk_address_matcher._typing import PrepareCanonicalInput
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


def prepare_canonical_folder_for_realtime(
    data: PrepareCanonicalInput,
    output_folder: str | Path,
    *,
    con: duckdb.DuckDBPyConnection,
    num_of_chunks: int = 10,
    output_chunk_count: int = 1,
    overwrite: bool = False,
    show_progress: ShowProgress = "auto",
) -> None:
    """Prepare a local low-mode snapshot and its optional Parquet lookups."""
    root = _local_folder(output_folder)
    prepare_canonical_folder(
        data,
        root,
        con=con,
        cleaning_num_chunks=num_of_chunks,
        output_chunk_count=output_chunk_count,
        preparation_mode="low",
        overwrite=overwrite,
        show_progress=show_progress,
    )
    prepare_realtime_index(root, con=con)


def _matches_any(column: str, values: list):
    key = ColumnExpression(column)
    literals = [ConstantExpression(v) for v in values if v is not None]
    expr = key.isin(*literals) if literals else ConstantExpression(False)
    return expr | key.isnull() if None in values else expr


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
    """Match small requests using full postcode and bigram/trigram postings.

    Reuse one matcher per connection and close each result. Supply fresh input
    to match() for each subsequent request. A prepared folder is immutable for
    the lifetime of this matcher. Hybrid retrieval, local context
    and live linker inspection are unavailable.

    Defaults run exact matching, then Splink, reranking and learned
    acceptance with a minimum match weight of 12. Use a SplinkStage with
    rerank_candidates=False to use rule-based acceptance on raw scores.
    Experimental prepare_scoring=True compiles the scoring stages on first use
    with DuckDB 1.5.6. Give this worker its own in-memory database and use
    autocommit. Preparation temporarily changes database optimiser settings.
    Reuse it sequentially and call close() before closing the connection.
    For postcode-only retrieval without scoring, pass
    `stages=[ExactMatchStage(), UniqueTrigramStage()]`.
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
            stages = [
                ExactMatchStage(),
                SplinkStage(minimum_match_weight=12),
            ]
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
        self._scored = any(isinstance(stage, SplinkStage) for stage in self.stages)
        if not self._scored:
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
        for stage in self.stages:
            if isinstance(stage, SplinkStage):
                stage._local_keys_enabled = False

    def close(self) -> None:
        """Release prepared scoring plans without closing the caller's connection."""
        for stage in self.stages:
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
        # The snapshot was opened at construction. Resolve the candidate slice
        # only once the request has been cleaned.
        self._canonical_clean = None

    def _resolve_messy_data(self, *, show_progress: ShowProgress | None = None) -> None:
        con = self.con
        raw = _ensure_postcode_column(
            _normalise_and_validate_address_input(self._raw_messy, dataset="messy")
        )
        replace = "EXCLUDE (ukam_address_id)" if "ukam_address_id" in raw.columns else ""
        numbered = raw.project(
            f"row_number() over ()::INTEGER AS ukam_address_id, * {replace}"
        )
        source = f"__ukam__tmp_realtime_input_{_uid()}"
        _register_relation(con, source, numbered)
        numbered = con.table(source)
        if not numbered.limit(1).fetchall():
            raise ValueError("Supplied address table has no records.")
        stages = (
            QUEUE_PRE_TF
            if self._scored
            else [
                *QUEUE_CLEAN_FULL_ADDRESS,
                _parse_out_sub_premise,
                _parse_out_sub_premise_location,
                _parse_out_numbers,
            ]
        )
        pipeline = create_sql_pipeline(con, numbered, stages)
        name = f"__ukam_realtime_clean_{_uid()}"
        if self.debug_options is not None:
            sql = pipeline.run(self.debug_options).sql_query()
        else:
            sql = pipeline.generate_cte_pipeline_sql()
        con.execute(f"CREATE TEMP TABLE {name} AS {sql}").fetchall()
        cleaned = con.table(name)
        postcodes = cleaned.project("postcode").filter("postcode IS NOT NULL").distinct()
        codes = [row[0] for row in postcodes.fetchall()]
        addresses = self._addresses
        if self._scored:
            self._messy_clean = self._add_signatures(cleaned)
            candidates = self._messy_clean.project(
                "unnest(exploding_unique_ids) AS id"
            ).distinct()
            ids = [row[0] for row in candidates.fetchall()]
            id_filter = _matches_any("unique_id", ids)
            locations = self._locations.filter(id_filter).project("postcode").distinct()
            # Postcode locates row groups. Keep only the actual hits outside
            # the input postcodes, including any variants with a null postcode.
            addresses = addresses.filter(_matches_any("postcode", codes) | id_filter)
            codes = list(set(codes).union(row[0] for row in locations.fetchall()))
        else:
            self._messy_clean = cleaned
        self._canonical_clean = _materialise_relation(
            con,
            addresses.filter(_matches_any("postcode", codes)),
            f"__ukam_realtime_candidates_{_uid()}",
            temporary=True,
        )

    def _add_signatures(
        self, cleaned: duckdb.DuckDBPyRelation
    ) -> duckdb.DuckDBPyRelation:
        token_column = (
            "clean_full_address_tokens"
            if "clean_full_address_tokens" in cleaned.columns
            else "clean_full_address"
        )
        tokens = _token_array_expression(token_column)
        strategies = _messy_lookup_strategies(self._profile)
        keys = ", ".join(s.source_key_generator.keys_sql_expr for s in strategies)
        requests = (
            cleaned.project(f"{tokens} AS __tokens")
            .project(f"unnest(list_concat({keys})) AS key")
            .distinct()
        )
        postings = self._postings.filter(
            _matches_any("key", [row[0] for row in requests.fetchall()])
        )
        words = cleaned.project(
            "unnest(list_concat(address_without_numbers_tokenised, "
            f"{_VOCABULARY_TOKENS_SQL})) AS token"
        ).distinct()
        frequencies = self._tf_table.filter(
            _matches_any("token", [row[0] for row in words.fetchall()])
        )
        for stage in self.stages:
            if isinstance(stage, SplinkStage):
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
