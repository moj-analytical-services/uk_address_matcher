from __future__ import annotations

from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, Literal

from uk_address_matcher.cleaning.local_keys import (
    _ensure_local_key_evidence,
    _local_key_workspace,
    add_local_key_features,
)
from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _hybrid_new_blocked_pairs,
)
from uk_address_matcher.cleaning.steps.minhash import (
    _word_minhash_new_blocked_pairs,
    _WordMinHash,
)
from uk_address_matcher.linking_model import splink_model
from uk_address_matcher.linking_model.matching.stages.base_stage import MatchingStage
from uk_address_matcher.post_linkage import analyse_results
from uk_address_matcher.post_linkage.distinguishing_features import (
    learned_reranking,
    property_text,
    relation_markers,
)
from uk_address_matcher.post_linkage.distinguishing_features.name_aliases import (
    _preserve_anchored_name_aliases,
)
from uk_address_matcher.post_linkage.distinguishing_features.numeric_range import (
    NumericRangeRerankerConfig,
    ensure_numeric_range_struct,
    project_splink_predictions,
)
from uk_address_matcher.post_linkage.distinguishing_features.runner_up_acceptance import (
    _accept_shortlist,
    _acceptance_conditions,
    _source_context,
)
from uk_address_matcher.post_linkage.identify_distinguishing_tokens import (
    _improve_predictions_using_distinguishing_tokens,
    _rerank_guarded_premise_names,
)
from uk_address_matcher.sql_pipeline.helpers import (
    _drop_table_and_registered_aliases,
    _uid,
)
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason

if TYPE_CHECKING:
    import duckdb
    from splink import Linker, SettingsCreator

    from uk_address_matcher.cleaning.steps.hybrid_blocking import _HybridSidecar
    from uk_address_matcher.sql_pipeline.runner import DebugOptions


_RetrievalRoute = Literal["word", "hybrid"]
_BlockingObserver = Callable[
    [
        str,
        "duckdb.DuckDBPyRelation",
        "duckdb.DuckDBPyRelation",
        "duckdb.DuckDBPyRelation",
    ],
    None,
]

_RERANKER_COLUMNS = (
    "common_end_tokens_hist",
    "clean_full_address",
    "postcode",
    "road_1_norm",
)
_RANGE_INPUT_COLUMNS = ("numeric_range", "numeric_tokens", "flat_identity")
_RANGE_AUDIT_COLUMNS = (
    "legacy_numeric_bits",
    "numeric_range_relationship",
    "numeric_range_guard_passed",
    "numeric_range_guard_reason",
    "numeric_range_base_bits",
    "numeric_range_tf_bits",
    "numeric_range_adjustment",
)
_MINHASH_BATCH_ROWS_PER_GB = 12_500


def _materialise_splink_table(
    con: duckdb.DuckDBPyConnection,
    relation: duckdb.DuckDBPyRelation,
    purpose: str,
) -> str:
    name = f"__ukam__splink__{purpose}__{_uid()}"
    con.execute(f'CREATE TEMP TABLE "{name}" AS {relation.sql_query()}').fetchall()
    return name


def _materialise_minhash_blocked_pairs(
    con: duckdb.DuckDBPyConnection,
    source: duckdb.DuckDBPyRelation,
    canonical: duckdb.DuckDBPyRelation,
    stock_pairs: duckdb.DuckDBPyRelation,
    sidecar: _WordMinHash,
    workspace: ExitStack,
) -> str:
    # DuckDB formats an unlimited budget in PiB, beyond its byte parser's range.
    ((query_count, memory_bytes),) = con.sql(f"""
        SELECT count(*),
            CASE WHEN NOT ends_with(current_setting('memory_limit'), ' PiB')
                THEN parse_formatted_bytes(current_setting('memory_limit'))
            END
        FROM ({source.sql_query()})
    """).fetchall()
    batch_count = 1
    if memory_bytes is not None:
        # Size intermediate probe and overlap joins using the observed 8 GB run.
        batch_rows = max(1, _MINHASH_BATCH_ROWS_PER_GB * memory_bytes // 1_000_000_000)
        batch_count = max(1, (query_count + batch_rows - 1) // batch_rows)
    combined_name = _materialise_splink_table(con, stock_pairs, "minhash_blocked")
    workspace.callback(_drop_table_and_registered_aliases, con, combined_name)
    for batch in range(batch_count):
        batch_source = source
        batch_stock = stock_pairs
        if batch_count > 1:
            batch_source = source.filter(
                f"hash(ukam_address_id::BIGINT) % {batch_count} = {batch}"
            )
            batch_stock = stock_pairs.filter(
                "hash(try_cast(split_part(join_key_r, '-__-', 2) AS BIGINT)) "
                f"% {batch_count} = {batch}"
            )
        extra_pairs = _word_minhash_new_blocked_pairs(
            con, batch_source, canonical, batch_stock, sidecar
        )
        # Retrieval excludes stock candidates at UPRN level before expanding aliases.
        con.execute(f'INSERT INTO "{combined_name}" BY NAME {extra_pairs.sql_query()}')
    return combined_name


@dataclass(repr=False, kw_only=True)
class SplinkStage(MatchingStage):
    """Probabilistic matching stage built on Splink.

    Usually run after deterministic stages. Returns the winner's
    ``match_weight`` and its lead over the runner-up (``distinguishability``).

    Args:
        acceptance_profile: Sets the cut-off for accepting the top candidate
            after reranking. ``"balanced"`` is tuned for F1 (balancing precision
            and recall); ``"precision"`` prioritises fewer false matches.
        minimum_match_weight: Minimum ``match_weight`` required after reranking.
        minimum_distinguishability: Minimum distinguishability required after
            reranking. Use ``None`` to disable this minimum. When there is no
            runner-up, this minimum does not apply.
        custom_splink_settings: Optional custom Splink settings. Use ``None``
            for the bundled model.
        retain_intermediate_calculation_columns: Retain Splink comparison
            columns needed for debugging and waterfall charts.
        rerank_candidates: Apply candidate-level reranking to the Splink scores.
    """

    acceptance_profile: Literal["balanced", "precision"] = "balanced"
    minimum_match_weight: float = -20.0
    minimum_distinguishability: float | None = 0.1
    custom_splink_settings: SettingsCreator | None = field(default=None, repr=False)
    retain_intermediate_calculation_columns: bool = False
    rerank_candidates: bool = True

    _predict_threshold_match_weight: ClassVar[float] = -20
    _improve_threshold_match_weight: ClassVar[float] = -20
    _improve_top_n_matches: ClassVar[int] = 5
    _improve_use_bigrams: ClassVar[bool] = True
    _use_relation_marker_reranker: ClassVar[bool] = False
    _reranker_token_reward_multiplier: ClassVar[float] = 3.0
    _reranker_bigram_reward_multiplier: ClassVar[float] = 2.2
    _include_full_postcode_block: ClassVar[bool] = False
    _include_outside_postcode_block: ClassVar[bool] = True
    _word_minhash: _WordMinHash | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _local_keys_enabled: bool = field(default=True, init=False, repr=False, compare=False)
    # Private benchmark hook: None follows the run mode, otherwise only these
    # retrieval routes are attached.
    _retrieval_routes: frozenset[_RetrievalRoute] | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _hybrid_sidecar: _HybridSidecar | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _blocking_observer: _BlockingObserver | None = field(
        default=None, init=False, repr=False, compare=False
    )

    # Populated after find_matches runs — used by MatchResult for inspection
    linker: Linker | None = field(default=None, init=False, repr=False)
    predictions_table: str | None = field(default=None, init=False, repr=False)
    improved_predictions_table: str | None = field(default=None, init=False, repr=False)
    best_matches_table: str | None = field(default=None, init=False, repr=False)

    _owned_splink_frames: tuple = field(default=(), init=False, repr=False)
    _canonical_cache_path: str | None = field(
        default=None, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if self.acceptance_profile not in {"balanced", "precision"}:
            raise ValueError("acceptance_profile must be 'balanced' or 'precision'.")

    def _release_splink_tables(self) -> None:
        """Drop this run's Splink tables via Splink's public API."""
        for frame in self._owned_splink_frames:
            frame.drop_table_from_database_and_remove_from_cache(
                force_non_splink_table=True
            )
        self._owned_splink_frames = ()

    def find_matches(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        debug_options: DebugOptions | None = None,
        explain: bool = False,
    ) -> duckdb.DuckDBPyRelation | None:
        if explain or not df_unmatched.select("1").limit(1).fetchall():
            return None

        owned_frames: list = []
        self.linker = None
        self.predictions_table = None
        self.improved_predictions_table = None
        self.best_matches_table = None
        self._owned_splink_frames = ()
        completed = False
        workspace = ExitStack()
        try:
            source_context = _source_context(con, df_unmatched)
            if self._local_keys_enabled:
                workspace.enter_context(_local_key_workspace(con))
                df_unmatched, df_canonical = add_local_key_features(
                    con, df_unmatched, df_canonical
                )
            else:
                df_unmatched = _ensure_local_key_evidence(df_unmatched)
                df_canonical = _ensure_local_key_evidence(df_canonical)

            linker_columns = list(_RERANKER_COLUMNS)
            numeric_range_reranker = None
            if self.rerank_candidates and set(_RANGE_INPUT_COLUMNS).issubset(
                set(df_unmatched.columns).intersection(df_canonical.columns)
            ):
                numeric_range_reranker = NumericRangeRerankerConfig()
                df_unmatched = ensure_numeric_range_struct(df_unmatched)
                df_canonical = ensure_numeric_range_struct(df_canonical)
                linker_columns.extend(_RANGE_INPUT_COLUMNS)

            linker = splink_model._get_linker(
                df_addresses_to_match=df_unmatched,
                df_addresses_to_search_within=df_canonical,
                con=con,
                include_full_postcode_block=self._include_full_postcode_block,
                include_outside_postcode_block=self._include_outside_postcode_block,
                additional_columns_to_retain=linker_columns,
                retain_intermediate_calculation_columns=True,
                retain_signature_map_columns=(
                    self.retain_intermediate_calculation_columns
                ),
                settings=self.custom_splink_settings,
                owned_splink_frames=owned_frames,
                retain_matching_columns=False,
                canonical_cache_path=self._canonical_cache_path,
                project_input_columns=True,
            )

            self.linker = linker

            blocked_pairs = linker.inference.compute_blocked_pairs_for_predict_chunk()
            owned_frames.append(blocked_pairs)

            def register_pairs(name: str) -> None:
                nonlocal blocked_pairs
                blocked_pairs = linker.table_management.register_table(name, name)
                owned_frames.append(blocked_pairs)

            def append_pairs(extra_pairs: duckdb.DuckDBPyRelation, purpose: str) -> None:
                # Each retriever excludes already-blocked properties before expansion.
                combined = con.sql(
                    f"SELECT * FROM {blocked_pairs.physical_name} UNION ALL "
                    f"SELECT * FROM ({extra_pairs.sql_query()})"
                )
                combined_name = _materialise_splink_table(con, combined, purpose)
                workspace.callback(_drop_table_and_registered_aliases, con, combined_name)
                register_pairs(combined_name)

            observer = self._blocking_observer
            if observer is not None:
                observer(
                    "stock",
                    blocked_pairs.as_duckdbpyrelation(),
                    df_unmatched,
                    df_canonical,
                )
            if self._word_minhash is not None:
                register_pairs(
                    _materialise_minhash_blocked_pairs(
                        con,
                        df_unmatched,
                        df_canonical,
                        blocked_pairs.as_duckdbpyrelation(),
                        self._word_minhash,
                        workspace,
                    )
                )
                if observer is not None:
                    observer(
                        "word",
                        blocked_pairs.as_duckdbpyrelation(),
                        df_unmatched,
                        df_canonical,
                    )
            if self._hybrid_sidecar is not None:
                append_pairs(
                    _hybrid_new_blocked_pairs(
                        con,
                        df_unmatched,
                        df_canonical,
                        blocked_pairs.as_duckdbpyrelation(),
                        self._hybrid_sidecar,
                        workspace=workspace,
                    ),
                    "hybrid_blocked",
                )
            if observer is not None:
                observer(
                    "final",
                    blocked_pairs.as_duckdbpyrelation(),
                    df_unmatched,
                    df_canonical,
                )
            linker.table_management.register_blocked_pairs_for_predict(blocked_pairs)
            df_predict = linker.inference.predict(
                threshold_match_weight=self._predict_threshold_match_weight
            )
            owned_frames.append(df_predict)
            raw_prediction_ddb = df_predict.as_duckdbpyrelation()

            prediction_output = project_splink_predictions(
                con,
                raw_prediction_ddb,
                retain_intermediate_calculation_columns=(
                    self.retain_intermediate_calculation_columns
                ),
            )
            self.predictions_table = _materialise_splink_table(
                con, prediction_output, "predictions"
            )
            if self.rerank_candidates:
                prediction_columns = set(prediction_output.columns)
                df_predict_for_improvement = _preserve_anchored_name_aliases(
                    con, raw_prediction_ddb, df_unmatched
                )
                if numeric_range_reranker is None:
                    df_predict_for_improvement = project_splink_predictions(
                        con,
                        df_predict_for_improvement,
                        retain_intermediate_calculation_columns=(
                            self.retain_intermediate_calculation_columns
                        ),
                    )
                df_improved = _improve_predictions_using_distinguishing_tokens(
                    df_predict=df_predict_for_improvement,
                    con=con,
                    match_weight_threshold=self._improve_threshold_match_weight,
                    top_n_matches=self._improve_top_n_matches,
                    use_bigrams=self._improve_use_bigrams,
                    REWARD_MULTIPLIER=self._reranker_token_reward_multiplier,
                    BIGRAM_REWARD_MULTIPLIER=self._reranker_bigram_reward_multiplier,
                    additional_columns_to_retain=[
                        column
                        for column in _RERANKER_COLUMNS
                        if {f"{column}_l", f"{column}_r"} <= prediction_columns
                    ]
                    or None,
                    numeric_range_reranker=numeric_range_reranker,
                    df_addresses_to_match=df_unmatched,
                    df_addresses_to_search_within=df_canonical,
                    _projection=(
                        "full" if self.retain_intermediate_calculation_columns else "lean"
                    ),
                )
                workspace.callback(
                    _drop_table_and_registered_aliases, con, df_improved.alias
                )
                df_improved = learned_reranking.learned_reranker_relation(
                    con, df_improved
                )
                df_improved = relation_markers.improve_predictions_using_property_roles(
                    df_predict=df_improved,
                    con=con,
                )
                if self._use_relation_marker_reranker:
                    df_improved = (
                        relation_markers.improve_predictions_using_relation_markers(
                            df_predict=df_improved,
                            con=con,
                        )
                    )
                adjusted = _rerank_guarded_premise_names(con, df_improved, source_context)
                adjusted = property_text.promote_named_properties(
                    con, adjusted, source_context
                )
            else:
                adjusted = con.table(self.predictions_table).project(
                    "*, 0.0 AS mw_adjustment"
                )
            self.improved_predictions_table = _materialise_splink_table(
                con, adjusted, "improved_predictions"
            )

            shortlist = analyse_results.best_matches_with_distinguishability(
                df_predict=con.table(self.improved_predictions_table),
                df_addresses_to_match=df_unmatched,
                con=con,
                best_match_only=False,
            )
            self.best_matches_table = _materialise_splink_table(
                con, shortlist, "best_matches"
            )

            accepted = _accept_shortlist(
                con,
                con.table(self.best_matches_table),
                source_context,
                _acceptance_conditions(
                    self.acceptance_profile,
                    self.minimum_match_weight,
                    self.minimum_distinguishability,
                ),
                third_contender_floor=(
                    self.minimum_match_weight
                    if self.acceptance_profile == "balanced"
                    else None
                ),
            )
            audit_columns = "".join(
                f", {column}"
                for column in _RANGE_AUDIT_COLUMNS
                if column in shortlist.columns
            )
            result = accepted.project(f"""
                ukam_address_id_r AS ukam_address_id,
                unique_id_l AS resolved_canonical_id,
                ukam_address_id_l AS canonical_ukam_address_id,
                '{MatchReason.SPLINK.value}' AS match_reason,
                match_weight,
                distinguishability
                {audit_columns}
            """)
            workspace.close()
            completed = True
            return result
        finally:
            self._owned_splink_frames = tuple(owned_frames)
            if not completed:
                try:
                    workspace.close()
                finally:
                    self._release_splink_tables()
                    for table_name in (
                        self.predictions_table,
                        self.improved_predictions_table,
                        self.best_matches_table,
                    ):
                        if table_name is not None:
                            _drop_table_and_registered_aliases(con, table_name)
                    self.linker = None
                    self.predictions_table = None
                    self.improved_predictions_table = None
                    self.best_matches_table = None
