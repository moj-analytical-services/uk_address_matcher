from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, Literal, Self

from uk_address_matcher.cleaning.local_keys import (
    _ensure_local_key_evidence,
    _fuzzy_name_candidates,
    _lettered_flat_aliases,
    _local_key_workspace,
    add_local_key_features,
)
from uk_address_matcher.cleaning.rehydration.token_views import _with_flat_comparison_text
from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _hybrid_new_blocked_pairs,
)
from uk_address_matcher.cleaning.steps.unseen_tokens import _with_unseen_words
from uk_address_matcher.linking_model import splink_model
from uk_address_matcher.linking_model.matching.stages._sql_helpers import run_sql_pipeline
from uk_address_matcher.linking_model.matching.stages.base_stage import (
    MatchingStage,
    _cleanup_matching_input_aliases,
)
from uk_address_matcher.linking_model.matching.stages.local_keys import (
    _local_key_recovery,
)
from uk_address_matcher.post_linkage import analyse_results
from uk_address_matcher.post_linkage.distinguishing_features import (
    learned_reranking,
    property_text,
    relation_markers,
)
from uk_address_matcher.post_linkage.distinguishing_features.acceptance import (
    _accept_shortlist,
    _apply_contextual_acceptance,
    _contextual_eligibility,
    _learned_reports_with_support,
    _source_context,
)
from uk_address_matcher.post_linkage.distinguishing_features.name_aliases import (
    _preserve_anchored_name_aliases,
)
from uk_address_matcher.post_linkage.distinguishing_features.numeric_range import (
    NumericRangeRerankerConfig,
    ensure_numeric_range_struct,
    project_splink_predictions,
)
from uk_address_matcher.post_linkage.identify_distinguishing_tokens import (
    _improve_predictions_using_distinguishing_tokens,
    _rerank_guarded_premise_names,
)
from uk_address_matcher.sql_pipeline.helpers import (
    _drop_table_and_registered_aliases,
    _quote_identifier,
    _uid,
)
from uk_address_matcher.sql_pipeline.match_reasons import MatchReason

if TYPE_CHECKING:
    import duckdb
    from splink import Linker, SettingsCreator

    from uk_address_matcher.cleaning.steps.hybrid_blocking import _HybridSidecar
    from uk_address_matcher.sql_pipeline.runner import DebugOptions


def _materialise_splink_table(
    con: duckdb.DuckDBPyConnection,
    relation: duckdb.DuckDBPyRelation,
    purpose: str,
    *,
    storage: Literal["TABLE", "VIEW"] = "TABLE",
) -> str:
    name = f"__ukam__splink__{purpose}__{_uid()}"
    con.execute(f'CREATE TEMP {storage} "{name}" AS {relation.sql_query()}').fetchall()
    return name


def _with_prediction_addresses(
    con: duckdb.DuckDBPyConnection,
    predictions: duckdb.DuckDBPyRelation,
    canonical: duckdb.DuckDBPyRelation,
    messy: duckdb.DuckDBPyRelation,
    columns: list[str],
) -> duckdb.DuckDBPyRelation:
    """Store address evidence once per scored row, preserving Splink's column order."""
    joins = []
    for side, addresses in (("l", canonical), ("r", messy)):
        rows = con.sql(f"""
            SELECT ukam_address_id, {", ".join(columns)}
            FROM ({addresses.sql_query()}) AS addresses
            SEMI JOIN ({predictions.sql_query()}) AS p
              ON addresses.ukam_address_id = p.ukam_address_id_{side}
        """)
        table = _materialise_splink_table(con, rows, f"addresses_{side}")
        joins.append(
            f"JOIN {table} {side} ON p.ukam_address_id_{side} = {side}.ukam_address_id"
        )

    fields = [f"p.{_quote_identifier(column)}" for column in predictions.columns]
    position = predictions.columns.index("unique_id_l")
    fields[position:position] = [
        f"{side}.{column} AS {column}_{side}" for column in columns for side in ("l", "r")
    ]
    return con.sql(f"""
        SELECT {", ".join(fields)}
        FROM ({predictions.sql_query()}) AS p
        {" ".join(joins)}
    """)


@dataclass(repr=False, kw_only=True)
class SplinkStage(MatchingStage):
    """Probabilistic matching stage built on Splink.

    With the bundled model and reranking, ``match_confidence`` ranges from
    0 to 1. Higher scores mean stronger support for the chosen property.

    Args:
        acceptance_profile: ``"balanced"`` (default) aims to match more addresses.
            ``"precision"`` applies stricter checks to reduce incorrect matches.
        minimum_match_confidence: Optional inclusive minimum from 0 to 1
            applied after the profile. Requires the bundled model and reranking.
        custom_splink_settings: Optional custom Splink settings. Character
            retrieval is disabled so the custom blocking rules are respected.
            Use ``None`` for the bundled model.
        retain_intermediate_calculation_columns: Retain Splink comparison
            columns needed for debugging and waterfall charts.
    """

    acceptance_profile: Literal["balanced", "precision"] = "balanced"
    minimum_match_confidence: float | None = None
    custom_splink_settings: SettingsCreator | None = field(default=None, repr=False)
    retain_intermediate_calculation_columns: bool = False
    _reranker_enabled: bool = field(default=True, init=False)
    _classifier_enabled: bool = field(default=True, init=False)

    _predict_threshold_match_weight: ClassVar[float] = -20
    _improve_threshold_match_weight: ClassVar[float] = -20
    _improve_top_n_matches: ClassVar[int] = 5
    _improve_use_bigrams: ClassVar[bool] = True
    _use_relation_marker_reranker: ClassVar[bool] = False
    _reranker_token_reward_multiplier: ClassVar[float] = 3.0
    _reranker_bigram_reward_multiplier: ClassVar[float] = 2.2
    _include_full_postcode_block: ClassVar[bool] = False
    _include_outside_postcode_block: ClassVar[bool] = True
    _rates_codes: duckdb.DuckDBPyRelation | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _local_keys_enabled: bool = field(default=True, init=False, repr=False, compare=False)
    _hybrid_sidecar: _HybridSidecar | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _unseen_vocabulary: duckdb.DuckDBPyRelation | None = field(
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

        minimum = self.minimum_match_confidence
        if minimum is not None:
            if (
                isinstance(minimum, bool)
                or not isinstance(minimum, (float, int))
                or not 0 <= minimum <= 1
            ):
                raise ValueError("minimum_match_confidence must be between 0 and 1.")
            if not self._uses_confidence:
                raise ValueError("minimum_match_confidence requires bundled reranking.")

    @property
    def _uses_confidence(self) -> bool:
        return (
            self._reranker_enabled
            and self._classifier_enabled
            and self.custom_splink_settings is None
        )

    def _disable_classifier(self) -> Self:
        """Use rule-based acceptance on this stage, without calibrated confidence."""
        if self.minimum_match_confidence is not None:
            raise ValueError("minimum_match_confidence requires the classifier.")
        self._classifier_enabled = False
        return self

    def _disable_reranker(self) -> Self:
        """Use raw Splink weights. The classifier needs reranked features."""
        self._disable_classifier()
        self._reranker_enabled = False
        return self

    def _release_splink_tables(self) -> None:
        """Drop this run's Splink tables via Splink's public API."""
        for frame in self._owned_splink_frames:
            frame.drop_table_from_database_and_remove_from_cache(
                force_non_splink_table=True
            )
        self._owned_splink_frames = ()

    def run(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        results_table: str,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        debug_options: DebugOptions | None = None,
        explain: bool = False,
    ) -> None:
        super().run(
            con,
            stage_name,
            results_table,
            df_unmatched,
            df_canonical,
            debug_options,
            explain,
        )
        if (
            explain
            or not self._local_keys_enabled
            or not self._uses_confidence
            or self.acceptance_profile != "balanced"
            or self.minimum_match_confidence is not None
            or "local_key_index" not in df_canonical.columns
        ):
            return

        # The runner's lazy unmatched relation now excludes accepted Splink rows.
        matches = run_sql_pipeline(
            con,
            [_local_key_recovery(results_table)],
            "local_key",
            df_unmatched,
            df_canonical,
            debug_options,
        )
        self._write_matches_to_results(con, "local_key", results_table, matches)
        _cleanup_matching_input_aliases(con)

    def find_matches(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        debug_options: DebugOptions | None = None,
        explain: bool = False,
    ) -> duckdb.DuckDBPyRelation | None:
        if self.minimum_match_confidence is not None and not self._uses_confidence:
            raise ValueError("minimum_match_confidence requires the classifier.")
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
            incoming = df_unmatched
            canonical_addresses = df_canonical
            if self._local_keys_enabled:
                workspace.enter_context(_local_key_workspace(con))
                df_unmatched, df_canonical = add_local_key_features(
                    con, df_unmatched, df_canonical
                )
            else:
                df_unmatched = _ensure_local_key_evidence(df_unmatched)
                df_canonical = _ensure_local_key_evidence(df_canonical)

            reranker_columns = (
                "common_end_tokens_hist",
                "clean_full_address",
                "postcode",
                "road_1_norm",
            )
            linker_columns = list(reranker_columns)
            shared_columns = set(df_unmatched.columns).intersection(df_canonical.columns)
            range_inputs = NumericRangeRerankerConfig.input_columns
            numeric_range_reranker = None
            if self._reranker_enabled and set(range_inputs).issubset(shared_columns):
                numeric_range_reranker = NumericRangeRerankerConfig()
                df_unmatched = ensure_numeric_range_struct(df_unmatched)
                df_canonical = ensure_numeric_range_struct(df_canonical)
                linker_columns.extend(range_inputs)

            if self.custom_splink_settings is None or splink_model._uses_unseen_evidence(
                self.custom_splink_settings.create_settings_dict("duckdb")
            ):
                if (
                    self._unseen_vocabulary is not None
                    and "_unseen" not in df_unmatched.columns
                ):
                    df_unmatched = _with_unseen_words(
                        con, df_unmatched, self._unseen_vocabulary
                    )
                df_unmatched = splink_model._ensure_unseen_evidence(df_unmatched)
                df_canonical = splink_model._ensure_unseen_evidence(df_canonical)

            flat_aliases = None
            linker_input = df_unmatched
            if self.custom_splink_settings is None and "road_1_norm" in shared_columns:
                flat_aliases = _lettered_flat_aliases(con, df_unmatched, df_canonical)
                linker_input = _with_flat_comparison_text(con, df_unmatched, flat_aliases)

            if self.custom_splink_settings is None:
                # Compute once, before Splink reads its input for blocking and scoring.
                candidates = _fuzzy_name_candidates(con, incoming, canonical_addresses)
                names = _materialise_splink_table(con, candidates, "name_candidates")
                workspace.callback(_drop_table_and_registered_aliases, con, names)
                linker_input = con.sql(f"""
                    SELECT s.* REPLACE (
                        CASE WHEN f.fuzzy_id IS NULL
                            OR list_contains(exploding_unique_ids, f.fuzzy_id)
                            THEN exploding_unique_ids
                            ELSE list_append(exploding_unique_ids, f.fuzzy_id)
                        END AS exploding_unique_ids
                    )
                    FROM ({linker_input.sql_query()}) s
                    LEFT JOIN {names} f USING (ukam_address_id)
                """)

            defer_addresses = (
                self._uses_confidence
                and not self.retain_intermediate_calculation_columns
                and set(linker_columns).issubset(shared_columns)
            )
            linker = splink_model._get_linker(
                df_addresses_to_match=linker_input,
                df_addresses_to_search_within=df_canonical,
                con=con,
                include_full_postcode_block=self._include_full_postcode_block,
                include_outside_postcode_block=self._include_outside_postcode_block,
                additional_columns_to_retain=[] if defer_addresses else linker_columns,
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
            blocking = workspace.enter_context(ExitStack())
            blocking.callback(
                blocked_pairs.drop_table_from_database_and_remove_from_cache
            )

            if self._hybrid_sidecar is not None:
                # Retrieval excludes already-blocked properties before expansion.
                with ExitStack() as retrieval:
                    extra_pairs = _hybrid_new_blocked_pairs(
                        con,
                        df_unmatched,
                        df_canonical,
                        blocked_pairs.as_duckdbpyrelation(),
                        self._hybrid_sidecar,
                        workspace=retrieval,
                    )
                    combined = con.sql(
                        f"SELECT * FROM {blocked_pairs.physical_name} UNION ALL "
                        f"SELECT * FROM ({extra_pairs.sql_query()})"
                    )
                    name = _materialise_splink_table(con, combined, "hybrid_blocked")
                blocking.close()
                blocking.callback(_drop_table_and_registered_aliases, con, name)
                blocked_pairs = linker.table_management.register_table(name, name)
                blocking.callback(
                    blocked_pairs.drop_table_from_database_and_remove_from_cache,
                    force_non_splink_table=True,
                )
            linker.table_management.register_blocked_pairs_for_predict(blocked_pairs)
            df_predict = linker.inference.predict(
                threshold_match_weight=self._predict_threshold_match_weight
            )
            owned_frames.append(df_predict)
            blocking.close()
            raw_prediction_ddb = df_predict.as_duckdbpyrelation()
            if defer_addresses:
                raw_prediction_ddb = _with_prediction_addresses(
                    con, raw_prediction_ddb, df_canonical, df_unmatched, linker_columns
                )

            prediction_output = project_splink_predictions(
                con,
                raw_prediction_ddb,
                retain_intermediate_calculation_columns=(
                    self.retain_intermediate_calculation_columns
                ),
            )
            # The result owns df_predict for the lifetime of this inspection view.
            self.predictions_table = _materialise_splink_table(
                con, prediction_output, "predictions", storage="VIEW"
            )
            if self._reranker_enabled:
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
                        for column in reranker_columns
                        if {f"{column}_l", f"{column}_r"} <= prediction_columns
                    ]
                    or None,
                    numeric_range_reranker=numeric_range_reranker,
                    df_addresses_to_match=df_unmatched,
                    df_addresses_to_search_within=df_canonical,
                    _projection=(
                        "full" if self.retain_intermediate_calculation_columns else "lean"
                    ),
                    _retain_acceptance_features=self._uses_confidence,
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
                    con,
                    adjusted,
                    source_context,
                    _retain_acceptance_features=self._uses_confidence,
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

            best = con.table(self.best_matches_table)
            accepted = _accept_shortlist(
                con,
                best,
                source_context,
                self._improve_threshold_match_weight,
                profile="balanced" if self._uses_confidence else self.acceptance_profile,
            )
            if self._uses_confidence:
                evidence = con.table(self.improved_predictions_table)
                if numeric_range_reranker is None:
                    evidence = evidence.project(
                        "*, 0.0::DOUBLE AS numeric_range_adjustment"
                    )
                reports = _learned_reports_with_support(
                    con,
                    accepted,
                    best,
                    evidence,
                    raw_prediction_ddb,
                    canonical=canonical_addresses,
                )
                frozen = _materialise_splink_table(con, reports, "first_pass")
                eligibility = _contextual_eligibility(
                    con,
                    best,
                    source_context,
                    self._improve_threshold_match_weight,
                )
                if (
                    self._hybrid_sidecar is not None
                    and flat_aliases is not None
                    and {"sub_premise_role", "sub_premise_identifier"} <= shared_columns
                ):
                    # Without a postcode the alternate spelling is evidence for
                    # contextual review only. Keep the original Splink comparison.
                    flat_aliases = flat_aliases.union(
                        _lettered_flat_aliases(
                            con, df_unmatched, df_canonical, missing_postcode=True
                        )
                    )
                accepted = _apply_contextual_acceptance(
                    con,
                    best,
                    con.table(frozen),
                    eligibility,
                    self.acceptance_profile,
                    self._predict_threshold_match_weight,
                    canonical=canonical_addresses,
                    flat_aliases=flat_aliases,
                    rates_codes=self._rates_codes,
                    source=source_context,
                )
                if self.minimum_match_confidence is not None:
                    accepted = accepted.filter(
                        f"match_confidence >= {float(self.minimum_match_confidence)}"
                    )
            else:
                accepted = accepted.project("*, NULL::DOUBLE AS match_confidence")
            audit_columns = "".join(
                f", {column}"
                for column in NumericRangeRerankerConfig.audit_columns
                if column in best.columns
            )
            result = accepted.project(f"""
                ukam_address_id_r AS ukam_address_id,
                unique_id_l AS resolved_canonical_id,
                ukam_address_id_l AS canonical_ukam_address_id,
                '{MatchReason.SPLINK.value}' AS match_reason,
                match_weight,
                distinguishability,
                match_confidence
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
