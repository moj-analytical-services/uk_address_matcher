from __future__ import annotations

from functools import lru_cache
from typing import TYPE_CHECKING

from splink import SettingsCreator
from splink.internals.comparison_vector_values import compute_comparison_vector_values_sql
from splink.internals.predict import predict_from_comparison_vectors_sqls_using_settings

from uk_address_matcher.linking_model import splink_model
from uk_address_matcher.linking_model.matching.stages.splink import SplinkStage
from uk_address_matcher.sql_pipeline.helpers import _uid
from uk_address_matcher.sql_pipeline.scoring import _create_scoring_temp

if TYPE_CHECKING:
    from contextlib import ExitStack

    import duckdb


@lru_cache(maxsize=4)
def _prediction_sql(retained: tuple[str, ...], rerank: bool) -> str:
    """Compile the bundled Splink 5 model once. Never cache input rows or a linker."""
    model = splink_model._sanitise_null_comparison_levels(
        splink_model._get_model_settings_dict()
    )
    model.update(
        unique_id_column_name="ukam_address_id",
        additional_columns_to_retain=list(
            dict.fromkeys(["unique_id", "postcode", "clean_full_address", *retained])
        ),
        retain_matching_columns=False,
        retain_intermediate_calculation_columns=rerank,
    )
    settings = SettingsCreator.from_path_or_dict(model).get_settings("duckdb")
    columns = ", ".join(settings._columns_to_select_for_blocking)
    vectors = compute_comparison_vector_values_sql(
        settings._columns_to_select_for_comparison_vector_values
    )
    steps = predict_from_comparison_vectors_sqls_using_settings(
        settings, threshold_match_weight=SplinkStage._predict_threshold_match_weight
    )
    predictions = ", ".join(
        f"{step['output_table_name']} AS ({step['sql']})" for step in steps
    )
    # Let DuckDB hash each blocking key. The postcode block owns overlaps,
    # including repeated hits on the same property through different tokens.
    rule = next(
        rule["blocking_rule"]
        for rule in model["blocking_rules_to_generate_predictions"]
        if rule.get("arrays_to_explode") == ["exploding_unique_ids"]
    ).replace("l.exploding_unique_ids", "l.unique_id")
    return f"""
        WITH canonical_rows AS (
            SELECT *, 'c_' AS source_dataset FROM ({{canonical}})
        ), requests AS (
            SELECT *, 'm_' AS source_dataset FROM ({{messy}})
        ), __splink__df_blocked AS (
            SELECT {columns}, '0' AS match_key
            FROM canonical_rows l JOIN requests r ON l.postcode = r.postcode
            UNION ALL
            SELECT {columns}, '1' AS match_key
            FROM canonical_rows l JOIN (
                SELECT * REPLACE (unnest(list_distinct(exploding_unique_ids))
                                  AS exploding_unique_ids)
                FROM requests
            ) r ON ({rule}) AND (l.postcode = r.postcode) IS NOT TRUE
        ),
        __splink__df_comparison_vectors AS ({vectors}),
        {predictions}
        SELECT * FROM __splink__df_predict
    """


class _RealTimeSplinkStage(SplinkStage):
    """Run generated comparison and prediction SQL over just the retrieved rows."""

    _materialise_acceptance = True
    _numeric_tf = None

    def _predict(
        self,
        con: duckdb.DuckDBPyConnection,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        linker_columns: list[str],
        owned_frames: list,
        workspace: ExitStack,
    ) -> duckdb.DuckDBPyRelation:
        if "is_numericless" not in df_canonical.columns:
            df_canonical = df_canonical.project("*, false AS is_numericless")
        messy, canonical = splink_model._align_model_inputs(
            df_unmatched,
            df_canonical,
            con=con,
            precomputed_numeric_tf_table=(
                self._numeric_tf
                if self._numeric_tf is not None
                else splink_model._get_precomputed_numeric_tf_table(con)
            ),
        )
        shared = set(messy.columns).intersection(canonical.columns)
        retained = (
            tuple(c for c in linker_columns if c in shared)
            if self.rerank_candidates
            else ()
        )
        sql = (
            _prediction_sql(retained, self.rerank_candidates)
            .replace("{canonical}", canonical.sql_query())
            .replace("{messy}", messy.sql_query())
        )
        name = f"__ukam__tmp_realtime_predictions_{_uid()}"
        _create_scoring_temp(con, name, sql)
        return con.table(name)
