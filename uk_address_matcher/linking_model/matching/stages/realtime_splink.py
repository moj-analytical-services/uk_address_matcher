from __future__ import annotations

import re
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from functools import lru_cache
from typing import TYPE_CHECKING

from splink import SettingsCreator
from splink.internals.comparison_vector_values import compute_comparison_vector_values_sql
from splink.internals.predict import predict_from_comparison_vectors_sqls_using_settings

from uk_address_matcher.cleaning.steps.unseen_tokens import _with_unseen_words
from uk_address_matcher.linking_model import splink_model
from uk_address_matcher.linking_model.matching.stages.splink import SplinkStage
from uk_address_matcher.sql_pipeline.helpers import _uid
from uk_address_matcher.sql_pipeline.scoring import (
    _create_scoring_temp,
    _record_scoring_steps,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    import duckdb

    from uk_address_matcher.sql_pipeline.runner import DebugOptions

_INSPECTION = ("predictions_table", "improved_predictions_table", "best_matches_table")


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


@contextmanager
def _scoring_optimizers(
    con: duckdb.DuckDBPyConnection, *, replay: bool
) -> Iterator[None]:
    # Do not prune empty staging tables or expand the model's large IN lists.
    disabled = {"statistics_propagation", "in_clause"}
    if replay:
        # DuckDB 2 rebinds table reads on EXECUTE. Avoid re-analysing the
        # fitted trees there, but keep subexpression reuse in 1.x cached plans.
        disabled.add("common_subexpressions")
    previous = con.sql("SELECT current_setting('disabled_optimizers')").fetchall()[0][0]
    disabled.update(filter(None, previous.split(",")))
    con.execute("SET disabled_optimizers = ?", [",".join(sorted(disabled))])
    try:
        yield
    finally:
        con.execute("SET disabled_optimizers = ?", [previous])


@dataclass(repr=False, kw_only=True)
class _RealTimeSplinkStage(SplinkStage):
    """Run generated comparison and prediction SQL over just the retrieved rows."""

    prepare_scoring: bool = True
    _materialise_acceptance = True
    _workspace: ExitStack | None = field(
        default=None, init=False, repr=False, compare=False
    )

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
        numeric_tf = "__ukam__tmp_numeric_term_frequencies"
        if self.prepare_scoring:
            # The prepared statements outlive the cleaning tables.
            con.execute(f"CREATE TABLE {self._catalog}.frequencies AS FROM {numeric_tf}")
            numeric_tf = f"{self._catalog}.frequencies"
        messy, canonical = splink_model._align_model_inputs(
            df_unmatched,
            df_canonical,
            con=con,
            precomputed_numeric_tf_table=con.table(numeric_tf),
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

    def close(self) -> None:
        if self._workspace is not None:
            self._workspace.close()
            self._workspace = None

    def _prepare(
        self, con: duckdb.DuckDBPyConnection, steps: dict[str, str], workspace: ExitStack
    ) -> None:
        # Only qualify names generated by this execution of the shared stage.
        prefix = self._catalog
        names = re.compile(
            r'(?<!\w)(?:main\.)?"?(' + "|".join(map(re.escape, steps)) + r')\b"?'
        )
        queries = {name: names.sub(rf"{prefix}.\1", sql) for name, sql in steps.items()}
        for name, sql in queries.items():
            con.execute(f"CREATE TABLE {prefix}.{name} AS SELECT * FROM ({sql}) LIMIT 0")

        self._statements = []
        for name, sql in queries.items():
            statement = f"{prefix}_{name}"
            target = f"{prefix}.{name}"
            con.execute(f"PREPARE {statement} AS INSERT INTO {target} {sql}")
            workspace.callback(con.execute, f"DEALLOCATE {statement}")
            self._statements.append((target, statement))

    def find_matches(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        df_unmatched: duckdb.DuckDBPyRelation,
        df_canonical: duckdb.DuckDBPyRelation,
        debug_options: DebugOptions | None = None,
        explain: bool = False,
    ) -> duckdb.DuckDBPyRelation | None:
        if not self.prepare_scoring or explain:
            return super().find_matches(
                con, stage_name, df_unmatched, df_canonical, debug_options, explain
            )
        # Local names depend on the current postcode candidates. Materialise
        # their evidence with the inputs, outside the reusable scoring plans.
        with ExitStack() as workspace:
            messy, canonical = self._local_key_inputs(
                con, df_unmatched, df_canonical, workspace
            )
            messy = _with_unseen_words(con, messy, self._unseen_vocabulary)
            return self._score(con, stage_name, {"messy": messy, "canonical": canonical})

    def _score(
        self,
        con: duckdb.DuckDBPyConnection,
        stage_name: str,
        inputs: dict[str, duckdb.DuckDBPyRelation],
    ) -> duckdb.DuckDBPyRelation | None:
        key = (
            self.acceptance_profile,
            self.minimum_match_weight,
            self.minimum_distinguishability,
            self.rerank_candidates,
            self._improve_top_n_matches,
            [(rel.columns, rel.types) for rel in inputs.values()],
        )
        if self._workspace is not None:
            if self._key == key:
                with _scoring_optimizers(con, replay=True):
                    return self._execute(con, inputs)
            self.close()
        with ExitStack() as workspace:
            # Isolate table definitions from per-request temporary DDL.
            self._catalog = prefix = f"ukam_plans_{_uid()}"
            con.execute(f"ATTACH ':memory:' AS {prefix}")
            workspace.callback(con.execute, f"DETACH {prefix}")
            for name, rel in inputs.items():
                con.execute(f"CREATE TABLE {prefix}.{name} AS {rel.sql_query()}")
            with _record_scoring_steps() as steps:
                result = super().find_matches(
                    con,
                    stage_name,
                    con.table(f"{prefix}.messy"),
                    con.table(f"{prefix}.canonical"),
                )
            if result is None:
                return None
            self._outputs = {attr: getattr(self, attr) for attr in _INSPECTION}
            steps["__scored"] = result.sql_query()
            with _scoring_optimizers(con, replay=False):
                self._prepare(con, steps, workspace)
            for name in inputs:
                con.execute(f"DELETE FROM {prefix}.{name}")
            self._key = key
            self._workspace = workspace.pop_all()
            return result

    def _execute(
        self, con: duckdb.DuckDBPyConnection, inputs: dict[str, duckdb.DuckDBPyRelation]
    ) -> duckdb.DuckDBPyRelation:
        # Insert and clear in one transaction so old rows do not accumulate.
        commands = [
            f"INSERT INTO {self._catalog}.{name} {rel.sql_query()}"
            for name, rel in inputs.items()
        ]
        commands.extend(f"EXECUTE {statement}" for _, statement in self._statements)
        # Each MatchResult owns its inspection tables across later matches.
        for attr, source in self._outputs.items():
            name = f"__ukam__splink__{attr}_{_uid()}"
            commands.append(f"CREATE TEMP TABLE {name} AS FROM {self._catalog}.{source}")
            setattr(self, attr, name)
        output = f"__ukam__tmp_scored_{_uid()}"
        commands.append(f"CREATE TEMP TABLE {output} AS FROM {self._catalog}.__scored")
        commands.extend(f"DELETE FROM {target}" for target, _ in self._statements)
        commands.extend(f"DELETE FROM {self._catalog}.{name}" for name in inputs)
        con.begin()
        try:
            con.execute(";\n".join(commands))
            con.commit()
        except BaseException:
            con.rollback()
            raise
        return con.table(output)
