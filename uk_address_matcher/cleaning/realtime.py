"""Reusable input pipelines for a sequential real-time worker."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.chunking_strategies import _numbered_projection
from uk_address_matcher.cleaning.pipelines import (
    QUEUE_PRE_TF,
    _cleaned_columns,
    _ensure_postcode_column,
    _term_frequency_stages,
)
from uk_address_matcher.cleaning.steps.inverted_index import (
    _lookup_keys_in_inverted_index,
    _messy_lookup_strategies,
)
from uk_address_matcher.cleaning.steps.token_parsing import _mark_numericless
from uk_address_matcher.sql_pipeline.helpers import _uid, package_resource_read_sql
from uk_address_matcher.sql_pipeline.prepared import _prepare_inserts
from uk_address_matcher.sql_pipeline.runner import create_sql_pipeline

if TYPE_CHECKING:
    from collections.abc import Iterator

    from duckdb import DuckDBPyConnection, DuckDBPyRelation

    from uk_address_matcher.run_modes import _RunProfile


@dataclass
class _PreparedInputs:
    con: DuckDBPyConnection
    profile: _RunProfile
    count: int
    frequencies: DuckDBPyRelation
    postings: DuckDBPyRelation
    _workspace: ExitStack = field(init=False, default_factory=ExitStack)
    _schema: tuple | None = field(init=False, default=None)

    def close(self) -> None:
        self._workspace.close()
        self._schema = None

    def _pipeline(
        self, source: str, target: str, stages: list, resource: str, bindings: str = ""
    ) -> tuple[str, str]:
        cat = self._catalog
        root = self.con.table(f"{cat}.{source}").project("*").set_alias("root_" + _uid(4))
        pipeline = create_sql_pipeline(self.con, root, stages)
        sql = pipeline.generate_cte_pipeline_sql()
        read = package_resource_read_sql("uk_address_matcher.data", resource)
        self.con.execute(f"CREATE TABLE {cat}.ref_{target} AS {read}")
        sql = sql.replace(read, f"SELECT * FROM {cat}.ref_{target}")
        query = f"""
            WITH {pipeline.root_alias} AS (FROM {cat}.{source}) {bindings}
            SELECT * FROM ({sql})
        """
        return f"{cat}.{target}", query

    def _queries(self, raw: DuckDBPyRelation) -> Iterator[tuple[str, str]]:
        cat = self._catalog
        inputs = {"raw": raw, "vocab": self.frequencies, "postings": self.postings}
        for name, rel in inputs.items():
            self.con.execute(
                f"CREATE TABLE {cat}.{name} AS FROM ({rel.sql_query()}) LIMIT 0"
            )
        numeric = package_resource_read_sql(
            "uk_address_matcher.data", "numeric_token_frequencies.parquet"
        )
        self.con.execute(f"CREATE TABLE {cat}.numeric_tf AS {numeric}")
        yield self._pipeline("raw", "clean", QUEUE_PRE_TF, "address_abbreviations.json")
        columns = self.con.table(f"{cat}.clean").columns
        stages = [
            *_term_frequency_stages(numeric_range="numeric_range" in columns),
            _lookup_keys_in_inverted_index(
                _messy_lookup_strategies(self.profile),
                token_column="clean_full_address_tokens",
            ),
            _mark_numericless(replace_existing="is_numericless" in columns),
        ]
        yield self._pipeline(
            "clean",
            "features",
            stages,
            "common_end_tokens.csv",
            f"""
                , __ukam__tmp_rel_tok_freq AS (FROM {cat}.vocab)
                , __ukam__tmp_numeric_term_frequencies AS (FROM {cat}.numeric_tf)
                , __ukam_inverted_index AS (FROM {cat}.postings)
                , __ukam_index_meta AS (SELECT {max(self.count, 1)}::BIGINT AS n)
            """,
        )

    def clean(self, raw: DuckDBPyRelation) -> DuckDBPyRelation:
        raw = _ensure_postcode_column(raw)
        raw = raw.project(_numbered_projection(raw.columns))
        schema = raw.columns, raw.types
        if schema != self._schema:
            self.close()
            self._catalog = cat = f"ukam_inputs_{_uid()}"
            self.con.execute(f"ATTACH ':memory:' AS {cat}")
            self._workspace.callback(self.con.execute, f"DETACH {cat}")
            (_, self._clean), (_, self._features) = _prepare_inserts(
                self.con, self._workspace, self._queries(raw)
            )
            self._schema = schema
        cat = self._catalog
        self.con.execute(f"""
            INSERT INTO {cat}.raw {raw.sql_query()};
            EXECUTE {self._clean};
            DELETE FROM {cat}.raw
        """)
        return _cleaned_columns(self.con.table(f"{cat}.clean"))

    def features(
        self, frequencies: DuckDBPyRelation, postings: DuckDBPyRelation
    ) -> DuckDBPyRelation:
        cat = self._catalog
        # MatchResult owns a snapshot, even when a later request changes schema.
        output = f"__ukam__processed_messy_{_uid()}"
        self.con.execute(f"""
            INSERT INTO {cat}.vocab {frequencies.sql_query()};
            INSERT INTO {cat}.postings {postings.sql_query()};
            EXECUTE {self._features};
            CREATE TEMP TABLE {output} AS FROM {cat}.features;
            CREATE TEMP TABLE __ukam__tmp_rel_tok_freq AS FROM {cat}.vocab;
            CREATE TEMP VIEW __ukam__tmp_numeric_term_frequencies AS
                FROM {cat}.numeric_tf;
            DELETE FROM {cat}.clean;
            DELETE FROM {cat}.features;
            DELETE FROM {cat}.vocab;
            DELETE FROM {cat}.postings
        """)
        return _cleaned_columns(self.con.table(output))
