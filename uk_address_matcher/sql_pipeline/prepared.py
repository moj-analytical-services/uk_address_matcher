"""Prepare request SQL against stable DuckDB staging tables."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from contextlib import ExitStack, contextmanager

import duckdb


@contextmanager
def _plan_optimizers(
    con: duckdb.DuckDBPyConnection, *, replay: bool = False, optimize: bool = False
) -> Iterator[None]:
    # DuckDB 2.0.0 rebinds optimised table reads on every EXECUTE.
    if not (replay or optimize) and duckdb.__version__ == "2.0.0":
        enabled = con.sql("SELECT current_setting('enable_optimizer')").fetchall()[0][0]
        con.execute("PRAGMA disable_optimizer")
        try:
            yield
        finally:
            if enabled:
                con.execute("PRAGMA enable_optimizer")
        return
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


def _prepare_inserts(
    con: duckdb.DuckDBPyConnection,
    workspace: ExitStack,
    queries: Iterable[tuple[str, str]],
    *,
    optimize: str | None = None,
) -> list[tuple[str, str]]:
    # Each query may read the previous target. Finish all DDL before PREPARE
    # because a later schema change invalidates the plans in this catalogue.
    steps = {}
    for target, sql in queries:
        con.execute(f"CREATE TABLE {target} AS FROM ({sql}) LIMIT 0")
        steps[target] = sql

    statements = []
    for target, sql in steps.items():
        statement = target.replace(".", "_")
        with _plan_optimizers(con, optimize=target == optimize):
            con.execute(f"PREPARE {statement} AS INSERT INTO {target} {sql}")
        workspace.callback(con.execute, f"DEALLOCATE {statement}")
        statements.append((target, statement))
    return statements
