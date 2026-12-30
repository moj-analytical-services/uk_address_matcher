"""Materialise shared scoring steps, optionally retaining their SQL for reuse."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

    import duckdb

_steps: ContextVar[dict[str, str] | None] = ContextVar("scoring_steps", default=None)


def _recording_scoring_steps() -> bool:
    return _steps.get() is not None


@contextmanager
def _record_scoring_steps() -> Iterator[dict[str, str]]:
    steps: dict[str, str] = {}
    token = _steps.set(steps)
    try:
        yield steps
    finally:
        _steps.reset(token)


def _create_scoring_table(relation: duckdb.DuckDBPyRelation, name: str) -> None:
    if (steps := _steps.get()) is not None:
        steps[name] = relation.sql_query()
    relation.create(name)


def _create_scoring_temp(con: duckdb.DuckDBPyConnection, name: str, sql: str) -> None:
    if (steps := _steps.get()) is not None:
        steps[name] = sql
    con.execute(f'CREATE TEMP TABLE "{name}" AS {sql}').fetchall()
