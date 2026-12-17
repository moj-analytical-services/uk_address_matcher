"""Memory profiles for canonical address preparation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    import duckdb

MemoryProfile = Literal["auto", "16gb", "32gb", "64gb", "uncapped"]


@dataclass(frozen=True)
class _MemoryProfileSettings:
    """Resolved execution settings for one canonical preparation memory profile."""

    name: str
    cleaning_num_chunks: int
    export_max_threads: int | None
    attach_batch_rows: int | None


_GIB = 1024**3
_MEMORY_PROFILES: dict[str, _MemoryProfileSettings] = {
    "16gb": _MemoryProfileSettings(
        name="16gb",
        cleaning_num_chunks=10,
        export_max_threads=4,
        attach_batch_rows=1_000_000,
    ),
    "32gb": _MemoryProfileSettings(
        name="32gb",
        cleaning_num_chunks=10,
        export_max_threads=8,
        attach_batch_rows=5_000_000,
    ),
    "64gb": _MemoryProfileSettings(
        name="64gb",
        cleaning_num_chunks=10,
        export_max_threads=12,
        attach_batch_rows=5_000_000,
    ),
    "uncapped": _MemoryProfileSettings(
        name="uncapped",
        cleaning_num_chunks=1,
        export_max_threads=None,
        attach_batch_rows=None,
    ),
}


def _resolve_memory_profile(
    con: duckdb.DuckDBPyConnection,
    memory_profile: MemoryProfile,
) -> _MemoryProfileSettings:
    """Resolve an explicit or auto-detected canonical preparation memory profile."""
    if memory_profile != "auto":
        profile = _MEMORY_PROFILES.get(memory_profile)
        if profile is None:
            valid = ", ".join(repr(p) for p in ("auto", *_MEMORY_PROFILES))
            raise ValueError(f"memory_profile must be one of {valid}")
        return profile

    try:
        raw_limit = con.execute("SELECT current_setting('memory_limit')").fetchall()[0][0]
        if not isinstance(raw_limit, str) or raw_limit.endswith("PiB"):
            return _MEMORY_PROFILES["16gb"]
        limit_bytes = con.execute(
            "SELECT parse_formatted_bytes(?)", [raw_limit]
        ).fetchall()[0][0]
    except Exception:
        return _MEMORY_PROFILES["16gb"]

    if not isinstance(limit_bytes, int) or limit_bytes <= 20 * _GIB:
        return _MEMORY_PROFILES["16gb"]
    if limit_bytes <= 40 * _GIB:
        return _MEMORY_PROFILES["32gb"]
    if limit_bytes <= 90 * _GIB:
        return _MEMORY_PROFILES["64gb"]
    return _MEMORY_PROFILES["uncapped"]
