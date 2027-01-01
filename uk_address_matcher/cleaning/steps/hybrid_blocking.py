from __future__ import annotations

import logging
import shutil
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import TYPE_CHECKING, TypedDict
from uuid import uuid4

from duckdb import Error as DuckDBError

from uk_address_matcher.analysis.sql_helpers import sql_literal
from uk_address_matcher.cleaning.materialisation import (
    _materialise_relation,
    _parquet_preserves_type,
)
from uk_address_matcher.helpers.path_parsing import (
    is_remote_folder_reference,
    join_remote_path,
)
from uk_address_matcher.run_modes import _HYBRID_RETRIEVAL_POLICY
from uk_address_matcher.sql_pipeline.helpers import (
    _drop_table_and_registered_aliases,
    _uid,
)

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation

    from uk_address_matcher.run_modes import _RunProfile

logger = logging.getLogger("uk_address_matcher")
_COMPACT_ADDRESS = "array_to_string(clean_full_address_tokens, '')"
_CHANNELS = ("prefix", "bands")
_HYBRID_DIRNAME = "ukam_hybrid"


@dataclass(frozen=True)
class _HybridConfig:
    gram_length: int = 4
    prefix_length: int = 8
    local_length: int = 24
    df_sample_modulus: int = 16
    df_sample_seed: int = 927
    minimum_df: int = 10
    maximum_df: int = 20_000
    unseen_df: int = 10
    exponent: float = 0.4
    seed: int = 726
    bands: int = 4
    prefix_cap: int = 96
    band_cap: int = 96
    score_floor: float = 0.82
    max_new_properties: int = 1

    @property
    def components(self) -> dict[str, dict[str, object]]:
        """Describe each separately reusable stored component."""
        dictionary = {
            "format_version": 1,
            "text": _COMPACT_ADDRESS,
            "gram_length": self.gram_length,
            "gram_key": "(hash(substr(t, j, gram_length)) & 4294967295)::UINTEGER",
            "document_frequency": "distinct sampled properties * modulus",
            "sample": f"hash(u, {self.df_sample_seed}) % {self.df_sample_modulus} = 0",
            "sample_modulus": self.df_sample_modulus,
            "minimum_df": self.minimum_df,
            "maximum_df": self.maximum_df,
            "value_type": "USMALLINT",
        }
        return {
            "dictionary": dictionary,
            "prefix": {
                "format_version": 1,
                "text": _COMPACT_ADDRESS,
                "length": self.prefix_length,
                "key": f"(hash(left(t, {self.prefix_length})) & 4294967295)::UINTEGER",
                "cap": self.prefix_cap,
                "oversized_postings": "discard",
            },
            "bands": {
                "format_version": 1,
                "dictionary": dictionary,
                "span": self.local_length,
                "gram_length": self.gram_length,
                "bands": self.bands,
                "rows_per_band": 2,
                "race_hash": f"hash(g, race::INTEGER, {self.seed})",
                "priority": (
                    "-ln(greatest(1e-15, race_hash / 18446744073709551616.0)) "
                    f"* pow(v::INTEGER, {self.exponent})"
                ),
                "priority_type": "DOUBLE",
                "missing_df": self.unseen_df,
                "band_key": "(hash(band, left_g, right_g) & 4294967295)::UINTEGER",
                "cap": self.band_cap,
                "oversized_postings": "discard",
            },
        }

    @property
    def query_policy(self) -> dict[str, object]:
        return {
            "prefix_probes": "window,delete,swap",
            "band_probes": "winner_winner,runner_up_winner,winner_runner_up",
            "shortlist": "jaro_winkler + 0.06 equal digits - 0.09 different digits",
            "score_floor": self.score_floor,
            "max_new_properties": self.max_new_properties,
            "expand_all_canonical_aliases": True,
        }


_HYBRID_CONFIG = _HybridConfig()


def _profile_hybrid_config(profile: _RunProfile) -> _HybridConfig:
    if profile.mode == "high":
        return _HYBRID_CONFIG
    return replace(_HYBRID_CONFIG, prefix_cap=24, bands=3, band_cap=48)


@dataclass(frozen=True)
class _HybridSidecar:
    grams: DuckDBPyRelation
    prefix: DuckDBPyRelation | None
    bands: DuckDBPyRelation | None
    config: _HybridConfig = _HYBRID_CONFIG
    priorities: str | None = None

    @property
    def priorities_sql(self) -> str:
        if self.priorities is not None:
            return self.priorities
        return f"({_priorities_sql(f'({self.grams.sql_query()})', self.config)})"


def _h32(arguments: str) -> str:
    return f"(hash({arguments}) & 4294967295)::UINTEGER"


def _grams(text: str, config: _HybridConfig) -> str:
    width = config.gram_length
    return (
        f"unnest(list_transform(range(1, len({text}) - {width - 2}), "
        f"lambda j: {_h32(f'substr({text}, j, {width})')}))"
    )


def _race_hash(race: int, config: _HybridConfig) -> str:
    return f"hash(g, {race}::INTEGER, {config.seed})"


def _priority(race: int, df: str, config: _HybridConfig) -> str:
    return (
        f"-ln(greatest(1e-15, {_race_hash(race, config)} / 18446744073709551616.0)) "
        f"* pow({df}, {config.exponent})"
    )


def _priorities_sql(grams: str, config: _HybridConfig) -> str:
    races = ", ".join(
        f"{_priority(i, 'v::INTEGER', config)} AS p{i}" for i in range(2 * config.bands)
    )
    return f"SELECT g, {races} FROM {grams}"


def _cache_priorities(
    con: DuckDBPyConnection, sidecar: _HybridSidecar, workspace: ExitStack
) -> _HybridSidecar:
    """Score each known gram once per dictionary and connection."""
    config = sidecar.config
    logger.info(
        "Character retrieval: prefix cap %s; MinHash %s bands, posting cap %s, "
        "%s-grams over the first %s compact characters",
        config.prefix_cap,
        config.bands,
        config.band_cap,
        config.gram_length,
        config.local_length,
    )
    name = f"__ukam_hybrid_priorities_{_uid()}"
    workspace.callback(_drop_table_and_registered_aliases, con, name)
    con.execute(
        f"CREATE TEMP TABLE {name} AS "
        + _priorities_sql(f"({sidecar.grams.sql_query()})", sidecar.config)
    ).fetchall()
    return replace(sidecar, priorities=name)


def _hybrid_fingerprint(con: DuckDBPyConnection, config: _HybridConfig) -> list[str]:
    gram = _h32(f"substr('10DOWNING', 1, {config.gram_length})")
    band = _h32("0::INTEGER, g, 1234567890::UINTEGER")
    sample = config.df_sample_seed
    values = con.sql(f"""
        SELECT g, {_race_hash(0, config)}, {band},
            hash(1::BIGINT, {sample}), hash('1'::VARCHAR, {sample})
        FROM (SELECT {gram} AS g)
    """).fetchall()[0]
    # DuckDB's hash implementation may change across versions.
    legacy = con.sql("SELECT hash(20261201, 0, 0, 'UKAM_MINHASH')").fetchall()[0][0]
    return [*(str(value) for value in values), str(legacy)]


def _band_keys_sql(
    source: str, priorities: str, *, query: bool, config: _HybridConfig = _HYBRID_CONFIG
) -> str:
    races = range(2 * config.bands)
    priced = ", ".join(
        f"coalesce(p.p{i}, {_priority(i, f'{config.unseen_df}::INTEGER', config)}) "
        f"AS p{i}"
        for i in races
    )
    winners = ", ".join(f"min(p{i}) AS m{i}, arg_min(g, p{i}) AS w{i}" for i in races)
    # Queries also probe each race's runner-up. A second scalar pass is cheaper than
    # arg_min(g, p, 2); a repeated winning gram is its own runner-up, as with arg_min.
    runners = ", ".join(
        f"any_value(w{i}) AS w{i}, CASE WHEN count(*) FILTER (WHERE p{i} = m{i}) > 1 "
        f"THEN any_value(w{i}) ELSE arg_min(g, p{i}) FILTER (WHERE p{i} > m{i}) "
        f"END AS s{i}"
        for i in races
    )
    pairs = (("w", "w"), ("s", "w"), ("w", "s")) if query else (("w", "w"),)
    probes = ", ".join(
        f"{{'band': {band}, 'l': {a}{2 * band}, 'r': {b}{2 * band + 1}}}"
        for band in range(config.bands)
        for a, b in pairs
    )
    signatures = (
        f"SELECT id, {runners} FROM priced JOIN winners USING (id) GROUP BY id"
        if query
        else "FROM winners"
    )
    return f"""
        WITH priced AS MATERIALIZED (
            SELECT id, g, {priced}
            FROM (
                SELECT id, {_grams(f"left(t, {config.local_length})", config)} AS g
                FROM {source}
            ) LEFT JOIN {priorities} p USING (g)
        ), winners AS (SELECT id, {winners} FROM priced GROUP BY id),
        signatures AS ({signatures}),
        probes AS (SELECT id, unnest([{probes}]) AS p FROM signatures)
        SELECT DISTINCT id, {_h32("p.band, p.l, p.r")} AS k FROM probes
        WHERE p.l IS NOT NULL AND p.r IS NOT NULL
    """


def _prefix_probes_sql(source: str, config: _HybridConfig) -> str:
    width = config.prefix_length
    return f"""
        WITH variants AS (
            SELECT id, substr(t, j, {width}) AS x
            FROM {source}, range(1, len(t)-{width - 2}) s(j)
            UNION ALL
            SELECT id, t[:j-1] || t[j+1:{width + 1}]
            FROM {source}, range(1, {width + 1}) s(j) WHERE len(t) >= {width + 1}
            UNION ALL
            SELECT id, t[:j-1] || t[j+1] || t[j] || t[j+2:{width}]
            FROM {source}, range(1, {width}) s(j) WHERE len(t) >= {width}
        )
        SELECT DISTINCT id, {_h32("x")} AS k FROM variants
    """


def _copy(
    con: DuckDBPyConnection,
    sql: str,
    path: str | Path,
    *,
    options: str = "COMPRESSION_LEVEL 1",
) -> int:
    return con.execute(
        f"COPY ({sql}) TO '{sql_literal(str(path))}' "
        f"(FORMAT PARQUET, COMPRESSION ZSTD, {options})"
    ).fetchall()[0][0]


def _read(con: DuckDBPyConnection, paths: list[Path]) -> str:
    relation = con.read_parquet([str(p) for p in paths], hive_partitioning=False)
    return f"({relation.sql_query()})"


def _hybrid_batch_size(con: DuckDBPyConnection) -> int:
    # DuckDB's byte parser cannot represent the unlimited budget it formats in PiB.
    threads, memory = con.sql("""
        SELECT current_setting('threads')::BIGINT,
            CASE WHEN NOT ends_with(current_setting('memory_limit'), ' PiB')
                THEN parse_formatted_bytes(current_setting('memory_limit'))
            END
    """).fetchall()[0]
    memory = float("inf") if memory is None else memory
    if memory < 1.8e9:
        return 90_000
    if threads >= 8 and memory >= 12e9:
        return 2_000_000
    if threads >= 6 and memory >= 2.7e9:
        return 640_000
    return 400_000


class _HybridBuild(TypedDict):
    aliases: int
    properties: int
    property_type: str
    components: dict[str, dict[str, object]]
    build: dict[str, int | float]


def _build_hybrid_index(
    con: DuckDBPyConnection,
    canonical: DuckDBPyRelation,
    output: Path,
    scratch: Path,
    *,
    config: _HybridConfig = _HYBRID_CONFIG,
    batch_size: int | None = None,
    shard_size: int | None = None,
) -> _HybridBuild:
    source = canonical.project(
        f"ukam_address_id AS aid, unique_id AS u, {_COMPACT_ADDRESS} AS t"
    )
    aid_type, id_type, _ = source.types
    if not _parquet_preserves_type(id_type) or aid_type.id not in {
        "integer",
        "bigint",
        "uinteger",
        "ubigint",
    }:
        raise ValueError(
            "Hybrid retrieval requires a Parquet-compatible property ID and integer "
            "alias IDs."
        )
    aliases, valid_ids, unique_aliases, properties = source.aggregate(
        "count(*), count(try_cast(aid AS BIGINT)), count(DISTINCT aid), count(DISTINCT u)"
    ).fetchall()[0]
    if (
        not aliases
        or valid_ids != aliases
        or unique_aliases != aliases
        or source.filter("u IS NULL").limit(1).fetchall()
    ):
        raise ValueError(
            "Hybrid retrieval requires non-null property IDs and unique, non-null "
            "alias IDs."
        )

    batch_size = _hybrid_batch_size(con) if batch_size is None else batch_size
    shard_size = (
        max(1_200_000, batch_size * 12 // 5) if shard_size is None else shard_size
    )
    if min(batch_size, shard_size) < 1:
        raise ValueError("Hybrid batch and shard sizes must be positive.")
    batches, shards = ceil(aliases / batch_size), ceil(aliases / shard_size)
    started = perf_counter()
    logger.info(
        "Building hybrid dictionary+prefix+bands: %s aliases, %s partitions, %s shards",
        aliases,
        batches,
        shards,
    )
    parts = scratch / "aliases"
    _copy(
        con,
        f"SELECT u, t, hash(u) % {batches} AS bucket FROM ({source.sql_query()})",
        parts,
        options="COMPRESSION_LEVEL 1, PARTITION_BY (bucket)",
    )
    partitions = [sorted(p.glob("*.parquet")) for p in sorted(parts.glob("bucket=*"))]
    logger.info("Hybrid aliases partitioned: %.1f s", perf_counter() - started)
    dictionary = output / "dictionary.parquet"
    sample = (
        f"hash(u, {config.df_sample_seed}) % {config.df_sample_modulus} = 0 "
        f"AND len(t) >= {config.gram_length}"
    )
    partial_dfs = []
    for i, paths in enumerate(partitions):
        path = scratch / f"df-{i}.parquet"
        # Sampling before gram expansion keeps the DF pass proportional to 1/16.
        _copy(
            con,
            f"""
            SELECT g, count(DISTINCT u) AS df
            FROM (SELECT u, {_grams("t", config)} AS g
                  FROM {_read(con, paths)} WHERE {sample})
            GROUP BY g
            """,
            path,
        )
        partial_dfs.append(path)
    gram_count = _copy(
        con,
        f"""
        SELECT g, least({config.maximum_df}, greatest({config.minimum_df},
            sum(df) * {config.df_sample_modulus}))::USMALLINT AS v
        FROM {_read(con, partial_dfs)} GROUP BY g ORDER BY g
        """,
        dictionary,
        options="PARQUET_VERSION V2, COMPRESSION_LEVEL 9",
    )
    for path in partial_dfs:
        path.unlink()
    report: dict[str, dict[str, object]] = {
        "dictionary": {
            "grams": gram_count,
            "files": {dictionary.name: _file_entry(dictionary, gram_count)},
        }
    }
    logger.info(
        "Hybrid gram dictionary ready: %s entries, %.1f s",
        gram_count,
        perf_counter() - started,
    )

    with ExitStack() as workspace:
        sidecar = _cache_priorities(
            con,
            _HybridSidecar(con.read_parquet(str(dictionary)), None, None, config=config),
            workspace,
        )
        report |= _build_postings(
            con,
            partitions,
            output,
            scratch,
            config=config,
            priorities=sidecar.priorities_sql,
            shards=shards,
            started=started,
        )
    for paths in partitions:
        for path in paths:
            path.unlink(missing_ok=True)
    return {
        "aliases": aliases,
        "properties": properties,
        "property_type": str(id_type),
        "components": report,
        "build": {
            "batch_size": batch_size,
            "shard_size": shard_size,
            "partitions": batches,
            "shards": shards,
            "seconds": round(perf_counter() - started, 3),
        },
    }


def _file_entry(path: Path, rows: int) -> dict[str, int]:
    return {"rows": rows, "size_bytes": path.stat().st_size}


def _build_postings(
    con: DuckDBPyConnection,
    partitions: list[list[Path]],
    output: Path,
    scratch: Path,
    *,
    config: _HybridConfig,
    priorities: str,
    shards: int,
    started: float,
) -> dict[str, dict[str, object]]:
    # Keeping cap + 1 distinct IDs per batch preserves the global oversize test.
    cap_probe = (
        f"CASE WHEN channel = 'prefix' THEN {config.prefix_cap + 1} "
        f"ELSE {config.band_cap + 1} END"
    )
    prefix_key = _h32(f"left(t, {config.prefix_length})")
    band_keys = _band_keys_sql("aliases", priorities, query=False, config=config)
    memberships = []
    for i, paths in enumerate(partitions):
        path = scratch / f"members-{i}.parquet"
        _copy(
            con,
            f"""
            WITH aliases AS MATERIALIZED (
                SELECT row_number() OVER () AS id, u, t FROM {_read(con, paths)}
            ), memberships AS (
                SELECT 'prefix' AS channel, {prefix_key} AS k, u FROM aliases
                WHERE len(t) >= {config.prefix_length}
                UNION ALL
                SELECT 'bands' AS channel, k, u FROM ({band_keys}) JOIN aliases USING (id)
            )
            SELECT channel, k, min(DISTINCT u, {cap_probe}) AS ids, k % {shards} AS bucket
            FROM memberships GROUP BY channel, k ORDER BY bucket
            """,
            path,
            options="COMPRESSION_LEVEL 1, ROW_GROUP_SIZE 8192",
        )
        memberships.append(path)
    logger.info(
        "Hybrid memberships staged; capping %s key shards, %.1f s",
        shards,
        perf_counter() - started,
    )

    retained = []
    source_members = _read(con, memberships)
    counts = {
        channel: {"oversized_keys": 0, "keys": 0, "memberships": 0}
        for channel in _CHANNELS
    }
    for shard in range(shards):
        path = scratch / f"retained-{shard}.parquet"
        # A property belongs to only one partition; each partial list is distinct.
        capped = con.sql(f"""
            SELECT channel, k, min(u, {cap_probe}) AS ids
            FROM (
                SELECT channel, k, unnest(ids) AS u
                FROM {source_members} WHERE bucket = {shard}
            )
            GROUP BY channel, k
        """)
        name = f"__ukam_hybrid_cap_{_uid()}"
        try:
            capped = _materialise_relation(con, capped, name, temporary=True)
            for channel, dropped, keys, members in capped.aggregate(
                f"channel, count(*) FILTER (WHERE len(ids) = {cap_probe}), "
                f"count(*) FILTER (WHERE len(ids) < {cap_probe}), "
                f"coalesce(sum(len(ids)) FILTER (WHERE len(ids) < {cap_probe}), 0)",
                "channel",
            ).fetchall():
                counts[channel]["oversized_keys"] += dropped
                counts[channel]["keys"] += keys
                counts[channel]["memberships"] += members
            _copy(
                con,
                f"""
                SELECT channel, k, ids, hash(ids) % {shards} AS bucket
                FROM {name} WHERE len(ids) < {cap_probe} ORDER BY bucket
                """,
                path,
                options="COMPRESSION_LEVEL 1, ROW_GROUP_SIZE 8192",
            )
        finally:
            _drop_table_and_registered_aliases(con, name)
        retained.append(path)
    for path in memberships:
        path.unlink()

    logger.info("Hybrid caps applied: %.1f s", perf_counter() - started)
    unpacked = _read(con, retained)
    report: dict[str, dict[str, object]] = {}
    for channel in _CHANNELS:
        files: dict[str, dict[str, int]] = {}
        for shard in range(shards):
            filename = f"{channel}-{shard:05}.parquet"
            rows = _copy(
                con,
                f"""
                SELECT ids, list(k ORDER BY k) AS ks FROM {unpacked}
                WHERE channel = '{channel}' AND bucket = {shard}
                GROUP BY ids ORDER BY ids[1], ks[1]
                """,
                output / filename,
                options="PARQUET_VERSION V1, COMPRESSION_LEVEL 3",
            )
            files[filename] = _file_entry(output / filename, rows)
        report[channel] = {**counts[channel], "files": files}
    for path in retained:
        path.unlink()
    logger.info("Hybrid postings packed: %.1f s", perf_counter() - started)
    return report


def _write_hybrid_sidecar(
    con: DuckDBPyConnection,
    canonical_paths: list[str],
    folder: str | Path,
    *,
    config: _HybridConfig,
) -> tuple[dict[str, object], list[str | Path]]:
    remote = is_remote_folder_reference(folder)
    directory = _HYBRID_DIRNAME
    if not remote:
        directory += f"/{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid4().hex[:8]}"
    with TemporaryDirectory(prefix="ukam-hybrid-") as temporary:
        staging = Path(temporary)
        built, scratch = staging / "built", staging / "scratch"
        built.mkdir()
        scratch.mkdir()
        build = _build_hybrid_index(
            con, con.read_parquet(canonical_paths), built, scratch, config=config
        )
        paths: list[str | Path] = []
        if remote:
            for name, component in build["components"].items():
                filename = f"{name}.parquet"
                shards = sorted(built.glob(f"{name}*.parquet"))
                target = join_remote_path(str(folder), f"{directory}/{filename}")
                level = 9 if name == "dictionary" else 3
                rows = _copy(
                    con,
                    f"FROM {_read(con, shards)}",
                    target,
                    options=f"COMPRESSION_LEVEL {level}",
                )
                component["files"] = {filename: {"rows": rows}}
                paths.append(target)
        else:
            target = Path(folder) / directory
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                shutil.move(built, target)
            except OSError:
                shutil.rmtree(target, ignore_errors=True)
                raise
            paths = sorted(target.glob("*.parquet"))
    policies = config.components
    return {
        **build,
        "policy_id": _HYBRID_RETRIEVAL_POLICY,
        "directory": directory,
        "hash_fingerprint": _hybrid_fingerprint(con, config),
        "query_policy": config.query_policy,
        "components": {
            name: report | {"policy": policies[name]}
            for name, report in build["components"].items()
        },
    }, paths


def _load_hybrid_sidecar(
    folder: str | Path,
    con: DuckDBPyConnection,
    *,
    manifest: dict[str, object],
    config: _HybridConfig = _HYBRID_CONFIG,
) -> _HybridSidecar:
    mode = "high" if config.bands == _HYBRID_CONFIG.bands else "medium"
    remote = is_remote_folder_reference(folder)
    try:
        block = manifest.get("hybrid")
        if not isinstance(block, dict):
            raise ValueError("components are missing")
        if (
            block["policy_id"] != _HYBRID_RETRIEVAL_POLICY
            or block["hash_fingerprint"] != _hybrid_fingerprint(con, config)
            or block["query_policy"] != config.query_policy
        ):
            raise ValueError("incompatible with this UKAM or DuckDB version")
        row_counts = manifest.get("row_counts")
        if not isinstance(row_counts, dict) or block["aliases"] != row_counts.get(
            "canonical_addresses"
        ):
            raise ValueError("built for a different canonical snapshot")
        snapshot = block.get("snapshot_sha256", {})
        files = manifest.get("files", {})
        if (
            not isinstance(snapshot, dict)
            or not isinstance(files, dict)
            or any(
                files.get(name, {}).get("sha256") != sha
                for name, sha in snapshot.items()
                if sha is not None
            )
        ):
            raise ValueError("built for a different canonical snapshot")

        relations = {}
        for name, policy in config.components.items():
            component = block["components"][name]
            found = component["policy"]
            bounds = {"prefix": ("cap",), "bands": ("cap", "bands")}.get(name, ())
            # High postings serve Medium by applying its caps and probing fewer bands.
            if found | {key: policy[key] for key in bounds} != policy or any(
                not isinstance(found.get(key), int) or found[key] < policy[key]
                for key in bounds
            ):
                raise ValueError(f"stale {name} policy")
            files = component["files"]
            if not files:
                raise ValueError(f"{name} has no files")
            schema = (
                [("g", "UINTEGER"), ("v", "USMALLINT")]
                if name == "dictionary"
                else [("ids", f"{block['property_type']}[]"), ("ks", "UINTEGER[]")]
            )
            paths = []
            for filename, metadata in sorted(files.items()):
                relative = f"{block['directory']}/{filename}"
                path = (
                    join_remote_path(str(folder), relative)
                    if remote
                    else str(Path(folder) / relative)
                )
                if not remote and Path(path).stat().st_size != metadata["size_bytes"]:
                    raise ValueError(f"{filename} size mismatch")
                relation = con.read_parquet(path)
                if (
                    list(zip(relation.columns, map(str, relation.types))) != schema
                    or relation.count("*").fetchall()[0][0] != metadata["rows"]
                ):
                    raise ValueError(f"{filename} schema or row count mismatch")
                paths.append(path)
            relations[name] = con.read_parquet(paths)
    except (OSError, DuckDBError, KeyError, TypeError, ValueError) as exc:
        raise ValueError(
            f"Character retrieval in '{folder}': {exc}. Re-run "
            f"prepare_canonical_folder(..., preparation_mode='{mode}', "
            "overwrite=True), or use run_mode='low'."
        ) from exc
    return _HybridSidecar(
        relations["dictionary"], relations["prefix"], relations["bands"], config
    )


@contextmanager
def _derive_hybrid(
    con: DuckDBPyConnection,
    canonical: DuckDBPyRelation,
    *,
    config: _HybridConfig = _HYBRID_CONFIG,
) -> Iterator[_HybridSidecar]:
    """Build a temporary hybrid index for in-memory canonical input."""
    with ExitStack() as workspace:
        output = Path(workspace.enter_context(TemporaryDirectory(prefix="ukam-hybrid-")))
        scratch = output / "scratch"
        scratch.mkdir()
        _build_hybrid_index(con, canonical, output, scratch, config=config)
        sidecar = _HybridSidecar(
            con.read_parquet(str(output / "dictionary.parquet")),
            con.read_parquet(str(output / "prefix-*.parquet")),
            con.read_parquet(str(output / "bands-*.parquet")),
            config,
        )
        yield _cache_priorities(con, sidecar, workspace)


def _shortlist_sql(hits: str, queries: str, aliases: str, config: _HybridConfig) -> str:
    return f"""
        WITH comparisons AS (
            SELECT q, u, s.t AS x, a.t AS y, s.digits AS an, a.digits AS bn
            FROM {hits} JOIN {queries} s ON q = s.id JOIN {aliases} a USING (u)
            WHERE y IS NOT NULL AND y <> ''
        ), adjustments AS (
            SELECT q, u, x, y,
                CASE WHEN an = '' OR bn = '' THEN 0.0
                     WHEN an = bn THEN 0.06 ELSE -0.09 END::DOUBLE AS adjustment
            FROM comparisons
        ), scores AS (
            -- Leave room for rounding at the inclusive adjusted-score threshold.
            SELECT q, u, max(jaro_winkler_similarity(
                x, y, {config.score_floor} - adjustment - 1e-12
            ) + adjustment) AS score
            FROM adjustments GROUP BY q, u
        )
        SELECT q, u, score FROM scores WHERE score >= {config.score_floor}
        QUALIFY row_number() OVER (PARTITION BY q ORDER BY score DESC, u)
            <= {config.max_new_properties}
    """


def _missing_postcode_unit_hits(
    source: DuckDBPyRelation, canonical: DuckDBPyRelation
) -> str | None:
    """Find properties by an explicit unit on the same numbered road."""
    keys = (
        "road_1_norm",
        "numeric_token_1",
        "sub_premise_role",
        "sub_premise_identifier",
    )
    if "postcode" not in source.columns or not set(keys).issubset(
        set(source.columns).intersection(canonical.columns)
    ):
        return None
    return f"""
        SELECT DISTINCT s.ukam_address_id AS q, c.unique_id AS u, true AS unit_hit
        FROM ({source.sql_query()}) s
        JOIN ({canonical.sql_query()}) c USING ({", ".join(keys)})
        WHERE nullif(trim(s.postcode), '') IS NULL
          AND s.road_1_norm <> '' AND s.numeric_token_1 <> ''
          AND s.sub_premise_role <> '' AND s.sub_premise_identifier <> ''
    """


def _hybrid_new_blocked_pairs(
    con: DuckDBPyConnection,
    source: DuckDBPyRelation,
    canonical: DuckDBPyRelation,
    known_pairs: DuckDBPyRelation,
    sidecar: _HybridSidecar,
    *,
    workspace: ExitStack,
) -> DuckDBPyRelation:
    uid = _uid()
    config = sidecar.config

    def materialise(purpose: str, sql: str) -> str:
        name = f"__ukam_hybrid_{purpose}_{uid}"
        workspace.callback(_drop_table_and_registered_aliases, con, name)
        _materialise_relation(con, con.sql(sql), name, temporary=True)
        return name

    unit_hits = _missing_postcode_unit_hits(source, canonical)
    source = source.project(f"ukam_address_id AS id, {_COMPACT_ADDRESS} AS t")
    queries = materialise(
        "queries",
        f"""
        SELECT id, t, regexp_extract(t, '[0-9]+') AS digits, row_number() OVER () AS rn
        FROM ({source.sql_query()})
        WHERE t IS NOT NULL AND t <> ''
    """,
    )
    projected = canonical.project(
        "ukam_address_id AS aid, unique_id AS u, clean_full_address_tokens"
    )
    canonical_sql = f"({projected.sql_query()})"
    hits = materialise(
        "hits",
        unit_hits
        or f"SELECT 0::BIGINT AS q, u, false AS unit_hit FROM {canonical_sql} LIMIT 0",
    )
    size = con.table(queries).count("*").fetchall()[0][0]
    for channel, index, cap in (
        ("prefix", sidecar.prefix, config.prefix_cap),
        ("bands", sidecar.bands, config.band_cap),
    ):
        if index is None:
            continue
        postings = f"(FROM ({index.sql_query()}) WHERE len(ids) <= {cap})"
        # Collect probes in bounded batches, then scan the national postings once.
        probes = materialise(
            f"{channel}_probes", "SELECT 0::BIGINT AS id, 0::UINTEGER AS k LIMIT 0"
        )
        # Batches span about one DuckDB row group so probe generation runs in parallel.
        probe_batch_rows = 131_072
        for start in range(0, size, probe_batch_rows):
            end = start + probe_batch_rows
            batch = f"(FROM {queries} WHERE rn > {start} AND rn <= {end})"
            if channel == "prefix":
                sql = _prefix_probes_sql(batch, config)
            else:
                sql = _band_keys_sql(
                    batch, sidecar.priorities_sql, query=True, config=config
                )
            con.execute(f"INSERT INTO {probes} {sql}").fetchall()
        con.execute(f"""
            INSERT INTO {hits}
            WITH keys AS (SELECT unnest(ks) AS k, ids FROM {postings})
            SELECT DISTINCT id AS q, unnest(ids) AS u, false AS unit_hit
            FROM keys JOIN {probes} USING (k)
        """).fetchall()
    aliases = materialise(
        "eligible",
        f"""
        WITH properties AS (SELECT DISTINCT u FROM {hits})
        SELECT aid, u, {_COMPACT_ADDRESS} AS t, regexp_extract(t, '[0-9]+') AS digits
        FROM {canonical_sql} SEMI JOIN properties USING (u)
        """,
    )
    novel = materialise(
        "novel",
        f"""
        WITH known AS (
            SELECT try_cast(split_part(join_key_r, '-__-', 2) AS BIGINT) AS q, u
            FROM ({known_pairs.sql_query()}) b JOIN {aliases} c
                ON c.aid = try_cast(split_part(join_key_l, '-__-', 2) AS BIGINT)
        )
        SELECT DISTINCT q, u, unit_hit FROM {hits} ANTI JOIN known USING (q, u)
    """,
    )
    # Exact unit hits do not consume the prefix and MinHash shortlist budget.
    text_hits = f"(SELECT q, u FROM {novel} WHERE NOT unit_hit)"
    return con.sql(f"""
        WITH properties AS (
            SELECT q, u FROM ({_shortlist_sql(text_hits, queries, aliases, config)})
            UNION
            SELECT q, u FROM {novel} WHERE unit_hit
        )
        SELECT '99'::VARCHAR AS match_key,
            'c_-__-' || aid::VARCHAR AS join_key_l, 'm_-__-' || q::VARCHAR AS join_key_r
        FROM properties JOIN {aliases} USING (u)
    """)
