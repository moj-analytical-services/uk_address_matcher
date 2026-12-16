"""Private CLI for building and evaluating the frozen H32 blocking experiment."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import platform
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from html import escape
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import TYPE_CHECKING, Literal

from benchmarking.constants import CANONICAL_FILTER_SQL, SPLINK_BASELINE_WEIGHT
from benchmarking.hybrid_truth_audit import _truth_audit
from benchmarking.insights.run_persistence import (
    _vega_lite_html,
    generate_benchmark_run_id,
)
from benchmarking.utils.io import get_env_setting, setup_connection
from uk_address_matcher import ExactMatchStage, PeeledAddressStage, SplinkStage
from uk_address_matcher.cleaning.chunking_strategies import _derive_word_minhash
from uk_address_matcher.cleaning.steps.hybrid_blocking import _HYBRID_DIRNAME
from uk_address_matcher.cleaning.steps.normalisation import _UK_POSTCODE_REGEX
from uk_address_matcher.linking_model.matching.stages import splink as splink_stage
from uk_address_matcher.prepare_canonical import (
    _MINHASH_FILES,
    _MINHASH_INDEX_PARQUET_SETTINGS,
    MANIFEST_FILENAME,
    _add_hybrid_components,
    _sha256_file,
    _write_parquet_artefact,
    load_prepared_canonical_data,
)
from uk_address_matcher.sql_pipeline.helpers import (
    _drop_table_and_registered_aliases,
    _uid,
)

if TYPE_CHECKING:
    from contextlib import ExitStack

    import duckdb

    from uk_address_matcher.linking_model.matching.stages.splink import _RetrievalRoute

_BlockingMode = Literal[
    "S",
    "W",
    "H32",
    "medium",
    "high",
    "B48",
    "B24",
    "B24_Plite24",
    "B24_P24",
    "B48_Plite24",
]
# Stock blocking, plus word MinHash, plus word MinHash and the full hybrid, all
# at the medium lookup cap. The run-mode arms follow production unmodified.
# The B arms drop word MinHash and test lookup-time cuts to character retrieval.
_ARM_ROUTES: dict[str, frozenset[_RetrievalRoute]] = {
    "S": frozenset(),
    "W": frozenset({"word"}),
    "H32": frozenset({"word", "hybrid"}),
    "B48": frozenset({"hybrid"}),
    "B24": frozenset({"hybrid"}),
    "B24_Plite24": frozenset({"hybrid"}),
    "B24_P24": frozenset({"hybrid"}),
    "B48_Plite24": frozenset({"hybrid"}),
}
_LEAN_ARMS: dict[str, dict[str, object]] = {
    "B48": {"prefix": False},
    "B24": {"prefix": False, "band_lookup_cap": 24},
    "B24_Plite24": {
        "band_lookup_cap": 24,
        "prefix_lookup_cap": 24,
        "prefix_edits": ("window", "delete", "swap"),
    },
    "B24_P24": {"band_lookup_cap": 24, "prefix_lookup_cap": 24},
    "B48_Plite24": {
        "prefix_lookup_cap": 24,
        "prefix_edits": ("window", "delete", "swap"),
    },
}
_RUN_MODE_ARMS = ("medium", "high")


@contextmanager
def _lean_hybrid(mode: str) -> Iterator[None]:
    """Apply a lean arm's lookup policy to every hybrid lookup in the run."""
    if mode not in _LEAN_ARMS:
        yield
        return
    settings = dict(_LEAN_ARMS[mode])
    keep_prefix = settings.pop("prefix", True)
    original = splink_stage._hybrid_new_blocked_pairs

    def lookup(*args: object, **kwargs: object) -> duckdb.DuckDBPyRelation:
        *head, sidecar = args
        sidecar = replace(
            sidecar,
            prefix=sidecar.prefix if keep_prefix else None,
            config=replace(sidecar.config, **settings),
        )
        return original(*head, sidecar, **kwargs)

    splink_stage._hybrid_new_blocked_pairs = lookup
    try:
        yield
    finally:
        splink_stage._hybrid_new_blocked_pairs = original


def _remove_postcodes(source: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    return source.project(
        r"*, regexp_replace(trim(postcode), '\s+', '', 'g') AS compact"
    ).project(rf"""
        * EXCLUDE (compact) REPLACE (
            trim(regexp_replace(
                CASE WHEN regexp_full_match(compact, '{_UK_POSTCODE_REGEX}', 'i')
                THEN regexp_replace(
                    address_concat,
                    '\b' || regexp_escape(left(compact, len(compact) - 3))
                        || '\s*' || regexp_escape(right(compact, 3)) || '\b',
                    '', 'gi'
                ) ELSE address_concat END,
                '{_UK_POSTCODE_REGEX}', '', 'gi'
            )) AS address_concat,
            NULL::VARCHAR AS postcode
        )
    """)


_POSTCODE_CONDITIONS = ("supplied", "removed", "malformed", "wrong", "edited")
_PERTURBED_POSTCODES = {
    # Drop the final inward letter so the postcode no longer parses.
    "malformed": "outward || ' ' || left(inward, 2)",
    # Advance the final inward letter: still well formed, usually not issued.
    "edited": (
        "outward || ' ' || left(inward, 2) "
        "|| chr(65 + (ascii(right(inward, 1)) - 64) % 26)"
    ),
    # A well-formed postcode from another record in the cohort.
    "wrong": (
        "coalesce(lead(outward || ' ' || inward) OVER w, "
        "first_value(outward || ' ' || inward) OVER w)"
    ),
}


def _apply_postcode_condition(
    source: duckdb.DuckDBPyRelation, condition: str
) -> duckdb.DuckDBPyRelation:
    """Remove or deterministically perturb postcodes in the field and the text."""
    if condition == "supplied":
        return source
    if condition == "removed":
        return _remove_postcodes(source)
    return source.query(
        "src",
        rf"""
        WITH parsed AS (
            SELECT *, upper(regexp_replace(trim(postcode), '\s+', '', 'g')) AS compact
            FROM src
        ), perturbed AS (
            SELECT *, CASE WHEN valid THEN {_PERTURBED_POSTCODES[condition]} END
                AS replacement
            FROM (
                SELECT *, left(compact, len(compact) - 3) AS outward,
                    right(compact, 3) AS inward,
                    coalesce(regexp_full_match(compact, '{_UK_POSTCODE_REGEX}', 'i'),
                        false) AS valid
                FROM parsed
            )
            WINDOW w AS (
                PARTITION BY valid
                ORDER BY hash(unique_id, address_concat, compact),
                    unique_id, address_concat, compact
            )
        )
        SELECT * EXCLUDE (compact, outward, inward, valid, replacement) REPLACE (
            CASE WHEN replacement IS NULL THEN address_concat
            ELSE regexp_replace(
                address_concat,
                '\b' || regexp_escape(outward) || '\s*' || regexp_escape(inward)
                    || '\b',
                replacement,
                'gi'
            ) END AS address_concat,
            coalesce(replacement, postcode) AS postcode
        )
        FROM perturbed
        """,
    )


@dataclass
class _BlockingExperiment:
    mode: _BlockingMode | None
    postcode_condition: str
    identity: dict[str, object]
    measure_pairs: bool = True
    audit_national: duckdb.DuckDBPyRelation | None = None
    metrics: dict[str, dict[str, int]] = field(default_factory=dict, init=False)
    con: duckdb.DuckDBPyConnection = field(init=False, repr=False)
    _audit_stage: SplinkStage | None = field(default=None, init=False, repr=False)
    _audit_table: str | None = field(default=None, init=False)
    _audit_word: duckdb.DuckDBPyRelation | None = field(
        default=None, init=False, repr=False
    )

    def observe(
        self,
        phase: str,
        pairs: duckdb.DuckDBPyRelation,
        source: duckdb.DuckDBPyRelation,
        canonical: duckdb.DuckDBPyRelation,
    ) -> None:
        con = self.con
        if phase == "stock":
            eligible, naturally_missing, fingerprint = source.aggregate(
                "count(*), count(*) FILTER (WHERE postcode IS NULL), "
                "bit_xor(hash(unique_id, ukam_label))"
            ).fetchall()[0]
            cohorts = self.metrics.setdefault(
                "cohort", {"eligible": 0, "missing_postcode": 0, "fingerprint": 0}
            )
            cohorts["eligible"] += eligible
            cohorts["missing_postcode"] += naturally_missing
            cohorts["fingerprint"] ^= fingerprint or 0
            if self.postcode_condition == "removed" and naturally_missing != eligible:
                raise ValueError(
                    "A postcode survived cleaning in the postcode-removed arm."
                )
        alias_pairs, properties, true_hits = con.sql(f"""
            WITH candidates AS (
                SELECT try_cast(split_part(join_key_r, '-__-', 2) AS BIGINT) AS q,
                    unique_id AS u
                FROM ({pairs.sql_query()}) b JOIN (
                    {canonical.project("ukam_address_id, unique_id").sql_query()}
                ) c ON ukam_address_id =
                    try_cast(split_part(join_key_l, '-__-', 2) AS BIGINT)
            ), grouped AS (
                SELECT q, u, count(*) AS aliases FROM candidates GROUP BY q, u
            )
            SELECT coalesce(sum(aliases), 0), count(*),
                count(DISTINCT q) FILTER (WHERE u::VARCHAR = ukam_label::VARCHAR)
            FROM grouped JOIN (
                {source.project("ukam_address_id AS q, ukam_label").sql_query()}
            ) USING (q)
        """).fetchall()[0]
        totals = self.metrics.setdefault(
            phase, dict.fromkeys(("pairs", "properties", "true_hits"), 0)
        )
        totals["pairs"] += alias_pairs
        totals["properties"] += properties
        totals["true_hits"] += true_hits

        if self._audit_table is not None:
            if phase == "word":
                self._audit_word = pairs
            elif phase == "final":
                if (
                    self._audit_stage is None
                    or self._audit_stage._hybrid_sidecar is None
                    or self._audit_word is None
                    or self.audit_national is None
                ):
                    raise RuntimeError(
                        "The truth audit requires both W and H32 pair sets."
                    )
                audit = _truth_audit(
                    con,
                    source,
                    self.audit_national,
                    canonical,
                    self._audit_word,
                    pairs,
                    self._audit_stage._hybrid_sidecar,
                )
                audit.insert_into(self._audit_table)
                self._audit_word = None

    def attach(
        self,
        con: duckdb.DuckDBPyConnection,
        stage: SplinkStage,
        workspace: ExitStack | None = None,
    ) -> None:
        self.con = con
        # None follows the run mode, as production matching does.
        stage._retrieval_routes = _ARM_ROUTES.get(self.mode)
        if self.measure_pairs:
            stage._blocking_observer = self.observe
        if self.audit_national is not None:
            if workspace is None:
                raise ValueError("The truth audit requires a benchmark workspace.")
            self._audit_stage = stage
            self._audit_table = f"__ukam_truth_audit_{_uid()}"
            con.execute(
                f"CREATE TEMP TABLE {self._audit_table} "
                "(q BIGINT PRIMARY KEY, outcome VARCHAR)"
            )
            workspace.callback(_drop_table_and_registered_aliases, con, self._audit_table)

    def summarise_audit(self, matches: duckdb.DuckDBPyRelation) -> None:
        if self._audit_table is None:
            return
        audit = self.con.sql(f"""
            SELECT CASE WHEN outcome <> 'passed_to_splink' THEN outcome
                WHEN resolved_canonical_id IS NULL THEN 'passed_but_unmatched'
                WHEN resolved_canonical_id::VARCHAR = ukam_label::VARCHAR
                    THEN 'passed_and_correct'
                ELSE 'passed_but_wrong_winner' END AS reason, count(*) AS rows
            FROM {self._audit_table} audit
            JOIN ({matches.sql_query()}) m ON m.ukam_address_id = audit.q
            GROUP BY reason
        """).fetchall()
        expected = self.metrics.get("cohort", {}).get("eligible", 0) - self.metrics.get(
            "word", {}
        ).get("true_hits", 0)
        if sum(count for _, count in audit) != expected:
            raise RuntimeError(
                "The truth audit did not account for every W miss exactly once."
            )
        self.metrics["truth_audit"] = dict(audit)


def _link_snapshot(folder: Path, target: Path, *, skip: frozenset[str]) -> dict:
    """Symlink every manifest artefact of ``folder`` into ``target`` except ``skip``."""
    manifest = _manifest(folder)
    for name in manifest["files"]:
        if name in skip:
            continue
        source = folder / name
        relative = Path(name)
        if relative.is_absolute() or ".." in relative.parts or not source.is_file():
            raise ValueError(f"Invalid source snapshot artefact: {name}")
        destination = target / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.symlink_to(source.resolve())
    return manifest


def _is_retrieval_artefact(name: str) -> bool:
    return name in _MINHASH_FILES or name.startswith(f"{_HYBRID_DIRNAME}/")


def _build_hybrid_snapshot(
    con: duckdb.DuckDBPyConnection,
    folder: Path,
    output: Path,
    *,
    batch_size: int | None = None,
    shard_size: int | None = None,
) -> dict[str, object]:
    """Add hybrid components to a linked copy of ``folder``; never write ``folder``.

    A fresh ``output`` links every prepared artefact. An existing ``output`` is
    refreshed only if its canonical artefacts are all links, so a real prepared
    folder cannot be augmented by mistake.
    """
    folder, output = folder.resolve(), output.resolve()
    if output == folder or output.is_relative_to(folder):
        raise ValueError("The hybrid build output must be outside the source folder.")
    if output.exists():
        linked = [
            (output / name).is_symlink()
            for name in _manifest(output)["files"]
            if not _is_retrieval_artefact(name)
        ]
        if not linked or not all(linked):
            raise ValueError(
                f"{output} is not a linked snapshot; choose a fresh output folder."
            )
    else:
        output.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix=".ukam-hybrid-", dir=output.parent) as staging:
            target = Path(staging)
            manifest = _link_snapshot(folder, target, skip=frozenset())
            (target / MANIFEST_FILENAME).write_text(
                json.dumps(manifest, indent=2), encoding="utf-8"
            )
            target.rename(output)
    return _add_hybrid_components(
        output, con, batch_size=batch_size, shard_size=shard_size
    )


def _prepare_word_snapshot(
    con: duckdb.DuckDBPyConnection, folder: Path, output: Path
) -> None:
    """Make a local experiment snapshot with v2, linking unchanged prepared files."""
    if output.exists():
        raise FileExistsError(f"Word sidecar preparation needs a fresh output: {output}")
    folder = folder.resolve()
    canonical = load_prepared_canonical_data(folder, con).addresses
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".ukam-word-", dir=output.parent) as staging:
        target = Path(staging)
        manifest = _link_snapshot(folder, target, skip=frozenset(_MINHASH_FILES))
        with _derive_word_minhash(canonical, con, num_of_chunks=64) as (
            words,
            postings,
            info,
        ):
            manifest["minhash"] = info
            for name, relation in zip(_MINHASH_FILES, (postings, words), strict=True):
                path = target / name
                if name == _MINHASH_FILES[0]:
                    _write_parquet_artefact(
                        con, relation, path, settings=_MINHASH_INDEX_PARQUET_SETTINGS
                    )
                else:
                    _write_parquet_artefact(con, relation, path)
                manifest["files"][name] = {
                    "size_bytes": path.stat().st_size,
                    "sha256": _sha256_file(path),
                    "columns": relation.columns,
                }
        (target / MANIFEST_FILENAME).write_text(
            json.dumps(manifest, indent=2), encoding="utf-8"
        )
        target.rename(output)


def _manifest(folder: Path) -> dict:
    return json.loads((folder / MANIFEST_FILENAME).read_text(encoding="utf-8"))


def _canonical_snapshot(folder: Path) -> str:
    """Hash the canonical artefact checksums, ignoring retrieval sidecars."""
    files = {
        name: meta.get("sha256")
        for name, meta in _manifest(folder)["files"].items()
        if name not in _MINHASH_FILES and not name.startswith(f"{_HYBRID_DIRNAME}/")
    }
    return hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()


def _index_bytes(folder: Path, mode: _BlockingMode) -> int:
    if mode == "S":
        return 0
    try:
        files = _manifest(folder)["files"]
        word = sum((folder / name).stat().st_size for name in _MINHASH_FILES)
        if mode == "W":
            return word
        # Stored bytes before any lookup cap; medium and lean arms skip word MinHash.
        skip = () if _LEAN_ARMS.get(mode, {}).get("prefix", True) else ("prefix-",)
        hybrid = sum(
            meta["size_bytes"]
            for name, meta in files.items()
            if name.startswith(f"{_HYBRID_DIRNAME}/")
            and not Path(name).name.startswith(skip)
        )
        return hybrid + (0 if mode == "medium" or mode in _LEAN_ARMS else word)
    except (OSError, KeyError) as exc:
        raise ValueError(
            "Required retrieval sidecar files are missing; rebuild them."
        ) from exc


def _report(manifests: list[Path], output: Path) -> None:
    rows = []
    cohorts = {}
    for path in manifests:
        run = json.loads(path.read_text(encoding="utf-8"))
        identity, metrics = run.get("experiment_identity"), run.get("experiment_metrics")
        if not identity or not metrics or "cohort" not in metrics:
            raise ValueError(f"{path} is not an instrumented H32 benchmark manifest.")
        cohort = metrics["cohort"]
        dataset, condition = run["dataset_key"], identity["postcodes"]
        mode = identity["mode"]
        profile = identity.get("hybrid_policy") if mode not in {"S", "W"} else None
        group = (dataset, condition, identity["canonical_filter"])
        signature = (
            identity["canonical_snapshot"],
            identity.get("raw_fingerprint"),
            cohort,
            identity["model_sha256"],
            run["stage_fingerprint"],
        )
        if cohorts.setdefault(group, signature) != signature:
            raise ValueError(f"Experiment runs differ in cohort or settings: {group}")
        final, stock = metrics["final"], metrics["stock"]
        word = metrics.get("word")
        remaining = cohort["eligible"] - word["true_hits"] if word is not None else None
        recovered = final["true_hits"] - word["true_hits"] if word is not None else None
        summary = run["summary"]
        precision, recall = summary["precision"], summary["recall"]
        f1 = None
        if precision is not None and recall is not None:
            total = precision + recall
            f1 = 2 * precision * recall / total if total else 0
        accepted = metrics.get("splink_accepted", {})
        rows.append(
            {
                "dataset": dataset,
                "postcodes": condition,
                "filter": "filtered"
                if identity["canonical_filter"] is not None
                else "unfiltered",
                "mode": mode,
                "profile": profile,
                "arm": f"{mode} / {profile}" if profile else mode,
                "run_id": run["run_id"],
                "eligible_splink_queries": cohort["eligible"],
                "candidate_hits": final["true_hits"],
                "candidate_recall": final["true_hits"] / cohort["eligible"]
                if cohort["eligible"]
                else None,
                "alias_pairs": final["pairs"],
                "property_pairs": final["properties"],
                "pair_growth": final["pairs"] / stock["pairs"] - 1
                if stock["pairs"]
                else None,
                "word_misses": remaining,
                "additional_hits_over_word": recovered,
                "word_miss_recovery": recovered / remaining
                if recovered is not None and remaining
                else None,
                "precision": precision,
                "recall": recall,
                "f1": f1,
                "matched": summary.get("matched_rows"),
                "correct": summary.get("correct_matches"),
                "splink_correct": accepted.get("correct"),
                "splink_wrong": accepted.get("wrong"),
                "runtime_seconds": run["timings"]["match_pipeline"],
                "missing_national_labels": metrics.get("label_eligibility", {}).get(
                    "absent_nationally"
                ),
                "index_bytes": identity.get("index_bytes"),
            }
        )
    output.mkdir(parents=True, exist_ok=True)
    with (output / "h32-comparison.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    chart = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "data": {
            "values": [
                {
                    key: escape(value) if isinstance(value, str) else value
                    for key, value in row.items()
                }
                for row in rows
            ]
        },
        "vconcat": [
            {
                "facet": {
                    "row": {"field": "dataset", "type": "nominal"},
                    "column": {"field": "postcodes", "type": "nominal"},
                },
                "spec": {
                    "mark": {"type": "point", "filled": True, "size": 80},
                    "encoding": {
                        "x": {"field": field, "type": "quantitative", "title": title},
                        "y": {
                            "field": "candidate_recall",
                            "type": "quantitative",
                            "scale": {"zero": False},
                            "axis": {"format": ".1%"},
                        },
                        "color": {"field": "arm", "type": "nominal"},
                        "shape": {"field": "filter", "type": "nominal"},
                    },
                },
            }
            for field, title in (
                ("alias_pairs", "Splink alias pairs"),
                ("runtime_seconds", "Instrumented pipeline time (seconds)"),
                ("index_bytes", "Compressed sidecar bytes"),
            )
        ],
    }
    (output / "h32-frontier.html").write_text(
        _vega_lite_html(
            title="H32 candidate recall frontier",
            chart_definition=chart,
            description="Use identical cohorts per postcode condition and filter.",
        ),
        encoding="utf-8",
    )


def main() -> None:
    from benchmarking.runner import run_single_dataset

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--canonical", type=Path)
    parser.add_argument("--threads", type=int, default=3)
    parser.add_argument("--memory", default="5GB")
    parser.add_argument("--spill", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser(
        "build",
        help="Add hybrid components to a linked copy of --canonical at OUTPUT.",
    )
    build.add_argument("output", type=Path)
    build.add_argument("--batch-size", type=int)
    build.add_argument("--shard-size", type=int)
    commands.add_parser("build-word").add_argument("output", type=Path)
    run = commands.add_parser("run")
    run.add_argument("--dataset", required=True)
    run.add_argument("--mode", required=True, choices=[*_ARM_ROUTES, *_RUN_MODE_ARMS])
    run.add_argument("--postcodes", required=True, choices=_POSTCODE_CONDITIONS)
    run.add_argument("--filtered", action="store_true")
    run.add_argument("--baseline")
    run.add_argument("--matching-chunks", type=int, default=12)
    run.add_argument("--audit-w-misses", action="store_true")
    run.add_argument(
        "--timing-only", action="store_true", help="Do not measure pair sets."
    )
    report = commands.add_parser("report")
    report.add_argument("output", type=Path)
    report.add_argument("manifests", type=Path, nargs="+")
    args = parser.parse_args()
    if args.command == "report":
        _report(args.manifests, args.output)
        return
    if args.command == "run":
        if args.audit_w_misses and (args.mode != "H32" or args.timing_only):
            parser.error("--audit-w-misses requires an instrumented H32 run")
    if args.canonical is None:
        args.canonical = Path(get_env_setting("UKAM_OS_CANONICAL_PREPARED"))

    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("uk_address_matcher").setLevel(logging.INFO)
    with (
        TemporaryDirectory(prefix="ukam-h32-spill-", dir=args.spill) as spill,
        setup_connection() as con,
    ):
        con.execute("SET threads = ?", [args.threads])
        con.execute("SET memory_limit = ?", [args.memory])
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET enable_progress_bar = false")
        con.execute("SET temp_directory = ?", [spill])
        start = perf_counter()
        if args.command == "build":
            block = _build_hybrid_snapshot(
                con,
                args.canonical,
                args.output,
                batch_size=args.batch_size,
                shard_size=args.shard_size,
            )
            print(json.dumps(block, indent=2))
        elif args.command == "build-word":
            _prepare_word_snapshot(con, args.canonical, args.output)
        else:
            canonical_filter = CANONICAL_FILTER_SQL if args.filtered else None
            model_path = (
                Path(__file__).resolve().parents[1]
                / "uk_address_matcher/data/splink_model.json"
            )
            hybrid = _manifest(args.canonical).get("hybrid") or {}
            run_mode = args.mode if args.mode in _RUN_MODE_ARMS else "medium"
            experiment = _BlockingExperiment(
                args.mode,
                args.postcodes,
                {
                    "mode": args.mode,
                    "run_mode": run_mode,
                    "postcodes": args.postcodes,
                    "canonical_snapshot": _canonical_snapshot(args.canonical),
                    "canonical_filter": canonical_filter,
                    "duckdb": con.sql("SELECT version()").fetchall()[0][0],
                    "machine": platform.machine(),
                    "model_sha256": _sha256_file(model_path),
                    "matching_chunks": args.matching_chunks,
                    "threads": args.threads,
                    "memory": args.memory,
                    "measure_pairs": not args.timing_only,
                    "audit_w_misses": args.audit_w_misses,
                    "hybrid_policy": hybrid.get("policy_id"),
                    "hybrid_directory": hybrid.get("directory"),
                    "index_bytes": _index_bytes(args.canonical, args.mode),
                    "lean_policy": _LEAN_ARMS.get(args.mode),
                },
                measure_pairs=not args.timing_only,
                audit_national=load_prepared_canonical_data(args.canonical, con).addresses
                if args.audit_w_misses
                else None,
            )
            splink = SplinkStage(minimum_match_weight=SPLINK_BASELINE_WEIGHT)
            label = "filtered" if args.filtered else "unfiltered"
            run_id = (
                f"h32-{args.mode}-{args.postcodes}-{label}-{generate_benchmark_run_id()}"
            )
            with _lean_hybrid(args.mode):
                result = run_single_dataset(
                    con,
                    args.dataset,
                    str(args.canonical),
                    [ExactMatchStage(True), PeeledAddressStage(), splink],
                    run_id=run_id,
                    persist_results=True,
                    canonical_address_filter=canonical_filter,
                    comparison_baseline_run_id=args.baseline,
                    matching_num_chunks=args.matching_chunks,
                    filter_out_missing_uprns=True,
                    run_mode=run_mode,
                    _blocking_experiment=experiment,
                )
            print(result.persisted_run)
            print(json.dumps(experiment.metrics, indent=2))
        print(f"Elapsed seconds: {perf_counter() - start:.2f}")


if __name__ == "__main__":
    main()
