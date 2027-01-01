"""Local canonical preparation checkpoints. Only the manifest commits a stage."""

from __future__ import annotations

import hashlib
import json
import logging
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _HYBRID_DIRNAME,
    _load_hybrid_sidecar,
    _profile_hybrid_config,
)
from uk_address_matcher.cleaning.steps.inverted_index import (
    TRIGRAM_SINGLETON_DISTRICT_INDEX,
)

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation

    from uk_address_matcher.cleaning.materialisation import _CanonicalIntermediates
    from uk_address_matcher.run_modes import _RunProfile

logger = logging.getLogger("uk_address_matcher")

MANIFEST_FILENAME = "ukam_manifest.json"
_CHECKPOINT_DIR = ".ukam_checkpoints"
# Once the successor is committed its source files are no longer needed.
_SUPERSEDES = {
    "cleaned": "precleaned",
    "inverted_index": "base_index",
    "canonical_addresses": "cleaned",
}


def _stage_versions() -> dict[str, list[int]]:
    # Bump the owning revision when stored semantics change. Include upstream
    # revisions so a changed producer also invalidates its consumers.
    precleaned = [1]
    frequencies = [*precleaned, 1]
    cleaned = [*frequencies, 1]
    base_index = [*cleaned, 1]
    roads = [*cleaned, 1]
    return {
        "precleaned": precleaned,
        "term_frequencies": frequencies,
        "cleaned": cleaned,
        "base_index": base_index,
        "inverted_index": [*base_index, 1],
        "roadlike_places": roads,
        "district_endings": [*cleaned, 1],
        "canonical_addresses": [*roads, 1],
        "hybrid": [*cleaned, 1],
    }


def _input_fingerprint(con: DuckDBPyConnection, data: DuckDBPyRelation) -> dict:
    # Scans all retained input columns. Order may change across parallel scans.
    count, total, parity = con.sql(f"""
        SELECT count(*), sum(row_hash), bit_xor(row_hash)
        FROM (SELECT hash(*COLUMNS(*)) AS row_hash FROM ({data.sql_query()}))
    """).fetchall()[0]
    return {
        "columns": data.columns,
        "types": list(map(str, data.types)),
        "rows": count,
        "sum": str(total),
        "xor": str(parity),
    }


def _sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class _PreparationCheckpoints:
    """Publish local stages atomically and reuse only verified, compatible files."""

    def __init__(
        self,
        folder: Path,
        con: DuckDBPyConnection,
        manifest: dict,
        data: DuckDBPyRelation,
        profile: _RunProfile,
        outputs: dict[str, list[str]],
    ):
        self.folder = folder
        self.con = con
        self.manifest = manifest
        self.files = manifest["files"]
        self.stages: dict[str, list[str]] = {}
        self.pending = set(outputs)
        manifest.update(
            checkpoint_version=1,
            input_fingerprint=_input_fingerprint(con, data),
            stage_versions=_stage_versions(),
            stages=self.stages,
            status="in_progress",
        )
        path = folder / MANIFEST_FILENAME
        if path.exists():
            try:
                previous = json.loads(path.read_text(encoding="utf-8"))
            except ValueError as exc:
                raise ValueError(
                    "Cannot read the preparation manifest. Use a new folder or "
                    "overwrite=True to rebuild."
                ) from exc
            self._restore(previous, profile, outputs)
        # A metadata-only upgrade can publish the complete manifest in one step.
        if self.pending:
            self._publish()

    def _restore(
        self, previous: dict, profile: _RunProfile, outputs: dict[str, list[str]]
    ) -> None:
        if not isinstance(previous, dict) or previous.get("checkpoint_version") != 1:
            raise FileExistsError(
                "No supported checkpoint in the existing manifest. Use a new "
                "folder or overwrite=True to rebuild."
            )
        current = self.manifest
        if (
            str(previous.get("ukam_version")).split(".")[0]
            != current["ukam_version"].split(".")[0]
        ):
            raise ValueError("Cannot resume across UKAM major versions.")
        if previous.get("input_fingerprint") != current["input_fingerprint"]:
            raise ValueError(
                "Cannot resume with different input data. Use a new folder or "
                "overwrite=True to rebuild."
            )
        options = previous.get("preparation_options")
        if not isinstance(options, dict) or any(
            options.get(key) != value
            for key, value in current["preparation_options"].items()
            if key != "retrieval_policy"
        ):
            raise ValueError(
                "Cannot resume with different preparation settings. Use a new "
                "folder or overwrite=True to rebuild."
            )
        if previous.get("status") not in ("in_progress", "complete") or not all(
            isinstance(previous.get(k), dict)
            for k in ("stages", "stage_versions", "files", "row_counts")
        ):
            raise ValueError(
                "Invalid preparation checkpoint. Rebuild with overwrite=True."
            )

        counts = previous["row_counts"]
        for stage, version in current["stage_versions"].items():
            names = previous["stages"].get(stage)
            if (
                not isinstance(names, list)
                or not names
                or previous["stage_versions"].get(stage) != version
            ):
                continue
            if (
                stage in ("base_index", "inverted_index")
                and previous.get("inverted_index_portfolio")
                != current["inverted_index_portfolio"]
            ):
                continue
            count_keys = ()
            if stage in _SUPERSEDES.values():
                count = sum(
                    name.startswith(f"{_CHECKPOINT_DIR}/{stage}/")
                    for name in previous["files"]
                )
                expected = [_intermediate_name(stage, i) for i in range(count)]
            elif stage == "hybrid":
                if (
                    "canonical_addresses" not in self.stages
                    or options.get("retrieval_policy")
                    != profile.manifest["retrieval_policy"]
                    or not self._valid_hybrid(previous, names, profile)
                ):
                    continue
                expected = names
            else:
                expected = outputs.get(stage)
                count_keys = (stage,)
                if stage == "inverted_index" and profile.postcode_features:
                    count_keys += (TRIGRAM_SINGLETON_DISTRICT_INDEX.name,)
                if not all(isinstance(counts.get(key), int) for key in count_keys):
                    continue
            if names != expected or not all(
                self._valid(name, previous["files"].get(name)) for name in names
            ):
                continue
            if stage == "hybrid":
                current["hybrid"] = previous["hybrid"]
            self.stages[stage] = names
            self.files.update({name: previous["files"][name] for name in names})
            current["row_counts"].update({key: counts[key] for key in count_keys})
        self.pending.difference_update(self.stages)
        if (
            not self.pending
            and previous["status"] == "complete"
            and previous["ukam_version"] == current["ukam_version"]
        ):
            logger.info("The prepared folder is up to date. No files will change.")
            raise FileExistsError(
                f"Output folder '{self.folder}' already contains prepared files. "
                "Set overwrite=True to replace them."
            )
        self._log_plan(previous, outputs)

    def _log_plan(self, previous: dict, outputs: dict[str, list[str]]) -> None:
        if previous["status"] == "in_progress":
            logger.info("Resuming interrupted canonical preparation.")
        if previous["ukam_version"] != self.manifest["ukam_version"]:
            logger.info(
                "Updating the prepared folder from UKAM %s to %s.",
                previous["ukam_version"],
                self.manifest["ukam_version"],
            )
        if not self.pending:
            logger.info(
                "All outputs passed verification. Only %s will change.", MANIFEST_FILENAME
            )
            return
        if self.stages:
            labels = {
                "precleaned": "pre-cleaned addresses",
                "cleaned": "cleaned addresses",
                "hybrid": "hybrid index",
            }
            verified = (labels.get(s, s.replace("_", " ")) for s in self.stages)
            logger.info("Will reuse %s.", ", ".join(verified))
        for stage, names in outputs.items():
            if stage not in self.pending:
                continue
            if stage == "hybrid":
                logger.info("Will rebuild the hybrid index.")
            elif len(names) > 1:
                logger.info(
                    "Will rebuild all %d canonical address chunks because the set "
                    "is incomplete or outdated.",
                    len(names),
                )
            elif not (self.folder / names[0]).is_file():
                logger.info("Will generate missing file '%s'.", names[0])
            else:
                logger.info(
                    "Will rebuild '%s' because its checkpoint is invalid or outdated.",
                    names[0],
                )

    def _valid_hybrid(
        self, previous: dict, names: list[str], profile: _RunProfile
    ) -> bool:
        try:
            hybrid = previous["hybrid"]
            directory = Path(hybrid["directory"])
            if directory.parent != Path(_HYBRID_DIRNAME):
                return False
            expected = sorted(
                (directory / name).as_posix()
                for component in hybrid["components"].values()
                for name in component["files"]
            )
            if names != expected or any(Path(name).parent != directory for name in names):
                return False
            _load_hybrid_sidecar(
                self.folder,
                self.con,
                manifest=previous,
                config=_profile_hybrid_config(profile),
            )
        except (AttributeError, KeyError, ValueError, TypeError):
            return False
        return True

    def _valid(self, name: str, meta: dict | None) -> bool:
        path = self.folder / name
        return (
            isinstance(meta, dict)
            and path.resolve().is_relative_to(self.folder.resolve())
            and path.is_file()
            and path.stat().st_size == meta.get("size_bytes")
            and _sha256_file(path) == meta.get("sha256")
        )

    def _publish(self) -> None:
        tmp = self.folder / f"{MANIFEST_FILENAME}.tmp"
        tmp.write_text(json.dumps(self.manifest, indent=2), encoding="utf-8")
        tmp.replace(self.folder / MANIFEST_FILENAME)

    def read(self, stage: str) -> DuckDBPyRelation | None:
        if stage not in self.stages:
            return None
        paths = [str(self.folder / name) for name in self.stages[stage]]
        return self.con.read_parquet(paths, hive_partitioning=False)

    def record(self, stage: str, paths: list[Path]) -> None:
        names = []
        for path in sorted(paths):
            name = path.relative_to(self.folder).as_posix()
            names.append(name)
            self.files[name] = {
                "size_bytes": path.stat().st_size,
                "sha256": _sha256_file(path),
                "columns": self.con.read_parquet(
                    str(path), hive_partitioning=False
                ).columns,
            }
        self.stages[stage] = names
        self.pending.discard(stage)
        source = _SUPERSEDES.get(stage)
        obsolete = self.stages.pop(source, []) if source else []
        for name in obsolete:
            del self.files[name]
        self._publish()
        for name in obsolete:
            (self.folder / name).unlink(missing_ok=True)
        logger.info("Saved canonical preparation checkpoint '%s'", stage)

    def snapshot(
        self, stage: str, storage: _CanonicalIntermediates | None, tables: list[str]
    ) -> None:
        # Native DuckDB intermediates (e.g. collations) cannot round-trip via Parquet.
        if storage is None or not (sources := storage.parquet_files(tables)):
            return
        paths = []
        for i, source in enumerate(sources):
            path = self.folder / _intermediate_name(stage, i)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.unlink(missing_ok=True)
            try:
                path.hardlink_to(source)
            except OSError:
                shutil.copyfile(source, path)
            paths.append(path)
        self.record(stage, paths)

    def finish(self) -> None:
        for stage in _SUPERSEDES.values():
            for name in self.stages.pop(stage, []):
                del self.files[name]
        self.manifest["status"] = "complete"
        self._publish()
        shutil.rmtree(self.folder / _CHECKPOINT_DIR, ignore_errors=True)


def _intermediate_name(stage: str, i: int) -> str:
    return f"{_CHECKPOINT_DIR}/{stage}/{i:06d}.parquet"
