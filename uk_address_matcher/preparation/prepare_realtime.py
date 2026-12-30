"""Build real-time Parquet lookups for a local canonical snapshot."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from uk_address_matcher.helpers.path_parsing import is_remote_folder_reference
from uk_address_matcher.preparation.prepare_canonical import (
    MANIFEST_FILENAME,
    REALTIME_DIRNAME,
    _ParquetArtefactSettings,
    _sha256_file,
    _write_parquet_artefact,
    load_prepared_canonical_data,
)

if TYPE_CHECKING:
    import duckdb


def _missing_lookups(folder: Path) -> list[str]:
    names = ("postings.parquet", "frequencies.parquet", "locations.parquet")
    return [name for name in names if not (folder / name).is_file()]


def _local_folder(folder: str | Path) -> Path:
    if not isinstance(folder, (str, Path)) or is_remote_folder_reference(folder):
        raise ValueError("Real-time matching requires a local prepared folder.")
    return Path(folder)


def _lookup_folder(folder: Path) -> Path:
    # Bind lookups to a specific snapshot, including all canonical chunks.
    manifest = folder / MANIFEST_FILENAME
    if not manifest.is_file():
        raise ValueError("Run prepare_canonical_folder(..., realtime=True) first.")
    return folder / REALTIME_DIRNAME / _sha256_file(manifest)


def _require_realtime_index(folder: Path) -> Path:
    lookup = _lookup_folder(folder)
    if _missing_lookups(lookup):
        raise ValueError(
            "RealTimeAddressMatcher needs a real-time index for this snapshot. "
            "Run prepare_realtime_index(folder, con=con) or prepare a new folder "
            "with prepare_canonical_folder(..., realtime=True)."
        )
    return lookup


def prepare_realtime_index(folder: str | Path, *, con: duckdb.DuckDBPyConnection) -> None:
    """Enable real-time matching on an existing local snapshot without re-cleaning it.

    Write sorted, narrow Parquets so equality probes can skip row groups.
    Sorting can spill to DuckDB's temp directory. The original files stay intact.
    """
    root = _local_folder(folder)
    target = _lookup_folder(root)
    missing = _missing_lookups(target)
    if not missing:
        return
    prepared = load_prepared_canonical_data(root, con, _include_postcode_features=False)
    sources = {
        "postings.parquet": (prepared.inverted_index, "key"),
        "frequencies.parquet": (prepared.term_frequencies, "token"),
        "locations.parquet": (
            prepared.addresses.project("unique_id, postcode"),
            "unique_id",
        ),
    }
    target.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target) as tmp:
        for name in missing:
            relation, column = sources[name]
            path = Path(tmp) / name
            _write_parquet_artefact(
                con,
                relation,
                path,
                settings=_ParquetArtefactSettings(
                    row_group_size=8192,
                    sort_columns=(column,),
                    max_threads=2,
                    compression_level=1,
                ),
            )
            path.replace(target / name)
