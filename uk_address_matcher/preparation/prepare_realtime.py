"""Build optional Parquet lookups for a local canonical snapshot."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from uk_address_matcher.helpers.path_parsing import is_remote_folder_reference
from uk_address_matcher.preparation.prepare_canonical import (
    MANIFEST_FILENAME,
    _ParquetArtefactSettings,
    _sha256_file,
    _write_parquet_artefact,
    load_prepared_canonical_data,
)

if TYPE_CHECKING:
    import duckdb


def _local_folder(folder: str | Path) -> Path:
    if not isinstance(folder, (str, Path)) or is_remote_folder_reference(folder):
        raise ValueError("Realtime matching requires a local prepared folder.")
    return Path(folder)


def _lookup_folder(folder: Path) -> Path:
    # Bind lookups to a specific snapshot, including all canonical chunks.
    return folder / "ukam_realtime_v1" / _sha256_file(folder / MANIFEST_FILENAME)


def prepare_realtime_index(folder: str | Path, *, con: duckdb.DuckDBPyConnection) -> None:
    """Optionally accelerate an existing local snapshot without re-cleaning it.

    Write sorted, narrow Parquets so equality probes can skip row groups.
    Sorting can spill to DuckDB's temp directory. The original files stay intact.
    """
    root = _local_folder(folder)
    if not (root / MANIFEST_FILENAME).is_file():
        raise ValueError("A prepared manifest is required to build realtime lookups.")
    target = _lookup_folder(root)
    if target.is_dir():
        return
    prepared = load_prepared_canonical_data(root, con, _include_postcode_features=False)
    target.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as tmp:
        for name, relation, column in (
            ("postings", prepared.inverted_index, "key"),
            ("frequencies", prepared.term_frequencies, "token"),
            ("locations", prepared.addresses.project("unique_id, postcode"), "unique_id"),
        ):
            _write_parquet_artefact(
                con,
                relation,
                Path(tmp) / f"{name}.parquet",
                settings=_ParquetArtefactSettings(
                    row_group_size=8192,
                    sort_columns=(column,),
                    max_threads=2,
                    compression_level=1,
                ),
            )
        Path(tmp).rename(target)
