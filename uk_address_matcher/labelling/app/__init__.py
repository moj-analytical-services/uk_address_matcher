"""Static assets for the UKAM labelling application."""

from __future__ import annotations

from importlib.resources import files
from pathlib import Path

# These signed extensions match the DuckDB-WASM runtime pinned in the frontend.
WASM_EXTENSION_SOURCES = " ".join(
    f"https://extensions.duckdb.org/v1.4.3/wasm_mvp/{name}.duckdb_extension.wasm"
    for name in ("parquet", "json")
)


def _static_root() -> Path:
    static_root = Path(str(files(__package__))) / "static"
    if (static_root / "index.html").is_file():
        return static_root
    raise FileNotFoundError(
        "The labelling app assets are not built. Run `npm ci && npm run build` "
        "from frontend/labelling first."
    )
