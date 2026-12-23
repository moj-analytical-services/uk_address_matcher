"""Static assets for the UKAM labelling application."""

# These signed extensions match the DuckDB-WASM runtime pinned in the frontend.
WASM_EXTENSION_SOURCES = " ".join(
    f"https://extensions.duckdb.org/v1.4.3/wasm_mvp/{name}.duckdb_extension.wasm"
    for name in ("parquet", "json")
)
