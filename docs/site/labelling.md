# Labelling

Review address matches without rerunning matching or uploading your data.

!!! warning "Keep review data private"
    Only open trusted bundles and app HTML. The local server is for one user:
    do not share its private launch URL or expose the server to others.

## Preview

<video controls preload="metadata" width="100%" playsinline>
    <source src="../assets/videos/labelling_tool_beta_preview.mp4" type="video/mp4">
    Your browser does not support the video tag.
</video>

## Running locally

The local labeller writes directly to a labelling bundle folder. Run a matching
job end to end and start here with the resulting `MatchResult` object.

Export while the result and its connection are open. Labelling bundles require
non-null, unique messy entity IDs even though matching supports repeated IDs.
The caller may supply `address_id` or `unique_id`; the bundle format continues
to call its review identifier `unique_id`. Canonical variants can share an
entity ID. Closing the result does not remove an exported bundle.

1. Export a self-contained bundle.

    ```python
    bundle_path = result._export_labelling_bundle_beta(overwrite=True)
    ```

2. Launch the local app with the exported bundle and canonical data.

    ```python
    from uk_address_matcher.labelling import _launch_labelling_app_beta

    _launch_labelling_app_beta(
        labelling_bundle_path=bundle_path,
        canonical_address_path=CANONICAL_PATH,
    )
    ```

3. Open the printed localhost URL and review the records.

The local workflow is also available from the command line:

```bash
uv run python -m uk_address_matcher.labelling.server \
    --labelling-bundle ukam_labelling_bundle \
    --canonical-address-path ukam_prepared_canonical
```

## Sharing a static HTML page

Generate the page to share as a file or host yourself:

```bash
uv run ukam-labelling --output ukam_labelling.html
```

If hosting, serve only the generated file, unchanged, as `text/html` over
trusted HTTPS. Do not publish bundles or canonical data. Check your host's
file size limit: the HTML is tens of megabytes.

Open the file or link directly in a current desktop browser with access to
`extensions.duckdb.org`. Select your labelling bundle and, optionally, a
prepared canonical folder. The data stays in your browser. Use **Download
labels** before closing or reloading the page. For large datasets, use the
local app.

### Controlling export size and chunks

The exporter can create a smaller review set and split its review data across
several Parquet files:

```python
bundle_path = result._export_labelling_bundle_beta(
    overwrite=True,
    total_records_to_export=10_000,
    review_data_chunk_count=4,
)
```

`total_records_to_export` is the exact number of retained messy records to
export. The default `None` exports every retained record. When a limit is set,
records are selected in ascending `unique_id` order, making repeated exports
reproducible rather than randomly sampled.

`review_data_chunk_count` is the number of review-data Parquet files to create;
it does not split the canonical lookup or update files. Records are ordered by
`unique_id` and divided into contiguous chunks whose sizes differ by at most
one record. The default value `1` writes the usual `review_data.parquet`.
With a value greater than `1`, the files are named
`review_data_chunk_001.parquet`, `review_data_chunk_002.parquet`, and so on.
The static HTML page loads every file listed in `manifest.json` as one review
dataset after the reviewer selects the bundle folder.

The requested record count cannot exceed the retained record count, and the
chunk count cannot exceed the number of records being exported. This keeps
empty chunks out of the bundle and prevents a request for a misleadingly large
number of files.

## Review workflow

- **Overview**: filter, label or open records for review.
- **Review**: accept the model match, choose a candidate, search canonical data,
  or mark the record as no match or uncertain.

The candidate table marks the model suggestion and original label. Selecting
a candidate does not change **Current decision** until you confirm it. Use
**?** for help with match scores.

**Open in Maps** asks before sending the input address and postcode to Google
Maps. Only confirm if you have permission to share them.

## Bundle artefacts

Export creates `ukam_labelling_bundle/` by default:

| Artefact | Purpose |
| --- | --- |
| `manifest.json` | Bundle ID, schema, and file names; checked before loading. |
| `review_data.parquet` or `review_data_chunk_*.parquet` | Immutable review input: messy records, model outputs, and candidates. Multiple chunk files are listed in `manifest.json`. |
| `canonical_data.parquet` | Canonical lookup copy used by the browser app. |

The review data and canonical data are immutable. In the local workflow,
labelling events are persisted to `labelling_updates.json` and the labelled
review data is materialised as `labelled_review_data.parquet`. In the static
HTML workflow, labels are held in the browser session until the reviewer
downloads them manually.

## Downloaded labels

Choose **Download labels** in the app to download a CSV
containing every review record, including records you skip or mark as no match.
The CSV columns are:

| Column | Meaning |
| --- | --- |
| `unique_id` | Review record identifier. |
| `address_name` | Messy address shown to the reviewer. |
| `ukam_label` | Effective current label, including an imported label or a label selected during the session. Blank for skipped, no-match, uncertain, or cleared records. |
| `label_available` | `TRUE` when `ukam_label` is present, otherwise `FALSE`. |

Use **Spreadsheet** (the default) and import columns as text to prevent values
being read as formulas. Use **Raw data** only when another program needs the
exact values; do not open raw exports in a spreadsheet.

## Canonical data

The local launcher accepts a prepared canonical path, while pre-rendered HTML
reviewers select the prepared canonical folder containing `ukam_manifest.json`,
the manifest-listed index artefacts, and either
`ukam_canonical_addresses.parquet` or the
`ukam_canonical_addresses_chunks/` directory. Raw CSV is not supported. The
manifest and every referenced file are checked before loading. Canonical search
matches unique ID, postcode, or cleaned-address text and returns up to 100
records per page.

!!! info "Hackney end-to-end example"

  [`benchmarking/hackney_labelling_examples.py`](https://github.com/moj-analytical-services/uk_address_matcher/blob/main/benchmarking/hackney_labelling_examples.py)
  shows the Hackney dataset setup, residential-address filter, matching run,
  bundle export, and app launch together.

