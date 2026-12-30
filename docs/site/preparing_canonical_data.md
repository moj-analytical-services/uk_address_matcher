# Preparing your canonical data

Your canonical data is the set of addresses you match against. For large
datasets or repeated matches, prepare it once so you can reuse the cleaned
addresses, term frequencies and indexes.

!!! tip "Using Ordnance Survey data?"
    Follow [Working with Ordnance Survey data](ordnance_survey.md) from step 1.
    It covers downloading the data, building the address file, choosing which
    records to keep and deciding whether you need to pre-process it.

## Prepare a local folder

Start with a CSV or Parquet file, or a DuckDB relation. Include `address_concat`
and either `address_id` or `unique_id`. A separate `postcode` column is optional.
See the [input data requirements](get_started.md#input-data-requirements).

```python
import logging

import duckdb
from uk_address_matcher import prepare_canonical_folder

logging.basicConfig(level=logging.INFO, format="%(message)s")

with duckdb.connect() as con:
    prepare_canonical_folder(
        "canonical.parquet",
        output_folder="ukam_prepared_canonical",
        con=con,
    )
```

Once preparation finishes, pass `canonical_addresses="ukam_prepared_canonical"`
to [`AddressMatcher`](get_started.md#choose-whether-to-pre-process-your-canonical-dataset)
on each matching run. You can skip the preparation step.

## Resuming or updating a folder

**Rerun the same code** after an interruption or a compatible package upgrade.
Keep the input data, output folder and feature settings the same. If you ran
out of memory, you can change [`memory_profile` or `cleaning_num_chunks`](api_reference.md#canonical-preparation)
before retrying.

UKAM records completed stages in `ukam_manifest.json` as it goes. With
`overwrite=False` (the default), it checks the input and saved files, then
logs its plan at INFO before making changes. Checkpointing works with local
output folders only.

UKAM rebuilds missing or outdated files automatically. After a compatible
upgrade within the same major version, it updates only the manifest if all
outputs are still valid.

=== "Interrupted run"

    ```text
    Found an existing canonical folder at 'ukam_prepared_canonical'. Checking ukam_manifest.json.
    Resuming interrupted canonical preparation.
    Will reuse term frequencies, inverted index, roadlike places, district endings, canonical addresses.
    Will rebuild the hybrid index.
    ```

=== "Upgrade with a missing file"

    ```text
    Found an existing canonical folder at 'ukam_prepared_canonical'. Checking ukam_manifest.json.
    Updating the prepared folder from UKAM 2.0.0 to 2.0.1.
    Will reuse inverted index, roadlike places, district endings, canonical addresses, hybrid index.
    Will generate missing file 'ukam_term_frequencies.parquet'.
    ```

If the folder is already complete and up to date, UKAM leaves it unchanged
and raises `FileExistsError`. Use it directly for matching.

## Starting again

Use a new output folder if the source data, filters, feature settings or UKAM
major version change, or if the old folder has no supported checkpoints.
To replace the existing preparation, set `overwrite=True`. This discards local
checkpoints and rebuilds everything from scratch.
