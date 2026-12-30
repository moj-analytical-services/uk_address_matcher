# Real-time matching

Use `RealTimeAddressMatcher` for repeated requests against a local
[prepared canonical folder](get_started.md#choose-whether-to-pre-process-your-canonical-dataset).
Requests with **100 or fewer inputs** use real-time matching. Larger requests
automatically use the usual batch matcher.

## Prepare the data

Use the same canonical folder as `AddressMatcher`. For faster lookups, run
`prepare_realtime_index()` once per folder. If you already have a prepared
folder, skip `prepare_canonical_folder()`.

```python
import duckdb
from uk_address_matcher import (
    RealTimeAddressMatcher,
    prepare_canonical_folder,
    prepare_realtime_index,
)
from uk_address_matcher.datasets import ukam_datasets

con = duckdb.connect()
output_folder = "demo_addresses"
canonical = ukam_datasets.as_relation("canonical_example", con=con)

prepare_canonical_folder(canonical, output_folder=output_folder, con=con)
prepare_realtime_index(output_folder, con=con)
```

The extra step adds `postings.parquet`, `frequencies.parquet` and
`locations.parquet` under `ukam_realtime_v1/` without cleaning the data again.

## Set up the matcher

Pass `output_folder` as `canonical_addresses`, just as you would with
`AddressMatcher`. Prepared scoring is on by default. Keep this connection
for the matcher and run one request at a time.

```python
addresses = ukam_datasets.as_relation("messy_example", con=con)
matcher = RealTimeAddressMatcher(
    canonical_addresses=output_folder,
    addresses_to_match=addresses,
    con=con,
)
```

## Show the top N addresses

`result.matches()` returns one row per input. Add `top_n=3` to see up to
three distinct properties per input as a DuckDB relation. Both calls use
the same match run and work with either matcher.

```python
with matcher.match() as result:
    result.matches().show()

    choices = result.matches(top_n=3)
    choices.show()
```

For *Flat A Example Court, 10 Demo Road, Townton*, these are the three
choices (selected columns).

| ukam_address_id | candidate_rank | clean_full_address_canonical | is_accepted |
| ---: | ---: | --- | :--- |
| 1 | 1 | FLAT A 10 DEMO ROAD TOWNTON | true |
| 1 | 2 | BASEMENT FLAT 10 DEMO ROAD TOWNTON | false |
| 1 | 3 | FLAT C 10 DEMO ROAD TOWNTON | false |

With ten inputs, you get up to **30 rows**, sorted by `ukam_address_id`
then `candidate_rank`. Each row includes your `address_id` and the original
input text (`original_address_concat`). The matcher assigns each input a
unique `ukam_address_id` for this run, even when your IDs repeat.

The accepted property comes first. When available, `match_confidence` is
the 0–1 score for the accepted Splink match only. An exact match has one
row, and an input with no candidates has none. For batch matching, keep
the default `matching_num_chunks=1` to retain the candidates.

## How much faster is it?

We timed requests against 73 million canonical addresses after warming up
the real-time matcher.

| Inputs per request | Batch (1.0×) | Warm real-time | Speed-up |
| ---: | ---: | ---: | ---: |
| 1 | 41.14 s | 1.20 s | 34.3× |
| 10 | 42.77 s | 1.40 s | 30.6× |
| 100 | 44.02 s | 2.54 s | 17.3× |

At the same 34.3× speed-up, a one-address request that takes 60 seconds in
batch would take about **1.75 seconds** with a warm matcher.
