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

## Match an address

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

with matcher.match() as result:
    result.matches().show()
```

## Show the top N addresses

`lookup()` returns a `DuckDBPyRelation` with up to `top_n` distinct properties
per input, ranked by match weight. The default is five.

```python
choices = matcher.lookup(top_n=3)
choices.select(
    "candidate_rank, clean_full_address_canonical, "
    "round(match_weight, 2) AS weight, is_accepted"
).show()
```

For *Flat A Example Court, 10 Demo Road, Townton* the example returns
these three candidates.

| candidate_rank | clean_full_address_canonical | weight | is_accepted |
| ---: | --- | ---: | :--- |
| 1 | FLAT A 10 DEMO ROAD TOWNTON | 40.07 | true |
| 2 | BASEMENT FLAT 10 DEMO ROAD TOWNTON | 2.03 | false |
| 3 | FLAT C 10 DEMO ROAD TOWNTON | -17.23 | false |

`is_accepted` shows whether Splink accepted a candidate. When you're finished,
call `matcher.close()` before `con.close()`.

## How much faster is it?

Relative matching speed on 73 million canonical addresses, with batch as the
baseline for each request size.

| Inputs per request | Batch | Warm real-time |
| ---: | ---: | ---: |
| 1 | 1.0× | 34.3× |
| 10 | 1.0× | 30.6× |
| 100 | 1.0× | 17.3× |
