# Real-time matching

Use `RealTimeAddressMatcher` for repeated requests against a local
[prepared canonical folder](get_started.md#choose-whether-to-pre-process-your-canonical-dataset).
Requests with **100 or fewer inputs** use real-time matching. With **101 or
more**, the matcher automatically uses the batch `AddressMatcher` for that
request. The next small request uses real-time matching again.

## Match an address

Replace `"prepared"` with your folder path. Use a dedicated DuckDB connection
in autocommit mode and process one request at a time. Prepared scoring is on
by default.

```python
import duckdb
from uk_address_matcher import RealTimeAddressMatcher

con = duckdb.connect()
addresses = [
    {"address_id": 1, "address_concat": "1 Bright Orchard Lane AB1 2CD"}
]
matcher = RealTimeAddressMatcher("prepared", addresses, con=con)

with matcher.match() as result:
    result.matches().show()
```

For subsequent requests, pass the new addresses to `matcher.match(new_addresses)`.
Real-time matching searches a smaller set of candidates, so the result can differ
from batch matching.

## Show the top N addresses in a GUI

Use `lookup()` to let someone choose an address. It returns a list of dictionaries
with up to `top_n` distinct properties per input, ranked by score. The default is
five. Even an exact address can have alternatives.

```python
query = [{"address_id": 2, "address_concat": "Bright Orchard Lane AB1 2CD"}]
choices = matcher.lookup(query, top_n=3)

for choice in choices:
    address = choice["clean_full_address_canonical"]
    print(address, choice["postcode_canonical"])
```

Use `canonical_address_id` to save the user's selection. The first suggestion
may still be ambiguous. Check `is_accepted` to see whether Splink accepted it.

When you finish serving requests, call `matcher.close()` before `con.close()`.

## How much faster is it?

In a [benchmark on an M4 Mac](https://github.com/moj-analytical-services/uk_address_matcher/pull/771)
with 73 million canonical addresses, warm `match()` calls were **17–34× faster**
than batch. The benchmark used prepared scoring and the optional Parquet lookups
built with `prepare_realtime_index`.

| Inputs per request | Batch | Warm real-time |
| ---: | ---: | ---: |
| 1 | 41.14 s | 1.20 s |
| 10 | 42.77 s | 1.40 s |
| 100 | 44.02 s | 2.54 s |

These timings exclude initial setup and vary with hardware and data.
