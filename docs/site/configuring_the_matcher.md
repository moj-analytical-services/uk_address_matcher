# Configuring the matcher

You can configure the matcher at two points.

- [**Run mode**](#which-run-mode-should-i-use) controls how much work the
  matcher does when cleaning addresses and searching for possible matches.
- [**Acceptance profile**](#which-matches-should-i-accept) controls how
  much evidence the Splink stage needs to accept a match.

On a laptop, start with the default **Medium** run mode and **Balanced**
acceptance profile. If memory is tight, you can
[work in smaller batches](#what-if-i-run-out-of-memory) in any mode.

??? info "Configure AddressMatcher and SplinkStage in Python"

    Set the run mode and the number of batches for cleaning and matching
    on `AddressMatcher`. Set the acceptance profile and any extra confidence
    cut-off on `SplinkStage`.

    This example shows the defaults using the data and connection from
    [Getting started](get_started.md#choose-whether-to-pre-process-your-canonical-dataset).

    ```python
    from uk_address_matcher import (
        AddressMatcher,
        ExactMatchStage,
        SplinkStage,
    )

    splink = SplinkStage(
        acceptance_profile="balanced",
        minimum_match_confidence=None,
    )

    matcher = AddressMatcher(
        canonical_addresses=df_canonical,
        addresses_to_match=df_messy,
        con=con,
        run_mode="medium",
        cleaning_num_chunks=10,
        matching_num_chunks=1,
        stages=[ExactMatchStage(), splink],
    )
    ```

## Which run mode should I use?

Set `run_mode` on `AddressMatcher` before you start matching. Every mode
cleans the addresses. Medium and High do extra work during cleaning,
such as using the postcode to identify local road names. They also
search for similar spellings to find more candidates for Splink to score.

- **Low** (`"low"`) saves disk space and time by skipping these extra
  steps. It can miss matches when addresses are incomplete.
- **Medium** (`"medium"`, the default) balances speed and recall for
  everyday use on a laptop.
- **High** (`"high"`) searches more widely. Try it if many postcodes are
  missing and you can allow more time for matching.

**Recall** is the proportion of inputs matched to the right property.
A wider search can improve recall, especially without postcodes. If your
postcodes are reliable, Medium may already find as many correct matches
as High.

### Disk space and runtime

Each time is relative to **Medium (1.0×)**. For example, if preparation
takes an hour in Medium, it might take about half an hour in Low.

=== "Preparation"

    You only need to prepare a reusable canonical folder once. These
    folder sizes are for 73 million canonical records.

    | Mode | Folder on disk | Time |
    |---|---:|---:|
    | Low | 2.1 GB | 0.5× |
    | Medium | 2.9 GB | 1.0× |
    | High | 3.0 GB | 1.04× |

=== "Matching"

    In a separate regional test, matching without postcodes took about
    30% longer in High than in Medium (1.3×).

    | Mode | Time with postcodes | Time without postcodes |
    |---|---:|---:|
    | Low | 0.8× | 0.8× |
    | Medium | 1.0× | 1.0× |
    | High | 1.2× | 1.3× |

These are rough estimates from [a comparison of all three modes](https://github.com/moj-analytical-services/uk_address_matcher/pull/730).
Your results will depend on your data, machine and version of the matcher.

## Which matches should I accept?

The acceptance profile sets the threshold for accepting the best
candidate in the Splink stage. A stricter threshold reduces the risk of
a wrong match but can leave more addresses unmatched.

Set `acceptance_profile` on `SplinkStage`. Both profiles work with any
run mode and leave earlier rule-based matches unchanged.

- **Balanced** (`"balanced"`, the default) aims to find as many correct
  matches as possible while limiting mistakes.
- **Precision** (`"precision"`) uses a stricter threshold so that a higher
  proportion of the matches you keep are correct. Choose it if a wrong
  match would be worse than leaving an address unmatched.

With the bundled model, Precision keeps a subset of the matches
Balanced would return. It never changes which property wins.

For example, if many postcodes are missing and a wrong match would be
costly, try `run_mode="high"` with `acceptance_profile="precision"`.
The matcher looks at more candidates but needs stronger evidence to
accept a match.

### Do I need a confidence cut-off?

Start with the profile alone. To filter its matches further, set
`minimum_match_confidence` on `SplinkStage` to a value between 0 and 1.
For example, `minimum_match_confidence=0.95` keeps matches scoring
`0.95` or higher and leaves the rest unmatched.

This cut-off applies only to matches from the bundled Splink model with
re-ranking enabled. [Choosing a matching threshold](choosing_a_matching_threshold.md)
shows how to check a cut-off against labelled data.

## Can I reuse my prepared folder?

When you call `prepare_canonical_folder()`, set `preparation_mode` to
the highest run mode you expect to use. Allow extra disk space for
temporary files during preparation.

| Prepared with | You can run |
|---|---|
| Low | Low |
| Medium (default) | Low or Medium |
| High | Low, Medium or High |

Running in Low won’t shrink an existing folder. To save disk space,
prepare it in Low. Changing the acceptance profile never requires a
new folder.

If you pass a DuckDB relation directly to `AddressMatcher`, it prepares
the data for the run mode you choose.

## What if I run out of memory?

Splitting the work into smaller batches (chunking) can reduce peak
memory use considerably. It usually takes longer because the matcher
processes each batch in turn.

- **During preparation**, `prepare_canonical_folder()` uses
  `memory_profile="auto"` by default. It adjusts the work to suit DuckDB’s
  memory limit. If cleaning still uses too much memory, increase
  `cleaning_num_chunks` to process smaller batches.
- **During matching**, try `matching_num_chunks=2` on `AddressMatcher`.
  This splits the inputs into two batches. Each searches the full
  canonical dataset.

Keep the default of one matching batch if you can. The matcher can only
use evidence from other inputs in the same batch, so splitting your data
can change scores and matches.
