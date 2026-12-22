---
name: release-e2e
description: "Validate a release end-to-end and produce the runtime manifest and report."
disable-model-invocation: true
argument-hint: "Target release v2.x.x and source ref"
---

# Release end-to-end validation

Run this workflow locally from the release branch. Do not publish, push, deploy
cloud infrastructure or expose private inputs, paths, addresses, predictions,
credentials or machine identifiers.

See [ADR 0005](../../../docs/adr/0005-local-pre-release-validation.md) for the
release policy and the [benchmark runner guide](../../../benchmarking/README.md)
for runner and persistence details. Check
[Balanced vs precision modes](../../../docs/site/optimising_accuracy.md#balanced-vs-precision-modes)
before configuring the Splink acceptance profiles. Use the release-specific
matrix below.

## 1. Confirm Release Inputs

Before preparing data or running benchmarks, confirm:

1. The target release version and source ref, if they were not already supplied.
2. A filled-in private `benchmarking/.config.json`. Check the file. If a required
   value is missing or still a placeholder, ask the user to update the file
   directly and say when they are ready to continue. Do not ask them to paste the
   file into chat.
3. The local path to the raw OS data to be used for full national precleaning.
4. Whether to include High in this release validation. Always ask this during
   pre-checks. Medium is the default release matrix; Low is supported by the
   matcher but is not part of this matrix.

The config must contain the prepared canonical path and the five labelled
datasets used by this run:

- `UKAM_OS_CANONICAL_PREPARED`
- `UKAM_HACKNEY_DATA_PATH`
- `UKAM_RHONDDA_DATA_PATH`
- `UKAM_ABERDEENSHIRE_DATA_PATH`
- `UKAM_MID_SUSSEX_DATA_PATH`
- `UKAM_GWYNEDD_DATA_PATH`

After the user supplies these, validate the paths and proceed. Use fresh,
release-specific output directories, one per selected preparation mode. Never
overwrite raw input or an existing prepared directory.

## 2. Install And Prepare

1. Create an isolated `uv` environment from the exact release checkout or wheel.
   Record the imported package version and module path, commit, lock, Python and
   DuckDB versions, and the source ref privately.
2. Prepare the same complete national input separately for each selected mode
   with `preparation_mode="medium"` or `preparation_mode="high"`. Read all raw
   input files and pass `cleaning_num_chunks=10` and `output_chunk_count=1`.
   Processing chunks are independent of the output layout: each bundle must
   have one `ukam_canonical_addresses.parquet`, plus its normal index and
   sidecar files. Use 16 GB DuckDB memory unless the user overrides it. No
   reduced canonical, sample or cached preparation. A High bundle can serve
   Medium matching, but does not replace the independently measured Medium
   build. If the single-file export runs out of spill space, stop and report
   the blocker; do not switch to sharded output.
3. Verify each bundle's manifest, preparation mode, files, row counts and
   fresh-connection loading, including the character retrieval sidecar.
   Confirm `row_counts.canonical_output_chunks` is `1`, the canonical file
   exists, and no canonical output shards are present.
4. Measure the preparation E2E wall time and process RSS and allocated spill
   through setup, writes, manifest finalisation and teardown. Sample process
   resources externally at one-second intervals and record OS high-water RSS
   when available. A configured 16GB DuckDB memory limit is not a process-RSS
   limit.
5. Measure preparation stages when practical. If stage instrumentation is not
   available, record the mandatory overall measurements and leave stage entries
   empty rather than estimating them.
6. Use the fresh prepared path for the corresponding matching mode without
   changing the user's config. The close-down step asks whether to activate the
   Medium bundle after all work and checks have finished.

## 3. Run The Complete Benchmark Matrix

Use the existing benchmark loaders, runner, stages and persistence helpers. Do
not create another matcher or change production defaults. Run every job in a
fresh process and connection with:

- `sample_mode=False`
- `persist_results=True`
- candidates retained down to MW 10
- MW 10, 20 and 30 scored from the same run, with exact and peeled matches fixed
- current stage order and model defaults apart from the specified acceptance profile
- an explicit `AddressMatcher(run_mode=...)` matching the prepared bundle; a
  High folder alone does not switch the matcher out of its default Medium mode

For each selected run mode, run all 14 jobs below with
`SplinkStage(acceptance_profile="balanced")`:

| Postcode mode | Dataset/view | Canonical filter |
|---|---|---|
| Supplied | Pooled councils, restricted | Standard residential filter |
| Supplied | Pooled councils, unrestricted | No council/classification filter |
| Supplied | Hackney | `E09000012` and `R` |
| Supplied | Rhondda Cynon Taf | `W06000016` and `R` |
| Supplied | Aberdeenshire | `S12000034` and `R` |
| Supplied | Mid Sussex | `E07000228` and `C` |
| Supplied | Gwynedd | `W06000002` and `R` |
| Postcode-less | Pooled councils, restricted | Standard residential filter |
| Postcode-less | Pooled councils, unrestricted | No council/classification filter |
| Postcode-less | Hackney | `E09000012` and `R` |
| Postcode-less | Rhondda Cynon Taf | `W06000016` and `R` |
| Postcode-less | Aberdeenshire | `S12000034` and `R` |
| Postcode-less | Mid Sussex | `E07000228` and `C` |
| Postcode-less | Gwynedd | `W06000002` and `R` |

`pooled_councils` combines Hackney, Rhondda Cynon Taf and Aberdeenshire. The
restricted pool applies the supported standard residential filter, including
classification `R` and existing ancillary-address exclusions. The unrestricted
pool applies no geography or classification restriction. Do not invent either
filter from address text or perform local canonical/TF rebuilds.

Then repeat only the four pooled jobs (restricted and unrestricted, each with
supplied and removed postcodes) with
`SplinkStage(acceptance_profile="precision")`. Keep inputs, eligible cohorts,
thresholds and all other settings the same. Count only candidates accepted by
the job's profile when applying the reporting thresholds to Splink results;
do not use a candidate-only threshold sweep as a substitute for Precision
acceptance. Persist these jobs separately and label every run by run mode,
acceptance profile, postcode condition and dataset/view.

Apply regional `lowertierlocalauthoritygsscode` and leading
`classificationcode` filters through `canonical_address_filter` before matching.
Retain national TF and index context. Verify GSS codes, non-empty subsets and
eligible-label coverage.

For every job measure and retain:

- matching workflow runtime, excluding accuracy reporting and persistence;
- E2E runtime through setup, matching, reporting, persistence and teardown;
- sampled peak RSS;
- OS high-water RSS when available;
- sampled peak allocated spill and final spill;
- raw, eligible and excluded rows, with naturally missing-postcode counts;
- exact, peeled, Splink and other-pipeline stage runtimes when available;
- MW 10, 20 and 30 outcomes.

Do not report one runtime as three independently measured threshold runs.

### Input Rules

- Supplied-postcode mode preserves supplied values, including genuine nulls.
- Postcode-less mode clears the input postcode and removes postcode text before
  cleaning. For the relation emitted by the existing dataset loader, use the
  same UK postcode pattern as production normalisation:

  ```sql
  SELECT
      * EXCLUDE (address_concat, postcode),
      regexp_replace(
          address_concat,
          '\b(?:GIR ?0AA|[A-Z][A-HJ-Y]?\d[A-Z\d]? ?\d[A-Z]{2})\b',
          '',
          'gi'
      ) AS address_concat,
      CAST(NULL AS VARCHAR) AS postcode
  FROM loaded_dataset
  ```

  Apply this external test-only transform before matching. Keep canonical
  postcodes, labels, filters and eligible cohorts unchanged. Treat it as an
  artificial stress test.
- Exclude rows with missing UPRN labels or labels absent from the selected
  canonical because they cannot be scored.
- Retain all other rows, including genuine missing postcodes.
- Keep wrong and unmatched observations in the denominator.
- Do not add difficult-record, duplicate-observation or suppression exclusions.

## 4. Reconcile And Persist

Create `docs/runtime/<target-release>/manifest.json` from
[manifest.template.json](../../../docs/runtime/manifest.template.json). At the
top level record Medium preparation and the seven Balanced dataset keys in both
`datasets` and `postcodeless_datasets`. Put the four Medium Precision results
under `pooled_precision`, using the same two maps with only the two pooled
keys. Each job has the same result fields. If High was selected, repeat
`precleaning`, `datasets`, `postcodeless_datasets` and `pooled_precision` under
`high`. Otherwise omit `high` and note that it was not selected. Do not mix
profiles or collapse the restricted/unrestricted pooled views.

For every operating point use:

```json
{
  "match_weight": 10,
  "precision": 0,
  "recall": 0,
  "f1": 0,
  "tp": 0,
  "fp": 0,
  "unmatched": 0
}
```

Replace the example values with exact results. Use null only with a material
explanation in `notes`; never substitute zero for unavailable data.

For each job and operating point verify:

- `tp + fp + unmatched = eligible_rows`
- `precision = tp / (tp + fp)`
- `recall = tp / eligible_rows`
- `f1 = 2 * precision * recall / (precision + recall)`

Copy the [report template](../../../docs/runtime/report.md) into the target
directory, preserve its structure and fill every placeholder from `manifest.json`.
Report Medium and High separately, and show separate Balanced and pooled
Precision results within each selected mode.
In the notes, briefly describe how the run was produced, practical
simplifications, timing boundaries and what could not be measured. Omit
diagnostic essays, PR-AUC reports and private-environment inventories.

Render seconds to three decimals, percentages to two decimals, counts with
thousands separators and GB as 1,000,000,000 bytes. Reconcile every Markdown
value against JSON using unrounded source numbers.

## 5. Validate

- Re-import the installed package and verify the expected version.
- Re-run the manifest/report reconciliation.
- Confirm each selected mode has one complete preparation, 14 Balanced jobs
  and four pooled Precision jobs, each with an MW 10/20/30 score set. Expect
  18 jobs and 54 operating points for Medium only, or 36 jobs and 108 operating
  points for Medium and High. Confirm sampled RSS for every preparation and job.
- Confirm all monitored jobs ended with zero remaining spill or document the
  failure clearly.
- Run focused tests for any harness change.
- Run the repository's secret checker on the versioned report and manifest.

Do not claim completion with a missing required run, invalid metrics, failed
checks or absent overall runtime/RSS measurements.

## 6. Performance Documentation

Compare only with genuinely comparable persisted runs. If cohorts, canonical
data, model, dependencies, constraints or hardware differ materially, leave
[performance.md](../../../docs/site/performance.md) unchanged and say so in one
note. Otherwise update only the affected preparation and benchmark figures as
the final, separately reviewed step.

Finish with the release status, report links, config activation status,
performance-documentation decision and exact validation commands/results.

## 7. Store Locally On Request And Offer Activation

At the end of the run, show the total size of each new bundle in a
human-readable unit, including all output files. Keep the bundles in their
release-specific staging directories unless the user requests local storage.

If requested, use `UKAM_OS_CANONICAL_PREPARED` from the private
`benchmarking/.config.json` as the local storage root. If it already points
to a bundle stored in a `medium/` or `high/` child, use its parent as the root
instead. Move each validated bundle into `<root>/medium/` or `<root>/high/`,
according to its preparation mode. Preserve any legacy bundle at the root.
If a destination already exists, confirm the replacement and retain the
previous bundle for rollback rather than overwriting it in place. Verify each
bundle loads from its new path.

Ask separately whether to activate the validated Medium bundle. If storing it
at the configured path would also activate it, confirm activation before
replacing anything. If the user approves a config change, update only
`UKAM_OS_CANONICAL_PREPARED`, preserve all other values and verify the resolved
bundle path in a fresh process. High must not silently replace the Medium
default.
