---
name: benchmark-experiment
description: "Use when running, comparing, auditing or writing up uk_address_matcher benchmark experiments: persisted benchmark runs, model or threshold changes against a baseline, record-level audits, precision-recall overlays and experiment reports."
argument-hint: "Hypothesis, change, baseline run ID, datasets, stages, threshold, audit or report wanted"
---

# Benchmark experiments

Use the [benchmark runner guide](../../../benchmarking/README.md) for settings
and [finding persisted evidence](../../../benchmarking/README.md#comparison-model).
Open [report.md](report.md) only to write up results, audit records or prepare
evidence for a contributor.

## Workflow

1. Resolve the hypothesis, exact change, baseline (default `latest`), datasets,
   stages and primary operating point (default MW 10). Ask for anything material
   that is missing.
2. Answer from persisted artefacts under
   `benchmarking/results/<dataset>/<date>/<run_id>/`. Start with `manifest.json`
   for settings and paths; use the comparison JSON for exact deltas and
   `stage_diagnostics.json` for stage metrics and timing. Rerun only for a
   concrete evidence gap.
3. Prepare a new canonical folder with `prepare_canonical_folder` only when
   canonical-side features changed, and point `UKAM_OS_CANONICAL_PREPARED` at it.
4. Make the smallest experiment-specific change. For `run_benchmarking.py`, edit
   only `SELECTED_DATASETS`, `STAGES` and `COMPARISON_BASELINE_RUN_ID`, then run
   `uv run python -m benchmarking.run_benchmarking`.
5. Run targeted tests for any code touched.
6. Compare against the baseline, interpret the overlay chart and decide.

Do not commit results, charts or reports unless asked.

## Evaluation

- Assess MW 6, 8, 10 and 12 unless told otherwise.
- Use PR-AUC and the precision-recall overlay first; fixed-threshold metrics only
  once the curve-level picture is clear. Say so if they disagree.
- Default promotion gate at MW 10, against the unchanged baseline:
  `TP_new > TP_baseline`, `F1_new > F1_baseline` and
  `precision_new >= precision_baseline - 0.02` percentage points. Report the
  implied maximum false-positive count.
- Separate the model effect at the old threshold, the threshold effect under the
  new model, and any canonical-data effect.
- Keep thresholds, prior, population, row IDs and non-target settings constant.
- When promising but inconclusive, run only a narrowly justified follow-up. No
  unrecorded parameter searches.

## Record-level audits

- Rerun variants with `retain_intermediate_calculation_columns=True` in separate
  DuckDB connections and read `MatchResult._splink_predictions()` for `match_weight`
  and the relevant `bf_*` and `gamma_*` columns.
- Check left/right orientation before concluding; canonical candidates may not be
  on the side you expect.
- If a historical baseline canonical no longer matches current code, rebuild the
  baseline with current canonical data and the old settings.
