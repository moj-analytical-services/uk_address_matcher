# Experiment report and audit structure

Write in British English without em dashes. Every number must come from a
persisted artefact or a direct measurement; otherwise write "not measured" and
name the check needed. Use relative links to artefacts.

## Report sections

Experiment reports go in `docs/experiments/` only when requested.

1. **Question**: the hypothesis tested.
2. **What it does in practice**: behaviour before implementation detail.
3. **Runs compared**: baseline and current run IDs, datasets, dates, threshold.
4. **Exact changes**: changed files, stages, thresholds and the exact changed
   Splink JSON block or stage definition, with before and after values.
5. **Controls**: what was held constant, including canonical data, rows, blocking
   and post-linkage logic.
6. **Results**: per variant and operating point, matched, TP, FP, FN, unmatched,
   precision, recall, F1 and PR-AUC with absolute and percentage-point deltas.
   Add runtime, peak memory and spill when measured.
7. **Overlay chart**: whether the curve is above or below baseline, which recall
   bands change, and whether false positives rise materially.
8. **Effect split**: model effect, threshold effect, canonical-data effect.
9. **Transition matrix** and notable newly wrong and recovered rows.
10. **Storage**, if relevant: exact bytes before and after for comparable
    Parquet files, never directory totals or logical type sizes.
11. **Decision**: `Promote`, `Reject`, `Continue testing` or `Inconclusive`,
    with the gate results.
12. **Artefacts and validation**: paths, commands run, limitations.

## Audit formatting

- Head each sample with the original messy address, then show messy input,
  expected canonical and predicted canonical.
- Put a quick-review table of newly wrong rows near the top, each with an
  opinion: `Likely genuinely wrong`, `Likely source mislabel`,
  `Possibly source mislabel` or `Unclear`.
- Use short tables, deduplicate candidates, and keep full payloads in a JSON
  companion next to the Markdown.
