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
7. **Overlay chart**: whether the curve is above or below baseline, which recall
   bands change, and whether false positives rise materially.
8. **Effect split**: model effect, threshold effect, canonical-data effect.
9. **Transition matrix** and notable newly wrong and recovered rows.
10. **Resource costs**, when measured: separate matching, cleaning, canonical
    preparation and end-to-end timings. Give repetition counts and note differing
    hardware. Report peak RSS and spill separately from persisted storage. For
    storage, compare exact Parquet bytes using identical rows, compression and
    non-target columns, and list all new persisted columns.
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

## Evidence for a contributor

When asked, share the relevant findings, run IDs, validation results and links,
not a ready-to-submit PR description. Contributors write their own PR text
using the [contribution guidelines](../../../CONTRIBUTING.md#use-of-ai).

- Only use results applicable to the change under review. Report pooled results
  from an independent pooled run, not by adding council results.
- If an example helps, use fictional addresses and verify the feature or score
  contribution and the precision guard against the implementation.
