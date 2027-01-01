---
name: trace-match
description: "Explain one wrong, missing or surprising UK address match. Trace a messy ID and expected candidate through retrieval, Splink, reranking and acceptance. Diagnose without editing."
---

# Trace a match

Start with the input ID, actual decision, expected property ID or expected
abstention, run and revision. If truth is unknown explain the decision and
leave correctness open. Use authorised data locally. Keep addresses, IDs and
private results out of shared output. Sanitise reports and DuckDB rows locally
before any tool output. Emit only the evidence needed, using stable aliases
A and B. Never print raw rows, reports or waterfall labels.

## Reproduce before explaining

1. Prefer the original result or persisted run manifest and record audit
   (see [benchmark-experiment](../benchmark-experiment/SKILL.md)). Check the
   canonical snapshot, prepared features, model, run mode, stage order,
   acceptance profile, overrides, chunk count and membership. Preserve other
   inputs in the chunk. A one-row replay can change rival claims and postcode
   evidence. Confirm the replay gives the same decision before attributing it.
2. Check the final row and match reason first. An earlier deterministic match
   can end the investigation. Check the expected property exists in the
   original gazetteer and compare cleaned keys on both sides.
3. For a final Splink match, inspect the installed MatchResult signatures in
   uk_address_matcher/post_linkage/match_result/result.py. With the original
   connection open, use available helpers locally, for example

   ```python
   report = result._messy_id_report(
       messy_id, display_output=False, charts_as_text=True
   )
   rows = result._splink_results_for_messy_id(messy_id).fetchall()
   ```

4. For unmatched rows skip both helpers above. They can reject any final
   reason other than Splink. Check whether Splink ran, then inspect
   `rows = result._splink_predictions(ukam_ids=[messy_id]).fetchall()` if retained.
   Trace missing pairs upstream to the unfiltered retrieval output. For an
   earlier deterministic decision inspect that stage instead.

   For missing waterfall terms replay with SplinkStage's
   retain_intermediate_calculation_columns=True if supported. Inspect actual
   relation schemas and materialise before cleanup. If needed use a temporary
   .ai_scratch/ harness to inspect existing stage outputs. Do not rebuild
   scoring in Python or change production code. If evidence is unavailable
   name the missing relation or run and limit the conclusion.

## Compare the same properties at every boundary

Follow the checked-out SplinkStage.find_matches call order. Include the real
winner, best rival and expected property even if outside the top two. Collapse
variants only according to the production property key.

- Check raw candidate pairs and admitting rule or retrieval route before
  prediction filters, caps and deduplication. A missing prediction alone
  cannot prove a blocking miss. Distinguish absent canonical, bad cleaned
  key, failed retrieval and post-score pruning.
- Compare raw weights and ranks. Show the largest signed differences from
  the actual waterfall, including frequency adjustments where material.
  Explain the comparison level in words. Separate the prior and any
  unobserved remainder. Never treat a weight as confidence.
- Show shortlist changes and the exact adjustment that changed order.
  Record classifier inputs, output and pass condition if present. Check
  contextual eligibility and whether rival claims, local evidence or the
  neither-candidate outcome changed the choice. Check final profile threshold
  and overrides separately. Mark disabled or absent stages as bypassed.
- Report the earliest evidenced divergence and final deciding action.
  Separate contributors from causes. To test a hypothesis vary one supported
  setting in an otherwise identical replay and report the result, or give
  the smallest next check. Never invent missing numbers or infer causality
  from a final score.

## Return a short verdict and one table

Illustrative invented evidence for “Flat B, 8 Quillmere Rise”, expected B

**A won because B fell below the prediction cut-off. Both got through blocking.
The later stages only saw A.**

| Stage | A | B | What mattered |
|---|---|---|---|
| Retrieval | Found | Found | Same building key |
| Splink | 9 bits | 5 bits | B lost 4 bits on the unit comparison |
| Prediction filter | Kept | Removed | Cut-off 6 bits |
| Reranking | First | Absent | No rival left |
| Acceptance | Passed | Absent | Contextual review disabled |

Next check whether cleaning preserved the unit letter on B. In a real trace
cite the run and source symbol for the decisive step. Label each unknown.
