---
name: investigate-regression
description: "Explain which address matches improved or regressed between two runs, group the losses by cause and identify cases worth investigating."
---

# Investigate a matching regression

Use [benchmark-experiment](../benchmark-experiment/SKILL.md) to locate both
manifests, comparison artefacts and record-level results. Work locally. Keep
real addresses and identifiers out of shared reports.

1. Verify the input and label snapshots, canonical data, stages, settings,
   acceptance profile and chunk membership. Separate intended changes from
   confounders. Analyse each dataset and profile separately. If only totals
   survive, report the gap and obtain paired results before attributing losses.
2. Check key uniqueness, then full join on a stable input identifier shared
   by both runs. Report missing or ambiguous keys separately. Use the
   benchmark's label rules to classify each side as correct, wrong or
   unmatched. Separate unlabelled records.
3. Produce a three by three table with baseline outcomes as rows and new
   outcomes as columns. Reconcile margins to the paired population. Count
   wrong-to-wrong changes of property separately. Report gross gains and
   losses even if the totals are unchanged.
4. Split lost correct matches into wrong selections and abstentions. Group by
   observed changes such as missing candidate, changed order or rejection.
   Use [trace-match](../trace-match/SKILL.md) on both runs for a representative
   case per important group. Check a counterexample. Keep suspected mislabels
   separate and leave unsupported causes unknown.

Lead with the largest loss and whether gains offset it. Give group counts,
an anonymised example, confidence in the explanation and the smallest next
check. Distinguish sampled evidence from counts verified across the group.
Do not change labels, thresholds or matcher code during diagnosis.
