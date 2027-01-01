---
name: pr-summary
description: "Explain a UK Address Matcher change to its author or draft a concise British English GitHub PR body with baseline tables. Use for feature walkthroughs, PR summaries and benchmark write-ups for review."
---

# Explain a change

Identify the target branch and exact head. Read the merge-base diff, relevant
tests, issue and any linked evidence. For stacked PRs isolate this increment.
Distinguish evidence from a parent or later revision. Include local edits only
for a local walkthrough and label them.
Follow the [contribution guide](../../../CONTRIBUTING.md#use-of-ai).
Give external contributors evidence for their own wording. Publish only on
explicit request after [ai-lint](../ai-lint/SKILL.md) passes on that revision.

## Author walkthrough

For “explain this”, stay local. Start with what a user would notice. Follow one
fictional example through the changed call path in ordinary English. Prefer an
existing regression fixture. Show the old and new intermediate values, the
first changed decision and the final outcome. Name the owning symbol so the
author can inspect it. Finish with the nearest case that should stay unchanged.
Use a real local run where possible and label illustrative examples clearly.

For example, based on #789, stripping the number from “23A Quillmere Rise”
also lost the A. With a unique flat for that postcode, road, number and letter,
the scorer can now also see “Flat A 23 Quillmere Rise”. Two possible flats
would make that expansion unsafe. This explains the new evidence without
claiming that the flat necessarily wins.

## GitHub draft

For a maintainer draft, follow .github/PULL_REQUEST_TEMPLATE.md in order.
Keep its headings and checklist. Mark only supported types and completed items. Link verified issues
or dependencies. Preserve author-written material on updates. Keep the local
walkthrough separate unless requested.

Aim for two short paragraphs under Summary. Say what went wrong and how the
change affects the result. Give the important limit or trade-off. Prefer
concrete verbs and British English without em dashes. Omit praise and file inventories. Under Testing list checks actually run, outcomes,
relevant omissions and the evidence below. Leave incomplete checks unticked.

## Evidence for behaviour changes

For changes that can alter matching, including candidate selection and scoring,
use [benchmark-experiment](../benchmark-experiment/SKILL.md) and its report
guide. Resolve the requested datasets and baseline first. If unspecified and
not established by the task, ask once and draft the rest meanwhile. Never
silently substitute a sample, latest run or weight threshold for a requested
comparison. Use only results cleared for publication.
Report pooled metrics only from an independent pooled run.

- Verify run IDs, commits, labels, input population, canonical source, stages,
  run mode, chunking and threshold policy. Identify intentional differences.
  Compare Balanced and Precision separately where supported, unless scoped
  to one. Distinguish the Precision profile from the precision metric.
- For each dataset give baseline → change in every cell. Name runs, sample
  size, profile cut-offs and units. Repeat the table for different populations.
  Use the benchmark's definitions and unrounded values. Reconcile counts
  against eligible inputs and recompute totals from counts, never by averaging
  percentages. Distinguish percentage points from relative changes.
- Include a sentence explaining gains and losses, including regressions
  hidden by totals. For an unchanged aggregate check record-level swaps
  before saying decisions were identical.

| Profile | Precision | Recall | F1 | TP | FP | Unmatched |
|---|---:|---:|---:|---:|---:|---:|
| Balanced | TBC | TBC | TBC | TBC | TBC | TBC |
| Precision | TBC | TBC | TBC | TBC | TBC | TBC |

For performance-sensitive work compare matching wall time and peak RSS on
the same machine, workload, thread count and measurement boundary. Prefer
alternating repeated runs. Report medians and spread when available. Include
this table for material changes, uncertain regressions or explicit requests.
Omit minor variation only when repeat measurements support that judgement.
Label a single observation as such.

| Dataset / profile | Runtime (s), base → change | Peak RSS (MiB), base → change |
|---|---:|---:|
| TBC | TBC | TBC |

Replace all TBC cells with measurements or “unavailable” and a reason. If
evidence is missing say what remains to run. Never invent values or copy
another PR's figures as current results.
