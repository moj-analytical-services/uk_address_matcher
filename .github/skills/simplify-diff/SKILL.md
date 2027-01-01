---
name: simplify-diff
description: "Reduce an existing UK Address Matcher diff while preserving its intended behaviour, compatibility and regression coverage."
---

# Simplify a diff

Use the scope and ownership rules in [coding-standards](../coding-standards/SKILL.md).
Identify the requested behaviour and the checks that demonstrate it. Review
only unless asked to simplify the code. Preserve unrelated user edits.

1. Start with the diff against the actual target. Find changes that can be
   omitted entirely, then look for equivalent helpers, repeated SQL, one-use
   wrappers and settings with no independent purpose.
2. For each proposed deletion identify what still provides the behaviour.
   Compare null handling, types, row counts, ordering, tie-breaks and downstream
   columns. Keep required compatibility paths and useful explanations.
3. When editing, simplify one concern at a time. Compare the same materialised
   outputs before and after on fictional inputs, including an edge case.
   Run affected tests and Ruff. Investigate any difference before continuing.

Report the main deletion, evidence of equivalence and remaining uncertainty.
Prefer readable code over a smaller line count. Never weaken a test, hide an
error or broaden the refactor to improve the statistics.
