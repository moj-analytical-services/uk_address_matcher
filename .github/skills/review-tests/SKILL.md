---
name: review-tests
description: "Assess whether proposed tests catch distinct regressions, reuse existing coverage and exercise real DuckDB or Splink behaviour."
---

# Review tests

Apply AIL004, AIL007 and AIL016 from
[coding-standards](../coding-standards/SKILL.md). Start with the behaviour
change and its nearest existing tests, fixtures and parameter tables.

For each added or weakened case ask what specific faulty implementation would
pass the existing suite and fail this assertion. Recommend one action.

| Action | Evidence |
|---|---|
| Keep | Protects a distinct invariant or failure mode |
| Parameterise | Same setup and assertion with another meaningful input |
| Replace | Checks an implementation detail, mock or unexecuted lazy relation |
| Remove | Existing coverage catches the same fault. Cite the test. |

Use fictional data and the smallest meaningful fixture. For matching, assert
the selected property or abstention and the decisive intermediate behaviour
where necessary. Materialise SQL results. Include a nearby negative case when
a new rule risks false positives.

When practical run the proposed case against the old implementation and the
change in separate checkouts. Check that any old failure has the intended
cause. Distinguish observed results from inspection. Report only actionable
findings with test names and the missing assertion. Never remove coverage
merely because two tests pass on the same input.
