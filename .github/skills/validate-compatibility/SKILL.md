---
name: validate-compatibility
description: "Verify public API, prepared address, model settings and output compatibility across UK Address Matcher revisions."
---

# Validate compatibility

Identify the supported baseline revision, changed contract and any explicitly
approved break. Follow AIL003 and AIL014 in
[coding-standards](../coding-standards/SKILL.md). Use isolated environments
and fictional fixtures. Keep the original prepared data unchanged.

| Settings | Prepared inputs | Check on the new runtime |
|---|---|---|
| Previous | Previous | Compare with the baseline runtime |
| Previous | Current | Existing settings still bind and score |
| Current | Previous | Missing features are typed and neutral |
| Current | Current | Present values contribute as intended |

Use actual previous artefacts where available. Exercise missing features on
the input side, canonical side and both. Distinguish absent columns from null
values. Label simulated legacy schemas explicitly. Materialise predictions
and final rows. Check weights, decisions, column names, types and cardinality.
Separate intended scoring changes from unintended differences.

For public changes also exercise affected old call signatures, omitted
arguments, defaults and CLI options. Start with relevant cases in
tests/test_linker.py, tests/test_prepare_canonical.py and
tests/test_splink_acceptance_profiles.py. Use
[review-tests](../review-tests/SKILL.md) to identify missing coverage.

Report each applicable combination as passed, failed or unverified with the
revision and evidence. Give the smallest failing call or schema difference.
A missing legacy fixture is a coverage gap. Do not silently regenerate it
with current code or introduce a fallback to force a pass.
