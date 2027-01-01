---
name: coding-standards
description: "Review UK Address Matcher code, tests and architecture with Ruff and AIL rules. Use for a focused standards pass or before editing. No push decision or suite run."
---

# Coding standards

Before editing, identify the behaviour, its owner and the nearest existing
implementation and test. Read .github/copilot-instructions.md and applicable
.github/instructions files. Search for equivalent SQL, aliases and consumers
as well as Python names. Plan the smallest readable change in that owner.

For review, use the requested diff. By default include the branch from its
merge base with the target, staged and unstaged edits and relevant untracked
files. When called by ai-lint use only its exact scope. Report the scope.
Review only unless asked to edit. Run from the root using pyproject.toml
without extra ignores. Include changed Python files outside these roots too.

```bash
uv run --locked --group linting ruff check uk_address_matcher tests benchmarking
uv run --locked --group linting ruff format --check uk_address_matcher tests benchmarking
```

Report Ruff separately, distinguishing pre-existing failures. Never reformat
unrelated code. Apply the following to changed lines and their consequences.

| ID | Severity | Flag when the diff |
|---|---|---|
| AIL001 | error | includes changes unrelated to the stated goal, or generated charts, benchmark results or experiment write-ups that were not explicitly requested |
| AIL002 | error | adds matching or scoring outside the DuckDB SQL pipeline, or puts SQL, vocabulary, model settings or reranking outside the owning location listed below |
| AIL003 | error | changes a public API, default, CLI behaviour or output schema without explicit authorisation |
| AIL004 | error | adds real personal or address data to fixtures, examples, docs or tests |
| AIL005 | error | drops or renames pipeline columns that downstream stages use without updating them |
| AIL006 | warning | patches a symptom instead of the owning code: defensive guards, retries, sleeps, special cases, or comments that justify a workaround |
| AIL007 | warning | changes behaviour without a test that would fail without the change, or adds trivial, duplicated, coverage-only or heavily mocked tests |
| AIL008 | warning | adds helpers, abstractions, configuration, dependencies or speculative handling the change does not need |
| AIL009 | warning | adds verbose or unrelated documentation, uses em dashes or departs from British English |
| AIL010 | error | duplicates existing behaviour, including equivalent SQL expressions, macros, helpers or stages, cite the existing implementation to reuse |
| AIL011 | warning | adds standalone constants or inline vocabularies without a clear domain or interface need, flag related values that should reuse an existing vocabulary, dataclass or settings structure |
| AIL012 | error | includes documentation the author has not requested or explicitly approved for this push |
| AIL013 | error | introduces an opt-in switch or changes feature activation without confirming the author's intended activation |
| AIL014 | error | adds a Splink feature without preserving compatibility with older model settings and prepared inputs, unless the author explicitly approves a break |
| AIL015 | error | hides a failure behind a broad exception handler, an empty result or a fallback value without a defined recovery case |
| AIL016 | error | makes a check pass by weakening assertions, skipping cases, suppressing diagnostics or special-casing fixture values without an approved change in scope |
| AIL017 | error | masks an incorrect join or ambiguous match with `DISTINCT`, arbitrary aggregation or a row limit instead of fixing the join keys or applying the intended tie-break |

## Ownership (AIL002, AIL010, AIL011)

Follow the checked-out call chain from linking_model/matching/stages/splink.py.
Paths below are relative to uk_address_matcher/. Change a second stage only
when the first cannot meet the requirement alone. Explain the dependency.
Keep deterministic rules in SQL stages and matcher execution in DuckDB.

| Behaviour | First place to inspect |
|---|---|
| Raw parsing and cleaning | cleaning/steps/ and the existing pipeline registration |
| Shared terms | cleaning/address_vocabulary.py. Extend _AddressVocabulary and reuse _ADDRESS_VOCABULARY methods such as sql_values. Avoid parallel regex lists, SQL literals and constants modules. |
| Retrieval | cleaning/steps/hybrid_blocking.py for hybrid retrieval, active blocking rules for model-based blocking |
| Pair comparisons, predicates and weights | data/splink_model.json. linking_model/splink_model.py loads settings and aligns inputs. |
| Candidate order | post_linkage/identify_distinguishing_tokens.py and existing distinguishing_features rerankers |
| Classifier | Follow the acceptance call into post_linkage/distinguishing_features/ and the fitted assets it loads. Do not hand-edit generated coefficients to fix one case. |
| Contextual review when present | Follow _contextual_eligibility and _apply_contextual_acceptance in distinguishing_features/acceptance.py and their callees. |

Keep related settings and operations in the existing domain dataclass. Create
one only for genuinely related new state. A single interface constant may be
clearer. Cite the equivalent owner and compare nulls, cardinality and units
before calling something a duplicate.

## Review decisions

- AIL003/013/014. Preserve callers, defaults, CLI, schemas and old artefacts.
  Require explicit scope for a break, including during a major migration.
  Resolve ambiguous activation with the author before implementing. Benchmark
  flags imply no shipping decision. For new Splink features check new settings
  with old inputs on either side and old settings with new inputs. At the
  existing alignment boundary before scoring supply typed neutral blanks only
  for missing features. Verify DuckDB binding, zero contribution and retained
  present values in the full check.
- AIL006/008. Remove redundant branches, forwarding wrappers and speculative
  switches. Prefer a short explanation of a necessary invariant. Flag narration,
  TODOs that defer requested work and comments excusing a workaround. Keep
  readable names and checks even when compression would save lines.
- AIL004/007. Use invented addresses and identifiers throughout. For each
  test name the failure it catches and closest coverage. Add a parameter row
  when the assertion is shared. Only add a test function for a distinct
  invariant. Check materialised SQL results. In this pass report unverified
  behaviour without claiming a regression test ran.
- AIL012. Identify any unapproved docs and ask which to include before push.
  A push request alone does not approve docs.

Return one line per finding, e.g. `AIL010 error path:line duplicate, reuse
owner.symbol`, then counts, Ruff outcomes and any gaps. Do not double-count
Ruff. Standalone review stops here.
