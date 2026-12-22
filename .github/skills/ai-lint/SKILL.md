---
name: ai-lint
description: "Required before pushing any branch or opening or updating a PR. Runs the deterministic checks, then reviews the diff against the judgement-only AIL rules and reports findings like a linter."
---

# AI lint

Run on the exact revision to be pushed. Re-run if the revision changes. Push only
when every check passes and no `error` findings remain.

Set `BASE` to the PR base branch, normally `origin/HEAD`.

## 1. Deterministic checks

Run all of these in Bash with `pipefail` enabled. They are the source of truth;
do not restate them as findings.

```bash
set -o pipefail
uv run --locked --group linting ruff check uk_address_matcher tests benchmarking
uv run --locked --group linting ruff format --check uk_address_matcher tests benchmarking
RUN_LABELLING_BROWSER_TESTS=1 uv run --locked --group model-training --group security pytest -o addopts=""
git diff --check "$BASE"...HEAD
git diff --name-only -z --diff-filter=d "$BASE"...HEAD | xargs -0 -r uv run --locked --group security python dev_scripts/check_secrets.py --
git diff --exit-code --name-only "$BASE"...HEAD -- benchmarking/.config.json
git log --no-merges --format=%s "$BASE"..HEAD | awk 'length > 72 || !/^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert)(\([^)]+\))?!?: / {print; bad = 1} END {exit bad}'
```

Every command must exit 0; the last two print the offending path or commit
subjects when they fail. The full suite needs Node.js
and Playwright Chromium; a missing prerequisite is a blocker, not a reason to skip.

## 2. Judgement rules

Read `git diff "$BASE"...HEAD` and the commit messages, then apply each rule.
Only flag what a deterministic check cannot catch.

| ID | Severity | Flag when the diff |
|---|---|---|
| AIL001 | error | includes changes unrelated to the stated goal, or generated charts, benchmark results or experiment write-ups that were not explicitly requested |
| AIL002 | error | adds matching or scoring logic outside the DuckDB SQL pipeline, or puts cleaning rules, model settings or reranking somewhere other than their owning module (see [where code belongs](../../copilot-instructions.md#where-code-belongs)) |
| AIL003 | error | changes a public API, default, CLI behaviour or output schema without explicit authorisation |
| AIL004 | error | adds real personal or address data to fixtures, examples, docs or tests |
| AIL005 | error | drops or renames pipeline columns that downstream stages use without updating them |
| AIL006 | warning | patches a symptom instead of the owning code: defensive guards, retries, sleeps, special cases, or comments that justify a workaround |
| AIL007 | warning | changes behaviour without a test that would fail without the change, or adds trivial, duplicated, coverage-only or heavily mocked tests |
| AIL008 | warning | adds helpers, abstractions, configuration, dependencies or speculative handling the change does not need |
| AIL009 | warning | adds documentation that is verbose, out of scope or not in British English |
| AIL010 | error | duplicates existing behaviour, including equivalent SQL expressions, macros, helpers or stages; cite the existing implementation to reuse |
| AIL011 | warning | adds standalone constants or inline vocabularies without a clear domain or interface need; flag related values that should reuse an existing vocabulary, dataclass or settings structure |
| AIL012 | error | includes documentation the author has not requested or explicitly approved for this push |

For AIL012, name the unapproved documentation and ask the author which of it
they want included before recommending or attempting a push. A general request
to push does not approve additional documentation. If they decline, leave it out.

Report each finding in linter format, then a summary line:

```text
AIL006 warning uk_address_matcher/cleaning/foo.py:42 try/except hides a missing column; fix the stage that drops it
ai-lint: 0 errors, 1 warning
```

Fix `error` findings before pushing. Fix warnings or justify each one in the PR.

## 3. Promote repeat findings

Text rules are the last resort. For each finding, ask whether a ruff rule, a test
or a design change could make it impossible. If the same AIL rule fires again,
propose that check to the author and, once it lands, remove the rule from this
table.

## 4. Report

List every command with its result, the AIL findings, and the push decision. If
anything was blocked or failed, say why and do not push.
