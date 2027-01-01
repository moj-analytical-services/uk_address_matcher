---
name: ai-lint
description: "Required before pushing any branch or opening or updating a PR, including docs. Combines coding-standards with revision checks and impact-based tests. Use for full AI lint."
---

# AI lint

Resolve BASE to the actual PR target ref (normally origin/HEAD). Verify the
merge base and record both SHAs. Review a clean checkout of the exact HEAD
to be pushed. Do not discard local changes. Repeat on revision change.
A lint request alone does not authorise a push.

1. Run [coding-standards](../coding-standards/SKILL.md) once on the complete
   BASE...HEAD diff and commit messages, including both Ruff commands. Carry
   forward its findings. An incomplete pass blocks sign-off.
2. Run all revision checks below from the root in Bash. Record each exit
   status. Check the changed-file list before piping it into the scanner.
3. Run the applicable tests below. Report commands and results, omitted
   suites and reasons, AIL findings and push decision.

```bash
set -o pipefail
git diff --check "$BASE"...HEAD
git diff --name-status --no-renames "$BASE"...HEAD
git diff --name-only -z --diff-filter=d "$BASE"...HEAD | xargs -0 -r uv run --locked --group security python dev_scripts/check_secrets.py --
git diff --exit-code --name-only "$BASE"...HEAD -- benchmarking/.config.json
git log --no-merges --format=%s "$BASE"..HEAD | awk 'length > 72 || !/^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert)(\([^)]+\))?!?: / {print; bad = 1} END {exit bad}'
```

## Choose tests by impact

Consider both sides of renames, deletions, callers and shared contracts.
Combine applicable rows. Respect additional required CI and release checks.
Do not infer labelling impact from the word "label" in benchmark data.

| Change | Local checks |
|---|---|
| Prose or skill instructions alone | Check links, examples and any changed commands. No matcher pytest. |
| Isolated change or test in the normal suite | Run affected tests with `uv run --locked pytest <paths-or-node-ids>`. Include a downstream consumer for a changed stage. |
| Cleaning, blocking, model, ordering or acceptance | Exercise changed stages with materialised results, old inputs where relevant, and a matching regression. Run normal suite for shared behaviour, defaults or broad effects. |
| Shared API, schema, dependencies, test infrastructure or unclear reach | `uv run --locked pytest` plus affected specialist suites. Check workflow path filters for shared dependencies. |
| Benchmark tooling or tests | `uv run --locked pytest -m benchmarking` |
| Training pipeline or tests | `uv run --locked --group model-training pytest -o addopts="" -m model_training` |
| Labelling backend, frontend, bundle contract, browser tests or shared changes affecting them | Run the labelling procedure below. |

The default pytest command excludes specialist suites. To target a specialist
test, start with its suite command. Keep the dependency groups, markers,
`addopts` overrides and environment variables. Replace the suite path with
the test path or node ID, or append it if no path is set. For example, run
`uv run --locked pytest -m benchmarking tests/test_benchmarking_sources.py`.

Check .github/workflows/labelling.yml for CI triggers including splink.py,
tests/conftest.py and dependency files.
For shared triggers inspect what changed. If the labeller cannot be affected,
state why and leave browser coverage to CI. If uncertain, run it locally.
Reserve Chromium for labelling impact or an explicit all-suite run.

### Labelling procedure

Follow the workflow's Node and Python versions. For frontend or asset changes
build in the clean checkout and check tracked assets. For all labelling impact
run the browser-enabled suite. Install Chromium only if needed.

```bash
(cd frontend/labelling && npm ci && npm run build)
git diff --exit-code -- uk_address_matcher/labelling/app/static
uv sync --all-extras --dev --locked
uv run playwright install chromium
RUN_LABELLING_BROWSER_TESTS=1 uv run --locked pytest -m labelling tests/labelling -q
```

### Explicit all-suite run

When requested or required for cross-cutting work affecting every suite,
use the labelling setup above and replace individual pytest invocations with
`RUN_LABELLING_BROWSER_TESTS=1 uv run --locked --group model-training --group security pytest -o addopts=""`.

## Decision

Every required check must pass. Missing dependencies, zero selected tests or
unexpected skips are gaps. Block push on gaps, failures or AIL errors. Fix
warnings or justify each in the PR. For recurring findings propose a design
fix, Ruff rule or test. Retire text rules only once equivalent coverage lands.
