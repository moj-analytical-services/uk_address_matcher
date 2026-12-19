# uk_address_matcher

Matches messy UK addresses to a canonical gazetteer with high precision and speed,
using Python, DuckDB SQL pipelines and Splink. Use `uv` for everything: `uv sync`,
then `uv run <command>`, for example `uv run pytest tests/<file>.py`.

## Where code belongs

- Model execution lives in the DuckDB SQL pipeline. Do not add a parallel Python
  scoring or matching path.
- Parsing and cleaning rules: `uk_address_matcher/cleaning/`.
- Deterministic matching rules: a SQL pipeline stage.
- Model settings: `uk_address_matcher/data/splink_model.json`.
- Reranking: reranker stages.
- Scratch scripts and exploratory tests: `.ai_scratch/` (git-ignored).

## Working rules

- Fix the root cause in the code that owns the behaviour. Do not add workarounds,
  defensive patches or comments that justify them; the next agent will copy them.
- Keep the diff to what was asked. No unrelated refactoring, formatting,
  dependency changes or documentation rewrites.
- Treat the public API, defaults and output schemas as frozen unless the request
  authorises a change. If a change seems to need a break, stop and ask.
- Never commit real personal or address data. Use sanitised fixtures and
  `example_data/`.
- Do not commit generated charts, benchmark results or experiment write-ups unless
  explicitly asked; a link in PR text is not permission.
- Use British English and conventional commits (`type(scope): summary`, 72
  characters or fewer).

## Before pushing

Run the [ai-lint skill](skills/ai-lint/SKILL.md) on the exact revision being
pushed, including for documentation-only changes.

## Changing these rules

When an agent repeats a mistake, prefer, in order: a design change that makes the
mistake impossible, a deterministic check (ruff rule, test), then a text rule.
Only judgement calls belong in these files.
