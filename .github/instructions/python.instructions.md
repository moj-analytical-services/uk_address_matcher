---
applyTo: "**/*.py"
---

# Python and tests

Ruff enforces formatting and the lint rules in `pyproject.toml`. These rules need
judgement:

- Start new modules with `from __future__ import annotations`. Keep imports at
  module level and put type-only imports under `TYPE_CHECKING`.
- Add type hints where practical; avoid `Any`.
- Prefer plain functions; use classes only for genuine state or interfaces.
- Reuse existing utilities before adding helpers, abstractions or configuration.
- Keep standalone constants for values with a clear domain or interface reason.
  Prefer an existing dataclass, or one small dataclass, for related settings.
- Keep docstrings and comments short and only where they add information. No
  decorative section-divider comments.

## Tests

- Give each behaviour change a focused test that would fail without it, extending
  an existing test file where practical.
- Do not add trivial, redundant, coverage-only or heavily mocked tests.
- For SQL pipeline changes, run the touched stages directly and assert on
  materialised results, so lazy DuckDB or Splink failures surface.
- `uv run pytest` runs the normal suite. Specialist suites are listed in
  [CONTRIBUTING](../../CONTRIBUTING.md#contributing-code).
