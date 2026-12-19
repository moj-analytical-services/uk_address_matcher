---
applyTo:
  - "uk_address_matcher/sql_pipeline/**/*.py"
  - "uk_address_matcher/linking_model/**/*.py"
---

# DuckDB SQL pipeline

- Declare stages with `@pipeline_stage` and return small `CTEStep` entries.
  Reference upstream steps with placeholders such as `{annotated_exact_matches}`.
  Do not execute SQL outside the pipeline framework.
- Keep SQL DuckDB-compatible with descriptive CTE names and explicit projections;
  avoid `SELECT *` unless every column is genuinely needed.
- Before adding SQL logic, look for an equivalent expression, macro, helper or
  stage. Reuse it if the semantics match, including null handling and row counts.
- Preserve columns used downstream, or update the dependent stages in the same
  change. Missing-column errors usually mean a stage dropped an output; check
  `EXCLUDE` clauses and projections.
- Add new match reasons to `MatchReason`; the DuckDB enum is generated from it.
- Join on postcode and canonical concatenation keys; poor join keys are the usual
  cause of performance regressions.
