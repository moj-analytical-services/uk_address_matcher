# Recreate or retrain learned acceptance

The bundled Splink model uses one frozen DuckDB classifier to decide whether
to report its existing balanced-eligible winner. Balanced requires ≥ −3 bits
and ≥ 0.30 support; precision requires ≥ 8 bits and ≥ 0.90 support. Support is
not a match probability, does not change the weight, and never promotes a
rival. The default remains balanced. Custom Splink settings retain their
original decision rules.

## Prepare the inputs

Use authorised labelled data and a prepared canonical folder. Keep both
cohorts and all exports outside version control. The two input Parquets need
`id`, `src`, `expected`, `address_concat` and `postcode`. Use text for case
IDs, council names, and expected UPRNs; `postcode` may be null. Assign stable,
unique case IDs (for example from the source file and physical row number).
Neither council nor expected UPRN is sent to the matcher.

1. Keep the original labelled cohort intact. To reproduce the historical stress
   panel, restrict sampling to inputs whose normalised postcode agrees with an
   expected canonical alias and whose text has no embedded full postcode.
   Take the first 30,000 by DuckDB `hash(id)`, then `id`, among rows with a
   viable one-letter replacement. For that replacement, use the next valid
   canonical postcode in lexical order with the same prefix except the last
   character, wrapping around. Exclude replacements agreeing with any expected
   alias.
2. Make three copies of the sampled rows: blank the postcode, substitute the
   one-letter replacement, or rotate each council's sorted distinct sampled
   postcodes by half the list (rounded down). Check that the rotated postcodes
   do not match any expected alias. Prefix IDs with the perturbation name,
   retain the original `src`, and combine copies into the perturbed cohort.
   Keep the canonical data unchanged across both cohorts.

## Export, fit and verify

```sh
uv run python -m dev_scripts.model_training.export_learned_acceptance \
  "$CANONICAL" "$ORIGINAL" "$ORIGINAL_FEATURES" --cases-output "$ORIGINAL_CASES"
uv run python -m dev_scripts.model_training.export_learned_acceptance \
  "$CANONICAL" "$PERTURBED" "$PERTURBED_FEATURES"
OMP_NUM_THREADS=3 OPENBLAS_NUM_THREADS=1 \
  uv run --group model-training python -m dev_scripts.model_training.train_learned_acceptance \
  "$ORIGINAL_FEATURES" "$PERTURBED_FEATURES" "$ORIGINAL_CASES" "$NEW_MODEL_SQL"
```

Use fresh output paths. Pass the same `--canonical-filter` to both exports
if one is needed. The exporter runs Exact → Peeled address → Splink, with
the default −20-bit minimum and 0.1 minimum distinguishability. It writes
every scored residual winner, including originally ineligible ones, with
the same 150 features used at runtime. The original-case export includes
all residual inputs; its `emitted` column is the **old** balanced decision
before any extra reporting floor. It is not the learned result.

The fitter holds out each council in turn (all versions of an input stay in
the same fold), prints the best balanced F1 setting on original held-out
cases, and refits on both exports. It verifies the emitted SQL against
scikit-learn within `1e-12` before writing it. It does not change deployed
thresholds. The historical fit used UKAM `8e8c47d` with the training capture,
Python 3.12, DuckDB 2.0.0, Splink 5.0.0, scikit-learn 1.8.0, NumPy 2.3.5,
pandas 2.2.3 and PyArrow 26.0.1. Pin those versions and reuse the same private
cohorts and prepared canonical snapshot for exact reproduction. The historical
fitting authorities were Aberdeenshire, Cornwall and Rhondda; use independent
labels for release validation.

To promote a refit, review and replace the packaged
[`model.sql`](../../uk_address_matcher/data/learned_acceptance/model.sql),
update the golden score test deliberately, and run:

```sh
uv run pytest tests/test_splink_acceptance_profiles.py \
  tests/test_guarded_reranking.py tests/test_numeric_range_reranker.py
```

Benchmark balanced and precision against their own baselines on the same
cohort and canonical snapshot. Compare wrong reports, recall and F1 overall
and by council and postcode condition. Check that precision remains a subset
of balanced, unchanged winners retain their alias and weight, and the
installed wheel loads the SQL. Do not treat scores on the refit's training
rows as release evidence.
