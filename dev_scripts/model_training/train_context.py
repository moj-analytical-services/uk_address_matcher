"""Fit candidate correctness models and export a routed DuckDB expression."""

from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

from dev_scripts.model_training.train_learned_acceptance import _logit_sql

if TYPE_CHECKING:
    from collections.abc import Iterator

BASE_FEATURES = """
    original_rank weight support rival_weight rival_support rival_count
    weight_advantage rival_lead rival_similarity rival_length_gap third_gap
    head_distance same_tail first_similarity early_hits starts_with_candidate
    first_number_equal trusted_advantage prefix_similarity candidate_coverage
    common_words source_coverage same_first_word same_digits text_similarity
    start_similarity end_similarity same_head contained length_ratio source_length
    other_weight margin other_rival_support other_advantage other_rival_count
    other_similarity similarity_gap start_gap end_gap coverage_gap words_gap
    prefix_gap other_trusted_advantage other_rival_lead other_rival_similarity
    early_gap distance_gap
""".split()
EXTENDED_FEATURES = BASE_FEATURES + [
    "postcode_agrees",
    "postcode_advantage",
    "same_text",
    "source_has_number",
    "length_difference",
]


def _fit_candidate(
    rows: pd.DataFrame, columns: list[str]
) -> HistGradientBoostingClassifier:
    return HistGradientBoostingClassifier(
        max_iter=110,
        max_leaf_nodes=12,
        min_samples_leaf=45,
        learning_rate=0.105,
        l2_regularization=2,
        early_stopping=False,
        random_state=17,
    ).fit(rows[columns].astype(float), rows.target.astype(int))


def context_score_sql(train: pd.DataFrame, validation: pd.DataFrame) -> str:
    """Check both models on held-out rows before returning trusted SQL."""
    if set(train.target) != {0, 1} or validation.empty:
        raise ValueError("Need both classes in training and held-out candidates.")
    expressions = []
    expected = []
    for columns in (BASE_FEATURES, EXTENDED_FEATURES):
        model = _fit_candidate(train, columns)
        expressions.append(f"1.0 / (1.0 + exp(-({_logit_sql(model)})))")
        expected.append(model.predict_proba(validation[columns].astype(float))[:, 1])
    base, extended = expressions
    routed = f"CASE WHEN use_postcode_model THEN {extended} ELSE {base} END"
    features = validation[EXTENDED_FEATURES].astype(float)
    features["use_postcode_model"] = validation.use_postcode_model
    features["row_index"] = np.arange(len(features))
    with duckdb.connect() as con:
        con.register("held_out", features)
        actual = con.sql(f"""
            SELECT {base} AS basic, {extended} AS rich, {routed} AS score
            FROM held_out ORDER BY row_index
        """).fetchall()
    expected.append(np.where(validation.use_postcode_model, expected[1], expected[0]))
    np.testing.assert_allclose(actual, np.column_stack(expected), atol=1e-10, rtol=0)
    return routed


def held_out_sql(frames: dict[str, pd.DataFrame]) -> Iterator[tuple[str, str]]:
    """Fit on all other sources, using evidence computed within each source."""
    if len(frames) < 2:
        raise ValueError("Need at least two sources for held-out scoring.")
    sources = sorted(frames)
    for source in sources:
        train = pd.concat([frames[s] for s in sources if s != source], ignore_index=True)
        yield source, context_score_sql(train, frames[source])
