from __future__ import annotations

import duckdb
import numpy as np
import pandas as pd
import pytest

from dev_scripts.model_training.train_context import (
    FEATURES,
    held_out_sql,
)
from dev_scripts.model_training.train_learned_acceptance import _fit, _model_sql

pytestmark = pytest.mark.model_training


def test_held_out_missing_postcode_and_legacy_score_direction() -> None:
    training = pd.DataFrame(0.0, index=range(300), columns=FEATURES)
    training["postcode_agrees"] = np.repeat([np.nan, 0.0, 1.0], 100)
    training["target"] = training.postcode_agrees.eq(1).astype(int)
    held_out = training.iloc[[0, 100, 200]].reset_index(drop=True)
    held_out["id"] = range(len(held_out))
    opposite = training.assign(target=1 - training.target)
    folds = dict(held_out_sql({"south": opposite, "north": training}))
    assert list(folds) == ["north", "south"]
    with duckdb.connect() as con:
        con.register("ukam_features", held_out)
        for source, expression in folds.items():
            scores = con.sql(
                f"SELECT {expression} AS score FROM ukam_features ORDER BY id"
            ).fetchnumpy()["score"]
            if source == "north":
                scores = 1 - scores
            assert scores[0] < 0.01 and scores[1] < 0.01 and scores[2] > 0.99
        features = training[["postcode_agrees"]]
        legacy = _fit(features, 1 - training.target)
        actual = con.sql(_model_sql(legacy)).order("id").fetchnumpy()["support"]
        np.testing.assert_allclose(
            actual,
            legacy.predict_proba(held_out[features.columns])[:, 0],
            atol=1e-12,
            rtol=0,
        )
