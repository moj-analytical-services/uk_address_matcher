from __future__ import annotations

import json
import zlib
from importlib.resources import files
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pytest

from dev_scripts.model_training.calibrate import (
    export_calibration,
    fit_calibration,
    fit_neither_weights,
)
from dev_scripts.model_training.train_context import (
    FEATURES,
    held_out_sql,
)
from dev_scripts.model_training.train_learned_acceptance import _fit, _model_sql
from uk_address_matcher.post_linkage.distinguishing_features.acceptance import (
    _neither_terms,
)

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


def test_calibration_matches_bundled_models() -> None:
    folder = files("uk_address_matcher.data").joinpath("learned_acceptance")
    fitted = json.loads(folder.joinpath("calibration.json").read_text(encoding="utf-8"))
    for name in ("candidate_support", "contextual_selection"):
        sql = folder.joinpath(f"{name}.sql").read_text(encoding="utf-8").strip()
        assert fitted[name]["sql_crc32"] == zlib.crc32(sql.encode())


def test_calibration_distinguishes_a_close_rival_from_no_rival() -> None:
    # At unit slope the odds are 3:1 against neither and 3:3 against a rival
    # with odds of 2:1 plus the possibility of neither.
    rows = pd.DataFrame(
        {
            "score": [0.75] * 8,
            "rival_score": [np.nan] * 4 + [2 / 3] * 4,
            "target": [1, 1, 1, 0, 1, 1, 0, 0],
        }
    )
    assert fit_calibration(rows) == pytest.approx((0, 1), abs=1e-5)
    with pytest.raises(ValueError, match="ordered"):
        fit_calibration(rows.assign(rival_score=0.9))


def test_weighted_reviews_calibrate_only_the_rejection_term(tmp_path: Path) -> None:
    for name in ("candidate_support", "contextual_selection"):
        (tmp_path / f"{name}.sql").write_text("0.5", encoding="utf-8")
    rows = pd.DataFrame(0.0, index=range(16), columns=list(_neither_terms()))
    rows["score"] = [0.5] * 8 + [0.75] * 8
    rows["target"] = [1, 0] * 4 + [1, 1, 1, 0] * 2
    rows["rival_score"] = np.nan
    rows["intercept"] = rows["sample_weight"] = 1.0
    rows["role_conflict"] = 1 - rows.target
    winners = tmp_path / "winners.parquet"
    rows.to_parquet(winners)
    export_calibration(tmp_path, winners, winners)
    fitted = json.loads((tmp_path / "calibration.json").read_text(encoding="utf-8"))
    assert "neither_weights" not in fitted["candidate_support"]
    assert fitted["contextual_selection"]["neither_weights"]["role_conflict"] > 0
    with pytest.raises(ValueError, match="unique winners"):
        fit_neither_weights(rows.assign(own=2.0, competition=2.0))
