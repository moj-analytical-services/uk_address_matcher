"""Fit confidence on held-out winners and save it alongside both SQL models."""

from __future__ import annotations

import argparse
import json
import zlib
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.special import logit


def fit_calibration(rows: pd.DataFrame) -> tuple[float, float]:
    """Use one eligible winner per input, with a null rival for a sole candidate."""
    score = rows.score.to_numpy(dtype=float)
    rival = rows.rival_score.to_numpy(dtype=float, na_value=np.nan)
    if (
        set(rows.target) != {0, 1}
        or not np.all((0 <= score) & (score <= 1))
        or not np.all(np.isnan(rival) | ((0 <= rival) & (rival <= score)))
    ):
        raise ValueError("Expected ordered probabilities and both correctness labels.")

    own = logit(np.clip(score, 1e-6, 1 - 1e-6))
    other = np.where(np.isnan(rival), -np.inf, logit(np.clip(rival, 1e-6, 1 - 1e-6)))
    correct = rows.target.to_numpy(dtype=bool)

    def loss(params: np.ndarray) -> float:
        intercept, slope = params
        # The alternative is either the runner-up or neither property.
        winner = intercept + slope * own
        runner_up = intercept + slope * other
        log_p = winner - np.logaddexp(0, np.logaddexp(winner, runner_up))
        return -float(np.where(correct, log_p, np.log(-np.expm1(log_p))).mean())

    fit = minimize(loss, [0.0, 1.0], bounds=[(None, None), (0.001, None)])
    if not fit.success:
        raise ValueError(f"Calibration failed: {fit.message}")
    return tuple(round(float(value), 10) for value in fit.x)


def export_calibration(directory: Path, retained: Path, reviewed: Path) -> None:
    """Read held-out Parquet files with score, target and (for review) rival_score."""
    fitted = {}
    for name, path in (
        ("candidate_support", retained),
        ("contextual_selection", reviewed),
    ):
        rows = pd.read_parquet(path)
        if name == "candidate_support":
            rows["rival_score"] = np.nan
        intercept, slope = fit_calibration(rows)
        sql = (directory / f"{name}.sql").read_text(encoding="utf-8").strip()
        fitted[name] = {
            "intercept": intercept,
            "slope": slope,
            "sql_crc32": zlib.crc32(sql.encode()),
        }
    with (directory / "calibration.json").open("x", encoding="utf-8") as output:
        output.write(json.dumps(fitted, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("directory", "retained", "reviewed"):
        parser.add_argument(argument, type=Path)
    export_calibration(**vars(parser.parse_args()))
