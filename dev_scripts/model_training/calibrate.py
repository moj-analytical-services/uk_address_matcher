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

from uk_address_matcher.post_linkage.distinguishing_features.acceptance import (
    _neither_terms,
)


def _candidate_logits(rows: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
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
    return own, other


def fit_calibration(rows: pd.DataFrame) -> tuple[float, float]:
    """Use one eligible winner per input, with a null rival for a sole candidate."""
    own, other = _candidate_logits(rows)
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


def fit_neither_weights(rows: pd.DataFrame) -> dict[str, float]:
    """Fit the rejection term on unique winners with frozen candidate strengths."""
    names = list(_neither_terms())
    features = rows[names].to_numpy(dtype=float)
    own = rows.own.to_numpy(dtype=float)
    rival = rows.competition.to_numpy(dtype=float)
    weight = rows.sample_weight.to_numpy(dtype=float)
    target = rows.target.to_numpy()
    if (
        set(target) != {0, 1}
        or not all(np.isfinite(a).all() for a in (features, own, rival, weight))
        or not np.all((own > rival) & (rival >= 0) & (weight > 0))
    ):
        raise ValueError("Expected finite evidence, unique winners and both labels.")
    log_total = np.log(own + rival)
    with np.errstate(divide="ignore"):  # No rival has log strength -inf.
        log_rival = np.log(rival)
    log_own = np.log(own)
    ridge = 5.0

    def loss(params: np.ndarray) -> tuple[float, np.ndarray]:
        offset = features @ params
        denominator = np.logaddexp(log_total, offset)
        alternative = np.logaddexp(log_rival, offset)
        log_p = np.where(target, log_own, alternative) - denominator
        residual = np.exp(offset - denominator) - (1 - target) * np.exp(
            offset - alternative
        )
        value = -(weight @ log_p) + 0.5 * ridge * (params @ params)
        return value, features.T @ (weight * residual) + ridge * params

    fit = minimize(
        loss,
        np.zeros(len(names)),
        jac=True,
        method="L-BFGS-B",
        options={"ftol": 1e-12, "maxiter": 300},
    )
    if not fit.success:
        raise ValueError(f"Calibration failed: {fit.message}")
    return dict(zip(names, map(float, fit.x.round(10)), strict=True))


def export_calibration(directory: Path, retained: Path, reviewed: Path) -> None:
    """Fit held-out scores. Weighted reviews also carry the rejection features."""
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
        if name == "contextual_selection" and "sample_weight" in rows:
            own, rival = _candidate_logits(rows)
            winners = rows.assign(
                own=np.exp(intercept + slope * own),
                competition=np.exp(intercept + slope * rival),
            )
            fitted[name]["neither_weights"] = fit_neither_weights(winners)
    with (directory / "calibration.json").open("x", encoding="utf-8") as output:
        output.write(json.dumps(fitted, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("directory", "retained", "reviewed"):
        parser.add_argument(argument, type=Path)
    export_calibration(**vars(parser.parse_args()))
