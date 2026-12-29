"""Fit and verify a DuckDB acceptance model from private feature exports."""

from __future__ import annotations

import argparse
from math import isinf
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

from uk_address_matcher.sql_pipeline.helpers import _quote_identifier


def _logit_sql(model: HistGradientBoostingClassifier) -> str:
    def tree_sql(nodes: np.ndarray, index: int) -> str:
        node = nodes[index]
        if node["is_leaf"]:
            return repr(float(node["value"]))
        name = _quote_identifier(model.feature_names_in_[node["feature_idx"]])
        threshold = float(node["num_threshold"])
        literal = "'Infinity'" if isinf(threshold) and threshold > 0 else repr(threshold)
        op, test = (
            ("OR", "IS NULL") if node["missing_go_to_left"] else ("AND", "IS NOT NULL")
        )
        left = tree_sql(nodes, node["left"])
        right = tree_sql(nodes, node["right"])
        return (
            f"(CASE WHEN {name} {test} {op} {name} <= {literal}::DOUBLE "
            f"THEN {left} ELSE {right} END)"
        )

    terms = "\n".join(
        f"+ {tree_sql(predictors[0].nodes, 0)}::double"
        for predictors in model._predictors
    )
    baseline = float(model._baseline_prediction[0, 0])
    return f"{baseline}::double\n{terms}"


def _model_sql(model: HistGradientBoostingClassifier) -> str:
    # The fitted target is a wrong winner; this is the probability of class zero.
    return (
        f"SELECT id,\n1.0/(1.0+exp({_logit_sql(model)})) AS support FROM ukam_features;\n"
    )


def _fit(features: pd.DataFrame, target: pd.Series) -> HistGradientBoostingClassifier:
    if target.nunique() != 2:
        raise ValueError("Each training fold needs examples of both outcomes.")
    # A feature missing throughout a fold cannot split; some sklearn versions
    # cannot bin it at all.
    features = features.dropna(axis="columns", how="all")
    if not len(features.columns):
        raise ValueError("Each training fold needs at least one observed feature.")
    return HistGradientBoostingClassifier(
        max_iter=110,
        max_leaf_nodes=12,
        min_samples_leaf=80,
        learning_rate=0.085,
        l2_regularization=3,
        random_state=10,
        early_stopping=False,
    ).fit(features, target)


def _tune(cases: pd.DataFrame, predictions: pd.DataFrame) -> None:
    candidates = cases[cases.emitted.notna()].merge(
        predictions, how="left", on="id", validate="1:1"
    )
    candidates["weight"] = pd.to_numeric(candidates.weight)
    if candidates.empty or not np.isfinite(candidates[["support", "weight"]]).all().all():
        raise ValueError(
            "Expected finite weights and held-out scores for eligible cases."
        )
    thresholds = np.arange(91) / 100
    choices = []
    for floor in range(-20, 9):
        rows = candidates[candidates.weight >= floor]
        idx = np.searchsorted(thresholds, rows.support, side="right") - 1
        count = np.bincount(idx, minlength=91)[::-1].cumsum()[::-1]
        correct = np.bincount(
            idx, weights=(rows.emitted == rows.expected).astype(int), minlength=91
        )[::-1].cumsum()[::-1]
        choices.extend(
            (2 * correct[j] / (len(cases) + count[j]), correct[j] - count[j], floor, t)
            for j, t in enumerate(thresholds)
        )
    f1, neg_wrong, floor, threshold = max(choices)
    print(  # noqa: T201
        f"Held-out balanced choice: floor {floor}, support >= {threshold:.2f}, "
        f"F1 {f1:.6%}, wrong {-neg_wrong:.0f}"
    )


def train(original: Path, perturbed: Path, cases_path: Path, output: Path) -> None:
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    a, b, cases = map(pd.read_parquet, (original, perturbed, cases_path))
    if (
        not a.columns.equals(b.columns)
        or list(a.columns[:3]) != ["id", "src", "target"]
        or len(a.columns) != 153
        or not a.columns.is_unique
        or {"expected", "emitted", "outcome", "postcode", "arm"} & set(a.columns[3:])
    ):
        raise ValueError("Expected identical feature schemas from the feature exporter.")
    if (
        list(cases.columns) != ["id", "expected", "emitted", "weight"]
        or not cases.id.is_unique
        or cases[["id", "expected"]].isna().any().any()
        or not set(a.id) <= set(cases.id)
    ):
        raise ValueError(
            "Expected an original-case export covering all original features."
        )
    data = pd.concat([a, b], ignore_index=True)
    if (
        not data.id.is_unique
        or data[["id", "src"]].isna().any().any()
        or not data.target.isin([0, 1]).all()
        or a.src.nunique() < 3
        or not set(b.src) <= set(a.src)
    ):
        raise ValueError("Expected unique features and at least three original councils.")

    features = data.iloc[:, 3:].astype(float)
    target = 1 - data.target
    held_out = np.empty(len(data))
    for council in sorted(data.src.unique()):
        test = data.src == council
        model = _fit(features[~test], target[~test])
        held_out[test] = model.predict_proba(features.loc[test, model.feature_names_in_])[
            :, 0
        ]
    predictions = data[["id"]].assign(support=held_out).iloc[: len(a)]
    _tune(cases, predictions)

    model = _fit(features, target)
    sql = _model_sql(model)
    with duckdb.connect() as con:
        con.register("ukam_features", pd.concat([data[["id"]], features], axis=1))
        scores = con.sql(sql).df()
        scored = data[["id"]].merge(scores, on="id", how="left", validate="1:1")
        np.testing.assert_allclose(
            scored.support,
            model.predict_proba(features.loc[:, model.feature_names_in_])[:, 0],
            atol=1e-12,
            rtol=0,
        )
    with output.open("x", encoding="utf-8") as file:
        file.write(sql)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("original", "perturbed", "cases", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    train(args.original, args.perturbed, args.cases, args.output)


if __name__ == "__main__":
    main()
