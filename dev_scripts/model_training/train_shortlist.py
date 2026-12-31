"""Train property and target-presence models from frozen development shortlists."""

from __future__ import annotations

from typing import TYPE_CHECKING

from sklearn.ensemble import HistGradientBoostingClassifier

from dev_scripts.model_training.train_learned_acceptance import _logit_sql
from uk_address_matcher.post_linkage.distinguishing_features.shortlist import (
    set_features,
    shortlist_features,
)

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb
    import pandas as pd


def _fit_logit(features: pd.DataFrame, target: pd.Series) -> str:
    x = features.astype(float)
    x = x.loc[:, x.nunique() > 1]
    if set(target) != {0, 1} or not len(x.columns):
        raise ValueError("Expected variable evidence and both target classes")
    model = HistGradientBoostingClassifier(
        max_iter=75,
        max_leaf_nodes=9,
        min_samples_leaf=18,
        learning_rate=0.075,
        l2_regularization=3,
        early_stopping=False,
        random_state=42,
    ).fit(x, target.astype(int))
    return _logit_sql(model)


def train_shortlist(
    con: duckdb.DuckDBPyConnection,
    pairs: duckdb.DuckDBPyRelation,
    labels: duckdb.DuckDBPyRelation,
    destination: Path,
) -> None:
    """Use training inputs only, with one uid and target property per label.

    Supply a null target for an intentional removal. A target that failed retrieval
    is also absent, even when a different candidate was issued.
    """
    evidence = shortlist_features(con, pairs)
    properties = evidence.order("uid,pid").df()
    if properties.duplicated(["uid", "pid"]).any():
        raise ValueError("Expected distinct properties within each shortlist")
    lists = set_features(con, evidence).order("uid").df()
    targets = labels.project("uid,target").df().set_index("uid")
    if not targets.index.is_unique:
        raise ValueError("Expected one target per training input")
    if not lists.uid.isin(targets.index).all():
        raise ValueError("Missing label for training input")
    correct = properties.pid.eq(properties.uid.map(targets.target)).fillna(False)
    present = lists.uid.isin(properties.uid[correct])
    property_features = properties.drop(columns=["uid", "pid", "rk"])
    list_features = lists.drop(columns="uid")
    lexical_properties = property_features.drop(
        columns=[
            "wt",
            "support",
            "allowed",
            "postcode_match",
            "missing_postcode",
            "eligible",
            "same_postcode_rivals",
            "eligible_rivals",
            "weight_advantage",
        ]
    )
    lexical_lists = list_features.drop(
        columns=[
            "leader_support",
            "strongest",
            "weight_gap",
            "eligible_count",
            "local_count",
            "no_postcode",
            "consistent_weight",
        ]
    )
    models = {}
    for name, individual, pooled in (
        ("shortlist", property_features, list_features),
        ("lexical_shortlist", lexical_properties, lexical_lists),
    ):
        models[f"{name}.pair.sql"] = _fit_logit(individual, correct)
        models[f"{name}.presence.sql"] = _fit_logit(pooled, present)
    destination.mkdir(parents=True, exist_ok=True)
    for filename, sql in models.items():
        (destination / filename).write_text(sql, encoding="utf-8")
