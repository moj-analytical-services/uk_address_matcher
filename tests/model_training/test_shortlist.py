from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb
import pytest

from dev_scripts.model_training.review_shortlist import review_frozen
from dev_scripts.model_training.train_shortlist import train_shortlist

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.model_training


def test_review_from_exported_shortlist_models(tmp_path: Path) -> None:
    with duckdb.connect() as con:
        pairs = con.sql("""
            SELECT uid,1 AS pid,1 AS rk,10.0 AS wt,0.99 AS support,true AS allowed,
                'ZZ1 1ZZ' AS input_pc,'ZZ1 1ZZ' AS candidate_pc,
                'UNIT 3 TEST PARK' AS input_text,
                IF(uid%2=0,'UNIT 3 TEST PARK','UNIT 7 OTHER HOUSE') AS candidate_text
            FROM range(202) AS q(uid)
        """)
        labels = con.sql("""
            SELECT uid,CASE WHEN uid%2=0 THEN 1 WHEN uid%4=1 THEN 2 END AS target
            FROM range(200) AS q(uid)
        """)
        with pytest.raises(ValueError, match="one target"):
            train_shortlist(con, pairs, labels.union(labels), tmp_path)
        with pytest.raises(ValueError, match="Missing label"):
            train_shortlist(con, pairs, labels, tmp_path)
        train_shortlist(con, pairs.filter("uid<200"), labels, tmp_path)
        test = pairs.filter("uid>=200")
        winners = test.project("uid,1 AS winner,0.99 AS confidence")
        result = review_frozen(con, test, winners, tmp_path)
        assert result.order("uid").project("action,selected").fetchall() == [
            ("retain", 1),
            ("withhold", None),
        ]
        assert not any(
            name.startswith("__ukam__tmp_shortlist_")
            for (name,) in con.sql("SHOW TABLES").fetchall()
        )
