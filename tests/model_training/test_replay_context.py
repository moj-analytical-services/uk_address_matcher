import duckdb
import pandas as pd
import pytest

from dev_scripts.model_training.replay_context import compare_policies, compare_scores
from dev_scripts.model_training.train_context import FEATURES

pytestmark = pytest.mark.model_training


def test_replay_preserves_duplicates_but_separates_different_evidence() -> None:
    frame = pd.DataFrame(0.0, index=range(4), columns=FEATURES)
    frame["input_id"] = [1, 2, 3, 4]
    frame["original_rank"] = 1
    frame["allowed"] = True
    frame["support"] = [None, None, 0.98, 0.98]
    frame["rival_count"] = [0, 0, 0, 1]
    with duckdb.connect() as con:
        assert compare_scores(con, con.from_df(frame)).fetchall() == [(4, 3, 0)]


def test_threshold_replaces_exception_and_keeps_unmatched_in_denominator() -> None:
    with duckdb.connect() as con:
        cases = con.sql("""
            SELECT * FROM (VALUES
                (true, true, 0.99, 1),
                (true, true, 0.85, 0),
                (true, false, 0.93, 1),
                (false, false, NULL, NULL)
            ) t(report_balanced, report_precision, match_confidence, target)
        """)
        baseline, alternative = compare_policies(con, cases, [0.93]).fetchall()
        assert baseline[:6] == (None, 4, 1, 1, 0.5, 0.25)
        assert alternative[:6] == (0.93, 4, 2, 0, 1.0, 0.5)
        assert alternative[6] == pytest.approx(2 / 3)
        with pytest.raises(ValueError, match="labelled"):
            compare_policies(con, cases.project("* REPLACE (NULL AS target)"), [0.93])
