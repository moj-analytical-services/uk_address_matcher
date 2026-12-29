from __future__ import annotations

import duckdb
import pytest

from uk_address_matcher.post_linkage.identify_distinguishing_tokens import (
    _relative_support_replay,
)


def test_rivals_precede_filtering_and_repeated_wording_is_excluded() -> None:
    with duckdb.connect() as con:
        pairs = con.sql("""
            SELECT *, 0.6 AS lexical_score, 1.2 AS leader_edge,
                fit AS trigram_fit, fit AS coverage, fit AS premise_fit
            FROM (VALUES
                (1, 1, 'ELM FARM', 10, 1, 0, false, 0.75),
                (2, 2, 'ELM FARM', 10, 1, 0, false, 0.88),
                (3, 3, 'ELM BARN', 10, 3, 0.4, false, 0.25),
                (4, 4, 'OAK END', 11, 1, 0, false, 0.15),
                (5, 5, '2 OAK END', 12, 1, 0, true, 0.15)
            ) t(pair_id, source_key, description_key, uprn, candidate_rank,
                lexical_gap, marked, fit)
        """)
        model = """
            IF(uprn = 10, (trigram_gap + coverage_gap + premise_gap) / 3, fit)
        """
        winners = _relative_support_replay(con, pairs, model).order("source_key")
        rows = winners.fetchall()
        assert [row[0] for row in rows] == [1, 2, 4, 5]
        assert rows[2][2] == pytest.approx(0.25 * 0.15 + 0.75 * 0.15 / 0.23)
        assert rows[2][3:] == (True, False)
        assert rows[3][3:] == (False, False)
        # The other description supplies 0.25, even though rank three drops out.
        available = 0.5 * (0.05 + 0.95 / (1 + 0.63 / 0.08))
        assert rows[0][2] == pytest.approx(0.125 + 0.75 * available / (0.08 + available))
        with pytest.raises(duckdb.Error, match="Invalid support"):
            _relative_support_replay(con, pairs, "NULL::DOUBLE").fetchall()
