from __future__ import annotations

import json
import shutil

import duckdb
import pytest

from uk_address_matcher import (
    AddressMatcher,
    ExactMatchStage,
    RealTimeAddressMatcher,
    SplinkStage,
    UniqueTrigramStage,
    prepare_canonical_folder_for_realtime,
    prepare_realtime_index,
)
from uk_address_matcher.sql_pipeline.runner import _CON_RELATION_ALIAS_CACHE


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    root = tmp_path_factory.mktemp("realtime")
    with duckdb.connect(config={"threads": 2}) as con:
        raw = con.sql("""
            SELECT * FROM (VALUES
                (101, '1 Bright Orchard Lane', 'AB1 2CD', true),
                (101, '1 Bright Orchard Lane Fableton', 'AB1 2CD', true),
                (102, '2 Bright Orchard Lane', 'AB1 2CD', true),
                (201, '30 Violet Palace Walk', 'XY2 3ZZ', true),
                (301, '4 Secret Terrace', 'DE3 4FG', false)
            ) t(unique_id, address_concat, postcode, permitted)
        """)
        prepare_canonical_folder_for_realtime(
            raw,
            root,
            con=con,
            num_of_chunks=1,
            output_chunk_count=2,
            show_progress="off",
        )
    assert not list(root.rglob("*.duckdb"))
    return root


def _request(text, postcode=None, uid="query"):
    return {"address_id": uid, "address_concat": text, "postcode": postcode}


def test_quick_stages_filter_and_reuse(prepared, duck_con):
    before = _CON_RELATION_ALIAS_CACHE.get(id(duck_con), {}).copy()
    matcher = RealTimeAddressMatcher(
        prepared,
        [_request("1 bright orchard lane AB1 2CD")],
        con=duck_con,
        stages=[ExactMatchStage(), UniqueTrigramStage()],
        canonical_address_filter="permitted",
    )
    with matcher.match() as first:
        with matcher.match([_request("4 secret terrace", "DE3 4FG")]) as second:
            assert second.matches().project("canonical_address_id").fetchall() == [
                (None,)
            ]
        assert first.matches().project("canonical_address_id").fetchall() == [(101,)]
    with matcher.match([_request("30 Violet Palace Walk", "XY2 3ZZ")]) as third:
        assert third.matches().project("canonical_address_id").fetchall() == [(201,)]
    assert not duck_con.execute("SHOW TABLES").fetchall()
    assert _CON_RELATION_ALIAS_CACHE.get(id(duck_con), {}) == before


def test_scoring_no_postcode_and_no_cross_request_pairs(prepared, duck_con):
    inputs = [
        _request("30 Violet Palace Walk"),
        _request("Zyxwv"),
        _request("4 Secret Terrace", "DE3 4FG"),
    ]
    matcher = RealTimeAddressMatcher(
        prepared,
        inputs,
        con=duck_con,
        canonical_address_filter="permitted",
        stages=[SplinkStage(rerank_candidates=False)],
    )
    with matcher.match() as result:
        rows = (
            result.matches()
            .project("ukam_address_id, canonical_address_id")
            .order("ukam_address_id")
            .fetchall()
        )
        assert rows == [(1, 201), (2, None), (3, None)]
        assert matcher._canonical_clean.project("unique_id").fetchall() == [(201,)]
    with matcher.match([_request("Zyxwv")]) as result:
        assert result.matches().project("canonical_address_id").fetchall() == [(None,)]
    assert {t for (t,) in duck_con.execute("SHOW TABLES").fetchall()} <= {
        "__ukam_index_meta"
    }


@pytest.mark.parametrize("rerank", [False, True])
def test_prediction_weights_match_stock_splink(prepared, duck_con, rerank):
    request = [_request("1 Bright Orchard Lane", "AB1 2CD")]
    stage = SplinkStage(rerank_candidates=rerank)
    stock = AddressMatcher(
        prepared,
        request,
        con=duck_con,
        stages=[stage],
        run_mode="low",
        cleaning_num_chunks=1,
        show_progress="off",
    )

    def scores(stage):
        return dict(
            duck_con.table(stage.predictions_table)
            .project("ukam_address_id_l, match_weight")
            .fetchall()
        )

    with stock.match() as result:
        expected = scores(stage)
        winner = result.matches().project("canonical_address_id").fetchall()
    assert len(expected) >= 2
    matcher = RealTimeAddressMatcher(prepared, request, con=duck_con, stages=[stage])
    with matcher.match() as result:
        actual = scores(matcher.stages[0])
        if rerank:
            assert winner == [(101,)]
            assert result.matches().project("canonical_address_id").fetchall() == winner
            improved = duck_con.table(matcher.stages[0].improved_predictions_table)
            assert "learned_reranker_adjustment" in improved.columns
            assert matcher.stages[0].linker is None
        for key, score in expected.items():
            assert actual[key] == pytest.approx(score, abs=1e-8)


def test_rebuilt_manifest_does_not_use_stale_lookup(prepared, duck_con, tmp_path):
    root = tmp_path / "copy"
    shutil.copytree(prepared, root)
    manifest = root / "ukam_manifest.json"
    data = json.loads(manifest.read_text())
    data["created_at"] = "later"
    manifest.write_text(json.dumps(data))
    next(root.rglob("postings.parquet")).unlink()
    query = [_request("30 Violet Palace Walk")]
    with RealTimeAddressMatcher(root, query, con=duck_con).match() as result:
        assert result.matches().project("canonical_address_id").fetchall() == [(201,)]
    prepare_realtime_index(root, con=duck_con)
    prepare_realtime_index(root, con=duck_con)
    assert len(list(root.rglob("postings.parquet"))) == 1


def test_unsupported_stage_is_explicit(prepared, duck_con):
    with pytest.raises(ValueError, match="no intermediate columns"):
        RealTimeAddressMatcher(
            prepared,
            [_request("test")],
            con=duck_con,
            stages=[SplinkStage(retain_intermediate_calculation_columns=True)],
        )


def test_stage_discovery_does_not_expose_private_implementation():
    assert set(RealTimeAddressMatcher.available_stages()) == {
        ExactMatchStage,
        UniqueTrigramStage,
        SplinkStage,
    }
    assert "_RealTimeSplinkStage" not in str(AddressMatcher.available_stages())


def test_quick_trigram_and_foreign_input(prepared, duck_con):
    with duckdb.connect() as source:
        request = source.sql("""
            SELECT 42 AS address_id, '30 Violet Palace Walk Fableton' AS address_concat,
                   'XY2 3ZZ' AS postcode
        """)
        matcher = RealTimeAddressMatcher(
            prepared,
            request,
            con=duck_con,
            stages=[ExactMatchStage(), UniqueTrigramStage()],
        )
        with matcher.match() as result:
            assert result.matches().project("canonical_address_id").fetchall() == [(201,)]
            assert result._stage_diagnostics[-1]["matched_this_stage"] == 1
    with pytest.raises(ValueError, match="no records"):
        matcher.match(
            duck_con.sql("SELECT 42 AS address_id, 'x' AS address_concat LIMIT 0")
        )
    assert not duck_con.execute("SHOW TABLES").fetchall()


def test_default_reranks_and_releases_request_tables(prepared, duck_con):
    worker = RealTimeAddressMatcher(
        prepared, [_request("30 Violet Palace Walk")], con=duck_con
    )
    assert worker.stages[-1].rerank_candidates
    for request, expected in [
        (_request("30 Violet Palace Walk"), 201),
        (_request("Zyxwv"), None),
    ]:
        with worker.match([request]) as result:
            assert result.matches().project("canonical_address_id").fetchall() == [
                (expected,)
            ]
        assert {t for (t,) in duck_con.execute("show tables").fetchall()} <= {
            "__ukam_index_meta"
        }


@pytest.mark.skipif(duckdb.__version__ != "1.5.6", reason="Prepared worker preview")
@pytest.mark.parametrize("rerank", [True, False])
def test_prepared_scoring_alternates_inputs_and_releases_plans(
    prepared, duck_con, rerank
):
    first = _request("30 Violet Palace Walk", uid="first")
    missing = _request("Zyxwv", uid="missing")
    other = _request("1 Bright Orchard Lane", "AB1 2CD", uid="other")
    requests = [[missing], [first], [missing], [other, first], [first]]
    options = dict(con=duck_con, stages=[SplinkStage(rerank_candidates=rerank)])
    control = RealTimeAddressMatcher(prepared, requests[0], **options)
    worker = RealTimeAddressMatcher(
        prepared, requests[0], prepare_scoring=True, **options
    )

    def rows(result):
        return (
            result.matches()
            .project(
                "address_id, canonical_address_id, match_reason, "
                "match_weight, distinguishability"
            )
            .order("address_id")
            .fetchall()
        )

    def plans():
        return duck_con.sql("""
            SELECT name FROM duckdb_prepared_statements()
            WHERE starts_with(name, 'ukam_plans_') ORDER BY name
        """).fetchall()

    expected = []
    for request in requests[:4]:
        with control.match(request) as result:
            expected.append(rows(result))
    assert expected[1][0][1] == 201
    duck_con.execute("SET disabled_optimizers='join_order'")
    with worker.match(requests[0]) as empty:
        assert rows(empty) == expected[0]
    active = plans()
    assert active
    assert duck_con.sql("SELECT current_setting('disabled_optimizers')").fetchone() == (
        "join_order",
    )
    with worker.match(requests[1]) as live:
        for request, want in zip(requests[2:], [*expected[2:], expected[1]], strict=True):
            with worker.match(request) as result:
                assert rows(result) == want
                assert plans() == active
        assert rows(live) == expected[1]
        assert duck_con.table(live._splink_stage.predictions_table).fetchall()
    worker.stages[0].minimum_match_weight = 1000
    with worker.match([first]) as result:
        assert rows(result)[0][1] is None
        assert plans() and set(plans()).isdisjoint(active)
    worker.close()
    worker.close()
    assert not plans()
    assert not duck_con.sql("""
        SELECT * FROM duckdb_databases() WHERE starts_with(database_name, 'ukam_plans_')
    """).fetchall()


@pytest.mark.skipif(duckdb.__version__ == "1.5.6", reason="Supported version")
def test_prepared_scoring_requires_supported_engine(prepared, duck_con):
    with pytest.raises(ValueError, match="DuckDB 1.5.6"):
        RealTimeAddressMatcher(
            prepared,
            [_request("30 Violet Palace Walk")],
            con=duck_con,
            prepare_scoring=True,
        )
