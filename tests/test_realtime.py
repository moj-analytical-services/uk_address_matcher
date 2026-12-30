from __future__ import annotations

import json
import shutil

import duckdb
import pytest

from uk_address_matcher import (
    AddressMatcher,
    ExactMatchStage,
    PeeledAddressStage,
    RealTimeAddressMatcher,
    SplinkStage,
    UniqueTrigramStage,
    prepare_canonical_folder,
    prepare_realtime_index,
)
from uk_address_matcher.sql_pipeline.runner import _CON_RELATION_ALIAS_CACHE


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    return _prepare(tmp_path_factory.mktemp("realtime"), "low")


@pytest.fixture(scope="module")
def with_local_keys(tmp_path_factory):
    return _prepare(tmp_path_factory.mktemp("local"), "medium")


def _prepare(root, mode):
    with duckdb.connect(config={"threads": 2}) as con:
        raw = con.sql("""
            SELECT * FROM (VALUES
                (101, '1 Bright Orchard Lane', 'AB1 2CD', true),
                (101, '1 Bright Orchard Lane Fableton', 'AB1 2CD', true),
                (102, '2 Bright Orchard Lane', 'AB1 2CD', true),
                (201, '30 Violet Palace Walk', 'XY2 3ZZ', true),
                (401, 'Meadow Cottage', 'ZZ1 1ZZ', true),
                (401, 'Meadowcottage', 'ZZ1 1ZZ', true),
                (402, 'Rose Bank', 'ZZ1 1ZZ', true),
                (403, 'Laurel Grove', 'ZZ1 1ZZ', true),
                (301, '4 Secret Terrace', 'DE3 4FG', false)
            ) t(unique_id, address_concat, postcode, permitted)
            UNION ALL
            SELECT 500 + i, i || ' Apple Blossom Way', 'XY9 1ZZ', true
            FROM range(1, 8) t(i)
        """)
        prepare_canonical_folder(
            raw,
            root,
            con=con,
            cleaning_num_chunks=1,
            preparation_mode=mode,
            realtime=True,
            output_chunk_count=2,
            show_progress="off",
        )
    assert not list(root.rglob("*.duckdb"))
    return root


def _request(text, postcode=None, uid="query"):
    return {"address_id": uid, "address_concat": text, "postcode": postcode}


def _ids(result):
    rows = result.matches().order("ukam_address_id")
    return [row[0] for row in rows.project("canonical_address_id").fetchall()]


def test_quick_stages_filter_and_reuse(prepared, duck_con):
    before = _CON_RELATION_ALIAS_CACHE.get(id(duck_con), {}).copy()
    worker = RealTimeAddressMatcher(
        prepared,
        [_request("1 bright orchard lane AB1 2CD")],
        con=duck_con,
        stages=[ExactMatchStage(), UniqueTrigramStage()],
        canonical_address_filter="permitted",
    )
    excluded = [_request("4 Secret Terrace", "DE3 4FG")]
    with pytest.raises(ValueError, match="SplinkStage"):
        worker.lookup()
    with worker.match() as first:
        with worker.match(excluded) as second:
            assert _ids(second) == [None]
        assert _ids(first) == [101]
        assert first.matches(top_n=3).select(
            "candidate_rank, canonical_address_id, is_accepted"
        ).fetchall() == [(1, 101, True)]
    with duckdb.connect() as source:
        foreign = source.sql("""
            SELECT 42 AS address_id, '30 Violet Palace Walk Fableton' AS address_concat,
                   'XY2 3ZZ' AS postcode
        """)
        with worker.match(foreign) as result:
            assert _ids(result) == [201]
            assert result._stage_diagnostics[-1]["matched_this_stage"] == 1
        with pytest.raises(ValueError, match="no records"):
            worker.match(foreign.limit(0))
    assert not duck_con.execute("SHOW TABLES").fetchall()
    assert _CON_RELATION_ALIAS_CACHE.get(id(duck_con), {}) == before


def test_no_cross_request_pairs_or_leaked_tables(prepared, duck_con):
    inputs = [
        _request("30 Violet Palace Walk"),
        _request("Zyxwv"),
        _request("4 Secret Terrace", "DE3 4FG"),
    ]
    worker = RealTimeAddressMatcher(
        prepared, inputs, con=duck_con, canonical_address_filter="permitted"
    )
    with worker.match() as result:
        assert _ids(result) == [201, None, None]
        assert worker._canonical_clean.project("unique_id").fetchall() == [(201,)]
        assert worker.stages[-1].rerank_candidates
        assert (
            worker.stages[-1].minimum_match_weight == SplinkStage().minimum_match_weight
        )
    with worker.match([inputs[1]]) as result:
        assert _ids(result) == [None]
    worker.close()
    assert {t for (t,) in duck_con.execute("SHOW TABLES").fetchall()} <= {
        "__ukam_index_meta"
    }


def test_prepared_inputs_reuse_plans_until_schema_changes(prepared, duck_con):
    worker = RealTimeAddressMatcher(
        prepared, [_request("1 Bright Orchard Lane", "AB1 2CD")], con=duck_con
    )

    def plans():
        return set(
            duck_con.sql("""
            SELECT name FROM duckdb_prepared_statements()
            WHERE starts_with(name, 'ukam_inputs_')
        """).fetchall()
        )

    changed = duck_con.sql("""
        SELECT 42 AS address_id, '30 Violet Palace Walk XY2 3ZZ' AS address_concat,
               999 AS ukam_address_id
    """)
    with worker.match() as first:
        active = plans()
        assert len(active) == 2
        with worker.match([_request("2 Bright Orchard Lane", "AB1 2CD")]) as second:
            assert _ids(second) == [102]
            assert plans() == active
        with pytest.raises(ValueError, match="no records"):
            worker.match(changed.limit(0))
        with worker.match(changed) as third:
            assert third.matches().select(
                "address_id, ukam_address_id, canonical_address_id"
            ).fetchall() == [(42, 1, 201)]
            assert len(plans()) == 2 and plans().isdisjoint(active)
        assert _ids(first) == [101]
    worker.close()
    assert not plans()


@pytest.mark.parametrize("prepare_scoring", [True, False])
def test_lookup_returns_distinct_choices_per_input(prepared, duck_con, prepare_scoring):
    # An exact match and an ambiguous request share the same public ID.
    requests = [
        _request("1 Bright Orchard Lane", "AB1 2CD"),
        _request("Bright Orchard Lane", "AB1 2CD"),
    ]
    worker = RealTimeAddressMatcher(
        prepared, requests, con=duck_con, prepare_scoring=prepare_scoring
    )
    choices = worker.lookup(top_n=2)
    assert isinstance(choices, duckdb.DuckDBPyRelation)
    assert choices.select(
        "ukam_address_id, candidate_rank, canonical_address_id, is_accepted"
    ).fetchall() == [
        (1, 1, 101, True),
        (1, 2, 102, False),
        (2, 1, 101, False),
        (2, 2, 102, False),
    ]
    first = worker.lookup(top_n=1)
    empty = worker.lookup([_request("Zyxwv")])
    assert empty.columns == choices.columns
    assert empty.fetchall() == []
    with worker.match() as result:
        assert _ids(result) == [101, None]
        assert result.matches(top_n=2).select(
            "ukam_address_id, candidate_rank, canonical_address_id, is_accepted"
        ).fetchall() == [(1, 1, 101, True), (2, 1, 101, False), (2, 2, 102, False)]
        assert len(result.matches(top_n=2, include_unmatched=False)) == 1
        assert result._stage_diagnostics[0]["matched_this_stage"] == 1
    worker.close()
    # A lookup owns its rows even after other requests and plan cleanup.
    assert choices.filter("candidate_rank = 1").fetchall() == first.fetchall()
    assert choices.filter("is_accepted").select(
        "clean_full_address_canonical, postcode_canonical"
    ).fetchall() == [("1 BRIGHT ORCHARD LANE", "AB1 2CD")]


@pytest.mark.parametrize("matcher_class", [AddressMatcher, RealTimeAddressMatcher])
def test_ranked_matches_per_input(prepared, duck_con, matcher_class):
    # Duplicate public IDs must not mix the ten shortlists.
    requests = [_request("Apple Blossom Way", "XY9 1ZZ") for _ in range(10)]
    options = {"run_mode": "low"} if matcher_class is AddressMatcher else {}
    matcher = matcher_class(
        prepared, requests, con=duck_con, cleaning_num_chunks=1, **options
    )
    with matcher.match() as result:
        choices = result.matches(top_n=3)
        assert choices.select("ukam_address_id, candidate_rank").fetchall() == [
            (row, rank) for row in range(1, 11) for rank in (1, 2, 3)
        ]
        assert choices.select(
            "address_id, original_address_concat"
        ).distinct().fetchall() == [("query", "Apple Blossom Way")]
        assert (
            len(choices.select("ukam_address_id, canonical_address_id").distinct()) == 30
        )
        assert len(result.matches()) == 10
    if matcher_class is RealTimeAddressMatcher:
        matcher.close()


def test_lookup_can_expand_the_reranked_pool(prepared, duck_con):
    request = [_request("Apple Blossom Way", "XY9 1ZZ")]
    worker = RealTimeAddressMatcher(prepared, request, con=duck_con)
    with pytest.raises(ValueError, match="top_n"):
        worker.lookup(top_n=0)
    with pytest.raises(TypeError, match="top_n"):
        worker.lookup(top_n=True)
    assert len(worker.lookup(top_n=6)) == 6
    assert len(worker.lookup()) == 5
    batch = [dict(request[0], address_id=i) for i in range(101)]
    assert len(worker.lookup(batch, top_n=2)) == 202
    worker.close()


@pytest.mark.parametrize("rerank, local", [(False, False), (True, False), (True, True)])
def test_prediction_weights_match_stock_splink(
    prepared, with_local_keys, duck_con, rerank, local
):
    root = with_local_keys if local else prepared
    request = [
        _request("Meadow Cottage", "ZZ1 1ZZ")
        if local
        else _request("1 Bright Orchard Lane", "AB1 2CD")
    ]
    stage = SplinkStage(rerank_candidates=rerank)
    stock = AddressMatcher(
        root,
        request,
        con=duck_con,
        stages=[stage],
        run_mode="medium" if local else "low",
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
        winner = _ids(result)
    assert expected
    matcher = RealTimeAddressMatcher(root, request, con=duck_con, stages=[stage])
    with matcher.match() as result:
        actual = scores(matcher.stages[0])
        if rerank:
            assert winner == ([401] if local else [101])
            assert _ids(result) == winner
            improved = duck_con.table(matcher.stages[0].improved_predictions_table)
            assert "learned_reranker_adjustment" in improved.columns
            assert matcher.stages[0].linker is None
        # Real-time also scores the rest of the postcode block.
        assert {k: actual[k] for k in expected} == pytest.approx(expected, abs=1e-8)
    matcher.close()


def test_realtime_folder_also_supports_default_batch(tmp_path, duck_con):
    raw = duck_con.sql("""
        SELECT 101 AS unique_id, '1 Bright Orchard Lane' AS address_concat,
               'AB1 2CD' AS postcode
    """)
    query = [_request("1 Bright Orchard Lane", "AB1 2CD")]
    prepare_canonical_folder(raw, tmp_path, con=duck_con, realtime=True)
    worker = RealTimeAddressMatcher(tmp_path, query, con=duck_con)
    for matcher in (worker, AddressMatcher(tmp_path, query, con=duck_con), worker):
        with matcher.match() as result:
            assert _ids(result) == [101]
    worker.close()

    prepare_canonical_folder(raw, tmp_path, con=duck_con, overwrite=True)
    assert not (tmp_path / "ukam_realtime_v1").exists()
    with pytest.raises(ValueError, match="prepare_realtime_index"):
        RealTimeAddressMatcher(tmp_path, query, con=duck_con, stages=[ExactMatchStage()])
    prepare_realtime_index(tmp_path, con=duck_con)
    with RealTimeAddressMatcher(tmp_path, query, con=duck_con).match() as result:
        assert _ids(result) == [101]


def test_realtime_preparation_requires_local_folder(duck_con):
    with pytest.raises(ValueError, match="local output folder"):
        prepare_canonical_folder(
            duck_con.sql("SELECT 1"),
            "s3://example/addresses",
            con=duck_con,
            realtime=True,
        )


def test_realtime_requires_complete_current_index(prepared, duck_con, tmp_path):
    root = tmp_path / "copy"
    shutil.copytree(prepared, root)
    query = [_request("30 Violet Palace Walk")]
    postings = next(root.rglob("postings.parquet"))
    postings.unlink()
    with pytest.raises(ValueError, match="prepare_realtime_index"):
        RealTimeAddressMatcher(root, query, con=duck_con)
    prepare_realtime_index(root, con=duck_con)
    assert postings.is_file()

    manifest = root / "ukam_manifest.json"
    data = json.loads(manifest.read_text())
    data["created_at"] = "later"
    manifest.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="realtime=True"):
        RealTimeAddressMatcher(root, query, con=duck_con, prepare_scoring=False)
    prepare_realtime_index(root, con=duck_con)
    prepare_realtime_index(root, con=duck_con)
    assert len(list(root.rglob("postings.parquet"))) == 2
    with RealTimeAddressMatcher(root, query, con=duck_con).match() as result:
        assert _ids(result) == [201]


def test_large_requests_use_batch_and_leave_worker_reusable(prepared, duck_con):
    rows = duck_con.sql("""
        SELECT i AS address_id, '30 Violet Palace Walk' AS address_concat,
               'XY2 3ZZ' AS postcode FROM range(101) t(i)
    """)
    worker = RealTimeAddressMatcher(
        prepared, rows, con=duck_con, stages=[ExactMatchStage()]
    )
    with worker.match() as result:
        assert _ids(result) == [201] * 101
        assert worker._canonical_clean is None
    with worker.match(rows.limit(100)) as result:
        assert _ids(result) == [201] * 100
        assert worker._canonical_clean.project("unique_id").fetchall() == [(201,)]
    other = [_request("2 Bright Orchard Lane", "AB1 2CD", uid=i) for i in range(101)]
    with worker.match(other) as result:
        assert _ids(result) == [102] * 101


def test_supported_stages(prepared, duck_con):
    with pytest.raises(ValueError, match="no intermediate columns"):
        RealTimeAddressMatcher(
            prepared,
            [_request("test")],
            con=duck_con,
            stages=[SplinkStage(retain_intermediate_calculation_columns=True)],
        )
    assert set(RealTimeAddressMatcher.available_stages()) == {
        ExactMatchStage,
        PeeledAddressStage,
        UniqueTrigramStage,
        SplinkStage,
    }
    assert "_RealTimeSplinkStage" not in str(AddressMatcher.available_stages())


@pytest.mark.parametrize("rerank", [True, False])
def test_prepared_scoring_alternates_inputs_and_releases_plans(
    with_local_keys, duck_con, rerank
):
    first = _request("30 Violet Palace Walk", uid="first")
    missing = _request("Zyxwv", uid="missing")
    other = _request("1 Bright Orchard Lane", "AB1 2CD", uid="other")
    requests = [[missing], [first], [other, first, _request("Meadow Cottage", "ZZ1 1ZZ")]]
    options = dict(con=duck_con, stages=[SplinkStage(rerank_candidates=rerank)])
    control = RealTimeAddressMatcher(
        with_local_keys, requests[0], prepare_scoring=False, **options
    )
    worker = RealTimeAddressMatcher(with_local_keys, requests[0], **options)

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

    def optimizer_settings():
        return duck_con.sql("""
            SELECT name, value FROM duckdb_settings()
            WHERE name IN ('disabled_optimizers', 'enable_optimizer') ORDER BY name
        """).fetchall()

    assert type(worker.stages[0]) is type(control.stages[0])
    assert worker.stages[0].prepare_scoring and not control.stages[0].prepare_scoring
    expected = []
    for request in requests:
        with control.match(request) as result:
            expected.append(rows(result))
    assert expected[1][0][1] == 201
    assert not plans()
    duck_con.execute("SET disabled_optimizers='join_order'")
    original = optimizer_settings()
    with worker.match() as empty:
        assert rows(empty) == expected[0]
    active = plans()
    assert active
    assert optimizer_settings() == original
    with worker.match(requests[1]) as live:
        for i in (0, 2, 1):
            with worker.match(requests[i]) as result:
                assert rows(result) == expected[i]
                assert plans() == active
        assert rows(live) == expected[1]
        assert duck_con.table(live._splink_stage.predictions_table).fetchall()
    assert optimizer_settings() == original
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
