from __future__ import annotations

import csv
import json
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path

import duckdb
import pytest

from benchmarking.hybrid_blocking import (
    _apply_postcode_condition,
    _BlockingExperiment,
    _build_hybrid_snapshot,
    _index_bytes,
    _remove_postcodes,
    _report,
)
from benchmarking.hybrid_truth_audit import _truth_audit
from uk_address_matcher import AddressMatcher, SplinkStage, prepare_canonical_folder
from uk_address_matcher.cleaning.steps import hybrid_blocking
from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _HYBRID_CONFIG,
    _PREFIX_EDITS,
    _band_keys_sql,
    _build_hybrid_index,
    _cache_priorities,
    _hybrid_new_blocked_pairs,
    _HybridSidecar,
    _prefix_probes_sql,
    _shortlist_sql,
)
from uk_address_matcher.prepare_canonical import (
    _add_hybrid_components,
    _load_hybrid_sidecar,
)


@pytest.fixture
def con():
    with duckdb.connect() as connection:
        yield connection


def _build(con, canonical, folder, *, batch_size=2, shard_size=2):
    folder.mkdir(exist_ok=True)
    scratch = folder / "scratch"
    scratch.mkdir()
    report = _build_hybrid_index(
        con, canonical, folder, scratch, batch_size=batch_size, shard_size=shard_size
    )
    return _HybridSidecar(
        con.read_parquet(str(folder / "dictionary.parquet")),
        con.read_parquet(str(folder / "prefix-*.parquet")),
        con.read_parquet(str(folder / "bands-*.parquet")),
    ), report


def _postings(con, sidecar):
    return con.sql(f"""
        SELECT 'prefix' AS channel, unnest(ks) AS k, ids
        FROM ({sidecar.prefix.sql_query()})
        UNION ALL
        SELECT 'bands', unnest(ks), ids FROM ({sidecar.bands.sql_query()})
    """)


def _same_rows(con, left, right):
    return not con.sql(f"""
        (FROM ({left.sql_query()}) EXCEPT ALL FROM ({right.sql_query()}))
        UNION ALL
        (FROM ({right.sql_query()}) EXCEPT ALL FROM ({left.sql_query()}))
    """).fetchall()


def test_band_keys_match_release_oracle_at_edge_lengths(con):
    con.execute("""
        CREATE TEMP TABLE docs AS SELECT id, t FROM (VALUES
            (1, ''), (2, 'ABC'), (3, 'ABCD'), (4, 'AAAAAAA'), (5, '12345678'),
            (6, '012345678'), (7, 'ABCDABCDAAAA1234'), (8, NULL),
            (9, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ123456'),
            (10, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ123456DIFFERENT')) v(id,t);
        CREATE TEMP TABLE dictionary AS
            SELECT (hash('ABCD') & 4294967295)::UINTEGER AS g, 20000::USMALLINT AS v
            UNION ALL SELECT (hash('AAAA') & 4294967295)::UINTEGER, 16::USMALLINT
    """)
    # Independent oracle: every race over the first 32 characters, unseen grams DF 10.
    expected = con.sql("""
        WITH features AS (
            SELECT id, (hash(substr(t, j, 4)) & 4294967295)::UINTEGER AS g
            FROM docs, range(1, least(length(t), 32) - 2) s(j)
            WHERE t IS NOT NULL
        ), races AS (
            SELECT id, i, arg_min(g,
                -ln(greatest(1e-15, hash(g, i, 726) / 18446744073709551616.0)) *
                pow(coalesce(v::INTEGER, 10), 0.4), 2) AS r
            FROM features LEFT JOIN dictionary USING (g),
                (SELECT unnest(range(4))::INTEGER i)
            GROUP BY id, i
        ), pairs AS (
            SELECT a.id, (a.i // 2)::INTEGER AS band, a.r[x] AS l, b.r[y] AS r
            FROM races a JOIN races b ON a.id = b.id AND b.i = a.i + 1
            CROSS JOIN (VALUES (1, 1), (1, 2), (2, 1)) p(x, y) WHERE a.i % 2 = 0
        )
        SELECT DISTINCT id, (hash(band, l, r) & 4294967295)::UINTEGER AS k
        FROM pairs WHERE l IS NOT NULL AND r IS NOT NULL ORDER BY id, k
    """).fetchall()
    with ExitStack() as workspace:
        sidecar = _cache_priorities(
            con,
            _HybridSidecar(con.table("dictionary"), None, None),
            workspace,
        )
        for priorities in (sidecar.priorities, sidecar.priorities_sql):
            assert priorities is not None
            query = con.sql(_band_keys_sql("docs", priorities, query=True))
            actual = query.order("id, k").fetchall()
            assert actual == expected
        index = con.sql(_band_keys_sql("docs", sidecar.priorities, query=False))
        winners = index.fetchall()
    uncached = _HybridSidecar(con.table("dictionary"), None, None).priorities_sql
    assert (
        con.sql(_band_keys_sql("docs", uncached, query=True)).order("id, k").fetchall()
        == expected
    )
    assert set(winners) <= set(expected)
    assert not {1, 2, 8} & {q for q, _ in expected}
    # One gram has no runner-up, so each band emits only its winner pair.
    assert len([k for q, k in expected if q == 3]) == _HYBRID_CONFIG.bands
    assert [k for q, k in expected if q == 9] == [k for q, k in expected if q == 10]
    assert len({q for q, _ in winners}) == 7


def test_prefix_probes_cover_single_edits_at_edge_lengths(con):
    canonical_key = con.sql(
        "SELECT (hash('ABCDEFGH') & 4294967295)::UINTEGER"
    ).fetchall()[0][0]
    queries = con.sql("""
        SELECT * FROM (VALUES (1, 'ABC'), (2, 'ABCDEGH'), (3, 'ABCDEFGH'),
            (4, 'ABCDEFHG'), (5, 'ABCXEFGH'), (6, 'ABCXDEFGH'), (7, 'XABCDEFGH'),
            (8, 'ABCDEFGHX'), (9, 'ABCDEFG1'), (10, 'ABXDEFYH')) v(id, t)
    """)
    probes = con.sql(_prefix_probes_sql(f"({queries.sql_query()})", _HYBRID_CONFIG))
    hits = probes.filter(f"k = {canonical_key}").project("id").order("id").fetchall()
    # Length 3 has no probe and two substitutions are beyond the probe set.
    assert hits == [(2,), (3,), (4,), (5,), (6,), (7,), (8,), (9,)]
    lite = replace(_HYBRID_CONFIG, prefix_edits=("window", "delete", "swap"))
    probes = con.sql(_prefix_probes_sql(f"({queries.sql_query()})", lite))
    hits = probes.filter(f"k = {canonical_key}").project("id").order("id").fetchall()
    # Without letter edits, substitutions and missing characters are not probed.
    assert hits == [(3,), (4,), (6,), (7,), (8,)]


def test_build_samples_df_caps_postings_and_is_partition_invariant(con, tmp_path):
    aliases = con.sql("""
        SELECT row_number() OVER (ORDER BY t, u, a) AS ukam_address_id,
            u AS unique_id, [t] AS clean_full_address_tokens
        FROM (VALUES ('CAPKEPTX', 96), ('CAPDROPX', 97), ('AAAA', 48), ('BBBB', 49),
            ('ZZZZY', 2000)) v(t, n), range(1, n + 1) p(u), range(3) aliases(a)
        WHERE a = 0 OR t <> 'ZZZZY'
    """)
    first, report = _build(con, aliases, tmp_path / "small", batch_size=29, shard_size=97)
    chunks = [tmp_path / f"aliases-{i}.parquet" for i in range(3)]
    for i, chunk in enumerate(chunks):
        aliases.filter(f"ukam_address_id % 3 = {i}").order(
            "ukam_address_id DESC"
        ).write_parquet(str(chunk))
    reordered = con.read_parquet([str(chunk) for chunk in reversed(chunks)])
    second, _ = _build(
        con, reordered, tmp_path / "large", batch_size=10_000, shard_size=10_000
    )

    assert _same_rows(con, first.grams, second.grams)
    assert _same_rows(con, _postings(con, first), _postings(con, second))
    assert report["build"]["partitions"] > 1 and report["build"]["shards"] > 1

    sampled = con.sql("""
        SELECT 16 * count(*) FILTER (WHERE hash(u, 927) % 16 = 0)
        FROM range(1, 2001) p(u)
    """).fetchall()[0][0]
    zzzz = con.sql(f"""
        SELECT v FROM ({first.grams.sql_query()})
        WHERE g = (hash('ZZZZ') & 4294967295)::UINTEGER
    """).fetchall()
    assert zzzz == [(min(20_000, sampled),)]
    assert first.grams.types[1].id == "usmallint"

    prefix_key = con.sql("SELECT (hash('CAPKEPTX') & 4294967295)::UINTEGER").fetchall()
    assert con.sql(
        f"SELECT k, ids FROM ({_postings(con, first).sql_query()}) "
        "WHERE channel = 'prefix'"
    ).fetchall() == [(prefix_key[0][0], list(range(1, 97)))]
    band_keys = _band_keys_sql(
        "(SELECT * FROM (VALUES (48, 'AAAA'), (49, 'BBBB')) v(id, t))",
        first.priorities_sql,
        query=False,
    )
    assert (
        con.sql(f"""
        SELECT id, ids FROM ({band_keys}) LEFT JOIN (
            SELECT unnest(ks) AS k, ids FROM ({first.bands.sql_query()})
        ) USING (k) ORDER BY id
    """).fetchall()
        == [(48, list(range(1, 49)))] * 2 + [(49, None)] * 2
    )
    assert report["components"]["prefix"]["oversized_keys"] == 1
    assert report["components"]["bands"]["oversized_keys"] >= 1


def test_shortlist_cutoff_preserves_numeric_adjustments(con):
    query = "10DOWNINGSTREET"
    same_number = "10DOWINGROAD"
    different_number = "11DOWNINGSTR"
    (raw_score,) = con.execute(
        "SELECT jaro_winkler_similarity(?, ?)", [query, same_number]
    ).fetchone()
    config = replace(_HYBRID_CONFIG, score_floor=raw_score + 0.06)
    con.execute(
        "CREATE TEMP TABLE queries AS SELECT 1 AS id, ? AS t, '10' AS digits",
        [query],
    )
    con.execute(
        """CREATE TEMP TABLE aliases AS
        FROM (VALUES (101, ?, '10'), (102, ?, '11')) v(u, t, digits)
        """,
        [same_number, different_number],
    )
    assert con.sql(
        _shortlist_sql("(SELECT 1 AS q, 101 AS u)", "queries", "aliases", config)
    ).fetchall() == [(1, 101, config.score_floor)]
    assert (
        con.sql(
            _shortlist_sql(
                "(SELECT 1 AS q, 102 AS u)", "queries", "aliases", _HYBRID_CONFIG
            )
        ).fetchall()
        == []
    )


def test_lookup_shortlist_and_audit(con, tmp_path):
    canonical = con.sql("""
        SELECT aid AS ukam_address_id, u AS unique_id, tokens AS clean_full_address_tokens
        FROM (VALUES (11, 101, ['10', 'DOWNING', 'STREET']),
            (12, 101, ['10', 'DOWNING', 'ST']), (13, 102, ['11', 'DOWNING', 'STREET']),
            (14, 103, ['114', 'JUBILEE', 'ROAD'])) v(aid, u, tokens)
    """)
    source = con.sql("""
        SELECT q AS ukam_address_id, [t] AS clean_full_address_tokens,
            q AS unique_id, CASE q WHEN 3 THEN 103 ELSE 101 END AS ukam_label
        FROM (VALUES (1, '10DOWINGSTREET'), (2, '10DOWINNGSTREET'),
            (3, '114JUBILEEROAD'), (4, '10DOWNINGSTREET'), (5, 'ABC'),
            (6, '10DOWXINGSTREET'), (100, NULL), (101, '')) v(q, t)
    """)
    known = con.sql("""
        SELECT '0' AS match_key, 'c_-__-11' AS join_key_l, 'm_-__-4' AS join_key_r
    """)
    sidecar, _ = _build(con, canonical, tmp_path)

    def pairs(active, index=sidecar):
        with ExitStack() as workspace:
            result = _hybrid_new_blocked_pairs(
                con,
                source,
                active,
                known,
                index,
                workspace=workspace,
            )
            assert result.columns == ["match_key", "join_key_l", "join_key_r"]
            assert list(map(str, result.types)) == ["VARCHAR"] * 3
            rows = result.order("join_key_r, join_key_l").fetchall()
        assert len(rows) == len(set(rows))
        return rows

    # Every alias of the single shortlisted property is passed to Splink.
    assert pairs(canonical) == [
        ("99", f"c_-__-{aid}", f"m_-__-{q}")
        for q, aid in [
            (1, 11),
            (1, 12),
            (2, 11),
            (2, 12),
            (3, 14),
            (4, 13),
            (6, 11),
            (6, 12),
        ]
    ]
    assert {
        row[1]
        for row in pairs(canonical.filter("unique_id <> 102 AND ukam_address_id <> 12"))
    } == {
        "c_-__-11",
        "c_-__-14",
    }
    # Only active aliases are ranked: without 101, near-misses fall back to 102.
    assert pairs(canonical.filter("unique_id <> 101")) == [
        ("99", "c_-__-13", "m_-__-1"),
        ("99", "c_-__-13", "m_-__-2"),
        ("99", "c_-__-14", "m_-__-3"),
        ("99", "c_-__-13", "m_-__-4"),
    ]
    # Lookup caps discard whole postings lists, so zero caps silence both channels.
    capped = replace(sidecar.config, prefix_lookup_cap=0, band_lookup_cap=0)
    assert pairs(canonical, replace(sidecar, config=capped)) == []
    assert not con.sql(
        "FROM duckdb_tables() WHERE starts_with(table_name, '__ukam_hybrid_')"
    ).fetchall()
    with ExitStack() as workspace:
        final = _hybrid_new_blocked_pairs(
            con, source, canonical, known, sidecar, workspace=workspace
        )
        audit = _truth_audit(con, source, canonical, canonical, known, final, sidecar)
        assert dict(audit.fetchall()) == {
            1: "passed_to_splink",
            2: "passed_to_splink",
            3: "passed_to_splink",
            5: "no_usable_probe",
            6: "passed_to_splink",
            100: "no_usable_probe",
            101: "no_usable_probe",
        }


_CANONICAL = """
    SELECT * FROM (VALUES ('A', 'WEXAMPLEHOUSE', 'SW1A 1AA'),
        ('B', '114 JUBILEE ROAD', 'SW1A 2AA')) v(unique_id, address_concat, postcode)
"""
_SOURCE = """
    SELECT * FROM (VALUES ('Q', 'WEXAMLEHOUSEX', NULL::VARCHAR, 'A'),
        ('R', '114 JUBILEE ROAD', 'SW1A 2AA', 'B'))
        v(unique_id, address_concat, postcode, ukam_label)
"""


@pytest.fixture
def prepared(con, tmp_path):
    folder = tmp_path / "prepared"
    prepare_canonical_folder(
        con.sql(_CANONICAL),
        folder,
        con=con,
        output_chunk_count=2,
        preparation_mode="high",
        show_progress="off",
    )
    return folder


def _manifest(folder: Path) -> dict:
    return json.loads((folder / "ukam_manifest.json").read_text())


def _run(con, folder, stage, *, run_mode="medium", chunks=1):
    return AddressMatcher(
        canonical_addresses=folder,
        addresses_to_match=con.sql(_SOURCE),
        con=con,
        stages=[stage],
        matching_num_chunks=chunks,
        run_mode=run_mode,
        show_progress="off",
    ).match()


@pytest.mark.parametrize("preparation_mode", ["medium", "high"])
def test_mode_specific_hybrid_recovers_a_pair_through_splink(
    con, tmp_path, preparation_mode, monkeypatch
):
    folder = tmp_path / preparation_mode
    prepare_canonical_folder(
        con.sql(_CANONICAL),
        folder,
        con=con,
        preparation_mode=preparation_mode,
        show_progress="off",
    )
    block = _manifest(folder)["hybrid"]
    assert block["policy_id"] == "ukam_hybrid_v1"
    assert set(block["components"]) == {"dictionary", "bands", "prefix"}
    prefix_cap = block["components"]["prefix"]["policy"]["cap"]
    assert prefix_cap == (96 if preparation_mode == "high" else 24)
    assert all(
        (folder / name).is_file()
        for name in _manifest(folder)["files"]
        if name.startswith("ukam_hybrid/")
    )
    prefix_calls = []

    def record_prefix_probes(source, config):
        prefix_calls.append(config.prefix_edits)
        return _prefix_probes_sql(source, config)

    monkeypatch.setattr(hybrid_blocking, "_prefix_probes_sql", record_prefix_probes)
    runs = [("medium", "medium"), ("high", "high")]
    if preparation_mode == "high":
        runs.append(("medium", "H32"))
    for run_mode, arm in runs:
        prefix_calls.clear()
        stage = SplinkStage(retain_intermediate_calculation_columns=True)
        stage._predict_threshold_match_weight = -100
        if preparation_mode == "medium" and run_mode == "high":
            with pytest.raises(ValueError, match="preparation_mode='high'"):
                _run(con, folder, stage, run_mode=run_mode)
            continue
        experiment = _BlockingExperiment(arm, "supplied", {})
        experiment.attach(con, stage)
        with _run(con, folder, stage, run_mode=run_mode) as result:
            assert result.matches().count("*").fetchall() == [(2,)]
            assert experiment.metrics["stock"]["true_hits"] == 1
            assert experiment.metrics["final"]["true_hits"] == 2
            assert con.table(stage.predictions_table).filter(
                "unique_id_l = 'A' AND unique_id_r = 'Q' AND match_key = '99'"
            ).count("*").fetchall() == [(1,)]
        lean = run_mode == "medium" and arm != "H32"
        assert set(prefix_calls) == {_PREFIX_EDITS[:3] if lean else _PREFIX_EDITS}
        assert stage._hybrid_sidecar is stage._word_minhash is None
    if preparation_mode == "high":
        assert _index_bytes(folder, "high") > _index_bytes(folder, "medium")
        assert _index_bytes(folder, "high") == _index_bytes(folder, "H32")


def test_low_and_restricted_paths_skip_hybrid(con, prepared, tmp_path, monkeypatch):
    low = tmp_path / "low"
    prepare_canonical_folder(
        con.sql(_CANONICAL), low, con=con, preparation_mode="low", show_progress="off"
    )
    assert _manifest(low)["hybrid"] is None
    assert not (low / "ukam_hybrid").exists()
    for folder, run_mode, routes in (
        (low, "low", None),
        (prepared, "low", None),
        (prepared, "medium", frozenset()),
    ):
        seen = []
        stage = SplinkStage()
        stage._retrieval_routes = routes
        stage._blocking_observer = lambda phase, *args: seen.append(phase)
        with _run(con, folder, stage, run_mode=run_mode):
            assert seen == ["stock", "final"]
    with pytest.raises(ValueError, match="prepare_canonical_folder"):
        _run(con, low, SplinkStage(), run_mode="medium")

    monkeypatch.setattr(SplinkStage, "_include_outside_postcode_block", False)
    monkeypatch.setattr(SplinkStage, "_include_full_postcode_block", True)
    seen = []
    stage = SplinkStage()
    stage._blocking_observer = lambda phase, *args: seen.append(phase)
    with _run(con, prepared, stage):
        assert seen == ["stock", "final"]
    stage._retrieval_routes = frozenset({"word", "hybrid"})
    with pytest.raises(ValueError, match="outside-postcode"):
        _run(con, prepared, stage)


def test_hybrid_loader_rejects_missing_or_incompatible_components(con, prepared):
    _load_hybrid_sidecar(prepared, con)
    path = prepared / "ukam_manifest.json"
    manifest = _manifest(prepared)
    block = manifest["hybrid"]
    directory = prepared / block["directory"]
    bands = sorted(directory.glob("bands-*.parquet"))[0]
    moved = bands.with_suffix(".saved")
    bands.rename(moved)
    with pytest.raises(ValueError, match="preparation_mode='high', overwrite=True"):
        _load_hybrid_sidecar(prepared, con)
    moved.rename(bands)
    fingerprint = [*block["hash_fingerprint"][:-1], "stale"]
    for change in (
        {"hash_fingerprint": fingerprint},
        {"policy_id": "ukam_hybrid_v0"},
        {"aliases": block["aliases"] + 1},
        {"components": block["components"] | {"prefix": {"policy": {}}}},
    ):
        path.write_text(json.dumps(manifest | {"hybrid": block | change}))
        with pytest.raises(ValueError, match="prepare_canonical_folder"):
            _load_hybrid_sidecar(prepared, con)
    path.write_text(json.dumps(manifest | {"hybrid": None}))
    with pytest.raises(ValueError, match="are missing"):
        _run(con, prepared, SplinkStage())


def test_augment_reuses_valid_components_and_publishes_manifest_last(con, prepared):
    manifest = _manifest(prepared)
    original = manifest["hybrid"]
    assert _add_hybrid_components(prepared, con) == original

    stale = original["components"] | {
        "bands": original["components"]["bands"] | {"policy": {"cap": 1}}
    }
    path = prepared / "ukam_manifest.json"
    path.write_text(json.dumps(manifest | {"hybrid": original | {"components": stale}}))
    refreshed = _add_hybrid_components(prepared, con, batch_size=1, shard_size=1)
    assert refreshed["reused_components"] == ["dictionary", "prefix"]
    assert refreshed["directory"] != original["directory"]
    assert refreshed["components"]["prefix"] == original["components"]["prefix"]
    old, new = (prepared / original["directory"], prepared / refreshed["directory"])
    assert old.is_dir()  # The previous version stays available for rollback.
    assert (new / "dictionary.parquet").read_bytes() == (
        old / "dictionary.parquet"
    ).read_bytes()
    assert _same_rows(
        con,
        con.read_parquet(str(new / "bands-*.parquet")),
        con.read_parquet(str(old / "bands-*.parquet")),
    )
    assert _manifest(prepared)["hybrid"] == refreshed

    del manifest["hybrid"]
    path.write_text(json.dumps(manifest | {"hybrid": None}))
    rebuilt = _add_hybrid_components(prepared, con)
    assert rebuilt["reused_components"] == []
    assert sorted(p.name for p in (prepared / "ukam_hybrid").iterdir()) == [
        rebuilt["directory"].split("/")[1]
    ]
    _load_hybrid_sidecar(prepared, con)


@pytest.mark.parametrize("stage", ["build", "publish", "hash"])
def test_failed_refresh_leaves_folder_and_connection_untouched(
    con, prepared, tmp_path, monkeypatch, stage
):
    import shutil

    import uk_address_matcher.cleaning.steps.hybrid_blocking as hybrid_blocking
    import uk_address_matcher.prepare_canonical as prepare_canonical

    def fail(*args, **kwargs):
        raise RuntimeError("injected")

    move = shutil.move

    def fail_second_move(source, target):
        if any(Path(target).parent.iterdir()):
            fail()
        return move(source, target)

    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setenv("UKAM_HYBRID_SCRATCH_DIR", str(scratch))
    if stage == "build":
        monkeypatch.setattr(hybrid_blocking, "_build_postings", fail)
    elif stage == "publish":
        monkeypatch.setattr(shutil, "move", fail_second_move)
    else:
        monkeypatch.setattr(prepare_canonical, "_sha256_file", fail)

    def state():
        return (
            (prepared / "ukam_manifest.json").read_bytes(),
            sorted(p.name for p in (prepared / "ukam_hybrid").iterdir()),
            con.sql("SELECT name, value FROM duckdb_settings()").fetchall(),
            con.sql("SELECT table_name FROM duckdb_tables()").fetchall(),
        )

    manifest = _manifest(prepared)
    path = prepared / "ukam_manifest.json"
    path.write_text(json.dumps(manifest | {"hybrid": None}))
    before = state()
    with pytest.raises(RuntimeError, match="injected"):
        _add_hybrid_components(prepared, con, batch_size=1, shard_size=1)
    assert state() == before
    assert not any(scratch.iterdir())
    assert not (prepared / "ukam_manifest.json.tmp").exists()


def test_hybrid_build_writes_a_linked_copy_and_never_the_source(con, tmp_path):
    source = tmp_path / "source"
    prepare_canonical_folder(
        con.sql(_CANONICAL),
        source,
        con=con,
        output_chunk_count=2,
        show_progress="off",
        preparation_mode="low",
    )

    def contents(folder):
        return {p: p.read_bytes() for p in folder.rglob("*") if p.is_file()}

    before = contents(source)
    copy = tmp_path / "copy"
    block = _build_hybrid_snapshot(con, source, copy)
    assert contents(source) == before
    assert _manifest(copy)["hybrid"] == block
    assert all((copy / name).is_symlink() for name in _manifest(source)["files"])
    _load_hybrid_sidecar(copy, con)
    assert _build_hybrid_snapshot(con, source, copy) == block
    for output in (source, source / "nested"):
        with pytest.raises(ValueError, match="outside the source"):
            _build_hybrid_snapshot(con, source, output)
    with pytest.raises(ValueError, match="not a linked snapshot"):
        _build_hybrid_snapshot(con, copy, source)
    assert contents(source) == before


def test_remote_manifest_round_trip(con, tmp_path, monkeypatch):
    import uk_address_matcher.prepare_canonical as prepare_canonical

    remote = tmp_path / "bucket"

    def is_remote(folder):
        return str(folder).startswith(str(remote))

    def join(folder, name):
        path = Path(folder) / name
        path.parent.mkdir(parents=True, exist_ok=True)
        return str(path)

    monkeypatch.setattr(prepare_canonical, "is_remote_folder_reference", is_remote)
    monkeypatch.setattr(prepare_canonical, "join_remote_path", join)
    local = tmp_path / "local"
    prepare_canonical_folder(
        con.sql(_CANONICAL), local, con=con, preparation_mode="high", show_progress="off"
    )
    block, paths = prepare_canonical._write_hybrid_components(
        con, prepare_canonical.load_prepared_canonical_data(local, con).addresses, remote
    )
    assert all(str(path).startswith(str(remote)) for path in paths)
    (remote / "ukam_manifest.json").write_text(
        json.dumps(_manifest(local) | {"hybrid": block})
    )
    loaded = _load_hybrid_sidecar(str(remote), con)
    expected = _load_hybrid_sidecar(local, con)
    assert _same_rows(con, loaded.grams, expected.grams)
    assert _same_rows(con, _postings(con, loaded), _postings(con, expected))


def test_postcode_removal_keeps_unit_numbers_and_handles_compact_embedded_values(con):
    source = con.sql("""
        SELECT * FROM (VALUES ('FLAT 2 sw1a 1aa, 10 EXAMPLE ROAD', 'SW1A1AA'),
            ('UNIT 01 NR2 1zz 8 SAMPLE CLOSE', NULL), ('16 OTHER WAY, n11aa', 'N1 1AA'))
            v(address_concat,postcode)
    """)
    assert _remove_postcodes(source).fetchall() == [
        ("FLAT 2 , 10 EXAMPLE ROAD", None),
        ("UNIT 01  8 SAMPLE CLOSE", None),
        ("16 OTHER WAY,", None),
    ]


def test_postcode_perturbations_are_deterministic_and_keep_duplicate_ids(con):
    source = con.sql("""
        SELECT * FROM (VALUES (1, '1 HIGH ST LL57 1AB', 'LL57 1AB'),
            (2, '2 LOW RD ll551xz', 'll55 1xz'), (3, '3 NO POSTCODE', NULL),
            (4, 'FLAT 4', 'LL53 5YZ'), (4, 'FLAT 4', 'LL53 5YZ'))
            v(unique_id, address_concat, postcode)
    """)
    rows = {
        condition: sorted(_apply_postcode_condition(source, condition).fetchall())
        for condition in ("malformed", "edited", "wrong")
    }
    assert rows["malformed"][:2] == [
        (1, "1 HIGH ST LL57 1A", "LL57 1A"),
        (2, "2 LOW RD LL55 1X", "LL55 1X"),
    ]
    assert rows["edited"][3:] == [(4, "FLAT 4", "LL53 5YA")] * 2
    wrong = rows["wrong"]
    assert len(wrong) == 5 and wrong[2] == (3, "3 NO POSTCODE", None)
    assert sorted(postcode for *_, postcode in wrong if postcode) == sorted(
        ["LL57 1AB", "LL55 1XZ", "LL53 5YZ", "LL53 5YZ"]
    )
    assert all(text.endswith(postcode) for _, text, postcode in wrong[:2])
    assert sorted(_apply_postcode_condition(source, "wrong").fetchall()) == wrong


def test_h32_report_checks_cohort_and_computes_recovery(tmp_path):
    manifest = {
        "dataset_key": "test",
        "run_id": "h32-test",
        "stage_fingerprint": "settings",
        "summary": {"precision": 0.9, "recall": 0.8},
        "timings": {"match_pipeline": 2.0},
        "experiment_identity": {
            "mode": "H32",
            "postcodes": "removed",
            "canonical_filter": None,
            "canonical_snapshot": {"snapshot": "identity"},
            "model_sha256": "model",
            "index_bytes": 1000,
        },
        "experiment_metrics": {
            "cohort": {"eligible": 20, "fingerprint": 2},
            "stock": {"pairs": 100, "true_hits": 10},
            "word": {"pairs": 102, "true_hits": 12},
            "final": {"pairs": 108, "true_hits": 16, "properties": 51},
        },
    }
    valid = tmp_path / "manifest.json"
    valid.write_text(json.dumps(manifest), encoding="utf-8")
    _report([valid], tmp_path)
    with (tmp_path / "h32-comparison.csv").open(newline="", encoding="utf-8") as file:
        (row,) = list(csv.DictReader(file))
    assert float(row["word_miss_recovery"]) == 0.5
    assert float(row["candidate_recall"]) == 0.8
    assert float(row["pair_growth"]) == pytest.approx(0.08)
    assert float(row["f1"]) == pytest.approx(0.847059)
    manifest["experiment_metrics"]["cohort"]["fingerprint"] = 3
    mismatched = tmp_path / "other.json"
    mismatched.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="differ in cohort"):
        _report([valid, mismatched], tmp_path)
