from __future__ import annotations

import json
from contextlib import ExitStack
from dataclasses import replace
from functools import partial
from pathlib import Path

import duckdb
import pytest

from uk_address_matcher import AddressMatcher, SplinkStage, prepare_canonical_folder
from uk_address_matcher.cleaning.steps import hybrid_blocking
from uk_address_matcher.cleaning.steps.hybrid_blocking import (
    _HYBRID_CONFIG,
    _band_keys_sql,
    _build_hybrid_index,
    _cache_priorities,
    _hybrid_new_blocked_pairs,
    _HybridSidecar,
    _load_hybrid_sidecar,
    _prefix_probes_sql,
    _shortlist_sql,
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
            (9, 'ABCDEFGHIJKLMNOP' || 'QRSTUVWXYZ' || '1234567890' || 'ABCDEFGHIJKL'),
            (10, 'ABCDEFGHIJKLMNOP' || 'QRSTUVWXYZ' || '1234567890' || 'ABCDEFGHIJKL'
                || 'DIFFERENT')
        ) v(id,t);
        CREATE TEMP TABLE dictionary AS
            SELECT (hash('ABCD') & 4294967295)::UINTEGER AS g, 20000::USMALLINT AS v
            UNION ALL SELECT (hash('AAAA') & 4294967295)::UINTEGER, 16::USMALLINT
    """)
    # Independent oracle: every race over the first 24 characters, unseen grams DF 10.
    expected = con.sql("""
        WITH features AS (
            SELECT id, (hash(substr(t, j, 4)) & 4294967295)::UINTEGER AS g
            FROM docs, range(1, least(length(t), 24) - 2) s(j)
            WHERE t IS NOT NULL
        ), races AS (
            SELECT id, i, arg_min(g,
                -ln(greatest(1e-15, hash(g, i, 726) / 18446744073709551616.0)) *
                pow(coalesce(v::INTEGER, 10), 0.4), 2) AS r
            FROM features LEFT JOIN dictionary USING (g),
                (SELECT unnest(range(8))::INTEGER i)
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
        priorities = sidecar.priorities_sql
        assert (
            con.sql(_band_keys_sql("docs", priorities, query=True))
            .order("id, k")
            .fetchall()
            == expected
        )
        index = con.sql(_band_keys_sql("docs", priorities, query=False))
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
    # Length 3 has no probe; substitutions and missing characters are not probed.
    assert hits == [(3,), (4,), (6,), (7,), (8,)]


def test_build_samples_df_caps_postings_and_is_partition_invariant(con, tmp_path):
    aliases = con.sql("""
        SELECT row_number() OVER (ORDER BY t, u, a) AS ukam_address_id,
            u AS unique_id, [t] AS clean_full_address_tokens
        FROM (VALUES ('CAPKEPTX', 96), ('CAPDROPX', 97), ('AAAA', 96), ('BBBB', 97),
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
        "(SELECT * FROM (VALUES (96, 'AAAA'), (97, 'BBBB')) v(id, t))",
        first.priorities_sql,
        query=False,
    )
    assert (
        con.sql(f"""
        SELECT id, ids FROM ({band_keys}) LEFT JOIN (
            SELECT unnest(ks) AS k, ids FROM ({first.bands.sql_query()})
        ) USING (k) ORDER BY id
    """).fetchall()
        == [(96, list(range(1, 97)))] * _HYBRID_CONFIG.bands
        + [(97, None)] * _HYBRID_CONFIG.bands
    )
    for channel in ("prefix", "bands"):
        assert report["components"][channel]["oversized_keys"] >= 1


def test_shortlist_cutoff_preserves_numeric_adjustments(con):
    query = "10ZOWNINGSTREET"
    same_number = "10ZOWINGROAD"
    different_number = "11ZOWNINGSTR"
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


def test_missing_postcode_units_expand_only_new_properties(con, tmp_path):
    canonical = con.sql("""
        SELECT *, string_split(address, ' ') AS clean_full_address_tokens
        FROM (VALUES
            (11, 101, 'FLAT A 23 SAMPLE ROAD', 'SAMPLE ROAD', '23', 'FLAT', 'A'),
            (12, 101, '23A SAMPLE ROAD', 'SAMPLE ROAD', '23', 'FLAT', 'A'),
            (13, 101, 'ALIAS HOUSE', NULL, NULL, NULL, NULL),
            (14, 102, 'UNIT A 23 SAMPLE ROAD', 'SAMPLE ROAD', '23', 'BUSINESS_UNIT', 'A'),
            (15, 103, 'FLAT B 23 SAMPLE ROAD', 'SAMPLE ROAD', '23', 'FLAT', 'B'),
            (16, 104, '23 SAMPLE ROAD', 'SAMPLE ROAD', '23', NULL, '23'),
            (17, 105, 'FLAT A 24 SAMPLE ROAD', 'SAMPLE ROAD', '24', 'FLAT', 'A'),
            (18, 106, 'FLAT A 23 OTHER ROAD', 'OTHER ROAD', '23', 'FLAT', 'A')
        ) c(ukam_address_id, unique_id, address, road_1_norm, numeric_token_1,
            sub_premise_role, sub_premise_identifier)
    """)
    source = con.sql("""
        SELECT *, CASE ukam_address_id
            WHEN 7 THEN ['FLAT', 'A', '23', 'SAMPLE', 'ROAD']
            WHEN 8 THEN ['FLAT', 'B', '23', 'SAMPLE', 'ROAD']
            ELSE ['DIFFERENT', 'TEXT'] END AS clean_full_address_tokens,
            'SAMPLE ROAD' AS road_1_norm, '23' AS numeric_token_1
        FROM (VALUES (1, NULL, 'FLAT', 'A'), (2, '  ', 'BUSINESS_UNIT', 'A'),
                     (3, 'ZZ1 1AA', 'FLAT', 'A'), (4, NULL, NULL, '23'),
                     (5, NULL, 'FLAT', 'A'), (6, 'ZZ1', 'FLAT', 'A'),
                     (7, '', 'FLAT', 'A'), (8, NULL, 'FLAT', 'A'))
        s(ukam_address_id, postcode, sub_premise_role, sub_premise_identifier)
    """)
    known = con.sql("""
        SELECT '0' AS match_key, 'c_-__-13' AS join_key_l, 'm_-__-5' AS join_key_r
    """)
    sidecar, _ = _build(con, canonical, tmp_path)
    with ExitStack() as workspace:
        pairs = _hybrid_new_blocked_pairs(
            con, source, canonical, known, sidecar, workspace=workspace
        )
        assert pairs.order("join_key_r, join_key_l").fetchall() == [
            ("99", "c_-__-11", "m_-__-1"),
            ("99", "c_-__-12", "m_-__-1"),
            ("99", "c_-__-13", "m_-__-1"),
            ("99", "c_-__-14", "m_-__-2"),
            # A shared hit expands once. A different text winner keeps its slot.
            ("99", "c_-__-11", "m_-__-7"),
            ("99", "c_-__-12", "m_-__-7"),
            ("99", "c_-__-13", "m_-__-7"),
            ("99", "c_-__-11", "m_-__-8"),
            ("99", "c_-__-12", "m_-__-8"),
            ("99", "c_-__-13", "m_-__-8"),
            ("99", "c_-__-15", "m_-__-8"),
        ]


def test_lookup_shortlist(con, tmp_path):
    canonical = con.sql("""
        SELECT aid AS ukam_address_id, u AS unique_id, tokens AS clean_full_address_tokens
        FROM (VALUES (11, 101, ['10', 'ZOWNING', 'STREET']),
            (12, 101, ['10', 'ZOWNING', 'ST']), (13, 102, ['11', 'ZOWNING', 'STREET']),
            (14, 103, ['114', 'DEMO', 'ROAD'])) v(aid, u, tokens)
    """)
    source = con.sql("""
        SELECT q AS ukam_address_id, [t] AS clean_full_address_tokens
        FROM (VALUES (1, '10ZOWINGSTREET'), (2, '10ZOWINNGSTREET'),
            (3, '114DEMOROAD'), (4, '10ZOWNINGSTREET'), (5, 'ABC'),
            (6, '10ZOWXINGSTREET'), (100, NULL), (101, '')) v(q, t)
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
    # The prefix lookup cap discards whole posting lists.
    prefix_only = replace(sidecar, bands=None)
    capped = replace(prefix_only.config, prefix_cap=0)
    assert pairs(canonical, replace(prefix_only, config=capped)) == []

    # A packed High list with 49 properties disappears for Medium, not truncated.
    bands = con.sql(f"""
        SELECT list_prepend(101, range(1000, 1048)::INTEGER[]) AS ids,
            list(unnest_key) AS ks
        FROM ({sidecar.bands.sql_query()}), unnest(ks) AS k(unnest_key)
    """)
    bands_only = replace(sidecar, prefix=None, bands=bands)
    assert ("99", "c_-__-11", "m_-__-1") in pairs(canonical, bands_only)
    assert (
        pairs(
            canonical,
            replace(bands_only, config=replace(bands_only.config, band_cap=48)),
        )
        == []
    )
    assert not con.sql(
        "FROM duckdb_tables() WHERE starts_with(table_name, '__ukam_hybrid_')"
    ).fetchall()


_CANONICAL = """
    SELECT * FROM (VALUES ('A', 'WEXAMPLEHOUSE', 'SW1A 1AA'),
        ('B', '114 DEMO ROAD', 'SW1A 2AA')) v(unique_id, address_concat, postcode)
"""
_SOURCE = """
    SELECT * FROM (VALUES ('Q', 'WEXAMLEHOUSEX', NULL::VARCHAR, 'A'),
        ('R', '114 DEMO ROAD', 'SW1A 2AA', 'B'))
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
    assert set(block["components"]) == {"dictionary", "prefix", "bands"}
    prefix_cap = block["components"]["prefix"]["policy"]["cap"]
    assert prefix_cap == (96 if preparation_mode == "high" else 24)
    bands = block["components"]["bands"]["policy"]["bands"]
    assert bands == (4 if preparation_mode == "high" else 3)
    assert block["components"]["bands"]["policy"]["cap"] == (
        96 if preparation_mode == "high" else 48
    )
    assert all(
        (folder / name).is_file()
        for name in _manifest(folder)["files"]
        if name.startswith("ukam_hybrid/")
    )
    band_calls = []
    manifest_reads = []
    read_text = Path.read_text

    def record_band_keys(source, priorities, *, query, config):
        if query:
            band_calls.append(config.bands)
        return _band_keys_sql(source, priorities, query=query, config=config)

    def record_manifest_read(path, *args, **kwargs):
        if path == folder / "ukam_manifest.json":
            manifest_reads.append(path)
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(hybrid_blocking, "_band_keys_sql", record_band_keys)
    monkeypatch.setattr(Path, "read_text", record_manifest_read)
    for run_mode in ("medium", "high"):
        band_calls.clear()
        manifest_reads.clear()
        stage = SplinkStage(retain_intermediate_calculation_columns=True)
        stage._predict_threshold_match_weight = -100
        if preparation_mode == "medium" and run_mode == "high":
            with pytest.raises(ValueError, match="preparation_mode='high'"):
                _run(con, folder, stage, run_mode=run_mode)
            continue
        with _run(con, folder, stage, run_mode=run_mode) as result:
            assert result.matches().count("*").fetchall() == [(2,)]
            assert con.table(stage.predictions_table).filter(
                "unique_id_l = 'A' AND unique_id_r = 'Q' AND match_key = '99'"
            ).count("*").fetchall() == [(1,)]
        # A High folder serves Medium by probing only its first three bands.
        assert set(band_calls) == {3 if run_mode == "medium" else 4}
        assert len(manifest_reads) == 1
        assert stage._hybrid_sidecar is None


def test_low_and_restricted_paths_skip_hybrid(con, prepared, tmp_path, monkeypatch):
    from uk_address_matcher.linking_model.matching.stages import splink

    def unexpected_retrieval(*args, **kwargs):
        pytest.fail("Hybrid retrieval should not run")

    monkeypatch.setattr(splink, "_hybrid_new_blocked_pairs", unexpected_retrieval)
    low = tmp_path / "low"
    prepare_canonical_folder(
        con.sql(_CANONICAL), low, con=con, preparation_mode="low", show_progress="off"
    )
    assert _manifest(low)["hybrid"] is None
    assert not (low / "ukam_hybrid").exists()
    legacy = _manifest(low)
    legacy["preparation_options"]["feature_profile_version"] = 1
    (low / "ukam_manifest.json").write_text(json.dumps(legacy))
    for folder in (low, prepared):
        stage = SplinkStage()
        with _run(con, folder, stage, run_mode="low"):
            pass
    with pytest.raises(ValueError, match="prepare_canonical_folder"):
        _run(con, low, SplinkStage(), run_mode="medium")

    monkeypatch.setattr(SplinkStage, "_include_outside_postcode_block", False)
    monkeypatch.setattr(SplinkStage, "_include_full_postcode_block", True)
    stage = SplinkStage()
    with _run(con, prepared, stage):
        pass


def test_hybrid_loader_rejects_missing_or_incompatible_components(con, prepared):
    path = prepared / "ukam_manifest.json"
    manifest = _manifest(prepared)
    _load_hybrid_sidecar(prepared, con, manifest=manifest)
    block = manifest["hybrid"]
    directory = prepared / block["directory"]
    bands = sorted(directory.glob("bands-*.parquet"))[0]
    moved = bands.with_suffix(".saved")
    bands.rename(moved)
    with pytest.raises(ValueError, match="preparation_mode='high', overwrite=True"):
        _load_hybrid_sidecar(prepared, con, manifest=manifest)
    moved.rename(bands)
    fingerprint = [*block["hash_fingerprint"][:-1], "stale"]
    for change in (
        {"hash_fingerprint": fingerprint},
        {"policy_id": "ukam_hybrid_v0"},
        {"aliases": block["aliases"] + 1},
        {"snapshot_sha256": {"ukam_canonical_addresses.parquet": "wrong"}},
        {"components": block["components"] | {"prefix": {"policy": {}}}},
        {
            "components": block["components"]
            | {
                "bands": block["components"]["bands"]
                | {"policy": block["components"]["bands"]["policy"] | {"cap": 48}}
            }
        },
    ):
        with pytest.raises(ValueError, match="prepare_canonical_folder"):
            _load_hybrid_sidecar(
                prepared, con, manifest=manifest | {"hybrid": block | change}
            )
    path.write_text(json.dumps(manifest | {"hybrid": None}))
    with pytest.raises(ValueError, match="are missing"):
        _run(con, prepared, SplinkStage())


def test_remote_overwrite_reuses_sidecar_paths(con, tmp_path, monkeypatch):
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
    monkeypatch.setattr(hybrid_blocking, "is_remote_folder_reference", is_remote)
    monkeypatch.setattr(hybrid_blocking, "join_remote_path", join)
    local = tmp_path / "local"
    canonical = con.sql(_CANONICAL)
    prepare_canonical_folder(
        canonical, local, con=con, preparation_mode="high", show_progress="off"
    )
    expected = _load_hybrid_sidecar(local, con, manifest=_manifest(local))
    with monkeypatch.context() as patches:
        patches.setattr(
            hybrid_blocking,
            "_build_hybrid_index",
            partial(_build_hybrid_index, shard_size=1),
        )
        prepare_canonical_folder(
            canonical, str(remote), con=con, preparation_mode="high", show_progress="off"
        )
    manifest = _manifest(remote)
    assert manifest["hybrid"]["build"]["shards"] == 2
    loaded = _load_hybrid_sidecar(str(remote), con, manifest=manifest)
    assert _same_rows(con, _postings(con, loaded), _postings(con, expected))
    prepare_canonical_folder(
        canonical,
        str(remote),
        con=con,
        preparation_mode="high",
        overwrite=True,
        show_progress="off",
    )
    assert {
        p.relative_to(remote).as_posix()
        for p in (remote / "ukam_hybrid").rglob("*.parquet")
    } == {
        "ukam_hybrid/dictionary.parquet",
        "ukam_hybrid/prefix.parquet",
        "ukam_hybrid/bands.parquet",
    }
    loaded = _load_hybrid_sidecar(str(remote), con, manifest=_manifest(remote))
    assert _same_rows(con, loaded.grams, expected.grams)
    assert _same_rows(con, _postings(con, loaded), _postings(con, expected))
