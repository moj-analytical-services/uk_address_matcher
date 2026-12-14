from __future__ import annotations

import json
import logging

import duckdb
import pyarrow
import pytest

from uk_address_matcher import AddressMatcher, ExactMatchStage, SplinkStage
from uk_address_matcher.labelling import _export_labelling_bundle_beta
from uk_address_matcher.labelling.manifest import _splink_configuration


def _relation(con: duckdb.DuckDBPyConnection, records: list[dict[str, str]]):
    return con.from_arrow(pyarrow.Table.from_pylist(records))


def test_labelling_manifest_uses_new_acceptance_names() -> None:
    stage = SplinkStage(
        acceptance_profile="balanced",
        minimum_match_weight=10,
        minimum_distinguishability=1,
        rerank_candidates=False,
    )
    configuration = _splink_configuration(type("Result", (), {"_splink_stage": stage})())

    assert configuration["acceptance_profile"] == "balanced"
    assert configuration["minimum_match_weight"] == 10
    assert configuration["minimum_distinguishability"] == 1
    assert configuration["rerank_candidates"] is False
    assert "numericless_acceptance" not in configuration
    assert "final_match_weight_threshold" not in configuration
    assert "final_distinguishability_threshold" not in configuration


def test_exports_default_bundle_with_deterministic_candidates(
    tmp_path,
    monkeypatch,
    caplog,
):
    con = duckdb.connect(database=":memory:")
    canonical = _relation(
        con,
        [
            {
                "unique_id": "canonical-1",
                "address_concat": "1 Fictional Street",
                "postcode": "AB1 2CD",
            }
        ],
    )
    messy = _relation(
        con,
        [
            {
                "unique_id": "messy-matched",
                "address_concat": "1 Fictional Street",
                "postcode": "AB1 2CD",
            },
            {
                "unique_id": "messy-unmatched",
                "address_concat": "9 Unknown Road",
                "postcode": "ZZ1 1ZZ",
            },
        ],
    )
    result = AddressMatcher(
        canonical_addresses=canonical,
        addresses_to_match=messy,
        con=con,
        stages=[ExactMatchStage()],
    ).match()

    monkeypatch.chdir(tmp_path)
    caplog.set_level(logging.INFO, logger="uk_address_matcher")
    bundle_path = result._export_labelling_bundle_beta()

    assert bundle_path == (tmp_path / "ukam_labelling_bundle").resolve()
    assert (bundle_path / "review_data.parquet").is_file()
    assert (bundle_path / "canonical_data.parquet").is_file()
    assert (bundle_path / "manifest.json").is_file()

    manifest = json.loads((bundle_path / "manifest.json").read_text())
    assert manifest["uk_address_matcher_version"]
    assert "bundle_schema_version" not in manifest
    assert manifest["row_count"] == 2
    assert manifest["matched_row_count"] == 1
    assert manifest["unmatched_row_count"] == 1
    assert manifest["canonical_label_column"] == "ukam_address_id"
    assert manifest["canonical_data_file"] == "canonical_data.parquet"
    assert (
        f"Labelling bundle written to '{bundle_path}' (bundle_id={manifest['bundle_id']})"
    ) in caplog.messages

    with duckdb.connect() as fresh_con:
        rows = fresh_con.execute(
            """
            SELECT
                unique_id,
                messy_address,
                messy_cleaned_address,
                resolved_canonical_address,
                match_stage,
                candidate_count,
                top_candidates
            FROM read_parquet(?)
            ORDER BY unique_id
            """,
            [str(bundle_path / "review_data.parquet")],
        ).fetchall()
        canonical_rows = fresh_con.execute(
            """
            SELECT ukam_address_id, unique_id, clean_full_address, postcode
            FROM read_parquet(?)
            """,
            [str(bundle_path / "canonical_data.parquet")],
        ).fetchall()

    assert rows[0][0] == "messy-matched"
    assert rows[0][1] == "1 Fictional Street"
    assert rows[0][2] == "1 FICTIONAL STREET"
    assert rows[0][3] == "1 FICTIONAL STREET"
    assert rows[0][4] == "exact"
    assert rows[0][5] == 1
    assert rows[0][6][0]["source"] == "exact: full match"
    assert rows[0][6][0]["canonical_address"] == "1 FICTIONAL STREET"
    assert rows[1][0] == "messy-unmatched"
    assert rows[1][4] == "unmatched"
    assert rows[1][5] == 0
    assert rows[1][6] == []
    assert canonical_rows == [("1", "canonical-1", "1 FICTIONAL STREET", "AB1 2CD")]

    chunked_bundle_path = result._export_labelling_bundle_beta(
        tmp_path / "chunked_bundle",
        total_records_to_export=2,
        review_data_chunk_count=2,
    )
    chunked_paths = sorted(chunked_bundle_path.glob("review_data_chunk_*.parquet"))
    assert [path.name for path in chunked_paths] == [
        "review_data_chunk_001.parquet",
        "review_data_chunk_002.parquet",
    ]
    chunked_manifest = json.loads((chunked_bundle_path / "manifest.json").read_text())
    assert "data_file" not in chunked_manifest
    assert chunked_manifest["data_files"] == [path.name for path in chunked_paths]
    assert chunked_manifest["row_count"] == 2
    with duckdb.connect() as chunked_con:
        assert [
            chunked_con.execute(
                "SELECT COUNT(*) FROM read_parquet(?)", [str(path)]
            ).fetchall()[0][0]
            for path in chunked_paths
        ] == [1, 1]

    limited_bundle_path = result._export_labelling_bundle_beta(
        tmp_path / "limited_bundle",
        total_records_to_export=1,
    )
    with duckdb.connect() as limited_con:
        assert limited_con.execute(
            "SELECT unique_id FROM read_parquet(?)",
            [str(limited_bundle_path / "review_data.parquet")],
        ).fetchall() == [("messy-matched",)]

    custom_bundle_path = _export_labelling_bundle_beta(
        result,
        tmp_path / "custom_bundle",
    )
    assert custom_bundle_path == (tmp_path / "custom_bundle").resolve()
    con.close()


def test_exports_reranked_splink_candidates(tmp_path):
    con = duckdb.connect(database=":memory:")
    canonical = _relation(
        con,
        [
            {
                "unique_id": "canonical-1",
                "address_concat": "10 Fictional Street",
                "postcode": "AB1 2CD",
            },
            {
                "unique_id": "canonical-2",
                "address_concat": "11 Fictional Street",
                "postcode": "AB1 2CD",
            },
        ],
    )
    messy = _relation(
        con,
        [
            {
                "unique_id": "messy-1",
                "address_concat": "10 Fictional St",
                "postcode": "AB1 2CD",
            }
        ],
    )

    splink_stage = SplinkStage(
        minimum_match_weight=-50,
        minimum_distinguishability=None,
    )
    splink_stage._predict_threshold_match_weight = -50
    splink_stage._improve_threshold_match_weight = -50
    splink_stage._use_relation_marker_reranker = True
    result = AddressMatcher(
        canonical_addresses=canonical,
        addresses_to_match=messy,
        con=con,
        stages=[
            ExactMatchStage(),
            splink_stage,
        ],
    ).match()

    bundle_path = result._export_labelling_bundle_beta(tmp_path / "splink_bundle")
    manifest = json.loads((bundle_path / "manifest.json").read_text())
    with duckdb.connect() as fresh_con:
        candidate_count, candidates = next(
            iter(
                fresh_con.execute(
                    """
            SELECT candidate_count, top_candidates
            FROM read_parquet(?)
            """,
                    [str(bundle_path / "review_data.parquet")],
                ).fetchall()
            ),
            None,
        )

    assert candidate_count >= len(candidates) > 0
    assert manifest["splink"]["use_relation_marker_reranker"] is True
    first_candidate = candidates[0]
    assert first_candidate["source"] == "splink"
    assert first_candidate["splink_match_weight"] is not None
    assert first_candidate["splink_match_probability"] is not None
    assert first_candidate["match_weight"] is not None
    assert first_candidate["rerank_adjustment"] == pytest.approx(
        first_candidate["match_weight"] - first_candidate["splink_match_weight"]
    )
    con.close()


def test_preserves_labels_with_fixed_default_schema(tmp_path):
    con = duckdb.connect(database=":memory:")
    canonical = _relation(
        con,
        [
            {
                "unique_id": "canonical-duplicate",
                "uprn": "uprn-1",
                "classification": "residential",
                "address_concat": "1 Fictional Street",
                "postcode": "AB1 2CD",
            },
            {
                "unique_id": "canonical-duplicate",
                "uprn": "uprn-2",
                "classification": "residential",
                "address_concat": "2 Fictional Street",
                "postcode": "AB1 2CE",
            },
        ],
    )
    messy = _relation(
        con,
        [
            {
                "unique_id": "messy-1",
                "ukam_label": "canonical-duplicate",
                "local_authority": "Fictionshire",
                "address_concat": "1 Fictional Street",
                "postcode": "AB1 2CD",
            }
        ],
    )
    result = AddressMatcher(
        canonical_addresses=canonical,
        addresses_to_match=messy,
        con=con,
        stages=[ExactMatchStage()],
    ).match()

    bundle_path = result._export_labelling_bundle_beta(tmp_path / "review_bundle")
    with duckdb.connect() as fresh_con:
        row = next(
            iter(
                fresh_con.execute(
                    """
            SELECT ukam_label, has_existing_label, resolved_label_id,
                ukam_label_clean_full_address, ukam_label_postcode, top_candidates
            FROM read_parquet(?)
            """,
                    [str(bundle_path / "review_data.parquet")],
                ).fetchall()
            ),
            None,
        )
        columns = {
            column[0]
            for column in fresh_con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)",
                [str(bundle_path / "review_data.parquet")],
            ).fetchall()
        }

    assert row[:3] == (
        "canonical-duplicate",
        True,
        1,
    )
    assert row[3:5] == ("1 FICTIONAL STREET", "AB1 2CD")
    assert row[5][0]["canonical_id"] == "canonical-duplicate"
    assert row[5][0]["label_id"] == row[2]
    assert "local_authority" not in columns
    assert "bundle_schema_version" not in columns
    assert "rerank_changed_winner" not in columns
    assert not any(column.startswith("top_candidate_") for column in columns)

    with pytest.raises(FileExistsError, match="already exists"):
        result._export_labelling_bundle_beta(bundle_path)
    result._export_labelling_bundle_beta(bundle_path, overwrite=True)
    con.close()
