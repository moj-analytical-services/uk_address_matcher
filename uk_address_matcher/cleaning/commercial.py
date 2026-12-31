"""Address features shared by commercial premise comparisons."""

from __future__ import annotations

from importlib.resources import files
from typing import TYPE_CHECKING

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab

if TYPE_CHECKING:
    import duckdb


def _rates_sql(name: str) -> str:
    return (
        files("uk_address_matcher")
        .joinpath("data", "business_rates", f"{name}.sql")
        .read_text(encoding="utf-8")
    )


def _commercial_reference(
    reference: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    """A PP alias excludes the entire property, including other classifications."""
    return (
        reference.filter("unique_id IS NOT NULL")
        .project("""
            * REPLACE (upper(trim(classificationcode)) AS classificationcode),
            bool_or(upper(trim(classificationcode)) LIKE 'PP%')
                OVER (PARTITION BY unique_id) AS has_parent_tag
        """)
        .filter("NOT coalesce(has_parent_tag, false)")
        .project("* EXCLUDE (has_parent_tag)")
    )


def _expanded_levels_sql(expr: str, *, require_floor: bool) -> str:
    for alias, word in vocab.commercial_floor_aliases:
        suffix = r" (FLRS?|FLOORS?)" if require_floor else ""
        replacement = f"{word} FLOOR" if require_floor else word
        expr = rf"regexp_replace({expr}, '\b{alias}{suffix}\b', '{replacement}', 'g')"
    return expr


def _expand_rates_inputs(
    con: duckdb.DuckDBPyConnection, inputs: duckdb.DuckDBPyRelation
) -> duckdb.DuckDBPyRelation:
    """Keep the original text alongside a second form for short-address retrieval."""
    query = _rates_sql("expand").format(
        head=_expanded_levels_sql("head", require_floor=False)
    )
    return con.sql(f"WITH source_rows AS ({inputs.sql_query()}) SELECT * FROM ({query})")


def _commercial_features_sql() -> str:
    weak = vocab.alternation(
        [
            "generic_premise_words",
            "road_suffixes",
            "weak_site_words",
            "business_sub_premises",
            "floor_prefixes",
            "commercial_weak_words",
            "commercial_positions",
            "depth_positions",
            "lateral_positions",
        ]
    )
    return _rates_sql("features").format(
        weak=weak,
        roads=vocab.alternation("road_suffixes"),
        roles=vocab.alternation("property_roles"),
        floors=vocab.alternation("floor_prefixes"),
        expand_floors=_expanded_levels_sql("phrase", require_floor=True),
        sides=vocab.alternation("commercial_positions"),
        positions=vocab.alternation(["depth_positions", "lateral_positions"]),
        units=vocab.alternation("commercial_unit_markers"),
    )


def _rates_features() -> str:
    return _rates_sql("inputs").format(
        units=vocab.alternation("commercial_unit_markers"),
        floors=vocab.alternation("floor_prefixes"),
    )


def _sparse_premises_sql() -> str:
    """Identify floor descriptions without a name and units without a site."""
    return _rates_sql("sparse_premises").format(
        markers=vocab.alternation("floor_markers"),
        descriptors=vocab.alternation(
            [
                "floor_prefixes",
                "floor_markers",
                "floor_descriptors",
                "commercial_positions",
                "depth_positions",
                "lateral_positions",
            ]
        ),
    )


def _numbered_sites_sql() -> str:
    return _rates_sql("numbered_sites").format(
        sites=vocab.alternation("commercial_sites")
    )
