"""Rebuild logical token views from compact canonical storage."""

from __future__ import annotations

from duckdb import DuckDBPyConnection, DuckDBPyRelation

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab
from uk_address_matcher.cleaning.steps.token_parsing import (
    _DISTINGUISHING_MARKER_VALUES,
)

ADDRESS_WITHOUT_NUMERIC_REGEX_PATTERN = (
    r"\b"
    r"(\d{1,5}-\d{1,5}|[A-Za-z]?\d{1,5}[A-Za-z]?)"
    r"\b"
)


def create_address_without_numeric(expr: str) -> str:
    """Strip numbers and use NULL for empty strings that jaccard rejects."""
    return (
        "nullif(trim(regexp_replace(regexp_replace("  # remove numbers and tidy spaces
        f"{expr}, '{ADDRESS_WITHOUT_NUMERIC_REGEX_PATTERN}', '', 'g'), "
        "'\\s+', ' ', 'g')), '')"
    )


def _with_flat_comparison_text(
    con: DuckDBPyConnection, source: DuckDBPyRelation, aliases: DuckDBPyRelation
) -> DuckDBPyRelation:
    """Use the supported flat spelling only for Splink's numberless text."""
    if "ukam_non_numeric_text" in source.columns:
        return source
    text = create_address_without_numeric("coalesce(a.flat_text, s.clean_full_address)")
    return con.sql(f"""
        SELECT s.*, {text} AS ukam_non_numeric_text
        FROM ({source.sql_query()}) s
        LEFT JOIN ({aliases.sql_query()}) a USING (ukam_address_id)
    """)


def _with_comparison_text(relation: DuckDBPyRelation) -> DuckDBPyRelation:
    """Derive text comparisons once per address before Splink pairs rows."""
    fields = [
        vocab.semantic_types_sql("clean_full_address_tokens")
        + " AS address_semantic_types"
    ]
    if "ukam_numeric_shape" not in relation.columns:
        fields.append(
            "regexp_replace(regexp_replace(clean_full_address, '[0-9]+', '#', 'g'), "
            "'[^A-Z#]+', ' ', 'g') AS ukam_numeric_shape"
        )
    if "ukam_non_numeric_text" not in relation.columns:
        fields.append(
            create_address_without_numeric("clean_full_address")
            + " AS ukam_non_numeric_text"
        )
    return relation.project("*, " + ", ".join(fields))


# TODO(ThomasHepworth): remove these views when we release v2.0.0 with a warning to users
def _clean_full_address_tokens_expression(
    address_column: str = "clean_full_address",
    token_column: str = "clean_full_address_tokens",
) -> str:
    return f"string_split({address_column}, ' ')::VARCHAR[] AS {token_column}"


def _clean_full_address_expression(
    token_column: str = "clean_full_address_tokens",
    address_column: str = "clean_full_address",
) -> str:
    return f"array_to_string({token_column}, ' ') AS {address_column}"


def _ensure_clean_full_address_views(
    relation: DuckDBPyRelation,
) -> DuckDBPyRelation:
    """Ensure the cleaned address string and token array are both available."""
    columns = set(relation.columns)
    has_address = "clean_full_address" in columns
    has_tokens = "clean_full_address_tokens" in columns
    if not has_address and not has_tokens:
        return relation

    if not has_address:
        relation = relation.select(f"*, {_clean_full_address_expression()}")
        columns = set(relation.columns)

    if "clean_full_address_tokens" not in columns:
        relation = relation.select(f"*, {_clean_full_address_tokens_expression()}")

    return relation


def _ensure_sub_premise_views(relation: DuckDBPyRelation) -> DuckDBPyRelation:
    required = {
        "sub_premise_role",
        "sub_premise_identifier",
        "sub_premise_marker_token",
        "flat_positional",
    }
    if not required.issubset(relation.columns):
        return relation
    flat_parts = [
        "CASE WHEN sub_premise_role = 'FLAT' THEN "
        f"nullif(regexp_extract(sub_premise_identifier, '{pattern}', 0), '') "
        f"END AS {column}"
        for column, pattern in (("flat_number", "^[0-9]+"), ("flat_letter", "[A-Z]$"))
        if column not in relation.columns
    ]
    if flat_parts:
        relation = relation.select("*, " + ", ".join(flat_parts))
    business_marker = (
        f"sub_premise_marker_token IN ({vocab.sql_values('business_sub_premises')})"
    )
    business_identifier = (
        "sub_premise_explicit_identifier"
        if "sub_premise_explicit_identifier" in relation.columns
        else "sub_premise_identifier"
    )
    expressions = {
        "business_unit_type": (
            f"CASE WHEN {business_marker} THEN sub_premise_marker_token END"
        ),
        "business_unit_id": (
            f"CASE WHEN {business_marker} THEN {business_identifier} END"
        ),
        "has_business_unit": f"coalesce({business_marker}, false)",
        "has_flat_indicator": (
            "flat_number IS NOT NULL OR flat_letter IS NOT NULL "
            "OR flat_positional IS NOT NULL "
            "OR list_has_any(clean_full_address_tokens, "
            f"[{vocab.sql_values('flat_forms')}])"
        ),
        "flat_identity": (
            "CASE WHEN flat_number IS NOT NULL "
            "OR flat_letter IS NOT NULL OR flat_positional IS NOT NULL "
            "THEN concat_ws('_', coalesce(flat_number, ''), coalesce(flat_letter, ''), "
            "coalesce(flat_positional, '')) END"
        ),
        "flat_floor_prefixes": (
            "list_distinct(regexp_extract_all(regexp_extract("
            "array_to_string(clean_full_address_tokens, ' '), '^[^0-9]*', 0), "
            f"'{vocab.alternation('floor_prefixes')}', 0))"
        ),
    }
    missing = [
        f"{expression} AS {column}"
        for column, expression in expressions.items()
        if column not in relation.columns
    ]
    return relation.select("*, " + ", ".join(missing)) if missing else relation


def _distinguishing_lexical_tokens_expression(
    token_column: str = "distinguishing_adj_start_tokens",
) -> str:
    marker_values = ", ".join(f"'{value}'" for value in _DISTINGUISHING_MARKER_VALUES)
    return f"""
        list_filter(
            {token_column},
            lambda token, position: NOT (
                token IN ({marker_values})
                OR (
                    position > 1
                    AND list_extract({token_column}, position - 1)
                        IN ({marker_values})
                    AND regexp_matches(
                        token,
                        '^[A-Z]?[0-9]{{1,4}}[A-Z]?$|^[A-Z]$'
                    )
                )
            )
        ) AS distinguishing_lexical_tokens
    """


def _distinguishing_token_parts_view_expressions(
    parts_column: str = "distinguishing_token_parts",
) -> dict[str, str]:
    return {
        "distinguishing_adj_start_tokens": (
            f"list_transform({parts_column}, lambda part: part.token) "
            "AS distinguishing_adj_start_tokens"
        ),
        "distinguishing_lexical_tokens": (
            f"list_transform(list_filter({parts_column}, lambda part: part.is_lexical), "
            "lambda part: part.token) AS distinguishing_lexical_tokens"
        ),
    }
