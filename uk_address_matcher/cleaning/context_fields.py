from __future__ import annotations

from uk_address_matcher.cleaning.address_vocabulary import _ADDRESS_VOCABULARY as vocab


def _context_parts_sql(side: str) -> str:
    """Extract numbers, premise roles and the first distinctive words."""
    exclude = vocab.alternation(
        ["generic_premise_words", "road_suffixes", "protected_endings", "premise_roles"]
    )
    role = vocab.normalise_role_sql("word")
    return f"""
        regexp_extract_all(upper({side}_text), '[0-9]+[A-Z]?') AS {side}_numbers,
        coalesce({side}_numbers[1], '') AS {side}_number,
        regexp_extract_all(upper({side}_text), '[A-Z]+') AS {side}_tokens,
        list_sort(list_distinct(list_transform({side}_tokens, lambda word: {role})))
            AS {side}_roles,
        list_filter({side}_tokens, lambda word: len(word) >= 2
            AND NOT regexp_full_match(word, '{exclude}'))[:6] AS {side}_names
    """


def _initial_agreement_sql() -> str:
    """Prefer an exact match elsewhere over a one-edit match at the start."""
    return """
        coalesce(source_names[1] = candidate_names[1] OR (
            least(len(source_names[1]), len(candidate_names[1])) >= 5
            AND abs(len(source_names[1]) - len(candidate_names[1])) <= 1
            AND NOT list_contains(source_names, candidate_names[1])
            AND NOT list_contains(candidate_names, source_names[1])
            AND damerau_levenshtein(source_names[1], candidate_names[1]) = 1
        ), false)
    """
