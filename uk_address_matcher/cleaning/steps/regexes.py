from typing import Callable, List

_DISTRICT = r"\d[A-Z\d]?"
_OUTWARD = rf"[A-Z]{{1,2}}{_DISTRICT}"
_INWARD = r"\d[A-Z]{2}"

# Free text needs a stricter area code than a supplied postcode column.
POSTCODE_IN_ADDRESS = rf"\b(?:GIR ?0AA|[A-Z][A-HJ-Y]?{_DISTRICT} ?{_INWARD})\b"
POSTCODE_PARTS = rf"^({_OUTWARD}|GIR)\s*({_INWARD})$"


def has_full_postcode(column: str) -> str:
    """Require a complete, normalised postcode for local comparisons."""
    return f"regexp_full_match(coalesce({column}, ''), 'GIR 0AA|{_OUTWARD} {_INWARD}')"


def remove_commas_periods(input: str):
    return f"regexp_replace({input}, '[,.]', ' ', 'g')"


def remove_brackets(input: str):
    return f"regexp_replace({input}, '[][()]', ' ', 'g')"


def expand_ground_floor_shorthand(input: str):
    leading_pattern = r"^(\s*)(G/F|GFL)(\s|,|$)"
    after_flat_pattern = r"(\bFLAT\s+)(G/F|GFL)(\s|,|$)"
    leading = rf"regexp_replace({input}, '{leading_pattern}', '\1GROUND FLOOR\3', 'g')"
    after_flat = (
        rf"regexp_replace({leading}, '{after_flat_pattern}', "
        r"'\1GROUND FLOOR\3', 'g')"
    )
    return rf"regexp_replace({after_flat}, '\(GFL\)', 'GROUND FLOOR', 'g')"


def normalise_spelled_flat_numbers(input: str):
    building_number = r"(?:AT\s+)?\d{1,5}[A-Z]?(?:-\d{1,5}[A-Z]?)?"
    one_pattern = rf"\b(F?FLAT|APARTMENT)\s+ONE\s+({building_number})\b"
    two_pattern = rf"\b(F?FLAT|APARTMENT)\s+TWO\s+({building_number})\b"
    one = rf"regexp_replace({input}, '{one_pattern}', '\1 1 \2', 'g')"
    return rf"regexp_replace({one}, '{two_pattern}', '\1 2 \2', 'g')"


def remove_apostrophes(input: str):
    return f"regexp_replace({input}, e'\\'', '', 'g')"


def remove_curly_apostrophes(input: str):
    return f"regexp_replace({input}, chr(8217), '', 'g')"


def replace_non_numeric_adjacent_underscores(input: str):
    return f"regexp_replace({input}, '(^|[^0-9])_([^0-9]|$)', '\\1 \\2', 'g')"


def remove_multiple_spaces(input: str):
    return f"regexp_replace({input}, '\\s+', ' ', 'g')"


def replace_en_dash_with_space(input: str):
    return f"regexp_replace({input}, chr(8211), ' ', 'g')"


def replace_non_breaking_space_with_space(input: str):
    return f"regexp_replace({input}, chr(160), ' ', 'g')"


def strip_latin_accents(input: str):
    return f"strip_accents({input})"


def merge_split_flat_number(input: str):
    """Merge zero-padded split flat numbers such as ``FLAT 3 02 AT``."""
    pattern = r"\b(F?FLAT)\s+(\d{1,2})\s+(0\d{1,3})\s+(AT\b)"
    return f"regexp_replace({input}, '{pattern}', '\\1 \\2\\3 \\4', 'g')"


def split_subpremise_descriptor_number(input: str):
    descriptors = (
        r"F?FLAT|APARTMENT|NO|NUMBER|MAISONETTE|PENTHOUSE|UNIT|SUITE|OFFICE|"
        r"WORKSHOP|WAREHOUSE|STUDIO|ROOMS?"
    )
    pattern = rf"\b({descriptors})(\d+[A-Z]?)\b"
    return f"regexp_replace({input}, '{pattern}', '\\1 \\2', 'g')"


def standarise_num_dash_num(input: str):
    """
    Standardize numeric ranges using dashes or common worded separators.

    Examples:
        '23A - 24' -> '23A-24'
        '23 TO 24' -> '23-24'
        '23 THROUGH 24B' -> '23-24B'
        '230-234' -> '230-234'
        '1 - 123' -> '1-123'
        'WELLS-NEXT-THE-SEA' -> 'WELLS-NEXT-THE-SEA' (unchanged)

    Args:
        input (str): The input string to process.

    Returns:
        str: The standardized string with numeric ranges formatted correctly.
    """
    regex_pattern = (
        r"\b(\d{1,5}[A-Za-z]?)"  # Match a number with an optional single letter
        r"(?:\s*-\s*|(?i:\s*(?:UP\s*)?(?:TO|THRU|THROUGH)\s*))"
        r"(\d{1,5}[A-Za-z]?)\b"
    )
    return f"regexp_replace({input}, '{regex_pattern}', '\\1-\\2', 'g')"


# TODO(ThomasHepworth): Do we want this?
# For Scottish flats we actually want to keep the slash.
def replace_fwd_slash_with_dash(input: str):
    # Sometimes we see Unit 5/6 as opposed to unit 5-6
    return f"regexp_replace({input}, '/', '-', 'g')"


def split_letter_dash_letter(input: str):
    pattern = r"([A-Z])-([A-Z])"
    replacement = r"\1 \2"
    first_pass = f"regexp_replace({input}, '{pattern}', '{replacement}', 'g')"
    return f"regexp_replace({first_pass}, '{pattern}', '{replacement}', 'g')"


def remove_repeated_tokens(input: str):
    """Collapse adjacent duplicate tokens of at least four characters."""
    tokens = f"string_split({input}, ' ')"
    previous_tokens = (
        "list_concat("
        f"list_value(chr(32))::VARCHAR[], list_slice({tokens}, 1, len({tokens}) - 1)"
        ")"
    )
    token_pairs = f"list_zip({tokens}, {previous_tokens})"
    unique_token_pairs = (
        f"list_filter({token_pairs}, lambda pair: len(pair[1]) < 4 OR pair[1] <> pair[2])"
    )
    return f"""
    CASE
        WHEN {input} IS NULL THEN NULL
        ELSE array_to_string(
            list_transform({unique_token_pairs}, lambda pair: pair[1]),
            ' '
        )
    END
    """


def trim(input: str):
    return f"trim({input})"


def standarise_num_letter(input: str):
    """
    Matches a number (1 to 4 digits) followed by any punctuation or space,
    followed by a single letter (A-Z or a-z) and a space, and replaces it with
    the number followed directly by the letter and the space.

    Examples:
        123-A -> 123A
        456 B -> 456B
        78.C -> 78C
        90/ d -> 90d
        1234 - E -> 1234E

    Args:
        input (str): The input string to standardize.

    Returns:
        str: The standardized string.
    """
    regex_pattern = (
        r"(\d{1,4})"  # Matches a number with 1 to 4 digits
        r"[[:punct:]\s]"  # Matches any punctuation or space
        r"([A-Za-z])"  # Matches a single letter (A-Z or a-z)
        r"\s"  # Matches a space
    )
    return f"regexp_replace({input}, '{regex_pattern}', '\\1\\2 ', 'g')"


def join_room_identifier_suffix(input: str):
    pattern = r"\b(ROOMS?\s+[A-Z]?\d{1,5})\s+([A-Z])\b"
    return f"regexp_replace({input}, '{pattern}', '\\1\\2', 'g')"


def move_flat_block_letter_before_number(input: str):
    """Canonicalise a separated block letter before generic number-letter merging."""
    regex_pattern = r"\b(F?FLAT)\s+(\d{1,4})\s+([A-Za-z])\s+BLOCK\b"
    return f"regexp_replace({input}, '{regex_pattern}', 'BLOCK \\3 \\1 \\2', 'g')"


def separate_letter_num(input: str):
    """Separate single-letter prefixes from numeric identifiers."""
    regex_pattern = (
        r"\b"  # Word boundary
        r"([A-Za-z])"  # Matches a single letter (A-Z or a-z)
        r"\s*"  # Matches zero or more whitespace characters
        r"(\d+)"  # Matches one or more digits
        r"\b"  # Word boundary
    )
    return f"regexp_replace({input}, '{regex_pattern}', '\\1 \\2', 'g')"


def move_flat_to_front(input: str):
    """
    Move reference to a 'flat + number' to the front of the string address string,
    irrespective of where it exists in the string.

    Examples:
        'MY HOUSE FLAT 1A TOWN CITY' -> 'FLAT 1A MY HOUSE TOWN CITY'
        '123 MAIN STREET FLAT 2B' -> 'FLAT 2B 123 MAIN STREET'

    Args:
        input (str): The input string to process.

    Returns:
        str: The string with 'flat + number' moved to the front.
    """
    regex_pattern = (
        r"\b"  # Word boundary
        r"(FLAT \d+[A-Z]?)"  # Matches 'FLAT ' followed by a number and optional letter
        r"\s+"  # Matches one or more whitespace characters
        r"(.*)"  # Matches the rest of the string
    )
    return f"regexp_replace({input}, '{regex_pattern}', '\\1 \\2', 'g')"


def construct_nested_call(col_name: str, fns: List[Callable]) -> str:
    input_str = col_name
    for f in fns:
        input_str = f(input_str)
    return input_str
