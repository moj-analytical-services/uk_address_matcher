from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class _AddressVocabulary:
    road_suffixes: tuple[str, ...] = tuple(
        "AVENUE CLOSE COURT CRESCENT DRIVE GARDENS GREEN GROVE HILL LANE MEWS "
        "PARADE PLACE ROAD ROW SQUARE STREET TERRACE VIEW WALK WAY WYND".split()
    )
    generic_premise_words: tuple[str, ...] = tuple(
        "A AN AND AT BUILDING COTTAGE GREAT HIGH HOUSE LITTLE MAIN NEW OF OLD "
        "PROPERTY THE TO UNIT VIA".split()
    )
    weak_site_words: tuple[str, ...] = ("FARM", "WOOD", "END", "SIDE", "HALL")
    semantic_type_words: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("EDUCATION", ("SCHOOL", "PRESCHOOL", "NURSERY")),
        ("HEALTHCARE", ("HOSPITAL",)),
        ("WORSHIP", ("CHURCH", "CHAPEL", "MOSQUE", "SYNAGOGUE", "TEMPLE")),
    )
    farm_secondary_roles: tuple[str, ...] = ("COTTAGE", "BARN", "HOUSE", "BUNGALOW")
    annexe_forms: tuple[str, ...] = ("ANNEXE", "ANNEX")
    # Descriptors that identify a separate property at an address. MAISONETTE is
    # excluded because councils use it where the gazetteer records a flat.
    property_roles: tuple[str, ...] = (
        "ANNEXE",
        "BUNGALOW",
        "COTTAGE",
        "STUDIO",
        "LODGE",
        "CARAVAN",
        "GARAGE",
        "CHALET",
    )
    flat_forms: tuple[str, ...] = ("FLAT", "FFLAT")
    protected_endings: tuple[str, ...] = tuple(
        "UNIT APARTMENT BASEMENT GROUND UPPER LOWER REAR FRONT FLOOR ROOM COTTAGE "
        "COTTAGES HOUSE STEADING BARN FARM LODGE GARAGE BUNGALOW BUNGALOWS BUILDING "
        "CHALET CARAVAN FARMHOUSE WORKSHOP SHOP OFFICE APARTMENTS MAISONETTE".split()
    )
    residential_sub_premises: tuple[str, ...] = ("APARTMENT", "MAISONETTE", "PENTHOUSE")
    business_sub_premises: tuple[str, ...] = (
        "UNIT",
        "SUITE",
        "OFFICE",
        "WORKSHOP",
        "WAREHOUSE",
        "STUDIO",
    )
    floor_prefixes: tuple[str, ...] = (
        "BASEMENT",
        "GROUND",
        "FIRST",
        "SECOND",
        "THIRD",
        "FOURTH",
        "FIFTH",
    )
    lateral_positions: tuple[str, ...] = ("LEFT", "RIGHT")
    depth_positions: tuple[str, ...] = ("FRONT", "REAR")
    centre_forms: tuple[str, ...] = ("CENTRE", "CENTER")
    upper_floor_aliases: tuple[str, ...] = ("FIRST", "SECOND", "THIRD", "TOP")
    ground_floor_aliases: tuple[str, ...] = ("GARDEN", "GROUND")
    weak_relation_targets: tuple[str, ...] = (
        "LAND",
        "PLOT",
        "SITE",
        "GARAGE",
        "YARD",
        "FIELD",
        "BUILDING",
        "FLAT",
        "BUNGALOW",
        "MOBILE HOME",
        "CARAVAN",
        "NEW DWELLING",
    )
    plural_roles: tuple[str, ...] = ("STEADING", "CABIN", "CHALET", "CARAVAN", "STUDIO")
    opposing_directions: tuple[tuple[str, str], ...] = (
        ("NORTH", "SOUTH"),
        ("EAST", "WEST"),
        ("UPPER", "LOWER"),
        ("HIGHER", "LOWER"),
    )
    relation_markers: tuple[str, ...] = (
        "ADJACENT TO",
        "OPPOSITE TO",
        "REAR OFF",
        "REAR OF",
        "ADJ TO",
        "NEXT TO",
        "R O",
        "RO",
        "ADJACENT",
        "OPPOSITE",
        "BEHIND",
        "REAR",
        "ADJ",
        "OPP",
    )

    def words(self, families: str | Sequence[str]) -> tuple[str, ...]:
        """Combine named word families in order, retaining the first occurrence."""
        names = (families,) if isinstance(families, str) else families
        words: dict[str, None] = {}
        for name in names:
            family = getattr(self, name, None)
            if not isinstance(family, tuple) or not all(
                isinstance(word, str) for word in family
            ):
                raise ValueError(f"Unknown address word family: {name!r}")
            words.update(dict.fromkeys(family))
        return tuple(words)

    def join(self, families: str | Sequence[str], *, separator: str) -> str:
        return separator.join(self.words(families))

    def alternation(self, families: str | Sequence[str]) -> str:
        return "|".join(
            re.escape(word).replace(r"\ ", " ") for word in self.words(families)
        )

    def sql_values(self, families: str | Sequence[str]) -> str:
        return self._sql_values(self.words(families))

    @staticmethod
    def _sql_values(words: tuple[str, ...]) -> str:
        return ", ".join("'" + word.replace("'", "''") + "'" for word in words)

    @property
    def directions(self) -> tuple[str, ...]:
        return tuple(
            dict.fromkeys(word for pair in self.opposing_directions for word in pair)
        )

    @property
    def premise_role_forms(self) -> tuple[tuple[str, ...], ...]:
        return (
            self.annexe_forms,
            self.flat_forms,
            *((role, f"{role}S") for role in self.plural_roles),
        )

    @property
    def premise_roles(self) -> tuple[str, ...]:
        return tuple(word for group in self.premise_role_forms for word in group)

    @property
    def depth_evidence(self) -> tuple[str, ...]:
        return (*self.depth_positions, self.centre_forms[0])

    @property
    def rerank_position_words(self) -> tuple[str, ...]:
        return (*self.lateral_positions, self.centre_forms[0], self.depth_positions[0])

    def normalise_role_sql(self, word: str) -> str:
        cases = " ".join(
            f"WHEN '{form}' THEN '{forms[0]}'"
            for forms in self.premise_role_forms
            for form in forms
        )
        return f"CASE {word} {cases} WHEN 'COTTAGE' THEN 'COTTAGE' END"

    def semantic_types_sql(self, tokens: str) -> str:
        cases = " ".join(
            f"WHEN word IN ({self._sql_values(words)}) THEN '{category}'"
            for category, words in self.semantic_type_words
        )
        return f"""
            list_distinct(list_transform({tokens}, lambda word, i:
                CASE WHEN {tokens}[i + 1] IN ({self.sql_values("road_suffixes")})
                    THEN NULL {cases} END))
        """

    def opposite_direction_sql(self, word: str) -> str:
        opposites: dict[str, list[str]] = {}
        for first, second in self.opposing_directions:
            opposites.setdefault(first, []).append(second)
            opposites.setdefault(second, []).append(first)
        cases = " ".join(
            f"WHEN '{direction}' THEN [{self._sql_values(tuple(values))}]"
            for direction, values in opposites.items()
        )
        return f"CASE {word} {cases} END"


_ADDRESS_VOCABULARY = _AddressVocabulary()

_FLOOR_TOKEN_ALIASES_SQL = f"""
    CASE
        WHEN token IN ({_ADDRESS_VOCABULARY.sql_values("upper_floor_aliases")})
            THEN ['UPPERFLOOR', 'LEVEL']
        WHEN token IN ({_ADDRESS_VOCABULARY.sql_values("ground_floor_aliases")})
            THEN ['GROUNDFLOOR', 'LEVEL']
        WHEN token = 'BASEMENT' THEN ['LEVEL']
        ELSE [token]
    END
"""
