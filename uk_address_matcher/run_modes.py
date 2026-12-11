"""Feature profiles shared by canonical preparation and matching."""

from dataclasses import dataclass
from typing import Literal

RunMode = Literal["low", "medium", "high"]
_PROFILE_VERSION = 1
_STANDARD_POSTING_CAP = 20
_STANDARD_MINHASH_BANDS = 4
_STANDARD_MINHASH_CANDIDATES = 2


@dataclass(frozen=True)
class _RunProfile:
    mode: RunMode
    postcode_features: bool
    adjacent_distinguishing: bool
    skipped_ngrams: bool
    posting_cap: int
    minhash_bands: int
    minhash_candidates: int
    minhash_matching: bool = False

    @property
    def manifest(self) -> dict[str, str | int | bool]:
        return {
            "preparation_mode": self.mode,
            "feature_profile_version": _PROFILE_VERSION,
        }


_PROFILES = {
    "low": _RunProfile(
        mode="low",
        postcode_features=False,
        adjacent_distinguishing=False,
        skipped_ngrams=False,
        posting_cap=_STANDARD_POSTING_CAP,
        minhash_bands=0,
        minhash_candidates=0,
    ),
    "medium": _RunProfile(
        mode="medium",
        postcode_features=True,
        adjacent_distinguishing=True,
        skipped_ngrams=True,
        posting_cap=_STANDARD_POSTING_CAP,
        minhash_bands=_STANDARD_MINHASH_BANDS,
        minhash_candidates=_STANDARD_MINHASH_CANDIDATES,
    ),
    "high": _RunProfile(
        mode="high",
        postcode_features=True,
        adjacent_distinguishing=True,
        skipped_ngrams=True,
        posting_cap=30,
        minhash_bands=6,
        minhash_candidates=3,
        minhash_matching=True,
    ),
}


def _run_profile(mode: object) -> _RunProfile:
    if not isinstance(mode, str) or mode not in _PROFILES:
        raise ValueError("Run mode must be 'low', 'medium', or 'high'.")
    return _PROFILES[mode]


def _validate_preparation_mode(profile: _RunProfile, options: dict[str, object]) -> None:
    if "preparation_mode" in options:
        if options.get("feature_profile_version") != _PROFILE_VERSION:
            raise ValueError(
                "Unsupported preparation profile version; rebuild the folder."
            )
        prepared = options["preparation_mode"]
    else:
        prepared = "medium"
    allowed_modes = tuple(_PROFILES)
    if prepared not in allowed_modes:
        raise ValueError(f"Unknown preparation mode {prepared!r}; rebuild the folder.")
    if allowed_modes.index(profile.mode) > allowed_modes.index(prepared):
        raise ValueError(
            f"Cannot run in {profile.mode!r} mode with data prepared in {prepared!r} "
            f"mode. Re-run prepare_canonical_folder(preparation_mode={profile.mode!r}) "
            "or choose a cheaper run mode."
        )
