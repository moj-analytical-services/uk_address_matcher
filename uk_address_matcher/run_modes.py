from dataclasses import dataclass, replace
from typing import Literal

RunMode = Literal["low", "medium", "high"]

_PREPARATION_TIERS = {"low": 0, "medium": 1, "high": 2}
_HYBRID_RETRIEVAL_POLICY = "ukam_hybrid_v1"


@dataclass(frozen=True)
class _RunProfile:
    mode: RunMode
    postcode_features: bool
    adjacent_distinguishing: bool
    skipped_ngrams: bool
    posting_cap: int
    minhash_bands: int
    minhash_candidates: int
    minhash_matching: bool = True
    hybrid_retrieval: bool = True
    hybrid_prefix: bool = False
    hybrid_prefix_cap: int = 96
    hybrid_prefix_letter_edits: bool = True
    # Prepared indexes keep the largest lookup cap; lookups apply the mode's cap.
    index_posting_cap: int = 30
    feature_profile_version: int = 2

    @property
    def manifest(self) -> dict[str, str | int | bool | None]:
        return {
            "preparation_mode": self.mode,
            "feature_profile_version": self.feature_profile_version,
            "retrieval_policy": (
                _HYBRID_RETRIEVAL_POLICY if self.hybrid_retrieval else None
            ),
        }


_DEFAULTS = _RunProfile(
    mode="medium",
    postcode_features=True,
    adjacent_distinguishing=True,
    skipped_ngrams=True,
    posting_cap=20,
    minhash_bands=4,
    minhash_candidates=2,
)

_PROFILES = {
    "low": replace(
        _DEFAULTS,
        mode="low",
        postcode_features=False,
        adjacent_distinguishing=False,
        skipped_ngrams=False,
        minhash_bands=0,
        minhash_candidates=0,
        minhash_matching=False,
        hybrid_retrieval=False,
        index_posting_cap=_DEFAULTS.posting_cap,
    ),
    # Character bands plus a lean prefix almost match word MinHash's recall at a
    # fraction of its chunked runtime and memory, so medium skips word MinHash.
    _DEFAULTS.mode: replace(
        _DEFAULTS,
        minhash_bands=0,
        minhash_candidates=0,
        minhash_matching=False,
        hybrid_prefix=True,
        hybrid_prefix_cap=24,
        hybrid_prefix_letter_edits=False,
    ),
    "high": replace(_DEFAULTS, mode="high", posting_cap=30, hybrid_prefix=True),
}


def _run_profile(mode: object) -> _RunProfile:
    if not isinstance(mode, str) or mode not in _PROFILES:
        raise ValueError("Run mode must be 'low', 'medium', or 'high'.")
    return _PROFILES[mode]


def _validate_preparation_mode(profile: _RunProfile, options: dict[str, object]) -> None:
    if "preparation_mode" in options:
        if options.get("feature_profile_version") != _DEFAULTS.feature_profile_version:
            raise ValueError(
                "Unsupported preparation profile version; rebuild the folder."
            )
        prepared = options["preparation_mode"]
    else:
        prepared = _DEFAULTS.mode
    if prepared not in _PREPARATION_TIERS:
        raise ValueError(f"Unknown preparation mode {prepared!r}; rebuild the folder.")
    if _PREPARATION_TIERS[profile.mode] > _PREPARATION_TIERS[prepared]:
        raise ValueError(
            f"Cannot run in {profile.mode!r} mode with data prepared in {prepared!r} "
            f"mode. Re-run prepare_canonical_folder(preparation_mode={profile.mode!r}) "
            "or choose a cheaper run mode."
        )
