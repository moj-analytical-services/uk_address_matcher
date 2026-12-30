__version__ = "2.0.0.dev4"

# === Primary API ===
from uk_address_matcher.address_matcher import AddressMatcher
from uk_address_matcher.linking_model.address_record import AddressRecord

# === Matching stages and runner ===
from uk_address_matcher.linking_model.matching import (
    ExactMatchStage,
    PeeledAddressStage,
    SplinkStage,
    UniqueTrigramStage,
)
from uk_address_matcher.post_linkage.match_result import MatchResult
from uk_address_matcher.preparation.prepare_canonical import prepare_canonical_folder
from uk_address_matcher.preparation.prepare_realtime import prepare_realtime_index
from uk_address_matcher.realtime_matcher import RealTimeAddressMatcher

__all__ = [
    # Primary API
    "AddressMatcher",
    "RealTimeAddressMatcher",
    "prepare_realtime_index",
    "AddressRecord",
    "MatchResult",
    "prepare_canonical_folder",
    # Matching stages and runner
    "ExactMatchStage",
    "UniqueTrigramStage",
    "PeeledAddressStage",
    "SplinkStage",
]
