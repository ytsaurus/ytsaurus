"""Binary patches in the experimental C++ FleaDelta format.

Always apply a patch to its original base. The base and the decoded value
are each limited to MAX_VALUE_SIZE bytes.
"""

from . import _flea

from google.protobuf.descriptor import Descriptor

from functools import lru_cache
from operator import index
from typing import Literal, Optional

MAX_VALUE_SIZE = _flea.MAX_VALUE_SIZE

__all__ = ["MAX_VALUE_SIZE", "apply_patch", "compute_patch"]


@lru_cache(maxsize=16)
def _load_schema(descriptor):
    if not isinstance(descriptor, Descriptor):
        raise TypeError("descriptor must be a protobuf message descriptor")
    return _flea.Schema(descriptor)


def compute_patch(
    base: bytes,
    value: bytes,
    *,
    mode: Literal["fast", "compact"] = "fast",
    max_match_probes: int = _flea.DEFAULT_MAX_MATCH_PROBES,
    descriptor: Optional[Descriptor] = None,
) -> Optional[bytes]:
    """Return a binary patch, or None if base and value are identical.

    Use "fast" for speed or "compact" for size. max_match_probes limits
    the match search depth to 1–256. For serialized protobuf data, pass
    the message's DESCRIPTOR as an optional hint.
    """
    schema = _load_schema(descriptor) if descriptor is not None else None
    return _flea.compute_patch(base, value, mode, index(max_match_probes), schema)


def apply_patch(
    base: bytes,
    patch: Optional[bytes],
    *,
    max_decoded_size: int = MAX_VALUE_SIZE,
) -> bytes:
    """Restore bytes from the original base and patch. None keeps the base.

    Raise ValueError for invalid patches, mismatched bases or oversized results.
    An empty patch is invalid. The limit also applies to an unchanged base.
    """
    limit = index(max_decoded_size)
    if limit < 0:
        raise ValueError("max_decoded_size must be nonnegative")
    return _flea.apply_patch(base, patch, limit)
