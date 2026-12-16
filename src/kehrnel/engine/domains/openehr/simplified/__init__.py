"""openEHR Simplified Formats at the canonical composition boundary."""

from .codec import (
    FLAT,
    STRUCTURED,
    SimplifiedCompositionCodec,
    flat_to_structured,
    structured_to_flat,
)
from .errors import SimplifiedFormatError
from .template import SimplifiedTemplate

__all__ = [
    "FLAT",
    "STRUCTURED",
    "SimplifiedCompositionCodec",
    "SimplifiedFormatError",
    "SimplifiedTemplate",
    "flat_to_structured",
    "structured_to_flat",
]
