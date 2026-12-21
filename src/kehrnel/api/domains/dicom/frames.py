"""Frame extraction for WADO-RS (PS3.18 §10.4.1.1.4), uncompressed pixel data only."""
from __future__ import annotations

import io
import re

from .qido import DicomWebError

FRAME_LIST = re.compile(r"[1-9][0-9]*(?:,[1-9][0-9]*)*")
PHOTOMETRIC = {"MONOCHROME1", "MONOCHROME2", "RGB"}


def requested(frame_list: str, maximum: int) -> list[int]:
    if not FRAME_LIST.fullmatch(frame_list):
        raise DicomWebError(400, "Use one-based frame numbers, for example 1 or 1,2.")
    numbers = [int(x) for x in frame_list.split(",")]
    if len(numbers) > maximum:
        raise DicomWebError(413, f"Select up to {maximum} frames per request.")
    return numbers


def extract(content: bytes, numbers: list[int], budget: int) -> list[bytes]:
    try:
        import pydicom
    except ImportError as exc:  # pragma: no cover - optional dependency
        raise DicomWebError(501, "Frame retrieval needs the 'dicom' extra (pydicom).") from exc
    ds = pydicom.dcmread(io.BytesIO(content))
    if ds.file_meta.TransferSyntaxUID.is_compressed:
        raise DicomWebError(406, "Only uncompressed transfer syntaxes are supported for frame retrieval.")
    if (not hasattr(ds, "PixelData") or int(ds.BitsAllocated) % 8
            or str(ds.PhotometricInterpretation) not in PHOTOMETRIC):
        raise DicomWebError(406, "Frame retrieval needs byte-aligned monochrome or RGB pixel data.")
    count = int(getattr(ds, "NumberOfFrames", 1) or 1)
    length = int(ds.Rows) * int(ds.Columns) * int(ds.SamplesPerPixel) * int(ds.BitsAllocated) // 8
    if any(n > count for n in numbers):
        raise DicomWebError(400, f"The object has {count} frame(s).")
    if len(numbers) * length > budget:
        raise DicomWebError(413, "The selected frames exceed the response budget.")
    parts = [ds.PixelData[(n - 1) * length:n * length] for n in numbers]
    if any(len(part) != length for part in parts):
        raise DicomWebError(409, "PixelData does not match its declared frame layout.")
    return parts
