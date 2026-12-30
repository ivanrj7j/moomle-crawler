from __future__ import annotations

from compression import zstd

from .models import ExtractedPage


def rawPageKey(urlHashHex: str) -> str:
    """Return the SeaweedFS object key for a compressed raw HTML page."""
    return f"pages/{urlHashHex}.zst"


def parsedDocKey(urlHashHex: str) -> str:
    """Return the SeaweedFS object key for a compressed Protobuf ExtractedPage."""
    return f"docs/{urlHashHex}.pb.zst"


def decompressExtractedPage(compressed: bytes) -> ExtractedPage:
    """Decompress zstd bytes and deserialize into a Protobuf ExtractedPage."""
    page = ExtractedPage()
    page.ParseFromString(zstd.decompress(compressed))
    return page
