from __future__ import annotations

import signal
import time

from compression import zstd

from .pageContentExtractor import PageContentExtractor

REQUEUE_STALE_SQL = """
    UPDATE raw_pages
    SET status = 'stored', queued_at = NULL
    WHERE status = 'queued'
      AND queued_at < now() - make_interval(secs => $1::double precision)
"""

BINARY_SNIFF_BYTES = 4096
_PROCESS_EXTRACTOR: PageContentExtractor | None = None


def initExtractWorker() -> None:
    """Initialize one reusable PageContentExtractor per worker process."""
    global _PROCESS_EXTRACTOR
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _PROCESS_EXTRACTOR = PageContentExtractor()


def extractPage(
    extractor: PageContentExtractor,
    html: str,
    url: str,
    urlHash: bytes,
):
    """Run synchronous Lexbor extraction inside a thread executor and return (page, elapsedMs)."""
    t0 = time.perf_counter()
    page = extractor.extract(html, url, urlHash=urlHash)
    return page, (time.perf_counter() - t0) * 1000.0


def extractPageBytes(
    compressedHtml: bytes,
    url: str,
    urlHash: bytes,
    compressionLevel: int,
) -> tuple[bytes, int, int, float, tuple[bool, bool, int, float, bool, int, int, int]]:
    """Decompress, extract, serialize, and zstd-compress inside a worker process."""
    assert _PROCESS_EXTRACTOR is not None
    t0 = time.perf_counter()
    rawHtml = zstd.decompress(compressedHtml)
    if b"\x00" in rawHtml[:BINARY_SNIFF_BYTES]:
        raise ValueError("Binary payload detected (NUL byte in header)")
    html = rawHtml.decode("utf-8", errors="ignore")
    page = _PROCESS_EXTRACTOR.extract(html, url, urlHash=urlHash)
    protoRaw = page.SerializeToString()
    protoCompressed = zstd.compress(protoRaw, level=compressionLevel)
    links = page.outboundLinks
    summary = (
        page.metadata.noindex,
        page.metadata.nofollow,
        page.wordCount,
        page.textToHtmlRatio,
        bool(page.jsonLd),
        len(links),
        sum(1 for link in links if link.isInternal),
        sum(1 for link in links if link.nofollow),
    )
    return (
        protoCompressed,
        len(protoRaw),
        len(rawHtml),
        (time.perf_counter() - t0) * 1000.0,
        summary,
    )
