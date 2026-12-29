from __future__ import annotations

import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..models import ExtractedPage

_STAGES = ("s3Get", "decompress", "extract", "encodeCompress", "s3Put")
_ERROR_STAGES = ("s3Get", "decompress", "extract", "s3Put", "invalidPointer")


class ExtractionMonitor:
    """In-process telemetry for extraction stage timings, byte ratios, quality, and errors."""

    def __init__(
        self,
        thinRatioThreshold: float = 0.01,
        thinWordThreshold: int = 50,
    ):
        """Initialize cumulative counters with zero background I/O or print overhead."""
        self._thinRatioThreshold = thinRatioThreshold
        self._thinWordThreshold = thinWordThreshold
        self._startTime = time.perf_counter()

        self._stageCount: dict[str, int] = dict.fromkeys(_STAGES, 0)
        self._stageSumMs: dict[str, float] = dict.fromkeys(_STAGES, 0.0)
        self._stageMaxMs: dict[str, float] = dict.fromkeys(_STAGES, 0.0)
        self._errors: dict[str, int] = dict.fromkeys(_ERROR_STAGES, 0)

        self._htmlCompressedBytes = 0
        self._htmlDecompressedBytes = 0
        self._protoRawBytes = 0
        self._protoCompressedBytes = 0

        self._pages = 0
        self._noindex = 0
        self._nofollow = 0
        self._emptyBody = 0
        self._thinPages = 0
        self._totalWords = 0
        self._totalLinks = 0
        self._internalLinks = 0
        self._nofollowLinks = 0
        self._jsonLdPages = 0

    def recordStage(self, stage: str, elapsedMs: float) -> None:
        """Record a single stage latency sample in milliseconds."""
        if stage not in self._stageCount:
            return
        ms = max(0.0, elapsedMs)
        self._stageCount[stage] += 1
        self._stageSumMs[stage] += ms
        if ms > self._stageMaxMs[stage]:
            self._stageMaxMs[stage] = ms

    def recordError(self, stage: str) -> None:
        """Increment failure count for the given extraction stage."""
        self._errors[stage] = self._errors.get(stage, 0) + 1

    def recordDecompressed(self, compressedBytes: int, decompressedBytes: int) -> None:
        """Accumulate raw-HTML compressed and decompressed byte totals."""
        self._htmlCompressedBytes += max(0, compressedBytes)
        self._htmlDecompressedBytes += max(0, decompressedBytes)

    def recordUploaded(self, protoRawBytes: int, protoCompressedBytes: int) -> None:
        """Accumulate serialized Protobuf raw and zstd-compressed byte totals."""
        self._protoRawBytes += max(0, protoRawBytes)
        self._protoCompressedBytes += max(0, protoCompressedBytes)

    def recordPage(self, page: ExtractedPage) -> None:
        """Accumulate quality, structure, robots, and link-yield metrics from an ExtractedPage."""
        links = page.outboundLinks
        internalLinks = sum(1 for link in links if link.isInternal)
        nofollowLinks = sum(1 for link in links if link.nofollow)
        self.recordPageSummary(
            noindex=page.metadata.noindex,
            nofollow=page.metadata.nofollow,
            wordCount=page.wordCount,
            textToHtmlRatio=page.textToHtmlRatio,
            hasJsonLd=bool(page.jsonLd),
            totalLinks=len(links),
            internalLinks=internalLinks,
            nofollowLinks=nofollowLinks,
        )

    def recordPageSummary(
        self,
        *,
        noindex: bool,
        nofollow: bool,
        wordCount: int,
        textToHtmlRatio: float,
        hasJsonLd: bool,
        totalLinks: int,
        internalLinks: int,
        nofollowLinks: int,
    ) -> None:
        """Accumulate quality and link-yield metrics without holding an ExtractedPage message."""
        self._pages += 1
        if noindex:
            self._noindex += 1
        if nofollow:
            self._nofollow += 1
        if wordCount == 0:
            self._emptyBody += 1
        elif (
            wordCount < self._thinWordThreshold
            or textToHtmlRatio < self._thinRatioThreshold
        ):
            self._thinPages += 1
        if hasJsonLd:
            self._jsonLdPages += 1

        self._totalWords += wordCount
        self._totalLinks += totalLinks
        self._internalLinks += internalLinks
        self._nofollowLinks += nofollowLinks

    def snapshot(self) -> dict:
        """Return a complete extraction telemetry snapshot without printing."""
        elapsed = max(0.0, time.perf_counter() - self._startTime)
        stages = {
            stage: {
                "count": self._stageCount[stage],
                "avgMs": round(self._stageSumMs[stage] / self._stageCount[stage], 2)
                if self._stageCount[stage] > 0
                else 0.0,
                "maxMs": round(self._stageMaxMs[stage], 2),
            }
            for stage in _STAGES
        }
        expandRatio = (
            round(self._htmlDecompressedBytes / self._htmlCompressedBytes, 2)
            if self._htmlCompressedBytes > 0
            else 0.0
        )
        protoCompressRatio = (
            round(self._protoRawBytes / self._protoCompressedBytes, 2)
            if self._protoCompressedBytes > 0
            else 0.0
        )
        pages = self._pages
        return {
            "elapsedSec": round(elapsed, 2),
            "pages": pages,
            "pagesPerSec": round(pages / elapsed, 2) if elapsed > 0 else 0.0,
            "stages": stages,
            "bytes": {
                "htmlCompressed": self._htmlCompressedBytes,
                "htmlDecompressed": self._htmlDecompressedBytes,
                "htmlExpandRatio": expandRatio,
                "protoRaw": self._protoRawBytes,
                "protoCompressed": self._protoCompressedBytes,
                "protoCompressRatio": protoCompressRatio,
            },
            "quality": {
                "noindex": self._noindex,
                "nofollow": self._nofollow,
                "emptyBody": self._emptyBody,
                "thinPages": self._thinPages,
                "jsonLdPages": self._jsonLdPages,
                "avgWords": round(self._totalWords / pages, 1) if pages > 0 else 0.0,
                "avgLinks": round(self._totalLinks / pages, 1) if pages > 0 else 0.0,
                "internalLinks": self._internalLinks,
                "externalLinks": self._totalLinks - self._internalLinks,
                "nofollowLinks": self._nofollowLinks,
            },
            "errors": dict(self._errors),
        }
