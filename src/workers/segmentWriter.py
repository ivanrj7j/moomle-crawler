from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING

import src.config as config

from ..indexing import DisplayDoc, IndexBuilder, writeSegmentFiles
from .documentTokenizer import TokenizedDocument
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


class SegmentWriterWorker(Worker):
    """Single-writer worker that deduplicates docs, indexes via IndexBuilder, and flushes LSM segments."""

    def __init__(
        self,
        outputDir: str | Path = config.INDEX_SEGMENTS_DIR,
        segmentDocs: int = config.INDEX_SEGMENT_DOCS,
        bufferSize: int = config.INDEX_BUFFER_SIZE,
        blockSize: int = 128,
        includePositions: bool = True,
        dedupContentHash: bool = True,
        maxSeenHashes: int = 200_000,
        segmentPrefix: str = "seg",
        resume: bool = True,
        onSegmentFlushed: Callable[[list[bytes]], Awaitable[None]] | None = None,
    ):
        """Initialize the buffered LSM segment writer around IndexBuilder."""
        super().__init__(concurrency=1)
        if segmentDocs <= 0:
            raise ValueError("segmentDocs must be positive")
        if maxSeenHashes < 0:
            raise ValueError("maxSeenHashes must be non-negative")

        self._outputDir = Path(outputDir)
        self._segmentDocs = segmentDocs
        self._segmentPrefix = segmentPrefix
        self._dedupContentHash = dedupContentHash
        self._maxSeenHashes = maxSeenHashes
        self._resume = resume
        self._onSegmentFlushed = onSegmentFlushed
        self._builder = IndexBuilder(
            blockSize=blockSize,
            includePositions=includePositions,
        )

        self.inQueue: asyncio.Queue[TokenizedDocument] = asyncio.Queue(
            maxsize=bufferSize
        )
        self.writtenSegments: list[Path] = []
        self._displayByHash: dict[bytes, DisplayDoc] = {}
        self._seenContentHashes: OrderedDict[bytes, None] = OrderedDict()
        self._pendingUrlHashes: list[bytes] = []
        self._segmentIndex = 0

        self.docsIndexed = 0
        self.skippedDuplicates = 0
        self.postingsBytesWritten = 0
        self.positionsBytesWritten = 0
        self.docStoreBytesWritten = 0
        self.errors = 0

    @property
    def includePositions(self) -> bool:
        return self._builder._includePositions

    def _nextSegmentIndex(self) -> int:
        """Scan existing segment folders so resumed runs never overwrite prior segments."""
        prefix = f"{self._segmentPrefix}_"
        maxIdx = -1
        if not self._outputDir.is_dir():
            return 0
        for entry in self._outputDir.iterdir():
            if not entry.is_dir() or not entry.name.startswith(prefix):
                continue
            suffix = entry.name[len(prefix) :]
            if suffix.isdigit():
                maxIdx = max(maxIdx, int(suffix))
        return maxIdx + 1

    async def start(self, context: Context | None = None):
        """Prepare output directory and start the single-writer segment task."""
        self._outputDir.mkdir(parents=True, exist_ok=True)
        if self._resume:
            self._segmentIndex = self._nextSegmentIndex()
        await super().start(context)
        await self._log(
            f"Segment writer started (outputDir='{self._outputDir}', "
            f"nextSeg={self._segmentIndex}, segmentDocs={self._segmentDocs:,}, "
            f"positions={self.includePositions})",
            source="segment-writer",
        )

    async def stop(self):
        """Drain queued documents, flush any remaining buffered docs, and log stats."""
        try:
            await super().stop()
        finally:
            flushedHashes: list[bytes] = []
            if self._builder.stats()["docCount"] > 0:
                _, flushedHashes = await asyncio.to_thread(self._flushSegmentSync)
            elif self._pendingUrlHashes:
                flushedHashes = list(self._pendingUrlHashes)
                self._pendingUrlHashes.clear()
            if flushedHashes and self._onSegmentFlushed is not None:
                await self._onSegmentFlushed(flushedHashes)
            await self._log(
                f"Segment writer stopped (docs={self.docsIndexed:,}, "
                f"dups={self.skippedDuplicates:,}, segments={len(self.writtenSegments)}, "
                f"postingsMb={self.postingsBytesWritten / (1024 * 1024):.1f}, "
                f"positionsMb={self.positionsBytesWritten / (1024 * 1024):.1f}, "
                f"err={self.errors})",
                source="segment-writer",
            )

    async def addDocument(self, doc: TokenizedDocument) -> None:
        """Enqueue a TokenizedDocument for indexing and segment flushing."""
        await self.inQueue.put(doc)

    async def flushPending(self) -> None:
        """Wait until all queued documents have been added to the current segment."""
        await self.inQueue.join()

    def flushCurrent(self) -> Path | None:
        """Synchronously flush any buffered documents into a new immutable segment."""
        if self._builder.stats()["docCount"] == 0:
            return None
        segDir, _ = self._flushSegmentSync()
        return segDir

    def _flushSegmentSync(self) -> tuple[Path, list[bytes]]:
        """Finalize the current IndexBuilder buffer and write binary segment files."""
        segment = self._builder.buildSegment(sortByAuthority=True, resetAfter=True)
        orderedDisplay = [self._displayByHash[d.urlHash] for d in segment.docs]
        self._displayByHash.clear()
        flushedHashes = self._pendingUrlHashes
        self._pendingUrlHashes = []

        segDir = self._outputDir / f"{self._segmentPrefix}_{self._segmentIndex:05d}"
        self._segmentIndex += 1
        meta = writeSegmentFiles(segment, orderedDisplay, segDir)
        self.writtenSegments.append(segDir)
        self.postingsBytesWritten += meta["postingsBytes"]
        self.positionsBytesWritten += meta["positionsBytes"]
        self.docStoreBytesWritten += meta["docStoreBytes"]
        return segDir, flushedHashes

    def _addAndMaybeFlushSync(
        self, doc: TokenizedDocument
    ) -> tuple[Path, list[bytes]] | None:
        """Dedup, add one tokenized document, and flush when segmentDocs is reached."""
        if self._dedupContentHash and self._maxSeenHashes > 0 and doc.contentHash:
            if doc.contentHash in self._seenContentHashes:
                self._seenContentHashes.move_to_end(doc.contentHash)
                self.skippedDuplicates += 1
                self._pendingUrlHashes.append(doc.urlHash)
                return None
            self._seenContentHashes[doc.contentHash] = None
            while len(self._seenContentHashes) > self._maxSeenHashes:
                self._seenContentHashes.popitem(last=False)

        self._builder.addDocument(
            urlHash=doc.urlHash,
            fields=doc.fields,
            authorityScore=doc.authorityScore,
            lang=doc.lang,
        )
        self._displayByHash[doc.urlHash] = DisplayDoc(
            url=doc.url,
            title=doc.title,
            snippet=doc.snippet,
            lang=doc.lang,
        )
        self._pendingUrlHashes.append(doc.urlHash)
        self.docsIndexed += 1

        if self._builder.stats()["docCount"] >= self._segmentDocs:
            return self._flushSegmentSync()
        return None

    def stats(self) -> dict[str, int]:
        """Return live cumulative segment-writer counters."""
        bst = self._builder.stats()
        return {
            "docsIndexed": self.docsIndexed,
            "bufferedDocs": int(bst["docCount"]),
            "bufferedTerms": int(bst["uniqueTerms"]),
            "skippedDuplicates": self.skippedDuplicates,
            "segmentsWritten": len(self.writtenSegments),
            "postingsBytes": self.postingsBytesWritten,
            "positionsBytes": self.positionsBytesWritten,
            "docStoreBytes": self.docStoreBytesWritten,
            "errors": self.errors,
        }

    async def _process(self, workerID: int):
        """Pop TokenizedDocuments, append to IndexBuilder, and flush immutable segments."""
        while True:
            doc = await self.inQueue.get()
            startedAt = self._markBusy(workerID, doc.url)
            hadError = False
            try:
                flushed = await asyncio.to_thread(self._addAndMaybeFlushSync, doc)
                if flushed is not None:
                    segDir, flushedHashes = flushed
                    if flushedHashes and self._onSegmentFlushed is not None:
                        await self._onSegmentFlushed(flushedHashes)
                    await self._log(
                        f"Flushed segment '{segDir.name}' "
                        f"(totalDocs={self.docsIndexed:,}, segs={len(self.writtenSegments)})",
                        source="segment-writer",
                    )
            except Exception as error:
                hadError = True
                self.errors += 1
                await self._log(
                    f"Failed to index {doc.url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="segment-writer",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError)
                self._taskDone()
