from __future__ import annotations

import asyncio
import multiprocessing as mp
import signal
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING

import src.config as config

from ..indexing import DisplayDoc, IndexBuilder, writeSegmentFiles
from .documentTokenizer import TokenizedDocument
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


def _initSegmentFlushProcess() -> None:
    """Ignore SIGINT in the flush subprocess so the parent coordinates shutdown."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)


def _buildAndWriteSegment(
    builder: IndexBuilder,
    displayByHash: dict[bytes, DisplayDoc],
    segDirStr: str,
) -> dict[str, int]:
    """Finalize an immutable segment and write binary files (picklable for spawn pool)."""
    segment = builder.buildSegment(sortByAuthority=True, resetAfter=False)
    orderedDisplay = [displayByHash[d.urlHash] for d in segment.docs]
    return writeSegmentFiles(segment, orderedDisplay, Path(segDirStr))


class SegmentWriterWorker(Worker):
    """Single-writer worker with double-buffered background flushing for LSM segments."""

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
        useProcessFlush: bool = True,
        onSegmentFlushed: Callable[[list[bytes]], Awaitable[None]] | None = None,
    ):
        """Initialize the double-buffered LSM segment writer around IndexBuilder."""
        super().__init__(concurrency=1)
        if segmentDocs <= 0:
            raise ValueError("segmentDocs must be positive")
        if maxSeenHashes < 0:
            raise ValueError("maxSeenHashes must be non-negative")

        self._outputDir = Path(outputDir)
        self._segmentDocs = segmentDocs
        self._blockSize = blockSize
        self._includePositions = includePositions
        self._segmentPrefix = segmentPrefix
        self._dedupContentHash = dedupContentHash
        self._maxSeenHashes = maxSeenHashes
        self._resume = resume
        self._useProcessFlush = useProcessFlush
        self._onSegmentFlushed = onSegmentFlushed
        self._builder = self._newBuilder()

        self.inQueue: asyncio.Queue[TokenizedDocument] = asyncio.Queue(
            maxsize=bufferSize
        )
        self.writtenSegments: list[Path] = []
        self._displayByHash: dict[bytes, DisplayDoc] = {}
        self._seenContentHashes: OrderedDict[bytes, None] = OrderedDict()
        self._pendingUrlHashes: list[bytes] = []
        self._segmentIndex = 0
        self._flushExecutor: ProcessPoolExecutor | None = None
        self._flushTask: asyncio.Task[None] | None = None

        self.docsIndexed = 0
        self.skippedDuplicates = 0
        self.postingsBytesWritten = 0
        self.positionsBytesWritten = 0
        self.docStoreBytesWritten = 0
        self.errors = 0

    def _newBuilder(self) -> IndexBuilder:
        """Create a fresh empty IndexBuilder matching this writer's configuration."""
        return IndexBuilder(
            blockSize=self._blockSize,
            includePositions=self._includePositions,
        )

    @property
    def includePositions(self) -> bool:
        return self._includePositions

    @property
    def isFlushing(self) -> bool:
        """True while a detached segment buffer is being built/written in the background."""
        return self._flushTask is not None and not self._flushTask.done()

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

    def _ensureFlushExecutor(self) -> ProcessPoolExecutor:
        """Lazily spawn a single background flush process to bypass the Python GIL."""
        if self._flushExecutor is None:
            self._flushExecutor = ProcessPoolExecutor(
                max_workers=1,
                mp_context=mp.get_context("spawn"),
                initializer=_initSegmentFlushProcess,
            )
        return self._flushExecutor

    async def _shutdownFlushExecutor(self, force: bool = False) -> None:
        """Shut down the background flush process cleanly (or terminate on force stop)."""
        executor = self._flushExecutor
        self._flushExecutor = None
        if executor is None:
            return
        if force:
            processes = getattr(executor, "_processes", None) or {}
            for proc in list(processes.values()):
                if proc.is_alive():
                    proc.terminate()
            executor.shutdown(wait=False, cancel_futures=True)
            return
        await asyncio.to_thread(executor.shutdown, wait=True, cancel_futures=False)

    def _detachBuffer(
        self,
    ) -> tuple[IndexBuilder, dict[bytes, DisplayDoc], list[bytes], Path]:
        """Swap the active buffer with fresh empty structures in O(1) time."""
        fullBuilder = self._builder
        fullDisplay = self._displayByHash
        flushedHashes = self._pendingUrlHashes
        segDir = self._outputDir / f"{self._segmentPrefix}_{self._segmentIndex:05d}"
        self._segmentIndex += 1

        self._builder = self._newBuilder()
        self._displayByHash = {}
        self._pendingUrlHashes = []
        return fullBuilder, fullDisplay, flushedHashes, segDir

    def _recordSegmentMeta(self, segDir: Path, meta: dict[str, int]) -> None:
        """Accumulate written segment counters on the event-loop thread."""
        self.writtenSegments.append(segDir)
        self.postingsBytesWritten += meta["postingsBytes"]
        self.positionsBytesWritten += meta["positionsBytes"]
        self.docStoreBytesWritten += meta["docStoreBytes"]

    async def _runBackgroundFlush(
        self,
        builder: IndexBuilder,
        displayByHash: dict[bytes, DisplayDoc],
        flushedHashes: list[bytes],
        segDir: Path,
    ) -> None:
        """Build and write a detached segment buffer, then emit its flushed hashes."""
        try:
            if self._useProcessFlush:
                loop = asyncio.get_running_loop()
                executor = self._ensureFlushExecutor()
                meta = await loop.run_in_executor(
                    executor,
                    _buildAndWriteSegment,
                    builder,
                    displayByHash,
                    str(segDir),
                )
            else:
                meta = await asyncio.to_thread(
                    _buildAndWriteSegment,
                    builder,
                    displayByHash,
                    str(segDir),
                )
            self._recordSegmentMeta(segDir, meta)
            if flushedHashes and self._onSegmentFlushed is not None:
                await self._onSegmentFlushed(flushedHashes)
            await self._log(
                f"Flushed segment '{segDir.name}' "
                f"(totalDocs={self.docsIndexed:,}, segs={len(self.writtenSegments)})",
                source="segment-writer",
            )
        except Exception as error:
            self.errors += 1
            await self._log(
                f"Failed to flush segment '{segDir.name}': {type(error).__name__}: {error}",
                level="ERROR",
                source="segment-writer",
            )

    async def _awaitFlushTask(self) -> None:
        """Wait for any in-flight background segment flush to finish."""
        task = self._flushTask
        if task is None:
            return
        try:
            await task
        finally:
            if self._flushTask is task:
                self._flushTask = None

    async def start(self, context: Context | None = None):
        """Prepare output directory and start the single-writer segment task."""
        self._outputDir.mkdir(parents=True, exist_ok=True)
        if self._resume:
            self._segmentIndex = self._nextSegmentIndex()
        await super().start(context)
        await self._log(
            f"Segment writer started (outputDir='{self._outputDir}', "
            f"nextSeg={self._segmentIndex}, segmentDocs={self._segmentDocs:,}, "
            f"positions={self.includePositions}, processFlush={self._useProcessFlush})",
            source="segment-writer",
        )

    async def stop(self, force: bool = False):
        """Drain queued documents, finish any in-flight flush, and flush remaining docs."""
        try:
            await super().stop()
        finally:
            try:
                if force:
                    if self._flushTask is not None and not self._flushTask.done():
                        self._flushTask.cancel()
                        await asyncio.gather(self._flushTask, return_exceptions=True)
                    self._flushTask = None
                else:
                    await self._awaitFlushTask()
                    flushedHashes: list[bytes] = []
                    if self._builder.stats()["docCount"] > 0:
                        fullBuilder, fullDisplay, flushedHashes, segDir = (
                            self._detachBuffer()
                        )
                        meta = await asyncio.to_thread(
                            _buildAndWriteSegment,
                            fullBuilder,
                            fullDisplay,
                            str(segDir),
                        )
                        self._recordSegmentMeta(segDir, meta)
                    elif self._pendingUrlHashes:
                        flushedHashes = list(self._pendingUrlHashes)
                        self._pendingUrlHashes.clear()
                    if flushedHashes and self._onSegmentFlushed is not None:
                        await self._onSegmentFlushed(flushedHashes)
            finally:
                await self._shutdownFlushExecutor(force=force)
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
        """Wait until queued documents are ingested and any in-flight flush completes."""
        await self.inQueue.join()
        await self._awaitFlushTask()

    def flushCurrent(self) -> Path | None:
        """Synchronously flush any buffered documents into a new immutable segment."""
        if self._builder.stats()["docCount"] == 0:
            return None
        fullBuilder, fullDisplay, _flushedHashes, segDir = self._detachBuffer()
        meta = _buildAndWriteSegment(fullBuilder, fullDisplay, str(segDir))
        self._recordSegmentMeta(segDir, meta)
        return segDir

    def _addDocumentSync(self, doc: TokenizedDocument) -> bool:
        """Dedup and add one document to the active buffer; return True when ready to flush."""
        if self._dedupContentHash and self._maxSeenHashes > 0 and doc.contentHash:
            if doc.contentHash in self._seenContentHashes:
                self._seenContentHashes.move_to_end(doc.contentHash)
                self.skippedDuplicates += 1
                self._pendingUrlHashes.append(doc.urlHash)
                return False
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
        return self._builder.stats()["docCount"] >= self._segmentDocs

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
            "flushing": 1 if self.isFlushing else 0,
            "errors": self.errors,
        }

    async def _process(self, workerID: int):
        """Pop TokenizedDocuments, append to active buffer, and swap to background flush."""
        while True:
            doc = await self.inQueue.get()
            startedAt = self._markBusy(workerID, doc.url)
            hadError = False
            try:
                shouldFlush = await asyncio.to_thread(self._addDocumentSync, doc)
                if shouldFlush:
                    # Backpressure: keep at most 2 buffers in RAM (1 active + 1 flushing).
                    await self._awaitFlushTask()
                    fullBuilder, fullDisplay, flushedHashes, segDir = (
                        self._detachBuffer()
                    )
                    self._flushTask = asyncio.create_task(
                        self._runBackgroundFlush(
                            fullBuilder, fullDisplay, flushedHashes, segDir
                        )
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
