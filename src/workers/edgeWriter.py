from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING

import src.config as config

from ..models import ExtractedPage
from ..pagerank import AuthorityRules, EdgeBuilder
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


class EdgeWriterWorker(Worker):
    """Consumes ExtractedPage messages and writes aggregated authorityKey Parquet edge shards."""

    def __init__(
        self,
        outputDir: str | Path = config.PAGERANK_EDGES_DIR,
        flushEdgeThreshold: int = 500_000,
        bufferSize: int = config.PAGERANK_BUFFER_SIZE,
        includeSelfLoops: bool = False,
        compression: str = "zstd",
        shardPrefix: str = "edges",
        rules: AuthorityRules | None = None,
        resume: bool = True,
        onShardFlushed: Callable[[list[bytes]], Awaitable[None]] | None = None,
    ):
        """Initialize the single-writer EdgeBuilder worker (thread-safe sequential aggregation)."""
        super().__init__(concurrency=1)
        self._onShardFlushed = onShardFlushed
        self._builder = EdgeBuilder(
            outputDir=outputDir,
            flushEdgeThreshold=flushEdgeThreshold,
            includeSelfLoops=includeSelfLoops,
            compression=compression,
            shardPrefix=shardPrefix,
            rules=rules,
            resume=resume,
        )
        self.inQueue: asyncio.Queue[ExtractedPage] = asyncio.Queue(maxsize=bufferSize)
        self.writtenShards: list[Path] = []
        self.errors = 0

    async def start(self, context: Context | None = None):
        """Start the single-task edge aggregator worker."""
        await super().start(context)
        await self._log(
            f"Edge writer started (outputDir='{self._builder.outputDir}', "
            f"flushThreshold={self._builder.flushEdgeThreshold:,})",
            source="edge-writer",
        )

    async def stop(self):
        """Drain queued pages, flush the final Parquet shard, and log cumulative stats."""
        try:
            await super().stop()
        finally:
            self.writtenShards = await asyncio.to_thread(self._builder.close)
            flushedHashes = self._builder.takeFlushedHashes()
            if flushedHashes and self._onShardFlushed is not None:
                await self._onShardFlushed(flushedHashes)
            st = self._builder.stats()
            await self._log(
                f"Edge writer stopped (pages={st['pagesProcessed']:,}, "
                f"links={st['linksSeen']:,}, edgesWritten={st['edgesWritten']:,}, "
                f"shards={st['shardsWritten']}, skippedSelf={st['skippedSelf']:,})",
                source="edge-writer",
            )

    async def addPage(self, page: ExtractedPage) -> None:
        """Enqueue an ExtractedPage for authority-edge aggregation."""
        await self.inQueue.put(page)

    async def flushPending(self) -> None:
        """Wait until all queued pages have been aggregated into the builder."""
        await self.inQueue.join()

    def stats(self) -> dict[str, int]:
        """Return live cumulative edge-builder statistics."""
        return self._builder.stats()

    async def _process(self, workerID: int):
        """Pop ExtractedPage messages, extract authorityKey edges, and auto-flush Parquet shards."""
        while True:
            page = await self.inQueue.get()
            startedAt = self._markBusy(workerID, page.url)
            hadError = False
            try:
                await asyncio.to_thread(self._builder.addPage, page)
                flushedHashes = self._builder.takeFlushedHashes()
                if flushedHashes and self._onShardFlushed is not None:
                    await self._onShardFlushed(flushedHashes)
            except Exception as error:
                hadError = True
                self.errors += 1
                await self._log(
                    f"Failed to build edges for {page.url}: "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="edge-writer",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError)
                self._taskDone()
