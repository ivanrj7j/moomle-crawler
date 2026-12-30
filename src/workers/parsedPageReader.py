from __future__ import annotations

import asyncio
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import asyncpg
import obstore as obs
from obstore.store import S3Store

import src.config as config

from ..db import (
    SCAN_PROCESSED_RAW_PAGES_SQL,
    SCAN_UNINDEXED_RAW_PAGES_SQL,
    SCAN_UNRANKED_RAW_PAGES_SQL,
)
from ..models import ExtractedPage
from ..storage import decompressExtractedPage, parsedDocKey
from .objectStorage import buildS3Store
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


def _decodeExtractedPage(compressed: bytes) -> tuple[ExtractedPage, float]:
    """Decompress zstd bytes and parse into a Protobuf ExtractedPage."""
    cpuStart = time.thread_time()
    page = decompressExtractedPage(compressed)
    cpuDelta = time.thread_time() - cpuStart
    return page, cpuDelta


class ParsedPageReaderWorker(Worker):
    """Fetches zstd-compressed Protobuf ExtractedPage blobs from moomle-parsed in SeaweedFS."""

    def __init__(
        self,
        concurrency: int = config.PAGERANK_FETCH_CONCURRENCY,
        bufferSize: int = config.PAGERANK_BUFFER_SIZE,
        bucket: str = config.S3_PARSED_BUCKET,
        endpoint: str = config.S3_ENDPOINT,
        accessKey: str = config.S3_ACCESS_KEY,
        secretKey: str = config.S3_SECRET_KEY,
        rawOnly: bool = False,
    ):
        """Initialize concurrent SeaweedFS readers and Protobuf decode pool."""
        super().__init__(concurrency=concurrency)
        self._bufferSize = bufferSize
        self._bucket = bucket
        self._endpoint = endpoint
        self._accessKey = accessKey
        self._secretKey = secretKey
        self._rawOnly = rawOnly

        self.inQueue: asyncio.Queue[str] = asyncio.Queue(maxsize=bufferSize * 4)
        self.outQueue: asyncio.Queue[ExtractedPage | tuple[str, bytes]] = asyncio.Queue(
            maxsize=bufferSize
        )
        self.fetched = 0
        self.notFound = 0
        self.errors = 0
        self.bytesCompressed = 0

        self._store: S3Store | None = None
        self._executor: ThreadPoolExecutor | None = None

    async def start(self, context: Context | None = None):
        """Initialize S3Store, decode thread pool (unless rawOnly), and reader worker tasks."""
        self._context = context
        if self._store is None:
            self._store = buildS3Store(
                bucket=self._bucket,
                endpoint=self._endpoint,
                accessKey=self._accessKey,
                secretKey=self._secretKey,
            )
        if self._executor is None and not self._rawOnly:
            self._executor = ThreadPoolExecutor(
                max_workers=min(self._concurrency, 16),
                thread_name_prefix="moomle-parsed-read",
            )
        await super().start(context)
        await self._log(
            f"Parsed-page reader started (bucket='{self._bucket}', "
            f"conc={self._concurrency}, bufferSize={self._bufferSize}, rawOnly={self._rawOnly})",
            source="parsed-reader",
        )

    async def stop(self):
        """Drain queued keys, cancel worker tasks, and shut down the decode pool."""
        try:
            await super().stop()
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)
                self._executor = None
            await self._log(
                f"Parsed-page reader stopped (fetched={self.fetched:,}, "
                f"completed={self.completed:,}, notFound={self.notFound:,}, "
                f"errors={self.errors:,}, compressedMb={self.bytesCompressed / (1024 * 1024):.1f})",
                source="parsed-reader",
            )

    async def enqueueKey(self, blobKey: str) -> None:
        """Enqueue a single S3 object key (e.g. 'docs/<hash>.pb.zst') to fetch."""
        if blobKey:
            await self.inQueue.put(blobKey)
            self.fetched += 1

    async def enqueueKeys(self, blobKeys: Iterable[str]) -> None:
        """Enqueue multiple S3 object keys to fetch."""
        for blobKey in blobKeys:
            if blobKey:
                await self.inQueue.put(blobKey)
                self.fetched += 1

    async def feedFromPostgres(
        self,
        pool: asyncpg.Pool,
        limit: int | None = None,
        batchSize: int = 5_000,
        stopEvent: asyncio.Event | None = None,
        pollOnFull: bool = False,
        onlyUnindexed: bool = False,
        onlyUnranked: bool = False,
    ) -> int:
        """Keyset-scan processed (or unindexed/unranked) raw_pages rows and enqueue their S3 keys."""
        if onlyUnindexed:
            sql = SCAN_UNINDEXED_RAW_PAGES_SQL
        elif onlyUnranked:
            sql = SCAN_UNRANKED_RAW_PAGES_SQL
        else:
            sql = SCAN_PROCESSED_RAW_PAGES_SQL
        lastHash: bytes | None = None
        enqueued = 0
        while (stopEvent is None or not stopEvent.is_set()) and (
            limit is None or enqueued < limit
        ):
            take = batchSize if limit is None else min(batchSize, limit - enqueued)
            async with pool.acquire() as conn:
                rows = await conn.fetch(sql, lastHash, take)
            if not rows:
                break
            for row in rows:
                if stopEvent is not None and stopEvent.is_set():
                    break
                key = parsedDocKey(bytes(row["url_hash"]).hex())
                if pollOnFull and stopEvent is not None:
                    while not stopEvent.is_set():
                        try:
                            self.inQueue.put_nowait(key)
                            self.fetched += 1
                            enqueued += 1
                            break
                        except asyncio.QueueFull:
                            await asyncio.sleep(0.05)
                else:
                    await self.inQueue.put(key)
                    self.fetched += 1
                    enqueued += 1
            lastHash = bytes(rows[-1]["url_hash"])
        return enqueued

    async def flushPending(self) -> None:
        """Wait until all queued keys have been fetched and pushed to outQueue."""
        await self.inQueue.join()

    async def getPage(self) -> ExtractedPage | tuple[str, bytes]:
        """Pop the next decoded ExtractedPage (or (blobKey, compressed) tuple when rawOnly)."""
        item = await self.outQueue.get()
        self.outQueue.task_done()
        return item

    async def _process(self, workerID: int):
        """Fetch compressed Protobuf blob from SeaweedFS, decode, and push to outQueue."""
        loop = asyncio.get_running_loop()
        while True:
            blobKey = await self.inQueue.get()
            startedAt = self._markBusy(workerID, blobKey)
            cpuDelta = 0.0
            hadError = False
            try:
                assert self._store is not None
                result = await obs.get_async(self._store, blobKey)
                compressed = bytes(await result.bytes_async())
                self.bytesCompressed += len(compressed)
                if self._rawOnly:
                    await self.outQueue.put((blobKey, compressed))
                else:
                    page, cpuDelta = await loop.run_in_executor(
                        self._executor, _decodeExtractedPage, compressed
                    )
                    await self.outQueue.put(page)
            except FileNotFoundError:
                self.notFound += 1
            except Exception as error:
                hadError = True
                self.errors += 1
                await self._log(
                    f"Failed to read/decode '{blobKey}' from '{self._bucket}': "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="parsed-reader",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError, cpuDelta=cpuDelta)
                self._taskDone()
