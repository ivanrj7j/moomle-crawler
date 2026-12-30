from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Literal

import asyncpg

import src.config as config

from ..urlUtils import hashKey16
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context

StatusMode = Literal["crawled", "extracted", "url_extracted", "indexed", "pagerank"]

_MARK_CRAWLED_SQL = """
    UPDATE urls
    SET status = 'crawled', last_crawled_at = now()
    WHERE url_hash = ANY($1::bytea[])
"""

_MARK_EXTRACTED_SQL = """
    UPDATE raw_pages
    SET status = 'processed', processed_at = now()
    WHERE url_hash = ANY($1::bytea[])
    RETURNING blob_key
"""

_MARK_URL_EXTRACTED_SQL = """
    UPDATE urls
    SET status = 'extracted'
    WHERE url_hash = ANY($1::bytea[])
"""

_MARK_INDEXED_SQL = """
    UPDATE raw_pages
    SET indexed_at = now()
    WHERE url_hash = ANY($1::bytea[])
"""

_MARK_PAGERANKED_SQL = """
    UPDATE raw_pages
    SET pagerank_at = now()
    WHERE url_hash = ANY($1::bytea[])
"""


def _hashKey(key: str) -> bytes:
    """Return a 16-byte BLAKE2b digest matching urls.url_hash."""
    return hashKey16(key)


def _modeDefaults(
    mode: StatusMode,
) -> tuple[str, int, float | None, str, str, bool]:
    """Return (sql, batchSize, flushInterval, label, logSource, returnsBlobKeys) for mode."""
    if mode == "crawled":
        return (
            _MARK_CRAWLED_SQL,
            config.POSTGRES_MARK_CRAWLED_BATCH_SIZE,
            None,
            "crawled",
            "postgres-status",
            False,
        )
    if mode == "extracted":
        return (
            _MARK_EXTRACTED_SQL,
            config.RAW_PAGE_META_BATCH_SIZE,
            config.RAW_PAGE_META_FLUSH_INTERVAL,
            "extracted (processed)",
            "raw-status",
            True,
        )
    if mode == "url_extracted":
        return (
            _MARK_URL_EXTRACTED_SQL,
            config.POSTGRES_MARK_CRAWLED_BATCH_SIZE,
            config.RAW_PAGE_META_FLUSH_INTERVAL,
            "extracted (urls)",
            "urls-extracted",
            False,
        )
    if mode == "indexed":
        return (
            _MARK_INDEXED_SQL,
            config.RAW_PAGE_META_BATCH_SIZE,
            config.RAW_PAGE_META_FLUSH_INTERVAL,
            "indexed",
            "indexed-status",
            False,
        )
    if mode == "pagerank":
        return (
            _MARK_PAGERANKED_SQL,
            config.RAW_PAGE_META_BATCH_SIZE,
            config.RAW_PAGE_META_FLUSH_INTERVAL,
            "pageranked",
            "pagerank-status",
            False,
        )
    raise ValueError(
        f"Invalid PostgresStatusWorker mode {mode!r}; "
        "expected 'crawled', 'extracted', 'url_extracted', 'indexed', or 'pagerank'"
    )


class PostgresStatusWorker(Worker):
    """Buffers url_hash digests and batch-updates status in PostgreSQL for 'crawled' or 'extracted' modes."""

    def __init__(
        self,
        mode: StatusMode = "crawled",
        dsn: str = config.DATABASE_URL,
        batchSize: int | None = None,
        flushInterval: float | None = None,
        pool: asyncpg.Pool | None = None,
        onUpdated: Callable[[list[str]], Awaitable[None]] | None = None,
    ):
        """Initialize the single-task status updater for urls ('crawled') or raw_pages ('extracted')."""
        sql, defaultBatch, defaultInterval, label, logSource, returnsBlobKeys = (
            _modeDefaults(mode)
        )
        super().__init__(concurrency=1)
        self._mode = mode
        self._sql = sql
        self._label = label
        self._logSource = logSource
        self._returnsBlobKeys = returnsBlobKeys
        self._dsn = dsn
        self._batchSize = defaultBatch if batchSize is None else batchSize
        self._flushInterval = (
            defaultInterval if flushInterval is None else flushInterval
        )
        self._onUpdated = onUpdated
        self._pool: asyncpg.Pool | None = pool
        self._ownsPool = False
        self._buffer: list[bytes] = []

    async def start(self, context: Context | None = None):
        """Attach to an existing/shared Postgres pool (or open one) and start the batch updater."""
        if self._pool is None:
            if (
                context is not None
                and context.postgresURLWorker is not None
                and context.postgresURLWorker.pool is not None
            ):
                self._pool = context.postgresURLWorker.pool
                self._ownsPool = False
            else:
                self._pool = await asyncpg.create_pool(
                    dsn=self._dsn, min_size=1, max_size=2
                )
                self._ownsPool = True
        await super().start(context)

    async def stop(self):
        """Drain queued hashes, flush any remaining batch to PostgreSQL, and close the pool if owned."""
        try:
            await super().stop()
            if self._buffer:
                await self._flush(reason="shutdown")
        finally:
            if self._ownsPool and self._pool is not None:
                await self._pool.close()
                self._pool = None

    async def markCrawled(self, url: str) -> None:
        """Enqueue a successfully crawled URL to be marked status='crawled'."""
        frontier = self._context.frontier if self._context is not None else None
        key = frontier.canonicalKey(url) if frontier is not None else url.strip()
        await self.inQueue.put(_hashKey(key))

    async def markExtracted(self, urlHash: bytes | str) -> None:
        """Enqueue an extracted raw-page url_hash (bytes or hex string) to be marked processed."""
        digest = bytes.fromhex(urlHash) if isinstance(urlHash, str) else urlHash
        if digest:
            await self.inQueue.put(digest)

    async def markIndexed(self, urlHash: bytes | str) -> None:
        """Enqueue a flushed or skipped raw-page url_hash to set indexed_at = now()."""
        digest = bytes.fromhex(urlHash) if isinstance(urlHash, str) else urlHash
        if digest:
            await self.inQueue.put(digest)

    async def markIndexedBatch(self, urlHashes: list[bytes]) -> None:
        """Enqueue a batch of flushed raw-page url_hash digests to set indexed_at = now()."""
        for digest in urlHashes:
            if digest:
                await self.inQueue.put(digest)

    async def markPageRankedBatch(self, urlHashes: list[bytes]) -> None:
        """Enqueue a batch of flushed raw-page url_hash digests to set pagerank_at = now()."""
        for digest in urlHashes:
            if digest:
                await self.inQueue.put(digest)

    async def markHash(self, urlHash: bytes) -> None:
        """Enqueue a pre-hashed 16-byte url_hash digest for batch status update."""
        if urlHash:
            await self.inQueue.put(urlHash)

    async def flushPending(self) -> None:
        """Drain queued hashes and flush any buffered batch without closing the pool."""
        await self.inQueue.join()
        if self._buffer:
            await self._flush(reason="shutdown")

    async def _flush(self, reason: str) -> None:
        """Batch-update status for all buffered url_hash digests and invoke onUpdated if set."""
        if not self._buffer or self._pool is None:
            return

        batch = self._buffer
        self._buffer = []
        count = len(batch)
        t0 = time.perf_counter()
        blobKeys: list[str] = []
        try:
            async with self._pool.acquire() as conn:
                if self._returnsBlobKeys:
                    rows = await conn.fetch(self._sql, batch)
                    updated = len(rows)
                    if self._onUpdated is not None and rows:
                        blobKeys = [row["blob_key"] for row in rows if row["blob_key"]]
                else:
                    status = await conn.execute(self._sql, batch)
                    # asyncpg returns "UPDATE <N>".
                    updated = int(status.rsplit(" ", 1)[-1]) if status else 0
        except Exception as error:
            self._buffer = batch + self._buffer
            self.workerStats[0].errors += count
            await self._log(
                f"Failed to mark {count:,} rows as {self._label} in PostgreSQL "
                f"(reason={reason}): {type(error).__name__}: {error}",
                level="ERROR",
                source=self._logSource,
            )
            return

        if blobKeys and self._onUpdated is not None:
            await self._onUpdated(blobKeys)

        elapsedMs = (time.perf_counter() - t0) * 1000.0
        self.completed += updated
        self.workerStats[0].completed += updated
        await self._log(
            f"Marked {count:,} rows as {self._label} in PostgreSQL in {elapsedMs:.0f}ms "
            f"(reason={reason}, updated={updated:,}, total={self.completed:,})",
            source=self._logSource,
        )

    async def _process(self, workerID: int):
        """Continuously pop url_hash digests and flush on batchSize or flushInterval."""
        lastFlush = time.monotonic()
        while True:
            if not self._buffer or self._flushInterval is None:
                urlHash = await self.inQueue.get()
                if not self._buffer:
                    lastFlush = time.monotonic()
            else:
                remaining = self._flushInterval - (time.monotonic() - lastFlush)
                if remaining <= 0:
                    await self._flush(reason="timer")
                    lastFlush = time.monotonic()
                    continue
                try:
                    urlHash = await asyncio.wait_for(
                        self.inQueue.get(), timeout=remaining
                    )
                except TimeoutError:
                    await self._flush(reason="timer")
                    lastFlush = time.monotonic()
                    continue

            self._buffer.append(urlHash)
            self.inQueue.task_done()
            if len(self._buffer) >= self._batchSize:
                await self._flush(reason="batch")
                lastFlush = time.monotonic()
