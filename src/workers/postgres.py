from __future__ import annotations

import asyncio
import hashlib
import time
from collections import OrderedDict
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import asyncpg

import src.config as config

from ..frontier.hostUtils import groupHost
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context

_INSERT_SQL = """
    INSERT INTO urls (url_hash, url, host, priority)
    SELECT * FROM unnest($1::bytea[], $2::text[], $3::text[], $4::smallint[])
    ON CONFLICT (url_hash) DO NOTHING
"""


def _hashKey(key: str) -> bytes:
    """Return a 16-byte BLAKE2b digest for compact PRIMARY KEY deduplication."""
    return hashlib.blake2b(key.encode("utf-8"), digest_size=16).digest()


def _extractHost(url: str) -> str:
    """Return the grouped base domain for url (falling back to raw netloc)."""
    netloc = urlparse(url).netloc.lower().split(":", 1)[0]
    return groupHost(netloc) if netloc else ""


class PostgresURLWorker(Worker):
    """Buffers discovered URLs and batch-inserts unique rows into PostgreSQL."""

    def __init__(
        self,
        dsn: str = config.DATABASE_URL,
        batchSize: int = config.POSTGRES_URL_BATCH_SIZE,
        flushInterval: float = config.POSTGRES_URL_FLUSH_INTERVAL,
        minPoolSize: int = 1,
        maxPoolSize: int = 4,
        maxSubmittedKeys: int = config.POSTGRES_SUBMITTED_KEYS_MAX,
    ):
        """Initialize the single-task PostgreSQL URL writer with batch and timer thresholds."""
        super().__init__(concurrency=1)
        self._dsn = dsn
        self._batchSize = batchSize
        self._flushInterval = flushInterval
        self._minPoolSize = minPoolSize
        self._maxPoolSize = maxPoolSize
        self._maxSubmittedKeys = max(0, maxSubmittedKeys)
        self._pool: asyncpg.Pool | None = None
        self._buffer: list[tuple[bytes, str, str, int]] = []
        self._submittedKeys: OrderedDict[str, None] = OrderedDict()

    @property
    def pool(self) -> asyncpg.Pool | None:
        """Expose the shared asyncpg pool so downstream workers (e.g. KafkaWorker) can reuse it."""
        return self._pool

    async def getStatusCounts(self) -> dict[str, int]:
        """Return {status: count} for all rows currently stored in the urls table."""
        if self._pool is None:
            return {}
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT status, count(*) AS cnt FROM urls GROUP BY status"
            )
        return {row["status"]: int(row["cnt"]) for row in rows}

    async def filterUncrawled(self, urls: list[str]) -> list[str]:
        """Return only URLs from urls that are not already marked status='crawled' in PostgreSQL."""
        if not urls or self._pool is None:
            return list(urls)
        frontier = self._context.frontier if self._context is not None else None
        pairs = [
            (
                u,
                _hashKey(
                    frontier.canonicalKey(u) if frontier is not None else u.strip()
                ),
            )
            for u in urls
        ]
        hashes = [h for _, h in pairs]
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT url_hash FROM urls WHERE url_hash = ANY($1::bytea[]) AND status = 'crawled'",
                hashes,
            )
        crawled = {bytes(row["url_hash"]) for row in rows}
        return [u for u, h in pairs if h not in crawled]

    async def flushPending(self) -> None:
        """Drain queued rows and flush any buffered batch into PostgreSQL without closing the pool."""
        await self.inQueue.join()
        if self._buffer:
            await self._flush(reason="shutdown")

    async def start(self, context: Context | None = None):
        """Create the asyncpg connection pool and start the batching writer task."""
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                dsn=self._dsn,
                min_size=self._minPoolSize,
                max_size=self._maxPoolSize,
            )
        await super().start(context)

    async def stop(self):
        """Drain queued URLs, flush any leftover buffer to PostgreSQL, and close the pool."""
        try:
            await super().stop()
            if self._buffer:
                await self._flush(reason="shutdown")
        finally:
            if self._pool is not None:
                await self._pool.close()
                self._pool = None

    def _isSubmitted(self, key: str) -> bool:
        """Return True if key is in the rolling LRU cache, refreshing its recency on hit."""
        if key in self._submittedKeys:
            self._submittedKeys.move_to_end(key)
            return True
        return False

    def _recordSubmittedKey(self, key: str) -> None:
        """Record key in the bounded LRU rolling cache, evicting the oldest entry if over capacity."""
        if self._maxSubmittedKeys <= 0:
            return
        self._submittedKeys[key] = None
        if len(self._submittedKeys) > self._maxSubmittedKeys:
            self._submittedKeys.popitem(last=False)

    async def postURL(self, url: str, priority: int = 0) -> None:
        """Deduplicate against frontier.seen and bounded submittedKeys, then queue url for PostgreSQL."""
        frontier = self._context.frontier if self._context is not None else None
        if frontier is not None:
            key = frontier.canonicalKey(url)
            if key in frontier.seen or self._isSubmitted(key):
                return
            self._recordSubmittedKey(key)
        else:
            key = url.strip()
            if self._isSubmitted(key):
                return
            self._recordSubmittedKey(key)

        row = (_hashKey(key), url, _extractHost(url), priority)
        await self.inQueue.put(row)

    async def _flush(self, reason: str) -> None:
        """Bulk-insert buffered URL rows into PostgreSQL and log the outcome."""
        if not self._buffer or self._pool is None:
            return

        batch = self._buffer
        self._buffer = []
        count = len(batch)
        t0 = time.perf_counter()
        try:
            hashes, urls, hosts, priorities = zip(*batch, strict=True)
            async with self._pool.acquire() as conn:
                await conn.execute(_INSERT_SQL, hashes, urls, hosts, priorities)
        except Exception as error:
            self._buffer = batch + self._buffer
            self.workerStats[0].errors += count
            await self._log(
                f"Failed to save {count:,} URLs to PostgreSQL "
                f"(reason={reason}): {type(error).__name__}: {error}",
                level="ERROR",
                source="postgres",
            )
            return

        elapsedMs = (time.perf_counter() - t0) * 1000.0
        self.completed += count
        self.workerStats[0].completed += count
        await self._log(
            f"Saved {count:,} URLs to PostgreSQL in {elapsedMs:.0f}ms "
            f"(reason={reason}, total={self.completed:,})",
            source="postgres",
        )
        if self._context is not None and self._context.kafkaURLWorker is not None:
            self._context.kafkaURLWorker.wake()

    async def _process(self, workerID: int):
        """Buffer rows and flush whenever batchSize is hit or flushInterval elapses from the first row."""
        lastFlush = time.monotonic()
        while True:
            if not self._buffer:
                row = await self.inQueue.get()
                lastFlush = time.monotonic()
            else:
                remaining = self._flushInterval - (time.monotonic() - lastFlush)
                if remaining <= 0:
                    await self._flush(reason="timer")
                    lastFlush = time.monotonic()
                    continue

                try:
                    row = await asyncio.wait_for(self.inQueue.get(), timeout=remaining)
                except TimeoutError:
                    await self._flush(reason="timer")
                    lastFlush = time.monotonic()
                    continue

            self._buffer.append(row)
            self.inQueue.task_done()
            if len(self._buffer) >= self._batchSize:
                await self._flush(reason="batch")
                lastFlush = time.monotonic()
