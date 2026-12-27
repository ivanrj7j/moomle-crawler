from __future__ import annotations

import hashlib
import time
from typing import TYPE_CHECKING

import asyncpg

import src.config as config

from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context

_MARK_CRAWLED_SQL = """
    UPDATE urls
    SET status = 'crawled', last_crawled_at = now()
    WHERE url_hash = ANY($1::bytea[])
"""


def _hashKey(key: str) -> bytes:
    """Return a 16-byte BLAKE2b digest matching urls.url_hash."""
    return hashlib.blake2b(key.encode("utf-8"), digest_size=16).digest()


class PostgresStatusWorker(Worker):
    """Buffers crawled URLs and batch-updates status='crawled' in PostgreSQL every batchSize URLs."""

    def __init__(
        self,
        dsn: str = config.DATABASE_URL,
        batchSize: int = config.POSTGRES_MARK_CRAWLED_BATCH_SIZE,
    ):
        """Initialize the single-task crawled-status updater reusing the shared Postgres pool if available."""
        super().__init__(concurrency=1)
        self._dsn = dsn
        self._batchSize = batchSize
        self._pool: asyncpg.Pool | None = None
        self._ownsPool = False
        self._buffer: list[bytes] = []

    async def start(self, context: Context | None = None):
        """Attach to context.postgresURLWorker.pool (or open a pool) and start the batch updater."""
        if (
            context is not None
            and context.postgresURLWorker is not None
            and context.postgresURLWorker.pool is not None
        ):
            self._pool = context.postgresURLWorker.pool
            self._ownsPool = False
        elif self._pool is None:
            self._pool = await asyncpg.create_pool(
                dsn=self._dsn, min_size=1, max_size=2
            )
            self._ownsPool = True
        await super().start(context)

    async def stop(self):
        """Drain queued URLs, flush any remaining batch to PostgreSQL, and close the pool if owned."""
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

    async def flushPending(self) -> None:
        """Drain queued hashes and flush any buffered batch without closing the pool."""
        await self.inQueue.join()
        if self._buffer:
            await self._flush(reason="shutdown")

    async def _flush(self, reason: str) -> None:
        """Batch-update status='crawled' and last_crawled_at for all buffered url_hash digests."""
        if not self._buffer or self._pool is None:
            return

        batch = self._buffer
        self._buffer = []
        count = len(batch)
        t0 = time.perf_counter()
        try:
            async with self._pool.acquire() as conn:
                status = await conn.execute(_MARK_CRAWLED_SQL, batch)
        except Exception as error:
            self.workerStats[0].errors += count
            await self._log(
                f"Failed to mark {count:,} URLs as crawled in PostgreSQL "
                f"(reason={reason}): {type(error).__name__}: {error}",
                level="ERROR",
                source="postgres-status",
            )
            return

        # asyncpg returns "UPDATE <N>".
        updated = int(status.rsplit(" ", 1)[-1]) if status else 0
        elapsedMs = (time.perf_counter() - t0) * 1000.0
        self.completed += updated
        self.workerStats[0].completed += updated
        await self._log(
            f"Marked {count:,} URLs as crawled in PostgreSQL in {elapsedMs:.0f}ms "
            f"(reason={reason}, updated={updated:,}, total={self.completed:,})",
            source="postgres-status",
        )

    async def _process(self, workerID: int):
        """Continuously pop url_hash digests and flush every batchSize crawled URLs."""
        while True:
            urlHash = await self.inQueue.get()
            self._buffer.append(urlHash)
            self.inQueue.task_done()
            if len(self._buffer) >= self._batchSize:
                await self._flush(reason="batch")
