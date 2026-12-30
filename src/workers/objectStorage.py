from __future__ import annotations

import asyncio
import hashlib
import time
from typing import TYPE_CHECKING

import asyncpg
import obstore as obs
from obstore.store import S3Store

import src.config as config

from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context

_UPSERT_RAW_PAGE_SQL = """
    INSERT INTO raw_pages (url_hash, url, blob_key, size_bytes, status, fetched_at)
    SELECT u.url_hash, u.url, u.blob_key, u.size_bytes, 'stored', now()
    FROM unnest($1::bytea[], $2::text[], $3::text[], $4::integer[])
        AS u(url_hash, url, blob_key, size_bytes)
    ON CONFLICT (url_hash) DO UPDATE
        SET blob_key = EXCLUDED.blob_key,
            size_bytes = EXCLUDED.size_bytes,
            status = 'stored',
            fetched_at = now(),
            queued_at = NULL
"""


def _hashKey(key: str) -> bytes:
    """Return a 16-byte BLAKE2b digest matching raw_pages.url_hash."""
    return hashlib.blake2b(key.encode("utf-8"), digest_size=16).digest()


def buildS3Store(
    bucket: str = config.S3_BUCKET,
    endpoint: str = config.S3_ENDPOINT,
    accessKey: str = config.S3_ACCESS_KEY,
    secretKey: str = config.S3_SECRET_KEY,
) -> S3Store:
    """Create an obstore S3Store pointing at SeaweedFS (or any S3-compatible endpoint)."""
    clientOptions = {"allow_http": endpoint.startswith("http://")}
    if accessKey and secretKey:
        return S3Store(
            bucket=bucket,
            endpoint=endpoint,
            access_key_id=accessKey,
            secret_access_key=secretKey,
            region="us-east-1",
            virtual_hosted_style_request=False,
            client_options=clientOptions,
        )
    return S3Store(
        bucket=bucket,
        endpoint=endpoint,
        region="us-east-1",
        virtual_hosted_style_request=False,
        skip_signature=True,
        client_options=clientOptions,
    )


class ObjectStorageWorker(Worker):
    """Uploads zstd-compressed HTML blobs to SeaweedFS (S3) and records pointers in raw_pages."""

    def __init__(
        self,
        concurrency: int = config.S3_UPLOAD_CONCURRENCY,
        bucket: str = config.S3_BUCKET,
        endpoint: str = config.S3_ENDPOINT,
        accessKey: str = config.S3_ACCESS_KEY,
        secretKey: str = config.S3_SECRET_KEY,
        dsn: str = config.DATABASE_URL,
        metaBatchSize: int = config.RAW_PAGE_META_BATCH_SIZE,
        metaFlushInterval: float = config.RAW_PAGE_META_FLUSH_INTERVAL,
    ):
        """Initialize concurrent S3 uploader tasks and batched raw_pages metadata writer."""
        super().__init__(concurrency=concurrency)
        self._bucket = bucket
        self._endpoint = endpoint
        self._accessKey = accessKey
        self._secretKey = secretKey
        self._dsn = dsn
        self._metaBatchSize = metaBatchSize
        self._metaFlushInterval = metaFlushInterval

        self._store: S3Store | None = None
        self._pool: asyncpg.Pool | None = None
        self._ownsPool = False
        self._metaBuffer: list[tuple[bytes, str, str, int]] = []
        self._metaQueue: asyncio.Queue[tuple[bytes, str, str, int]] = asyncio.Queue()
        self._metaTask: asyncio.Task | None = None
        self.metaSaved = 0
        self.bytesUploaded = 0

    async def start(self, context: Context | None = None):
        """Initialize S3Store, attach (or open) Postgres pool, and launch upload + metadata tasks."""
        if self._store is None:
            self._store = buildS3Store(
                bucket=self._bucket,
                endpoint=self._endpoint,
                accessKey=self._accessKey,
                secretKey=self._secretKey,
            )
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
        self._metaTask = asyncio.create_task(self._metaLoop())

    async def flushPending(self) -> None:
        """Drain uploads and metadata buffer into PostgreSQL without closing the shared pool."""
        await self.inQueue.join()
        await self._metaQueue.join()
        if self._metaBuffer:
            await self._flushMeta(reason="shutdown")

    async def stop(self):
        """Drain uploads, flush remaining raw_pages metadata, cancel tasks, and close owned pool."""
        try:
            await super().stop()
            await self._metaQueue.join()
            if self._metaTask is not None:
                self._metaTask.cancel()
                await asyncio.gather(self._metaTask, return_exceptions=True)
                self._metaTask = None
            if self._metaBuffer:
                await self._flushMeta(reason="shutdown")
        finally:
            if self._ownsPool and self._pool is not None:
                await self._pool.close()
                self._pool = None

    async def postPage(self, url: str, compressed: bytes) -> None:
        """Queue a zstd-compressed HTML page for async upload to S3."""
        await self.inQueue.put((url, compressed))

    async def getPage(self, blobKey: str) -> bytes:
        """Retrieve a stored compressed HTML blob from S3 by blobKey."""
        if self._store is None:
            self._store = buildS3Store(
                bucket=self._bucket,
                endpoint=self._endpoint,
                accessKey=self._accessKey,
                secretKey=self._secretKey,
            )
        result = await obs.get_async(self._store, blobKey)
        return bytes(await result.bytes_async())

    async def getStatusCounts(self) -> dict[str, int]:
        """Return {status: count} for all rows currently stored in raw_pages."""
        if self._pool is None:
            return {}
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT status, count(*) AS cnt FROM raw_pages GROUP BY status"
            )
        return {row["status"]: int(row["cnt"]) for row in rows}

    async def _process(self, workerID: int):
        """Upload compressed HTML blobs to SeaweedFS and enqueue metadata for PostgreSQL."""
        while True:
            url, compressed = await self.inQueue.get()
            startedAt = self._markBusy(workerID, url)
            hadError = False
            try:
                assert self._store is not None
                frontier = self._context.frontier if self._context is not None else None
                key = (
                    frontier.canonicalKey(url) if frontier is not None else url.strip()
                )
                urlHash = _hashKey(key)
                blobKey = f"pages/{urlHash.hex()}.zst"

                await obs.put_async(self._store, blobKey, compressed)
                self.bytesUploaded += len(compressed)
                await self._metaQueue.put((urlHash, url, blobKey, len(compressed)))
            except Exception as error:
                hadError = True
                await self._log(
                    f"Failed to upload {url} to S3 bucket '{self._bucket}': "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="s3",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError)
                self._taskDone()

    async def _flushMeta(self, reason: str) -> None:
        """Batch-upsert uploaded blob pointers into raw_pages and wake the Kafka refiller."""
        if not self._metaBuffer or self._pool is None:
            return

        batch = self._metaBuffer
        self._metaBuffer = []
        count = len(batch)
        t0 = time.perf_counter()
        try:
            # Deduplicate within the batch so ON CONFLICT DO UPDATE never hits the same key twice.
            deduped = list({row[0]: row for row in batch}.values())
            hashes, urls, blobKeys, sizes = zip(*deduped, strict=True)
            async with self._pool.acquire() as conn:
                await conn.execute(_UPSERT_RAW_PAGE_SQL, hashes, urls, blobKeys, sizes)
        except Exception as error:
            self._metaBuffer = batch + self._metaBuffer
            await self._log(
                f"Failed to save {count:,} raw_pages rows (reason={reason}): "
                f"{type(error).__name__}: {error}",
                level="ERROR",
                source="s3",
            )
            return

        elapsedMs = (time.perf_counter() - t0) * 1000.0
        self.metaSaved += count
        await self._log(
            f"Stored {count:,} raw_pages pointers in PostgreSQL in {elapsedMs:.0f}ms "
            f"(reason={reason}, total={self.metaSaved:,})",
            source="s3",
        )
        if (
            self._context is not None
            and self._context.rawPageRefillerWorker is not None
        ):
            self._context.rawPageRefillerWorker.wake()

    async def _metaLoop(self) -> None:
        """Batch raw_pages inserts by metaBatchSize or metaFlushInterval from the first buffered row."""
        lastFlush = time.monotonic()
        while True:
            if not self._metaBuffer:
                row = await self._metaQueue.get()
                lastFlush = time.monotonic()
            else:
                remaining = self._metaFlushInterval - (time.monotonic() - lastFlush)
                if remaining <= 0:
                    await self._flushMeta(reason="timer")
                    lastFlush = time.monotonic()
                    continue
                try:
                    row = await asyncio.wait_for(
                        self._metaQueue.get(), timeout=remaining
                    )
                except TimeoutError:
                    await self._flushMeta(reason="timer")
                    lastFlush = time.monotonic()
                    continue

            self._metaBuffer.append(row)
            self._metaQueue.task_done()
            if len(self._metaBuffer) >= self._metaBatchSize:
                await self._flushMeta(reason="batch")
                lastFlush = time.monotonic()
