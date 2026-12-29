from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import TYPE_CHECKING

import obstore as obs
from obstore.store import S3Store

import src.config as config

from .objectStorage import buildS3Store
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


class ObjectDeleterWorker(Worker):
    """Deletes objects from one or more SeaweedFS (S3) buckets via lazily cached S3Store clients."""

    def __init__(
        self,
        concurrency: int = config.S3_DELETE_CONCURRENCY,
        bucket: str = config.S3_BUCKET,
        endpoint: str = config.S3_ENDPOINT,
        accessKey: str = config.S3_ACCESS_KEY,
        secretKey: str = config.S3_SECRET_KEY,
        bufferSize: int = 4096,
    ):
        """Initialize concurrent S3 delete workers with a default target bucket."""
        super().__init__(concurrency=concurrency)
        self._defaultBucket = bucket
        self._endpoint = endpoint
        self._accessKey = accessKey
        self._secretKey = secretKey

        self.inQueue: asyncio.Queue[tuple[str, str]] = asyncio.Queue(maxsize=bufferSize)
        self.deleted = 0
        self.deletedByBucket: dict[str, int] = {}
        self.notFound = 0
        self.errors = 0

        self._stores: dict[str, S3Store] = {}

    def _getStore(self, bucket: str) -> S3Store:
        """Return a cached S3Store client for bucket, creating it on first use."""
        store = self._stores.get(bucket)
        if store is None:
            store = buildS3Store(
                bucket=bucket,
                endpoint=self._endpoint,
                accessKey=self._accessKey,
                secretKey=self._secretKey,
            )
            self._stores[bucket] = store
        return store

    async def start(self, context: Context | None = None):
        """Pre-warm the default bucket S3Store and spawn concurrent object delete worker tasks."""
        self._context = context
        self._getStore(self._defaultBucket)
        await super().start(context)
        await self._log(
            f"Object deleter started (defaultBucket='{self._defaultBucket}', conc={self._concurrency})",
            source="s3-deleter",
        )

    async def flushPending(self) -> None:
        """Wait until all queued S3 object deletions complete."""
        await self.inQueue.join()

    async def stop(self):
        """Drain queued deletions, stop worker tasks, and log cumulative counts."""
        try:
            await super().stop()
        finally:
            await self._log(
                f"Object deleter stopped (deleted={self.deleted:,}, "
                f"byBucket={self.deletedByBucket}, "
                f"notFound={self.notFound:,}, errors={self.errors:,})",
                source="s3-deleter",
            )

    async def deleteKey(self, blobKey: str, bucket: str | None = None) -> None:
        """Enqueue a single S3 object key for deletion from bucket (or defaultBucket)."""
        if blobKey:
            targetBucket = bucket or self._defaultBucket
            await self.inQueue.put((targetBucket, blobKey))

    async def deleteKeys(
        self, blobKeys: Iterable[str], bucket: str | None = None
    ) -> None:
        """Enqueue a batch of S3 object keys for deletion from bucket (or defaultBucket)."""
        targetBucket = bucket or self._defaultBucket
        for blobKey in blobKeys:
            if blobKey:
                await self.inQueue.put((targetBucket, blobKey))

    async def _process(self, workerID: int):
        """Pop (bucket, blobKey) pairs from inQueue and delete them from SeaweedFS."""
        while True:
            bucket, blobKey = await self.inQueue.get()
            startedAt = self._markBusy(workerID, f"{bucket}/{blobKey}")
            hadError = False
            try:
                store = self._getStore(bucket)
                await obs.delete_async(store, blobKey)
                self.deleted += 1
                self.deletedByBucket[bucket] = self.deletedByBucket.get(bucket, 0) + 1
            except FileNotFoundError:
                self.notFound += 1
            except Exception as error:
                hadError = True
                self.errors += 1
                await self._log(
                    f"Failed to delete '{blobKey}' from S3 bucket '{bucket}': "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="s3-deleter",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError)
                self._taskDone()
