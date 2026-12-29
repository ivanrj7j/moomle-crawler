from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import obstore as obs
from compression import zstd
from obstore.store import S3Store

import src.config as config

from ..models import ExtractedPage
from .objectStorage import buildS3Store
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


def _encodeAndCompress(page: ExtractedPage, level: int) -> tuple[bytes, int, float]:
    """Serialize ExtractedPage to Protobuf and zstd-compress it, returning (blob, rawLen, cpuSec)."""
    cpuStart = time.thread_time()
    raw = page.SerializeToString()
    compressed = zstd.compress(raw, level=level)
    cpuDelta = time.thread_time() - cpuStart
    return compressed, len(raw), cpuDelta


def _decompressAndDecode(compressed: bytes) -> ExtractedPage:
    """Decompress zstd bytes and decode them back into a Protobuf ExtractedPage."""
    raw = zstd.decompress(compressed)
    page = ExtractedPage()
    page.ParseFromString(raw)
    return page


class ExtractedStorageWorker(Worker):
    """Serializes ExtractedPage Protobuf messages, zstd-compresses them, and uploads to SeaweedFS (S3)."""

    def __init__(
        self,
        concurrency: int = config.S3_PARSED_UPLOAD_CONCURRENCY,
        bucket: str = config.S3_PARSED_BUCKET,
        endpoint: str = config.S3_ENDPOINT,
        accessKey: str = config.S3_ACCESS_KEY,
        secretKey: str = config.S3_SECRET_KEY,
        compressionLevel: int = config.COMPRESSION_LEVEL,
        bufferSize: int = 256,
    ):
        """Initialize concurrent S3 uploader tasks and compression thread pool."""
        super().__init__(concurrency=concurrency)
        self._bucket = bucket
        self._endpoint = endpoint
        self._accessKey = accessKey
        self._secretKey = secretKey
        self._compressionLevel = compressionLevel

        self.inQueue: asyncio.Queue[ExtractedPage | dict] = asyncio.Queue(
            maxsize=bufferSize
        )
        self.outQueue: asyncio.Queue[dict] = asyncio.Queue(maxsize=bufferSize)
        self.bytesRaw = 0
        self.bytesUploaded = 0

        self._store: S3Store | None = None
        self._executor: ThreadPoolExecutor | None = None

    async def start(self, context: Context | None = None):
        """Initialize S3Store, compression thread pool, and uploader tasks."""
        self._context = context
        if self._store is None:
            self._store = buildS3Store(
                bucket=self._bucket,
                endpoint=self._endpoint,
                accessKey=self._accessKey,
                secretKey=self._secretKey,
            )
        if self._executor is None:
            self._executor = ThreadPoolExecutor(
                max_workers=self._concurrency,
                thread_name_prefix="moomle-parsed-s3",
            )
        await super().start(context)
        await self._log(
            f"Extracted storage worker started (bucket='{self._bucket}', "
            f"conc={self._concurrency}, level={self._compressionLevel})",
            source="parsed-s3",
        )

    async def flushPending(self) -> None:
        """Wait until all queued ExtractedPage uploads finish."""
        await self.inQueue.join()

    async def stop(self):
        """Drain queued uploads, stop worker tasks, and shut down the compression pool."""
        try:
            await super().stop()
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)
                self._executor = None
            await self._log(
                f"Extracted storage worker stopped (uploaded={self.completed:,}, "
                f"rawMb={self.bytesRaw / (1024 * 1024):.1f}, "
                f"compressedMb={self.bytesUploaded / (1024 * 1024):.1f})",
                source="parsed-s3",
            )

    async def postPage(self, page: ExtractedPage) -> None:
        """Enqueue a Protobuf ExtractedPage for compression and upload to SeaweedFS."""
        await self.inQueue.put(page)

    async def postCompressed(
        self,
        urlHashHex: str,
        url: str,
        compressed: bytes,
        rawBytes: int,
    ) -> None:
        """Enqueue an already serialized and zstd-compressed Protobuf payload for S3 upload."""
        await self.inQueue.put(
            {
                "urlHash": urlHashHex,
                "url": url,
                "compressed": compressed,
                "rawBytes": rawBytes,
            }
        )

    async def getPage(self, blobKey: str) -> ExtractedPage:
        """Fetch, decompress, and decode a stored ExtractedPage from SeaweedFS."""
        if self._store is None:
            self._store = buildS3Store(
                bucket=self._bucket,
                endpoint=self._endpoint,
                accessKey=self._accessKey,
                secretKey=self._secretKey,
            )
        result = await obs.get_async(self._store, blobKey)
        compressed = bytes(await result.bytes_async())
        return await asyncio.to_thread(_decompressAndDecode, compressed)

    async def _process(self, workerID: int):
        """Upload pre-compressed payloads directly or serialize/compress ExtractedPage messages first."""
        loop = asyncio.get_running_loop()
        while True:
            item = await self.inQueue.get()
            isPrecompressed = isinstance(item, dict)
            url = item["url"] if isPrecompressed else item.url
            startedAt = self._markBusy(workerID, url)
            cpuDelta = 0.0
            hadError = False
            try:
                assert self._store is not None
                if isPrecompressed:
                    urlHashHex = item["urlHash"]
                    compressed = item["compressed"]
                    rawLen = item["rawBytes"]
                else:
                    urlHashHex = bytes(item.urlHash).hex()
                    compressed, rawLen, cpuDelta = await loop.run_in_executor(
                        self._executor,
                        _encodeAndCompress,
                        item,
                        self._compressionLevel,
                    )
                blobKey = f"docs/{urlHashHex}.pb.zst"
                await obs.put_async(self._store, blobKey, compressed)
                self.bytesRaw += rawLen
                self.bytesUploaded += len(compressed)
                await self.outQueue.put(
                    {
                        "urlHash": urlHashHex,
                        "url": url,
                        "blobKey": blobKey,
                        "sizeBytes": len(compressed),
                        "rawBytes": rawLen,
                    }
                )
            except Exception as error:
                hadError = True
                await self._log(
                    f"Failed to upload extracted page {url} to S3 bucket '{self._bucket}': "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="parsed-s3",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError, cpuDelta=cpuDelta)
                self._taskDone()
