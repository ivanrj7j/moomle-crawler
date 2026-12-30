from __future__ import annotations

import asyncio
import contextlib
import json
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import obstore as obs
from aiokafka import AIOKafkaConsumer
from compression import zstd
from obstore.store import S3Store

import src.config as config

from .objectStorage import buildS3Store
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


def _decompressHtml(compressed: bytes) -> tuple[str, int, float]:
    """Decompress zstd HTML bytes into UTF-8 text and return (html, rawLen, cpuSec)."""
    cpuStart = time.thread_time()
    raw = zstd.decompress(compressed)
    html = raw.decode("utf-8", errors="ignore")
    cpuDelta = time.thread_time() - cpuStart
    return html, len(raw), cpuDelta


class RawPageDecompressorWorker(Worker):
    """Consumes raw-page pointers from Kafka, fetches zstd blobs from SeaweedFS, and decompresses them."""

    def __init__(
        self,
        concurrency: int = config.RAW_PAGE_DECOMPRESS_CONCURRENCY,
        bufferSize: int = config.RAW_PAGE_DECOMPRESS_BUFFER_SIZE,
        bootstrapServers: str = config.KAFKA_BOOTSTRAP_SERVERS,
        topic: str = config.KAFKA_RAW_PAGES_TOPIC,
        groupId: str = config.KAFKA_RAW_PAGES_GROUP_ID,
        autoOffsetReset: str = config.KAFKA_AUTO_OFFSET_RESET,
        bucket: str = config.S3_BUCKET,
        endpoint: str = config.S3_ENDPOINT,
        accessKey: str = config.S3_ACCESS_KEY,
        secretKey: str = config.S3_SECRET_KEY,
        pollTimeoutMs: int = 500,
        maxPollRecords: int = 64,
        startTimeout: float = 20.0,
        rawOnly: bool = False,
    ):
        """Initialize the Kafka consumer, SeaweedFS store settings, and decompression thread pool."""
        super().__init__(concurrency=concurrency)
        self._bufferSize = bufferSize
        self._bootstrapServers = bootstrapServers
        self._topic = topic
        self._groupId = groupId
        self._autoOffsetReset = autoOffsetReset
        self._bucket = bucket
        self._endpoint = endpoint
        self._accessKey = accessKey
        self._secretKey = secretKey
        self._pollTimeoutMs = pollTimeoutMs
        self._maxPollRecords = maxPollRecords
        self._startTimeout = startTimeout
        self._rawOnly = rawOnly

        self.inQueue = asyncio.Queue(maxsize=bufferSize)
        self.outQueue = asyncio.Queue(maxsize=bufferSize)
        self.fetched = 0
        self.bytesCompressed = 0
        self.bytesDecompressed = 0

        self._consumer: AIOKafkaConsumer | None = None
        self._store: S3Store | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._consumeTask: asyncio.Task | None = None

    async def start(self, context: Context | None = None):
        """Start the Kafka consumer, SeaweedFS store client, thread executor, and worker pool."""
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
                max_workers=self._concurrency,
                thread_name_prefix="moomle-decompress",
            )
        if self._consumer is None:
            consumer = AIOKafkaConsumer(
                self._topic,
                bootstrap_servers=self._bootstrapServers,
                group_id=self._groupId,
                auto_offset_reset=self._autoOffsetReset,
                enable_auto_commit=True,
            )
            try:
                await asyncio.wait_for(consumer.start(), timeout=self._startTimeout)
            except TimeoutError as error:
                with contextlib.suppress(Exception):
                    await consumer.stop()
                if self._executor is not None:
                    self._executor.shutdown(wait=False, cancel_futures=True)
                    self._executor = None
                raise TimeoutError(
                    f"Kafka raw-pages consumer timed out after {self._startTimeout:.0f}s "
                    f"joining group '{self._groupId}' on '{self._topic}'"
                ) from error
            except BaseException:
                with contextlib.suppress(Exception):
                    await consumer.stop()
                if self._executor is not None:
                    self._executor.shutdown(wait=False, cancel_futures=True)
                    self._executor = None
                raise
            self._consumer = consumer

        await super().start(context)
        self._consumeTask = asyncio.create_task(self._consumeLoop())
        await self._log(
            f"Raw-page decompressor started (topic='{self._topic}', group='{self._groupId}', "
            f"conc={self._concurrency}, bufferSize={self._bufferSize})",
            source="raw-decompressor",
        )

    async def stop(self):
        """Stop Kafka polling, cancel worker tasks, shut down thread pool, and close consumer."""
        tasks: list[asyncio.Task] = []
        if self._consumeTask is not None:
            self._consumeTask.cancel()
            tasks.append(self._consumeTask)
        for task in self._tasks:
            task.cancel()
            tasks.append(task)

        try:
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            self._consumeTask = None
            self._tasks = []
            if self._executor is not None:
                self._executor.shutdown(wait=True)
                self._executor = None
            if self._consumer is not None:
                await self._consumer.stop()
                self._consumer = None
            await self._log(
                f"Raw-page decompressor stopped (fetched={self.fetched:,}, "
                f"completed={self.completed:,}, "
                f"compressedMb={self.bytesCompressed / (1024 * 1024):.1f}, "
                f"decompressedMb={self.bytesDecompressed / (1024 * 1024):.1f})",
                source="raw-decompressor",
            )

    async def getPage(self) -> dict:
        """Pop the next decompressed page dict ready for downstream extraction."""
        page = await self.outQueue.get()
        self.outQueue.task_done()
        return page

    async def _consumeLoop(self) -> None:
        """Poll JSON claim-check pointers from Kafka with bounded backpressure into inQueue."""
        while True:
            if self._consumer is None:
                await asyncio.sleep(0.05)
                continue

            freeSpace = self._bufferSize - self.inQueue.qsize()
            if freeSpace <= 0:
                await asyncio.sleep(0.05)
                continue

            try:
                batches = await self._consumer.getmany(
                    timeout_ms=self._pollTimeoutMs,
                    max_records=min(freeSpace, self._maxPollRecords),
                )
            except Exception as error:
                await self._log(
                    f"Failed to poll Kafka topic '{self._topic}': "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="raw-decompressor",
                )
                await asyncio.sleep(1.0)
                continue

            for records in batches.values():
                for record in records:
                    if not record.value:
                        continue
                    try:
                        pointer = json.loads(record.value.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError) as error:
                        await self._log(
                            f"Skipping invalid raw-page pointer: {type(error).__name__}: {error}",
                            level="WARNING",
                            source="raw-decompressor",
                        )
                        continue
                    if not pointer.get("blob_key") or not pointer.get("url"):
                        continue
                    await self.inQueue.put(pointer)
                    self.fetched += 1

    async def _process(self, workerID: int):
        """Fetch compressed blob from SeaweedFS, decompress off the event loop, and push to outQueue."""
        loop = asyncio.get_running_loop()
        while True:
            pointer = await self.inQueue.get()
            url = pointer["url"]
            blobKey = pointer["blob_key"]
            startedAt = self._markBusy(workerID, url)
            cpuDelta = 0.0
            hadError = False
            try:
                assert self._store is not None
                result = await obs.get_async(self._store, blobKey)
                compressed = bytes(await result.bytes_async())
                self.bytesCompressed += len(compressed)
                if self._rawOnly:
                    await self.outQueue.put(
                        {
                            "url_hash": pointer.get("url_hash", ""),
                            "url": url,
                            "blob_key": blobKey,
                            "size_bytes": len(compressed),
                            "compressed": compressed,
                        }
                    )
                else:
                    html, rawLen, cpuDelta = await loop.run_in_executor(
                        self._executor, _decompressHtml, compressed
                    )
                    self.bytesDecompressed += rawLen
                    await self.outQueue.put(
                        {
                            "url_hash": pointer.get("url_hash", ""),
                            "url": url,
                            "blob_key": blobKey,
                            "size_bytes": len(compressed),
                            "raw_bytes": rawLen,
                            "html": html,
                        }
                    )
            except Exception as error:
                hadError = True
                await self._log(
                    f"Failed to fetch/decompress '{blobKey}' ({url}): "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="raw-decompressor",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError, cpuDelta=cpuDelta)
                self._taskDone()
