from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

from aiokafka import AIOKafkaProducer

import src.config as config

from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


class KafkaURLWorker(Worker):
    """Buffers discovered URLs and publishes them to Kafka every batchSize URLs or flushInterval seconds."""

    def __init__(
        self,
        bootstrapServers: str = config.KAFKA_BOOTSTRAP_SERVERS,
        topic: str = config.KAFKA_URLS_TOPIC,
        batchSize: int = config.KAFKA_URL_BATCH_SIZE,
        flushInterval: float = config.KAFKA_URL_FLUSH_INTERVAL,
        compressionType: str = "gzip",
    ):
        """Initialize the single-task Kafka URL producer with batch-size and timer thresholds."""
        super().__init__(concurrency=1)
        self._bootstrapServers = bootstrapServers
        self._topic = topic
        self._batchSize = batchSize
        self._flushInterval = flushInterval
        self._compressionType = compressionType
        self._producer: AIOKafkaProducer | None = None
        self._buffer: list[str] = []
        self._publishedKeys: set[str] = set()

    async def start(self, context: Context | None = None):
        """Create and start the AIOKafkaProducer, then launch the batching worker task."""
        if self._producer is None:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrapServers,
                compression_type=self._compressionType,
            )
            await self._producer.start()
        await super().start(context)

    async def stop(self):
        """Drain queued URLs, flush any remaining buffer to Kafka, and stop the producer."""
        try:
            await super().stop()
            if self._buffer:
                await self._flush(reason="shutdown")
        finally:
            if self._producer is not None:
                await self._producer.stop()
                self._producer = None

    async def postURL(self, url: str) -> None:
        """Deduplicate against frontier.seen and publishedKeys, then enqueue url for Kafka."""
        frontier = self._context.frontier if self._context is not None else None
        if frontier is not None:
            key = frontier.canonicalKey(url)
            if key in frontier.seen or key in self._publishedKeys:
                return
            self._publishedKeys.add(key)
        await self.inQueue.put(url)

    async def _flush(self, reason: str) -> None:
        """Publish the current buffer to Kafka and log the outcome."""
        if not self._buffer or self._producer is None:
            return

        batch = self._buffer
        self._buffer = []
        count = len(batch)
        t0 = time.perf_counter()
        try:
            futures = [
                await self._producer.send(self._topic, value=url.encode("utf-8"))
                for url in batch
            ]
            await asyncio.gather(*futures)
        except Exception as error:
            self.workerStats[0].errors += count
            await self._log(
                f"Failed to post {count:,} URLs to Kafka topic '{self._topic}' "
                f"(reason={reason}): {type(error).__name__}: {error}",
                level="ERROR",
                source="kafka",
            )
            return

        elapsedMs = (time.perf_counter() - t0) * 1000.0
        self.completed += count
        self.workerStats[0].completed += count
        await self._log(
            f"Posted {count:,} URLs to Kafka topic '{self._topic}' in {elapsedMs:.0f}ms "
            f"(reason={reason}, total={self.completed:,})",
            source="kafka",
        )

    async def _process(self, workerID: int):
        """Buffer URLs and flush whenever batchSize is hit or flushInterval elapses, resetting the timer each flush."""
        lastFlush = time.monotonic()
        while True:
            if not self._buffer:
                url = await self.inQueue.get()
                lastFlush = time.monotonic()
            else:
                remaining = self._flushInterval - (time.monotonic() - lastFlush)
                if remaining <= 0:
                    await self._flush(reason="timer")
                    lastFlush = time.monotonic()
                    continue

                try:
                    url = await asyncio.wait_for(self.inQueue.get(), timeout=remaining)
                except TimeoutError:
                    await self._flush(reason="timer")
                    lastFlush = time.monotonic()
                    continue

            self._buffer.append(url)
            self.inQueue.task_done()
            if len(self._buffer) >= self._batchSize:
                await self._flush(reason="batch")
                lastFlush = time.monotonic()
