from __future__ import annotations

import asyncio
import contextlib
import random
from typing import TYPE_CHECKING

from aiokafka import AIOKafkaConsumer

import src.config as config

from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


class KafkaURLConsumerWorker(Worker):
    """Continuously maintains a bounded buffer of jobs from Kafka and feeds them into URLFrontier."""

    def __init__(
        self,
        bootstrapServers: str = config.KAFKA_BOOTSTRAP_SERVERS,
        topic: str = config.KAFKA_URLS_TOPIC,
        groupId: str = config.KAFKA_CONSUMER_GROUP_ID,
        bufferSize: int = config.KAFKA_JOB_BUFFER_SIZE,
        autoOffsetReset: str = config.KAFKA_AUTO_OFFSET_RESET,
        pollTimeoutMs: int = 500,
        maxPollRecords: int = 1000,
        feedInterval: float = 0.05,
        frontierHighWater: int | None = None,
        startTimeout: float = 20.0,
    ):
        """Initialize the Kafka job consumer with a constant target buffer and auto-committed offsets."""
        super().__init__(concurrency=1)
        self._bootstrapServers = bootstrapServers
        self._topic = topic
        self._groupId = groupId
        self._bufferSize = bufferSize
        self._autoOffsetReset = autoOffsetReset
        self._pollTimeoutMs = pollTimeoutMs
        self._maxPollRecords = maxPollRecords
        self._feedInterval = feedInterval
        self._startTimeout = startTimeout
        self._frontierHighWater = (
            frontierHighWater if frontierHighWater is not None else bufferSize
        )
        self.inQueue = asyncio.Queue(maxsize=bufferSize)
        self.fetched = 0
        self._consumer: AIOKafkaConsumer | None = None
        self._feedTask: asyncio.Task | None = None

    async def start(self, context: Context | None = None):
        """Start the AIOKafkaConsumer (auto-commit enabled), fetch loop, and frontier feeder loop."""
        self._context = context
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
                raise TimeoutError(
                    f"Kafka consumer timed out after {self._startTimeout:.0f}s joining "
                    f"group '{self._groupId}' on '{self._topic}' ({self._bootstrapServers})"
                ) from error
            except BaseException:
                with contextlib.suppress(Exception):
                    await consumer.stop()
                raise
            self._consumer = consumer
        await super().start(context)
        self._feedTask = asyncio.create_task(self._feedLoop())
        await self._log(
            f"Kafka consumer started (topic='{self._topic}', group='{self._groupId}', "
            f"bufferSize={self._bufferSize:,}, frontierHighWater={self._frontierHighWater:,})",
            source="kafka-consumer",
        )

    async def stop(self):
        """Cancel the feeder and fetch loops and close the Kafka consumer without waiting to drain the buffer."""
        tasks: list[asyncio.Task] = []
        if self._feedTask is not None:
            self._feedTask.cancel()
            tasks.append(self._feedTask)
        for task in self._tasks:
            task.cancel()
            tasks.append(task)

        try:
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            self._feedTask = None
            self._tasks = []
            if self._consumer is not None:
                await self._consumer.stop()
                self._consumer = None
            await self._log(
                f"Kafka consumer stopped (fetched={self.fetched:,}, fed={self.completed:,}, "
                f"buffered={self.inQueue.qsize():,})",
                source="kafka-consumer",
            )

    async def getURL(self) -> str:
        """Pop the next buffered URL (useful when pulling manually without automatic frontier feeding)."""
        url = await self.inQueue.get()
        self.inQueue.task_done()
        return url

    async def _process(self, workerID: int):
        """Continuously top up inQueue to bufferSize from Kafka using bounded getmany() polls."""
        while True:
            if self._consumer is None:
                await asyncio.sleep(self._feedInterval)
                continue

            freeSpace = self._bufferSize - self.inQueue.qsize()
            if freeSpace <= 0:
                await asyncio.sleep(self._feedInterval)
                continue

            try:
                batches = await self._consumer.getmany(
                    timeout_ms=self._pollTimeoutMs,
                    max_records=min(freeSpace, self._maxPollRecords),
                )
            except Exception as error:
                self.workerStats[workerID].errors += 1
                await self._log(
                    f"Failed to poll Kafka topic '{self._topic}': "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="kafka-consumer",
                )
                await asyncio.sleep(1.0)
                continue

            for records in batches.values():
                for record in records:
                    if not record.value:
                        continue
                    url = record.value.decode("utf-8", errors="ignore").strip()
                    if not url:
                        continue
                    await self.inQueue.put(url)
                    self.fetched += 1

    async def _feedLoop(self) -> None:
        """Feed buffered URLs into context.frontier based on fastCount so polite backlogs never block fast."""
        while True:
            frontier = self._context.frontier if self._context is not None else None
            if frontier is None or frontier.fastCount >= self._frontierHighWater:
                await asyncio.sleep(self._feedInterval)
                continue

            need = self._frontierHighWater - frontier.fastCount
            frontCount = frontier.politeFrontier.frontQueueCount
            fedAny = False
            for _ in range(need):
                try:
                    url = self.inQueue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                self.inQueue.task_done()
                frontier.push(url, random.randrange(frontCount))
                self.completed += 1
                self.workerStats[0].completed += 1
                fedAny = True

            if not fedAny:
                await asyncio.sleep(self._feedInterval)
