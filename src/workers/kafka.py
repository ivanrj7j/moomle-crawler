from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

import src.config as config

from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context

_CLAIM_SQL = """
    WITH candidates AS (
        SELECT url_hash, host, priority, discovered_at
        FROM urls
        WHERE status = 'pending'
        ORDER BY priority ASC, discovered_at ASC
        LIMIT $2
        FOR UPDATE SKIP LOCKED
    ),
    ranked AS (
        SELECT url_hash, priority, discovered_at,
               ROW_NUMBER() OVER (
                   PARTITION BY host
                   ORDER BY priority ASC, discovered_at ASC
               ) AS rn
        FROM candidates
    ),
    picked AS (
        SELECT url_hash, rn
        FROM ranked
        ORDER BY rn ASC, priority ASC, discovered_at ASC
        LIMIT $1
    )
    UPDATE urls AS u
    SET status = 'queued', queued_at = now()
    FROM picked AS p
    WHERE u.url_hash = p.url_hash
    RETURNING u.url_hash, u.url, u.host, p.rn
"""

_RELEASE_SQL = """
    UPDATE urls
    SET status = 'pending', queued_at = NULL
    WHERE url_hash = ANY($1::bytea[])
"""


class KafkaURLWorker(Worker):
    """Refills Kafka urls-to-crawl from PostgreSQL to maintain targetActive unconsumed messages."""

    def __init__(
        self,
        bootstrapServers: str = config.KAFKA_BOOTSTRAP_SERVERS,
        topic: str = config.KAFKA_URLS_TOPIC,
        consumerGroupId: str = config.KAFKA_CONSUMER_GROUP_ID,
        targetActive: int = config.KAFKA_TARGET_ACTIVE_URLS,
        refillBatchSize: int = config.KAFKA_REFILL_BATCH_SIZE,
        refillInterval: float = config.KAFKA_REFILL_INTERVAL,
        dsn: str = config.DATABASE_URL,
        compressionType: str = "gzip",
        claimWindowMultiplier: int = config.KAFKA_CLAIM_WINDOW_MULTIPLIER,
    ):
        """Initialize the PostgreSQL-to-Kafka URL refiller."""
        super().__init__(concurrency=1)
        self._bootstrapServers = bootstrapServers
        self._topic = topic
        self._consumerGroupId = consumerGroupId
        self._targetActive = targetActive
        self._refillBatchSize = refillBatchSize
        self._refillInterval = refillInterval
        self._dsn = dsn
        self._compressionType = compressionType
        self._claimWindowMultiplier = max(1, claimWindowMultiplier)

        self._producer: AIOKafkaProducer | None = None
        self._admin: AIOKafkaAdminClient | None = None
        self._metaConsumer: AIOKafkaConsumer | None = None
        self._pool: asyncpg.Pool | None = None
        self._ownsPool = False
        self._wakeup = asyncio.Event()
        self.lastActive = 0

    def wake(self) -> None:
        """Wake the refill loop immediately (e.g. after PostgresURLWorker persists new URLs)."""
        self._wakeup.set()

    async def start(self, context: Context | None = None):
        """Connect Kafka producer/metadata clients and attach (or open) the PostgreSQL pool."""
        self._context = context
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

        if self._producer is None:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrapServers,
                compression_type=self._compressionType,
            )
            await self._producer.start()

        if self._admin is None:
            self._admin = AIOKafkaAdminClient(bootstrap_servers=self._bootstrapServers)
            await self._admin.start()

        if self._metaConsumer is None:
            # No group_id so end_offsets() never joins or rebalances the consumer group.
            self._metaConsumer = AIOKafkaConsumer(
                bootstrap_servers=self._bootstrapServers,
                enable_auto_commit=False,
            )
            await self._metaConsumer.start()

        await super().start(context)
        await self._log(
            f"Kafka refiller started (topic='{self._topic}', group='{self._consumerGroupId}', "
            f"targetActive={self._targetActive:,}, batchSize={self._refillBatchSize:,})",
            source="kafka",
        )

    async def stop(self):
        """Cancel the refill loop and close Kafka clients (and the DB pool if owned)."""
        for task in self._tasks:
            task.cancel()
        try:
            if self._tasks:
                await asyncio.gather(*self._tasks, return_exceptions=True)
        finally:
            self._tasks = []
            if self._metaConsumer is not None:
                await self._metaConsumer.stop()
                self._metaConsumer = None
            if self._admin is not None:
                await self._admin.close()
                self._admin = None
            if self._producer is not None:
                await self._producer.stop()
                self._producer = None
            if self._ownsPool and self._pool is not None:
                await self._pool.close()
                self._pool = None
            await self._log(
                f"Kafka refiller stopped (total={self.completed:,}, lastActive={self.lastActive:,})",
                source="kafka",
            )

    async def getActiveCount(self) -> int:
        """Return total unconsumed messages across all topic partitions for consumerGroupId."""
        assert self._producer is not None
        assert self._admin is not None
        assert self._metaConsumer is not None

        partitions = await self._producer.partitions_for(self._topic)
        if not partitions:
            return 0
        tps = [TopicPartition(self._topic, p) for p in partitions]
        endOffsets = await self._metaConsumer.end_offsets(tps)
        committedOffsets = await self._admin.list_consumer_group_offsets(
            self._consumerGroupId, partitions=tps
        )

        active = 0
        for tp in tps:
            end = endOffsets.get(tp, 0)
            meta = committedOffsets.get(tp)
            committed = meta.offset if meta is not None and meta.offset >= 0 else 0
            active += max(0, end - committed)
        self.lastActive = active
        return active

    async def _refillOnce(self) -> int:
        """Check Kafka lag, claim pending URLs from PostgreSQL if below targetActive, and publish them."""
        if self._pool is None or self._producer is None:
            return 0

        active = await self.getActiveCount()
        deficit = self._targetActive - active
        if deficit <= 0:
            return 0

        limit = min(deficit, self._refillBatchSize)
        candidateLimit = min(max(limit * self._claimWindowMultiplier, 10_000), 100_000)
        t0 = time.perf_counter()
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_CLAIM_SQL, limit, candidateLimit)

        if not rows:
            return 0

        # Preserve round-robin host interleaving order when publishing to Kafka.
        rows = sorted(rows, key=lambda r: r["rn"])

        count = len(rows)
        try:
            futures = [
                await self._producer.send(
                    self._topic,
                    value=row["url"].encode("utf-8"),
                    key=row["host"].encode("utf-8") if row["host"] else None,
                )
                for row in rows
            ]
            await asyncio.gather(*futures)
        except Exception as error:
            self.workerStats[0].errors += count
            hashes = [row["url_hash"] for row in rows]
            try:
                async with self._pool.acquire() as conn:
                    await conn.execute(_RELEASE_SQL, hashes)
            except Exception as releaseError:
                await self._log(
                    f"Failed to release {count:,} queued URLs back to pending: "
                    f"{type(releaseError).__name__}: {releaseError}",
                    level="ERROR",
                    source="kafka",
                )
            await self._log(
                f"Failed to refill {count:,} URLs to Kafka topic '{self._topic}': "
                f"{type(error).__name__}: {error}",
                level="ERROR",
                source="kafka",
            )
            return 0

        elapsedMs = (time.perf_counter() - t0) * 1000.0
        self.completed += count
        self.workerStats[0].completed += count
        self.lastActive = active + count
        await self._log(
            f"Refilled {count:,} URLs to Kafka topic '{self._topic}' in {elapsedMs:.0f}ms "
            f"(active={self.lastActive:,}/{self._targetActive:,}, total={self.completed:,})",
            source="kafka",
        )
        return count

    async def _process(self, workerID: int):
        """Continuously refill Kafka whenever active backlog drops below targetActive."""
        while True:
            self._wakeup.clear()
            try:
                refilled = await self._refillOnce()
            except Exception as error:
                self.workerStats[workerID].errors += 1
                await self._log(
                    f"Kafka refill check failed: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="kafka",
                )
                timeout = self._refillInterval
            else:
                # If we filled a full batch and may still be below targetActive, loop quickly.
                timeout = (
                    0.1
                    if refilled >= self._refillBatchSize
                    and self.lastActive < self._targetActive
                    else self._refillInterval
                )

            try:
                await asyncio.wait_for(self._wakeup.wait(), timeout=timeout)
            except TimeoutError:
                pass
