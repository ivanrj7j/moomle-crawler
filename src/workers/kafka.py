from __future__ import annotations

import asyncio
import contextlib
import json
import time
from typing import TYPE_CHECKING, Literal

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

import src.config as config

from ..db import attachOrCreatePool
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context

KafkaWorkerMode = Literal["urls", "raw_pages"]

_CLAIM_URLS_SQL = """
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
        WHERE ($3::int IS NULL OR rn <= $3::int)
        ORDER BY rn ASC, priority ASC, discovered_at ASC
        LIMIT $1
    ),
    demoted AS (
        UPDATE urls AS u
        SET priority = LEAST(u.priority + 1, 10)::smallint
        FROM ranked AS r
        WHERE $3::int IS NOT NULL
          AND r.rn > $3::int
          AND u.url_hash = r.url_hash
          AND u.priority < 10
    )
    UPDATE urls AS u
    SET status = 'queued', queued_at = now()
    FROM picked AS p
    WHERE u.url_hash = p.url_hash
    RETURNING u.url_hash, u.url, u.host, p.rn
"""

_RELEASE_URLS_SQL = """
    UPDATE urls
    SET status = 'pending', queued_at = NULL
    WHERE url_hash = ANY($1::bytea[])
"""

_CLAIM_RAW_PAGES_SQL = """
    UPDATE raw_pages
    SET status = 'queued', queued_at = now()
    WHERE url_hash IN (
        SELECT url_hash
        FROM raw_pages
        WHERE status = 'stored'
        ORDER BY fetched_at ASC
        LIMIT $1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING url_hash, url, blob_key, size_bytes
"""

_RELEASE_RAW_PAGES_SQL = """
    UPDATE raw_pages
    SET status = 'stored', queued_at = NULL
    WHERE url_hash = ANY($1::bytea[])
"""


def _modeDefaults(mode: KafkaWorkerMode) -> dict:
    """Return topic, consumer group, batching, compression, and log defaults for mode."""
    if mode == "urls":
        return {
            "topic": config.KAFKA_URLS_TOPIC,
            "consumerGroupId": config.KAFKA_CONSUMER_GROUP_ID,
            "targetActive": config.KAFKA_TARGET_ACTIVE_URLS,
            "refillBatchSize": config.KAFKA_REFILL_BATCH_SIZE,
            "refillInterval": config.KAFKA_REFILL_INTERVAL,
            "compressionType": "gzip",
            "logSource": "kafka",
            "releaseStatus": "pending",
            "itemLabel": "URLs",
        }
    if mode == "raw_pages":
        return {
            "topic": config.KAFKA_RAW_PAGES_TOPIC,
            "consumerGroupId": config.KAFKA_RAW_PAGES_GROUP_ID,
            "targetActive": config.KAFKA_RAW_PAGES_TARGET_ACTIVE,
            "refillBatchSize": config.KAFKA_RAW_PAGES_REFILL_BATCH_SIZE,
            "refillInterval": config.KAFKA_RAW_PAGES_REFILL_INTERVAL,
            "compressionType": None,
            "logSource": "kafka-raw-pages",
            "releaseStatus": "stored",
            "itemLabel": "raw-page pointers",
        }
    raise ValueError(
        f"Unsupported KafkaWorker mode: {mode!r} (expected 'urls' or 'raw_pages')"
    )


class KafkaWorker(Worker):
    """Configurable PostgreSQL-to-Kafka refiller supporting 'urls' and 'raw_pages' modes."""

    def __init__(
        self,
        mode: KafkaWorkerMode = "urls",
        bootstrapServers: str = config.KAFKA_BOOTSTRAP_SERVERS,
        topic: str | None = None,
        consumerGroupId: str | None = None,
        targetActive: int | None = None,
        refillBatchSize: int | None = None,
        refillInterval: float | None = None,
        dsn: str = config.DATABASE_URL,
        compressionType: str | None = None,
        claimWindowMultiplier: int = config.KAFKA_CLAIM_WINDOW_MULTIPLIER,
        maxPerHost: int | None = config.KAFKA_CLAIM_MAX_PER_HOST,
        pool: asyncpg.Pool | None = None,
    ):
        """Initialize the refiller for mode ('urls' or 'raw_pages') with optional overrides."""
        defaults = _modeDefaults(mode)
        if maxPerHost is not None and maxPerHost < 0:
            raise ValueError("maxPerHost must be non-negative or None")
        super().__init__(concurrency=1)
        self.mode: KafkaWorkerMode = mode
        self._bootstrapServers = bootstrapServers
        self._topic = topic if topic is not None else defaults["topic"]
        self._consumerGroupId = (
            consumerGroupId
            if consumerGroupId is not None
            else defaults["consumerGroupId"]
        )
        self._targetActive = (
            targetActive if targetActive is not None else defaults["targetActive"]
        )
        self._refillBatchSize = (
            refillBatchSize
            if refillBatchSize is not None
            else defaults["refillBatchSize"]
        )
        self._refillInterval = (
            refillInterval if refillInterval is not None else defaults["refillInterval"]
        )
        self._dsn = dsn
        self._compressionType = (
            compressionType
            if compressionType is not None
            else defaults["compressionType"]
        )
        self._claimWindowMultiplier = max(1, claimWindowMultiplier)
        self._maxPerHost: int | None = (
            maxPerHost if (maxPerHost is not None and maxPerHost > 0) else None
        )
        self._logSource: str = defaults["logSource"]
        self._releaseStatus: str = defaults["releaseStatus"]
        self._itemLabel: str = defaults["itemLabel"]

        self._producer: AIOKafkaProducer | None = None
        self._admin: AIOKafkaAdminClient | None = None
        self._metaConsumer: AIOKafkaConsumer | None = None
        self._pool: asyncpg.Pool | None = pool
        self._ownsPool = False
        self._wakeup = asyncio.Event()
        self.lastActive = 0

    def wake(self) -> None:
        """Wake the refill loop immediately after upstream writes persist new rows."""
        self._wakeup.set()

    async def start(self, context: Context | None = None):
        """Connect Kafka producer/metadata clients and attach (or open) the shared Postgres pool."""
        self._context = context
        sharedPool = (
            context.postgresURLWorker.pool
            if context is not None and context.postgresURLWorker is not None
            else None
        )
        if sharedPool is not None:
            self._pool = sharedPool
            self._ownsPool = False
        elif self._pool is None:
            self._pool, self._ownsPool = await attachOrCreatePool(
                None, self._dsn, minSize=1, maxSize=2
            )

        try:
            if self._producer is None:
                producer = AIOKafkaProducer(
                    bootstrap_servers=self._bootstrapServers,
                    compression_type=self._compressionType,
                )
                await producer.start()
                self._producer = producer

            if self._admin is None:
                admin = AIOKafkaAdminClient(bootstrap_servers=self._bootstrapServers)
                await admin.start()
                self._admin = admin

            if self._metaConsumer is None:
                # No group_id so offset queries never join or rebalance the consumer group.
                metaConsumer = AIOKafkaConsumer(
                    bootstrap_servers=self._bootstrapServers,
                    enable_auto_commit=False,
                )
                await metaConsumer.start()
                self._metaConsumer = metaConsumer
        except BaseException:
            if self._metaConsumer is not None:
                with contextlib.suppress(Exception):
                    await self._metaConsumer.stop()
                self._metaConsumer = None
            if self._admin is not None:
                with contextlib.suppress(Exception):
                    await self._admin.close()
                self._admin = None
            if self._producer is not None:
                with contextlib.suppress(Exception):
                    await self._producer.stop()
                self._producer = None
            if self._ownsPool and self._pool is not None:
                with contextlib.suppress(Exception):
                    await self._pool.close()
                self._pool = None
                self._ownsPool = False
            raise

        await super().start(context)
        await self._log(
            f"Kafka refiller started (mode='{self.mode}', topic='{self._topic}', "
            f"group='{self._consumerGroupId}', targetActive={self._targetActive:,}, "
            f"batchSize={self._refillBatchSize:,})",
            source=self._logSource,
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
                f"Kafka refiller stopped (mode='{self.mode}', total={self.completed:,}, "
                f"lastActive={self.lastActive:,})",
                source=self._logSource,
            )

    async def getActiveCount(self) -> int:
        """Return live unconsumed messages across all partitions for consumerGroupId.

        Clamps committed offsets to beginning offsets so retention-expired messages
        are not counted as still active.
        """
        assert self._producer is not None
        assert self._admin is not None
        assert self._metaConsumer is not None

        partitions = await self._producer.partitions_for(self._topic)
        if not partitions:
            return 0
        tps = [TopicPartition(self._topic, p) for p in partitions]
        beginOffsets = await self._metaConsumer.beginning_offsets(tps)
        endOffsets = await self._metaConsumer.end_offsets(tps)
        committedOffsets = await self._admin.list_consumer_group_offsets(
            self._consumerGroupId, partitions=tps
        )

        active = 0
        for tp in tps:
            begin = beginOffsets.get(tp, 0)
            end = endOffsets.get(tp, 0)
            meta = committedOffsets.get(tp)
            committed = meta.offset if meta is not None and meta.offset >= 0 else 0
            active += max(0, end - max(committed, begin))
        self.lastActive = active
        return active

    async def _claimRows(self, limit: int) -> list[asyncpg.Record]:
        """Claim up to limit rows from PostgreSQL according to the configured mode."""
        assert self._pool is not None
        if self.mode == "urls":
            candidateLimit = min(
                max(limit * self._claimWindowMultiplier, 10_000), 50_000
            )
            async with self._pool.acquire() as conn:
                rows = await conn.fetch(
                    _CLAIM_URLS_SQL, limit, candidateLimit, self._maxPerHost
                )
            # Preserve round-robin host interleaving order when publishing to Kafka.
            return sorted(rows, key=lambda r: r["rn"])

        async with self._pool.acquire() as conn:
            return await conn.fetch(_CLAIM_RAW_PAGES_SQL, limit)

    def _encodeRow(self, row: asyncpg.Record) -> tuple[bytes, bytes | None]:
        """Encode a claimed Postgres record into (valueBytes, keyBytes) for Kafka."""
        if self.mode == "urls":
            key = row["host"].encode("utf-8") if row["host"] else None
            return row["url"].encode("utf-8"), key

        urlHash = bytes(row["url_hash"])
        payload = json.dumps(
            {
                "url_hash": urlHash.hex(),
                "url": row["url"],
                "blob_key": row["blob_key"],
                "size_bytes": row["size_bytes"],
            }
        ).encode("utf-8")
        return payload, urlHash

    async def _releaseRows(self, rows: list[asyncpg.Record]) -> None:
        """Roll claimed rows back to their pre-queued status after a Kafka publish failure."""
        assert self._pool is not None
        sql = _RELEASE_URLS_SQL if self.mode == "urls" else _RELEASE_RAW_PAGES_SQL
        hashes = [row["url_hash"] for row in rows]
        async with self._pool.acquire() as conn:
            await conn.execute(sql, hashes)

    async def _refillOnce(self) -> int:
        """Check Kafka lag, claim rows from PostgreSQL if below targetActive, and publish them."""
        if self._pool is None or self._producer is None:
            return 0

        active = await self.getActiveCount()
        deficit = self._targetActive - active
        if deficit <= 0:
            return 0

        limit = min(deficit, self._refillBatchSize)
        t0 = time.perf_counter()
        rows = await self._claimRows(limit)
        if not rows:
            return 0

        count = len(rows)
        try:
            futures = []
            for row in rows:
                value, key = self._encodeRow(row)
                futures.append(
                    await self._producer.send(
                        self._topic,
                        value=value,
                        key=key,
                    )
                )
            await asyncio.gather(*futures)
        except Exception as error:
            self.workerStats[0].errors += count
            try:
                await self._releaseRows(rows)
            except Exception as releaseError:
                await self._log(
                    f"Failed to release {count:,} {self._itemLabel} back to '{self._releaseStatus}': "
                    f"{type(releaseError).__name__}: {releaseError}",
                    level="ERROR",
                    source=self._logSource,
                )
            await self._log(
                f"Failed to refill {count:,} {self._itemLabel} to Kafka topic '{self._topic}': "
                f"{type(error).__name__}: {error}",
                level="ERROR",
                source=self._logSource,
            )
            return 0

        elapsedMs = (time.perf_counter() - t0) * 1000.0
        self.completed += count
        self.workerStats[0].completed += count
        self.lastActive = active + count
        await self._log(
            f"Refilled {count:,} {self._itemLabel} to Kafka topic '{self._topic}' in {elapsedMs:.0f}ms "
            f"(active={self.lastActive:,}/{self._targetActive:,}, total={self.completed:,})",
            source=self._logSource,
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
                    f"Kafka refill check failed (mode='{self.mode}'): "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source=self._logSource,
                )
                timeout = self._refillInterval
            else:
                # Loop quickly while actively filling a backlog below targetActive.
                timeout = (
                    0.1
                    if refilled > 0 and self.lastActive < self._targetActive
                    else self._refillInterval
                )

            try:
                await asyncio.wait_for(self._wakeup.wait(), timeout=timeout)
            except TimeoutError:
                pass
