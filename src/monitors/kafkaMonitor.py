from __future__ import annotations

from aiokafka import AIOKafkaConsumer, TopicPartition

import src.config as config


class KafkaMonitor:
    """Queries Kafka topic partition offsets to report message counts per topic."""

    def __init__(
        self,
        bootstrapServers: str = config.KAFKA_BOOTSTRAP_SERVERS,
        defaultTopics: tuple[str, ...] = (
            config.KAFKA_URLS_TOPIC,
            config.KAFKA_RAW_PAGES_TOPIC,
            "parsed-documents",
        ),
    ):
        """Initialize a metadata-only Kafka consumer (no group_id, never rebalances)."""
        self._bootstrapServers = bootstrapServers
        self._defaultTopics = defaultTopics
        self._consumer: AIOKafkaConsumer | None = None

    async def start(self) -> None:
        """Connect the metadata-only Kafka consumer."""
        if self._consumer is None:
            consumer = AIOKafkaConsumer(
                bootstrap_servers=self._bootstrapServers,
                enable_auto_commit=False,
            )
            await consumer.start()
            self._consumer = consumer

    async def stop(self) -> None:
        """Close the metadata-only Kafka consumer."""
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None

    async def snapshot(self) -> dict:
        """Return message counts and partition counts for all non-internal Kafka topics."""
        if self._consumer is None:
            await self.start()
        assert self._consumer is not None

        try:
            # fetch_all_metadata() returns a fresh ClusterMetadata without mutating
            # self._client.cluster, so read both topics and partitions from it directly.
            cluster = await self._consumer._client.fetch_all_metadata()
            discovered = cluster.topics() or set()
            topicNames = sorted(
                t
                for t in (set(discovered) | set(self._defaultTopics))
                if t and not t.startswith("__")
            )
            allTps: list[TopicPartition] = []
            topicParts: dict[str, list[TopicPartition]] = {}
            for topic in topicNames:
                parts = cluster.partitions_for_topic(topic) or set()
                tps = [TopicPartition(topic, p) for p in sorted(parts)]
                topicParts[topic] = tps
                allTps.extend(tps)

            beginOffsets = (
                await self._consumer.beginning_offsets(allTps) if allTps else {}
            )
            endOffsets = await self._consumer.end_offsets(allTps) if allTps else {}

            topics: dict[str, dict] = {}
            totalMessages = 0
            for topic in topicNames:
                tps = topicParts[topic]
                msgs = sum(
                    max(0, endOffsets.get(tp, 0) - beginOffsets.get(tp, 0))
                    for tp in tps
                )
                totalMessages += msgs
                topics[topic] = {
                    "messages": msgs,
                    "partitions": len(tps),
                    "endOffset": sum(endOffsets.get(tp, 0) for tp in tps),
                }
            return {
                "topics": topics,
                "totalMessages": totalMessages,
                "error": None,
            }
        except Exception as error:
            return {
                "topics": {},
                "totalMessages": 0,
                "error": f"{type(error).__name__}: {error}",
            }
