from __future__ import annotations

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

import src.config as config


class KafkaMonitor:
    """Queries Kafka partition offsets and optional consumer-group lag per topic."""

    def __init__(
        self,
        bootstrapServers: str = config.KAFKA_BOOTSTRAP_SERVERS,
        defaultTopics: tuple[str, ...] = (
            config.KAFKA_URLS_TOPIC,
            config.KAFKA_RAW_PAGES_TOPIC,
            "parsed-documents",
        ),
        consumerGroups: dict[str, str] | None = None,
    ):
        """Initialize a metadata-only Kafka consumer and admin client (never rebalances)."""
        self._bootstrapServers = bootstrapServers
        self._defaultTopics = defaultTopics
        self._consumerGroups = (
            dict(consumerGroups)
            if consumerGroups is not None
            else {
                config.KAFKA_URLS_TOPIC: config.KAFKA_CONSUMER_GROUP_ID,
                config.KAFKA_RAW_PAGES_TOPIC: config.KAFKA_RAW_PAGES_GROUP_ID,
            }
        )
        self._consumer: AIOKafkaConsumer | None = None
        self._admin: AIOKafkaAdminClient | None = None

    async def start(self) -> None:
        """Connect the metadata-only Kafka consumer and admin client."""
        if self._consumer is None:
            consumer = AIOKafkaConsumer(
                bootstrap_servers=self._bootstrapServers,
                enable_auto_commit=False,
            )
            await consumer.start()
            self._consumer = consumer
        if self._admin is None:
            admin = AIOKafkaAdminClient(bootstrap_servers=self._bootstrapServers)
            await admin.start()
            self._admin = admin

    async def stop(self) -> None:
        """Close the metadata-only Kafka consumer and admin client."""
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None
        if self._admin is not None:
            await self._admin.close()
            self._admin = None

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
                lag: int | None = None
                groupId = self._consumerGroups.get(topic)
                if groupId and tps and self._admin is not None:
                    committed = await self._admin.list_consumer_group_offsets(
                        groupId, partitions=tps
                    )
                    lag = 0
                    for tp in tps:
                        begin = beginOffsets.get(tp, 0)
                        end = endOffsets.get(tp, 0)
                        meta = committed.get(tp)
                        offset = (
                            meta.offset if meta is not None and meta.offset >= 0 else 0
                        )
                        lag += max(0, end - max(offset, begin))

                totalMessages += msgs
                topics[topic] = {
                    "messages": msgs,
                    "partitions": len(tps),
                    "endOffset": sum(endOffsets.get(tp, 0) for tp in tps),
                    "groupId": groupId,
                    "lag": lag,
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
