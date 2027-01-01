from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .logger import Logger

if TYPE_CHECKING:
    from .frontier.urlFrontier import URLFrontier
    from .workers.kafka import KafkaWorker
    from .workers.kafkaConsumer import KafkaURLConsumerWorker
    from .workers.objectStorage import ObjectStorageWorker
    from .workers.parser import ParserWorker
    from .workers.postgres import PostgresURLWorker
    from .workers.postgresStatus import PostgresStatusWorker
    from .workers.requester import RequesterWorker


@dataclass
class Context:
    """Shared runtime context holding references to logger, workers, frontier, and 429 timestamps."""

    logger: Logger | None = None
    requestWorker: RequesterWorker | None = None
    parserWorker: ParserWorker | None = None
    postgresURLWorker: PostgresURLWorker | None = None
    postgresStatusWorker: PostgresStatusWorker | None = None
    objectStorageWorker: ObjectStorageWorker | None = None
    rawPageRefillerWorker: KafkaWorker | None = None
    kafkaURLWorker: KafkaWorker | None = None
    kafkaConsumerWorker: KafkaURLConsumerWorker | None = None
    frontier: URLFrontier | None = None
    rateLimitedHosts: dict[str, float] = field(default_factory=dict)
    deadHosts: set[str] = field(default_factory=set)
    hostOutcomes: dict[str, tuple[int, int, int]] = field(default_factory=dict)
    hostLatencyMs: dict[str, float] = field(default_factory=dict)
