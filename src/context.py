from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .logger import Logger

if TYPE_CHECKING:
    from .workers.parser import ParserWorker
    from .workers.requester import RequesterWorker


@dataclass
class Context:
    """Shared runtime context holding references to logger, workers, and 429 timestamps."""

    logger: Logger | None = None
    requestWorker: RequesterWorker | None = None
    parserWorker: ParserWorker | None = None
    rateLimitedHosts: dict[str, float] = field(default_factory=dict)
