from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import src.config as config

from .hostUtils import groupHost
from .mercatorFrontier import MercatorFrontier

if TYPE_CHECKING:
    from ..context import Context


class URLFrontier:
    """Hybrid frontier: fast FIFO queue by default, Mercator politeness for 429'd hosts."""

    def __init__(
        self,
        context: Context,
        f: int = 3,
        b: int = 30,
        fPriority: list[float] | None = None,
        politenessDelay: float = config.POLITENESS_DELAY,
        cooldown: float = config.POLITENESS_COOLDOWN,
    ):
        """Initialize the fast FIFO queue, Mercator polite frontier, and shared seen set."""
        self._context = context
        self._cooldown = cooldown
        self.fastQueue: deque[tuple[str, int]] = deque()
        self.politeFrontier = MercatorFrontier(
            f=f,
            b=b,
            fPriority=fPriority,
            politenessDelay=politenessDelay,
        )
        self.seen: set[bytes] = set()
        self._wakeup = asyncio.Event()
        self._lastWasPolite = True

    def _isRateLimited(self, host: str) -> bool:
        """Return True if host is still within its 429 cooldown; expire stale entries."""
        last429 = self._context.rateLimitedHosts.get(host)
        if last429 is None:
            return False

        if time.monotonic() - last429 > self._cooldown:
            self._context.rateLimitedHosts.pop(host, None)
            return False

        return True

    def push(self, url: str, priority: int = 0) -> None:
        """Deduplicate url and route it to MercatorFrontier (if 429'd) or the fast queue."""
        itemHash = url  # TODO: FInd a fast and memory efficient way to store it
        if itemHash in self.seen:
            return

        self.seen.add(itemHash)
        host = groupHost(urlparse(url).netloc)
        if self._isRateLimited(host):
            self.politeFrontier.push(url, priority)
        else:
            self.fastQueue.append((url, priority))

        self._wakeup.set()

    def _politeReady(self, now: float) -> bool:
        """Return True if MercatorFrontier has at least one host past its cooldown."""
        return (
            bool(self.politeFrontier.minHeap)
            and self.politeFrontier.minHeap[0][0] <= now
        )

    def size(self) -> int:
        """Return total URLs waiting across both the fast queue and MercatorFrontier."""
        frontTotal = sum(len(q) for q in self.politeFrontier.front)
        backTotal = sum(len(q) for q in self.politeFrontier.back)
        return len(self.fastQueue) + frontTotal + backTotal

    def isEmpty(self) -> bool:
        """Return True when neither queue holds any pending URLs."""
        return (
            not self.fastQueue and not self.politeFrontier.minHeap and self.size() == 0
        )

    async def pop(self) -> str:
        """Return the next URL using 1:1 interleaving between fast and ready polite queues.

        Lazily demotes fast-queue URLs whose host was rate-limited after enqueueing.
        """
        while True:
            now = time.monotonic()
            hasFast = bool(self.fastQueue)
            politeReady = self._politeReady(now)

            if hasFast and politeReady:
                pickPolite = not self._lastWasPolite
            elif politeReady:
                pickPolite = True
            elif hasFast:
                pickPolite = False
            else:
                self._wakeup.clear()
                if self.politeFrontier.minHeap:
                    wait = self.politeFrontier.minHeap[0][0] - time.monotonic()
                    if wait > 0:
                        try:
                            await asyncio.wait_for(self._wakeup.wait(), timeout=wait)
                        except TimeoutError:
                            pass
                else:
                    await self._wakeup.wait()
                continue

            if pickPolite:
                self._lastWasPolite = True
                return await self.politeFrontier.pop()

            url, priority = self.fastQueue.popleft()
            host = groupHost(urlparse(url).netloc)
            if self._isRateLimited(host):
                # Host received a 429 after this URL was queued; demote to Mercator.
                self.politeFrontier.push(url, priority)
                continue

            self._lastWasPolite = False
            return url
