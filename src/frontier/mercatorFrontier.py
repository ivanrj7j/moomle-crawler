import asyncio
import heapq
import math
import random
import time
from collections import deque
from urllib.parse import urlparse

import src.config as config

from .hostUtils import groupHost


class MercatorFrontier:
    def __init__(
        self,
        f: int,
        b: int,
        fPriority: list[float] | None = None,
        politenessDelay: float = config.POLITENESS_DELAY,
    ):
        """Initialize Mercator front queues, back queues, host maps, and cooldown min-heap."""
        self.f = f
        self.b = b
        self.politenessDelay = politenessDelay
        self.front: list[deque[tuple[str, str]]] = [deque() for _ in range(f)]
        self.back: list[deque[tuple[str, str]]] = [deque() for _ in range(b)]
        self.hostMap: dict[str, int] = {}
        self.backHost: list[str | None] = [None] * b
        self._nextAllowed: dict[str, float] = {}
        self.idleBack: deque[int] = deque(range(b))
        self.minHeap: list[tuple[float, int]] = []
        self.seen: set[bytes] = set()
        self._wakeup = asyncio.Event()

        self.fPriority = fPriority
        if fPriority is not None:
            if len(fPriority) != self.f:
                raise ValueError("Length of fPriority should be equal to f")
        else:
            self._initPriority()

    def _initPriority(self):
        fPriority = [1 / x for x in range(1, self.f + 1)]
        total = 0

        for i in range(self.f):
            fPriority[i] = math.exp(fPriority[i])
            total += fPriority[i]

        for i in range(self.f):
            fPriority[i] /= total

        self.fPriority = fPriority

    def push(
        self,
        url: str,
        priority: int,
        host: str | None = None,
        dedup: bool = True,
        notify: bool = True,
    ):
        """Queue url (and optional precomputed host) into front[priority]."""
        if priority < 0 or priority >= self.f:
            raise IndexError(
                f"Priority should be between 0(Highest) and {self.f - 1}(Lowest)"
            )

        if dedup:
            if url in self.seen:
                return
            self.seen.add(url)

        resolvedHost = host if host is not None else groupHost(urlparse(url).netloc)
        self.front[priority].append((url, resolvedHost))
        # Only claim an idle back queue for a host that is not already mapped, so
        # already-active hosts keep their priority ordering in front queues.
        if self.idleBack and resolvedHost not in self.hostMap:
            self._refill(self.idleBack.popleft())
        if notify:
            self._wakeup.set()

    def _refill(self, backID: int) -> None:
        """Move URLs from weighted front queues until backID claims an unmapped host."""
        while not self.back[backID]:
            nonEmpty = [i for i in range(self.f) if self.front[i]]
            if not nonEmpty:
                self.backHost[backID] = None
                self.idleBack.append(backID)
                return

            weights = [self.fPriority[i] for i in nonEmpty]
            frontID = random.choices(nonEmpty, weights=weights, k=1)[0]
            url, host = self.front[frontID].popleft()

            if host in self.hostMap:
                self.back[self.hostMap[host]].append((url, host))
            else:
                self.back[backID].append((url, host))
                self.hostMap[host] = backID
                self.backHost[backID] = host
                readyAt = max(time.monotonic(), self._nextAllowed.get(host, 0.0))
                heapq.heappush(self.minHeap, (readyAt, backID))
                self._wakeup.set()
                return

    def popReadyNow(self, now: float) -> str:
        """Pop the ready head URL immediately (caller must ensure minHeap[0][0] <= now)."""
        _, backID = heapq.heappop(self.minHeap)
        url, _ = self.back[backID].popleft()
        host = self.backHost[backID]
        nextAllowed = now + self.politenessDelay
        if host is not None:
            self._nextAllowed[host] = nextAllowed

        if self.back[backID]:
            heapq.heappush(self.minHeap, (nextAllowed, backID))
        else:
            if host is not None:
                self.hostMap.pop(host, None)
            self._refill(backID)

        return url

    async def pop(self) -> str:
        """Wait for the soonest-ready back queue, return its next URL, and reschedule or refill."""
        while True:
            if not self.minHeap:
                self._wakeup.clear()
                await self._wakeup.wait()
                continue

            now = time.monotonic()
            readyAt, _ = self.minHeap[0]
            wait = readyAt - now
            if wait > 0:
                self._wakeup.clear()
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=wait)
                except TimeoutError:
                    pass
                continue

            return self.popReadyNow(now)
