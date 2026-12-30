import asyncio
import heapq
import math
import random
import time
from collections import deque
from urllib.parse import urlparse

import src.config as config

from ..urlUtils import groupHost


class MercatorFrontier:
    def __init__(
        self,
        f: int,
        b: int,
        fPriority: list[float] | None = None,
        politenessDelay: float = config.POLITENESS_DELAY,
        backoffFactor: float = config.BACKOFF_FACTOR,
        maxBackoffDelay: float = config.MAX_BACKOFF_DELAY,
        maxPerHost: int | None = config.MAX_POLITE_PER_HOST,
    ):
        """Initialize Mercator front queues, back queues, host maps, backoff state, and cooldown min-heap."""
        self.f = f
        self.b = b
        self.politenessDelay = politenessDelay
        self.backoffFactor = backoffFactor
        self.maxBackoffDelay = maxBackoffDelay
        self._maxPerHost = maxPerHost
        self.front: list[deque[tuple[str, str]]] = [deque() for _ in range(f)]
        self.back: list[deque[tuple[str, str]]] = [deque() for _ in range(b)]
        self.hostMap: dict[str, int] = {}
        self.backHost: list[str | None] = [None] * b
        self._hostQueueCounts: dict[str, int] = {}
        self._nextAllowed: dict[str, float] = {}
        self._hostDelays: dict[str, float] = {}
        self._lastBackoffAt: dict[str, float] = {}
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

    @property
    def frontQueueCount(self) -> int:
        return self.f

    @property
    def backQueueCap(self) -> int:
        return self.b

    @property
    def frontTotal(self) -> int:
        return sum(len(q) for q in self.front)

    @property
    def backTotal(self) -> int:
        return sum(len(q) for q in self.back)

    @property
    def hostMapCount(self) -> int:
        return len(self.hostMap)

    def hostCount(self, host: str) -> int:
        """Return the number of URLs currently queued in MercatorFrontier for host."""
        return self._hostQueueCounts.get(host, 0)

    def push(
        self,
        url: str,
        priority: int,
        host: str | None = None,
        dedup: bool = True,
        notify: bool = True,
        enforceLimit: bool = True,
    ) -> bool:
        """Queue url (and optional precomputed host) into front[priority].

        Returns False if deduplicated or skipped due to maxPerHost.
        """
        if priority < 0 or priority >= self.f:
            raise IndexError(
                f"Priority should be between 0(Highest) and {self.f - 1}(Lowest)"
            )

        if dedup:
            if url in self.seen:
                return False

        resolvedHost = host if host is not None else groupHost(urlparse(url).netloc)
        if (
            enforceLimit
            and self._maxPerHost is not None
            and self._hostQueueCounts.get(resolvedHost, 0) >= self._maxPerHost
        ):
            return False

        if dedup:
            self.seen.add(url)

        self.front[priority].append((url, resolvedHost))
        self._hostQueueCounts[resolvedHost] = (
            self._hostQueueCounts.get(resolvedHost, 0) + 1
        )
        # Only claim an idle back queue for a host that is not already mapped, so
        # already-active hosts keep their priority ordering in front queues.
        if self.idleBack and resolvedHost not in self.hostMap:
            self._refill(self.idleBack.popleft())
        if notify:
            self._wakeup.set()
        return True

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

    def recordRateLimit(self, host: str, retryAfter: float | None = None) -> float:
        """Apply exponential backoff (or Retry-After) to host and return the scheduled delay."""
        now = time.monotonic()
        currentDelay = self._hostDelays.get(host, self.politenessDelay)
        lastBackoff = self._lastBackoffAt.get(host)

        if retryAfter is not None and retryAfter > 0:
            delay = min(self.maxBackoffDelay, max(self.politenessDelay, retryAfter))
            self._hostDelays[host] = max(currentDelay, delay)
            self._lastBackoffAt[host] = now
        elif lastBackoff is None or now >= lastBackoff + currentDelay * 0.5:
            # Debounce simultaneous 429s from the same in-flight burst so one wave does not max out backoff.
            delay = min(self.maxBackoffDelay, currentDelay * self.backoffFactor)
            self._hostDelays[host] = delay
            self._lastBackoffAt[host] = now
        else:
            delay = currentDelay

        nextAllowed = now + delay
        if nextAllowed > self._nextAllowed.get(host, 0.0):
            self._nextAllowed[host] = nextAllowed
        return delay

    def recordSuccess(self, host: str) -> None:
        """Reset exponential backoff state for host after a successful response."""
        self._hostDelays.pop(host, None)
        self._lastBackoffAt.pop(host, None)

    def popReadyNow(self, now: float) -> str | None:
        """Pop the ready head URL immediately, or reschedule it if backoff pushed nextAllowed forward."""
        _, backID = heapq.heappop(self.minHeap)
        host = self.backHost[backID]
        if host is not None:
            scheduledAt = self._nextAllowed.get(host, 0.0)
            if scheduledAt > now:
                heapq.heappush(self.minHeap, (scheduledAt, backID))
                return None

        url, itemHost = self.back[backID].popleft()
        remaining = self._hostQueueCounts.get(itemHost, 0) - 1
        if remaining > 0:
            self._hostQueueCounts[itemHost] = remaining
        else:
            self._hostQueueCounts.pop(itemHost, None)
        delay = (
            self._hostDelays.get(host, self.politenessDelay)
            if host
            else self.politenessDelay
        )
        nextAllowed = now + delay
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

            url = self.popReadyNow(now)
            if url is not None:
                return url
