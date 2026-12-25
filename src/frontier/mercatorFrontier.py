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
        self.front: list[deque[str]] = [deque() for _ in range(f)]
        self.back: list[deque[str]] = [deque() for _ in range(b)]
        self.hostMap: dict[str, int] = {}
        self.backHost: list[str | None] = [None] * b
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

    def push(self, url: str, priority: int):
        if priority < 0 or priority >= self.f:
            raise IndexError(
                f"Priority should be between 0(Highest) and {self.f - 1}(Lowest)"
            )

        itemHash = url  # TODO: find a fast, memory efficient way to do this
        if itemHash not in self.seen:
            target = self.front[priority]
            target.append(url)
            self.seen.add(itemHash)
            if self.idleBack:
                self._refill(self.idleBack.popleft())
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
            url = self.front[frontID].popleft()
            host = groupHost(urlparse(url).netloc)

            if host in self.hostMap:
                self.back[self.hostMap[host]].append(url)
            else:
                self.back[backID].append(url)
                self.hostMap[host] = backID
                self.backHost[backID] = host
                heapq.heappush(self.minHeap, (time.monotonic(), backID))
                self._wakeup.set()
                return

    async def pop(self) -> str:
        """Wait for the soonest-ready back queue, return its next URL, and reschedule or refill."""
        while True:
            if not self.minHeap:
                self._wakeup.clear()
                await self._wakeup.wait()
                continue

            readyAt, backID = self.minHeap[0]
            wait = readyAt - time.monotonic()
            if wait > 0:
                self._wakeup.clear()
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=wait)
                except TimeoutError:
                    pass
                continue

            heapq.heappop(self.minHeap)
            url = self.back[backID].popleft()

            if self.back[backID]:
                heapq.heappush(
                    self.minHeap, (time.monotonic() + self.politenessDelay, backID)
                )
            else:
                oldHost = self.backHost[backID]
                if oldHost is not None:
                    self.hostMap.pop(oldHost, None)
                self._refill(backID)

            return url
