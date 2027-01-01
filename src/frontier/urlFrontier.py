from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import src.config as config

from ..urlUtils import CRAWL_TRACKING_PARAMS, extractRawHost, groupHost
from .mercatorFrontier import MercatorFrontier

if TYPE_CHECKING:
    from ..context import Context

_LOW_PRIORITY_HOSTS = {
    "archive.org",
    "ghostarchive.org",
    "books.google.com",
    "doi.org",
    "jstor.org",
    "oxforddnb.com",
    "oed.com",
    "zenodo.org",
    "worldcat.org",
    "aleph.nkp.cz",
}


class URLFrontier:
    """Hybrid frontier: fast FIFO queue, Mercator politeness for 429s, low-priority slow queue."""

    def __init__(
        self,
        context: Context,
        f: int = 3,
        b: int = 30,
        fPriority: list[float] | None = None,
        politenessDelay: float = config.POLITENESS_DELAY,
        cooldown: float = config.POLITENESS_COOLDOWN,
        fastPerPolite: int = config.FAST_REQUEST_RATIO,
        fastWindow: int | None = config.FAST_WINDOW,
        backoffFactor: float = config.BACKOFF_FACTOR,
        maxBackoffDelay: float = config.MAX_BACKOFF_DELAY,
        maxPolitePerHost: int | None = config.MAX_POLITE_PER_HOST,
        fastLatencyMs: float = config.HOST_FAST_LATENCY_MS,
        slowLatencyMs: float = config.HOST_SLOW_LATENCY_MS,
        fastMinOkRate: float = config.HOST_FAST_MIN_OK_RATE,
        fastBurstRatio: int = config.HOST_FAST_BURST_RATIO,
    ):
        """Initialize the O(1) latency-tiered fast queue, low-priority queue, Mercator frontier, and seen set."""
        self._context = context
        self._cooldown = cooldown
        self._fastPerPolite = max(1, fastPerPolite)
        self._fastWindow = fastWindow
        self._fastLatencyMs = float(fastLatencyMs)
        self._slowLatencyMs = float(slowLatencyMs)
        self._fastMinOkRate = float(fastMinOkRate)
        self._fastBurstRatio = max(1, fastBurstRatio)
        self._fastByHost: dict[str, deque[tuple[str, str, int]]] = {}
        self._fastTierActive: deque[str] = deque()
        self._fastTierSet: set[str] = set()
        self._fastActive: deque[str] = deque()
        self._fastWaiting: deque[str] = deque()
        self.fastCount = 0
        self.politeDropped = 0
        self.demotedSlowHosts = 0
        self.promotedFastHosts = 0
        self.lowPriorityQueue: deque[tuple[str, str, int]] = deque()
        self.politeFrontier = MercatorFrontier(
            f=f,
            b=b,
            fPriority=fPriority,
            politenessDelay=politenessDelay,
            backoffFactor=backoffFactor,
            maxBackoffDelay=maxBackoffDelay,
            maxPerHost=maxPolitePerHost,
        )
        self.seen: set[str] = set()
        self._wakeup = asyncio.Event()
        self._fastStreak = 0
        self._fastTierStreak = 0

    def classifyHost(self, rawHost: str) -> str:
        """Classify rawHost as 'fast', 'normal', or 'slow' using EWMA latency and ok rate."""
        if self._context is None or not rawHost:
            return "normal"
        outcomes = self._context.hostOutcomes.get(rawHost)
        avgMs = self._context.hostLatencyMs.get(rawHost)
        if outcomes is None and avgMs is None:
            return "normal"
        if avgMs is not None and avgMs >= self._slowLatencyMs:
            return "slow"
        if outcomes is not None:
            okCount, failCount, _streak = outcomes
            total = okCount + failCount
            if total >= 3 and (okCount / total) < 0.50:
                return "slow"
            if (
                avgMs is not None
                and avgMs <= self._fastLatencyMs
                and okCount >= 1
                and total > 0
                and (okCount / total) >= self._fastMinOkRate
            ):
                return "fast"
        return "normal"

    def isRateLimited(self, host: str) -> bool:
        """Return True if host is still within its 429 cooldown; expire stale entries."""
        last429 = self._context.rateLimitedHosts.get(host)
        if last429 is None:
            return False

        if time.monotonic() - last429 > self._cooldown:
            self._context.rateLimitedHosts.pop(host, None)
            self.politeFrontier.recordSuccess(host)
            return False

        return True

    def recordRateLimit(self, host: str, retryAfter: float | None = None) -> float:
        """Mark host rate-limited and apply Mercator exponential backoff or Retry-After."""
        self._context.rateLimitedHosts[host] = time.monotonic()
        return self.politeFrontier.recordRateLimit(host, retryAfter=retryAfter)

    def recordSuccess(self, host: str) -> None:
        """Reset exponential backoff for host after a successful response."""
        self.politeFrontier.recordSuccess(host)

    def requeuePolite(self, url: str, priority: int = 0) -> None:
        """Move an already-seen URL back into MercatorFrontier without re-checking seen or cap."""
        host = groupHost(urlparse(url).netloc)
        self.politeFrontier.push(
            url, priority, host=host, dedup=False, enforceLimit=False
        )
        self._wakeup.set()

    def _parseKeyAndNetloc(self, url: str) -> tuple[str, str]:
        """Return (canonicalSeenKey, rawHost) via string partitioning without calling urlparse()."""
        _, sep, rest = url.partition("://")
        if not sep:
            return url, ""

        rest, _, _ = rest.partition("#")
        slashIdx = rest.find("/")
        qIdx = rest.find("?")
        if qIdx != -1 and (slashIdx == -1 or qIdx < slashIdx):
            authority = rest[:qIdx]
            pathAndQuery = rest[qIdx:]
        elif slashIdx != -1:
            authority = rest[:slashIdx]
            pathAndQuery = rest[slashIdx + 1 :]
        else:
            authority = rest
            pathAndQuery = ""

        lowerAuthority = authority.lower()
        if lowerAuthority.startswith("["):
            rawHost = lowerAuthority
            canonAuth = lowerAuthority
        else:
            rawHost, _, port = lowerAuthority.partition(":")
            canonHost = rawHost.removeprefix("www.")
            canonAuth = (
                f"{canonHost}:{port}"
                if port and port not in ("80", "443")
                else canonHost
            )

        path, qSep, query = pathAndQuery.partition("?")
        cleanPath = path.rstrip("/")
        seenKey = f"{canonAuth}/{cleanPath}" if cleanPath else canonAuth

        if qSep and query:
            kept: list[str] = []
            for part in query.split("&"):
                if not part:
                    continue
                key = part.partition("=")[0].lower()
                if key.startswith("utm_") or key in CRAWL_TRACKING_PARAMS:
                    continue
                kept.append(part)
            if kept:
                kept.sort()
                seenKey = f"{seenKey}?{'&'.join(kept)}"

        return seenKey, rawHost

    def canonicalKey(self, url: str) -> str:
        """Return the canonical deduplication key used in frontier.seen for url."""
        return self._parseKeyAndNetloc(url)[0]

    def push(self, url: str, priority: int = 0) -> bool:
        """Deduplicate url and route it to MercatorFrontier (if 429'd) or the fast queue.

        Returns True if the URL was newly seen and enqueued, False if duplicate or dead.
        """
        seenKey, netloc = self._parseKeyAndNetloc(url)
        if seenKey in self.seen:
            return False

        self.seen.add(seenKey)
        if netloc in self._context.deadHosts:
            return False

        host = groupHost(netloc)
        if self._context.rateLimitedHosts and self.isRateLimited(host):
            if not self.politeFrontier.push(url, priority, host=host, dedup=False):
                self.politeDropped += 1
                return False
        elif netloc in _LOW_PRIORITY_HOSTS or host in _LOW_PRIORITY_HOSTS:
            self.lowPriorityQueue.append((url, host, priority))
        else:
            tier = self.classifyHost(netloc)
            if tier == "slow":
                if netloc not in self._fastByHost:
                    self.demotedSlowHosts += 1
                self.lowPriorityQueue.append((url, host, priority))
            else:
                self._enqueueFast(url, netloc, host, priority, tier=tier)

        self._wakeup.set()
        return True

    def _activeRingSize(self) -> int:
        return len(self._fastTierActive) + len(self._fastActive)

    def _enqueueFast(
        self,
        url: str,
        rawHost: str,
        groupedHost: str,
        priority: int,
        tier: str = "normal",
    ) -> None:
        """Append url to its host bucket in O(1) and schedule into the latency-tiered rings."""
        bucket = self._fastByHost.get(rawHost)
        if bucket is None:
            bucket = deque()
            self._fastByHost[rawHost] = bucket
            if tier == "fast":
                self._fastTierActive.append(rawHost)
                self._fastTierSet.add(rawHost)
            elif self._fastWindow is None or self._activeRingSize() < self._fastWindow:
                self._fastActive.append(rawHost)
            else:
                self._fastWaiting.append(rawHost)
        bucket.append((url, groupedHost, priority))
        self.fastCount += 1

    def _refillFastActive(self) -> None:
        """Pull waiting hosts into active rings up to _fastWindow in O(1) amortized time."""
        if self._fastWindow is None:
            return
        while self._activeRingSize() < self._fastWindow and self._fastWaiting:
            cand = self._fastWaiting.popleft()
            bucket = self._fastByHost.get(cand)
            if not bucket:
                self._fastByHost.pop(cand, None)
                continue
            tier = self.classifyHost(cand)
            if tier == "slow":
                self.fastCount -= len(bucket)
                self._fastByHost.pop(cand, None)
                self.demotedSlowHosts += 1
                self.lowPriorityQueue.extend(bucket)
                continue
            if tier == "fast":
                self._fastTierActive.append(cand)
                self._fastTierSet.add(cand)
                self.promotedFastHosts += 1
            else:
                self._fastActive.append(cand)

    @property
    def fastTierHostCount(self) -> int:
        """Return number of hosts currently active in the verified fast latency tier."""
        return len(self._fastTierActive)

    @property
    def fastHostCount(self) -> int:
        """Return number of distinct hosts currently holding URLs in the fast queue."""
        return len(self._fastByHost)

    def _politeReady(self, now: float) -> bool:
        """Return True if MercatorFrontier has at least one host past its cooldown."""
        return (
            bool(self.politeFrontier.minHeap)
            and self.politeFrontier.minHeap[0][0] <= now
        )

    def size(self) -> int:
        """Return total URLs waiting across fast, low-priority, and Mercator queues."""
        frontTotal = sum(len(q) for q in self.politeFrontier.front)
        backTotal = sum(len(q) for q in self.politeFrontier.back)
        return self.fastCount + len(self.lowPriorityQueue) + frontTotal + backTotal

    def isEmpty(self) -> bool:
        """Return True when no queue holds any pending URLs."""
        return (
            self.fastCount == 0
            and not self.lowPriorityQueue
            and not self.politeFrontier.minHeap
        )

    async def pop(self) -> str:
        """Return the next URL using fastPerPolite:1 interleaving between fast and polite queues."""
        url, _ = await self.popWithSource()
        return url

    async def popWithSource(self) -> tuple[str, bool]:
        """Return (url, fromPolite) favoring fast URLs at fastPerPolite:1 when both are ready.

        Lazily demotes consecutive fast-queue URLs whose host was rate-limited after enqueueing.
        """
        while True:
            now = time.monotonic()
            hasFast = self.fastCount > 0
            politeReady = self._politeReady(now)

            if hasFast and politeReady:
                pickPolite = self._fastStreak >= self._fastPerPolite
            elif politeReady:
                pickPolite = True
            elif hasFast:
                pickPolite = False
            elif self.lowPriorityQueue:
                hasRateLimits = bool(self._context.rateLimitedHosts)
                hasDeadHosts = bool(self._context.deadHosts)
                while self.lowPriorityQueue:
                    url, host, priority = self.lowPriorityQueue.popleft()
                    if hasDeadHosts and extractRawHost(url) in self._context.deadHosts:
                        continue
                    if hasRateLimits and self.isRateLimited(host):
                        if not self.politeFrontier.push(
                            url, priority, host=host, dedup=False, notify=False
                        ):
                            self.politeDropped += 1
                        continue
                    return url, False
                continue
            else:
                self._wakeup.clear()
                if self.politeFrontier.minHeap:
                    wait = self.politeFrontier.minHeap[0][0] - now
                    if wait > 0:
                        try:
                            await asyncio.wait_for(self._wakeup.wait(), timeout=wait)
                        except TimeoutError:
                            pass
                else:
                    await self._wakeup.wait()
                continue

            if pickPolite:
                url = self.politeFrontier.popReadyNow(now)
                if url is None:
                    # Backoff pushed this host's nextAllowed past now; pick next ready source.
                    continue
                self._fastStreak = 0
                return url, True

            # Pop one URL from fast tier (preferred at fastBurstRatio:1) or normal ring.
            hasRateLimits = bool(self._context.rateLimitedHosts)
            hasDeadHosts = bool(self._context.deadHosts)
            while self._fastTierActive or self._fastActive:
                if self._fastTierActive and self._fastActive:
                    fromFastTier = self._fastTierStreak < self._fastBurstRatio
                else:
                    fromFastTier = bool(self._fastTierActive)

                ring = self._fastTierActive if fromFastTier else self._fastActive
                rawHost = ring.popleft()
                if fromFastTier:
                    self._fastTierSet.discard(rawHost)

                bucket = self._fastByHost.get(rawHost)
                if not bucket:
                    self._fastByHost.pop(rawHost, None)
                    self._refillFastActive()
                    continue

                if hasDeadHosts and rawHost in self._context.deadHosts:
                    self.fastCount -= len(bucket)
                    self._fastByHost.pop(rawHost, None)
                    self._refillFastActive()
                    continue

                groupedHost = bucket[0][1]
                if hasRateLimits and self.isRateLimited(groupedHost):
                    # Demote the whole host bucket once instead of checking URL-by-URL.
                    self.fastCount -= len(bucket)
                    self._fastByHost.pop(rawHost, None)
                    for url, bHost, priority in bucket:
                        if not self.politeFrontier.push(
                            url, priority, host=bHost, dedup=False, notify=False
                        ):
                            self.politeDropped += 1
                    self._refillFastActive()
                    continue

                tier = self.classifyHost(rawHost)
                if tier == "slow":
                    self.fastCount -= len(bucket)
                    self._fastByHost.pop(rawHost, None)
                    self.demotedSlowHosts += 1
                    self.lowPriorityQueue.extend(bucket)
                    self._refillFastActive()
                    continue

                chosenUrl = None
                while bucket:
                    url, _, _ = bucket.popleft()
                    self.fastCount -= 1
                    if hasDeadHosts and extractRawHost(url) in self._context.deadHosts:
                        continue
                    chosenUrl = url
                    break

                if bucket:
                    if tier == "fast":
                        if not fromFastTier:
                            self.promotedFastHosts += 1
                        self._fastTierActive.append(rawHost)
                        self._fastTierSet.add(rawHost)
                    else:
                        self._fastActive.append(rawHost)
                else:
                    self._fastByHost.pop(rawHost, None)
                    self._refillFastActive()

                if chosenUrl is not None:
                    self._fastStreak += 1
                    if fromFastTier:
                        self._fastTierStreak += 1
                    else:
                        self._fastTierStreak = 0
                    return chosenUrl, False
