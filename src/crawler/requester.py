from __future__ import annotations

import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from aiohttp import (
    AsyncResolver,
    ClientConnectorDNSError,
    ClientSession,
    ClientTimeout,
    TCPConnector,
)

import src.config as config

from ..exceptions import RequestFailed
from ..urlUtils import extractRawHost, groupHost

if TYPE_CHECKING:
    from ..context import Context


_HARD_FAIL_STATUSES = frozenset({401, 403, 405})


def _isPermanentDnsError(error: BaseException) -> bool:
    """Return True for NXDOMAIN-style errors rather than transient DNS timeouts."""
    parts = [str(error).lower()]
    osErr = getattr(error, "os_error", None)
    if osErr is not None:
        parts.append(str(osErr).lower())
        if getattr(osErr, "strerror", None):
            parts.append(str(osErr.strerror).lower())
    combined = " ".join(parts)
    return "domain name not found" in combined or "nxdomain" in combined


def _rawHost(url: str) -> str:
    """Return lowercased hostname without port from url."""
    return extractRawHost(url)


def _parseRetryAfter(value: str | None) -> float | None:
    """Parse an HTTP Retry-After header (seconds or HTTP-date) into delay seconds."""
    if not value:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    try:
        delay = float(stripped)
        return delay if delay > 0 else None
    except ValueError:
        pass
    try:
        target = parsedate_to_datetime(stripped)
        if target.tzinfo is None:
            target = target.replace(tzinfo=UTC)
        delay = (target - datetime.now(UTC)).total_seconds()
        return delay if delay > 0 else None
    except (TypeError, ValueError):
        return None


class Requester:
    def _recordLatency(self, url: str, elapsedMs: float) -> None:
        """Update per-host EWMA request latency in milliseconds."""
        if self._context is None:
            return
        rawHost = _rawHost(url)
        if not rawHost or rawHost in self._context.deadHosts:
            return
        alpha = config.HOST_TIER_EWMA_ALPHA
        prev = self._context.hostLatencyMs.get(rawHost)
        self._context.hostLatencyMs[rawHost] = (
            elapsedMs if prev is None else (alpha * elapsedMs + (1.0 - alpha) * prev)
        )

    def _recordOutcome(
        self, url: str, ok: bool, hardFailure: bool = False
    ) -> str | None:
        """Update per-host outcome counters and return a log message if the breaker trips."""
        if self._context is None:
            return None
        rawHost = _rawHost(url)
        if not rawHost or rawHost in self._context.deadHosts:
            return None

        okCount, failCount, streak = self._context.hostOutcomes.get(rawHost, (0, 0, 0))

        if ok:
            self._context.hostOutcomes[rawHost] = (okCount + 1, failCount, 0)
            return None

        failCount += 1
        if hardFailure:
            streak += 1

        total = okCount + failCount
        trippedReason = None
        if streak >= config.CIRCUIT_BREAKER_STREAK:
            trippedReason = f"streak={streak}"
        elif (
            total >= config.CIRCUIT_BREAKER_MIN_REQUESTS
            and failCount / total >= config.CIRCUIT_BREAKER_FAIL_RATIO
        ):
            trippedReason = f"failRate={failCount}/{total}"

        if trippedReason is not None:
            self._context.deadHosts.add(rawHost)
            self._context.hostOutcomes.pop(rawHost, None)
            self._context.hostLatencyMs.pop(rawHost, None)
            return (
                f"Circuit breaker opened for {rawHost} "
                f"({trippedReason}, ok={okCount}, fail={failCount})"
            )

        self._context.hostOutcomes[rawHost] = (okCount, failCount, streak)
        return None

    def __init__(
        self,
        timeout: float = config.TIMEOUT,
        context: Context | None = None,
        connectorLimit: int = 100,
    ):
        """Initialize an aiohttp ClientSession with default headers, timeout, connector limit, and optional context."""
        self._context = context
        connectCap = min(float(timeout), 5.0)
        sockReadCap = min(float(timeout), 10.0)
        self.client = ClientSession(
            headers=config.DEFAULT_HEADERS,
            timeout=ClientTimeout(
                total=timeout,
                connect=connectCap,
                sock_connect=connectCap,
                sock_read=sockReadCap,
            ),
            connector=TCPConnector(
                limit=connectorLimit,
                resolver=AsyncResolver(timeout=connectCap, tries=2),
                ttl_dns_cache=300,
            ),
        )

    async def request(self, url: str):
        """Fetch an HTML URL and return its text, or None on non-HTML or non-HTTP errors.

        Raises RequestFailed for non-2xx HTTP responses.
        """
        content = None
        startedAt = time.perf_counter()
        recordedLatency = False
        try:
            async with self.client.get(url) as response:
                elapsedMs = (time.perf_counter() - startedAt) * 1000.0
                self._recordLatency(url, elapsedMs)
                recordedLatency = True
                if response.status >= 200 and response.status < 300:
                    self._recordOutcome(url, ok=True)
                    if (
                        self._context is not None
                        and self._context.rateLimitedHosts
                        and self._context.frontier is not None
                    ):
                        host = groupHost(urlparse(url).netloc)
                        if host in self._context.rateLimitedHosts:
                            self._context.frontier.recordSuccess(host)
                    contentType = response.headers.get("Content-Type", "").lower()
                    if contentType and not any(
                        t in contentType for t in ("text/html", "application/xhtml+xml")
                    ):
                        if self._context is not None:
                            if self._context.logger is not None:
                                await self._context.logger.log(
                                    f"Skipped non-HTML ({contentType}) for {url}",
                                    source="requester",
                                )
                            if self._context.postgresStatusWorker is not None:
                                await self._context.postgresStatusWorker.markCrawled(
                                    url
                                )
                        return None
                    text = await response.text(errors="replace")
                    if self._context is not None:
                        if self._context.logger is not None:
                            await self._context.logger.log(
                                f"Successfully scraped content from {url}",
                                source="requester",
                            )
                        if self._context.postgresStatusWorker is not None:
                            await self._context.postgresStatusWorker.markCrawled(url)
                    return text
                if response.status == 429 and self._context is not None:
                    host = groupHost(urlparse(url).netloc)
                    retryAfterHeader = response.headers.get("Retry-After")
                    retryAfter = _parseRetryAfter(retryAfterHeader)
                    if self._context.frontier is not None:
                        delay = self._context.frontier.recordRateLimit(
                            host, retryAfter=retryAfter
                        )
                        extra = (
                            f" (backoff={delay:.1f}s, Retry-After={retryAfterHeader})"
                            if retryAfter is not None
                            else f" (backoff={delay:.1f}s)"
                        )
                        raise RequestFailed(
                            f"The request to {url} failed with status of 429{extra}"
                        )
                    self._context.rateLimitedHosts[host] = time.monotonic()
                elif response.status != 429:
                    isHard = (
                        response.status in _HARD_FAIL_STATUSES or response.status >= 500
                    )
                    breakerMsg = self._recordOutcome(url, ok=False, hardFailure=isHard)
                    if (
                        breakerMsg is not None
                        and self._context is not None
                        and self._context.logger is not None
                    ):
                        await self._context.logger.log(
                            breakerMsg, level="WARNING", source="requester"
                        )
                raise RequestFailed(
                    f"The request to {url} failed with status of {response.status}"
                )
        except RequestFailed:
            raise
        except ClientConnectorDNSError as error:
            if not recordedLatency:
                self._recordLatency(url, (time.perf_counter() - startedAt) * 1000.0)
            breakerMsg = None
            if self._context is not None:
                if _isPermanentDnsError(error):
                    rawHost = _rawHost(url)
                    if rawHost:
                        self._context.deadHosts.add(rawHost)
                        self._context.hostOutcomes.pop(rawHost, None)
                        self._context.hostLatencyMs.pop(rawHost, None)
                else:
                    breakerMsg = self._recordOutcome(url, ok=False, hardFailure=True)
            if self._context is not None and self._context.logger is not None:
                await self._context.logger.log(
                    f"Request error for {url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="requester",
                )
                if breakerMsg is not None:
                    await self._context.logger.log(
                        breakerMsg, level="WARNING", source="requester"
                    )
        except Exception as error:
            if not recordedLatency:
                self._recordLatency(url, (time.perf_counter() - startedAt) * 1000.0)
            breakerMsg = self._recordOutcome(url, ok=False, hardFailure=True)
            if self._context is not None and self._context.logger is not None:
                await self._context.logger.log(
                    f"Request error for {url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="requester",
                )
                if breakerMsg is not None:
                    await self._context.logger.log(
                        breakerMsg, level="WARNING", source="requester"
                    )

        return content

    async def close(self):
        """Close the underlying aiohttp ClientSession."""
        await self.client.close()
