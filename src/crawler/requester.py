from __future__ import annotations

import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from aiohttp import ClientConnectorDNSError, ClientSession, ClientTimeout, TCPConnector

import src.config as config

from ..exceptions import RequestFailed
from ..frontier.hostUtils import groupHost

if TYPE_CHECKING:
    from ..context import Context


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
    def __init__(
        self,
        timeout: float = config.TIMEOUT,
        context: Context | None = None,
        connectorLimit: int = 100,
    ):
        """Initialize an aiohttp ClientSession with default headers, timeout, connector limit, and optional context."""
        self._context = context
        self.client = ClientSession(
            headers=config.DEFAULT_HEADERS,
            timeout=ClientTimeout(total=timeout),
            connector=TCPConnector(limit=connectorLimit),
        )

    async def request(self, url: str):
        """Fetch an HTML URL and return its text, or None on non-HTML or non-HTTP errors.

        Raises RequestFailed for non-2xx HTTP responses.
        """
        content = None
        try:
            async with self.client.get(url) as response:
                if response.status >= 200 and response.status < 300:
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
                        if (
                            self._context is not None
                            and self._context.logger is not None
                        ):
                            await self._context.logger.log(
                                f"Skipped non-HTML ({contentType}) for {url}",
                                source="requester",
                            )
                        return None
                    text = await response.text(errors="replace")
                    if self._context is not None and self._context.logger is not None:
                        await self._context.logger.log(
                            f"Successfully scraped content from {url}",
                            source="requester",
                        )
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
                raise RequestFailed(
                    f"The request to {url} failed with status of {response.status}"
                )
        except RequestFailed:
            raise
        except ClientConnectorDNSError as error:
            if self._context is not None:
                rawHost = urlparse(url).netloc.lower().split(":", 1)[0]
                if rawHost:
                    self._context.deadHosts.add(rawHost)
            if self._context is not None and self._context.logger is not None:
                await self._context.logger.log(
                    f"Request error for {url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="requester",
                )
        except Exception as error:
            if self._context is not None and self._context.logger is not None:
                await self._context.logger.log(
                    f"Request error for {url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="requester",
                )

        return content

    async def close(self):
        """Close the underlying aiohttp ClientSession."""
        await self.client.close()
