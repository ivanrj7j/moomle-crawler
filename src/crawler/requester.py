from __future__ import annotations

from typing import TYPE_CHECKING

from aiohttp import ClientSession, ClientTimeout

import src.config as config

from ..exceptions import RequestFailed

if TYPE_CHECKING:
    from ..context import Context


class Requester:
    def __init__(
        self,
        timeout: float = config.TIMEOUT,
        context: Context | None = None,
    ):
        """Initialize an aiohttp ClientSession with default headers, timeout, and optional context."""
        self._context = context
        self.client = ClientSession(
            headers=config.DEFAULT_HEADERS,
            timeout=ClientTimeout(total=timeout),
        )

    async def request(self, url: str):
        """Fetch a URL and return its response text, or None on non-HTTP errors.

        Raises RequestFailed for non-2xx HTTP responses.
        """
        content = None
        try:
            async with self.client.get(url) as response:
                if response.status >= 200 and response.status < 300:
                    return await response.text()
                raise RequestFailed(
                    f"The request to {url} failed with status of {response.status}"
                )
        except RequestFailed:
            raise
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
