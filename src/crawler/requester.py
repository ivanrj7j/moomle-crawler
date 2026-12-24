from aiohttp import ClientSession, ClientTimeout

import src.config as config

from ..exceptions import RequestFailed


class Requester:
    def __init__(self, timeout: float = config.TIMEOUT):
        """Initialize an aiohttp ClientSession with default headers and request timeout."""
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
        except Exception:
            pass
            # TODO: Logger should log that

        return content

    async def close(self):
        """Close the underlying aiohttp ClientSession."""
        await self.client.close()
