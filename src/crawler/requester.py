from aiohttp import ClientSession

import src.config as config

from ..exceptions import RequestFailed


class Requester:
    def __init__(self):
        self.client = ClientSession(headers=config.DEFAULT_HEADERS)

    async def request(self, url: str):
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
        await self.client.close()
