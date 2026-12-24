import asyncio

from ..parser import Parser
from .worker import Worker


def _parse(content, url):
    """Run synchronous HTML parsing, compression, and link extraction for a single page."""
    parser = Parser(content, url)
    return parser.parse()


class ParserWorker(Worker):
    async def postContent(self, content: str, url: str):
        """Enqueue raw HTML content and its source URL for parsing."""
        data = content, url
        await self.inQueue.put(data)

    async def _process(self, workerID: int):
        """Continuously pop (content, url) items, parse in a worker thread, and push results to outQueue."""
        while True:
            content, url = await self.inQueue.get()
            try:
                parsed = await asyncio.to_thread(_parse, content, url)
                await self.outQueue.put(parsed)
            except Exception as error:
                await self._log(
                    f"Failed to parse {url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="parser",
                )
            finally:
                self._taskDone()
