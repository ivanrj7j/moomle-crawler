import asyncio

from ..parser import Parser
from .worker import Worker


def _parse(content, url):
    parser = Parser(content, url)
    return parser.parse()


class ParserWorker(Worker):
    async def postContent(self, content: str, url: str):
        data = content, url
        await self.inQueue.put(data)

    async def _process(self, workerID: int):
        while True:
            content, url = await self.inQueue.get()
            try:
                parsed = await asyncio.to_thread(_parse, content, url)
                await self.outQueue.put(parsed)
            except Exception:
                pass  # TODO: implement logging here
            finally:
                self.inQueue.task_done()
