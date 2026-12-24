from ..crawler import Requester
from ..exceptions import RequestFailed
from .parser import ParserWorker
from .worker import Worker


class RequesterWorker(Worker):
    def __init__(self, concurrency, parserWorker: ParserWorker):
        super().__init__(concurrency)
        self._parserWorker = parserWorker
        self.requester = None

    async def start(self):
        if self.requester is None:
            self.requester = Requester()
        await super().start()

    async def stop(self):
        try:
            await super().stop()
        finally:
            if self.requester is not None:
                await self.requester.close()
                self.requester = None

    async def putURL(self, url):
        await self.inQueue.put(url)

    async def _process(self, workerID: int):
        while True:
            url = await self.inQueue.get()
            try:
                content = await self.requester.request(url)
                if content is not None:
                    await self._parserWorker.postContent(content, url)
            except RequestFailed:
                pass  # TODO: log status (later: skip 404, retry/backoff 429 & 5xx)
            except Exception:
                pass  # TODO: log unexpected error
            finally:
                self.inQueue.task_done()
