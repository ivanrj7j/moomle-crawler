import src.config as config

from ..crawler import Requester
from ..exceptions import RequestFailed
from .parser import ParserWorker
from .worker import Worker


class RequesterWorker(Worker):
    def __init__(
        self,
        concurrency,
        parserWorker: ParserWorker,
        timeout: float = config.TIMEOUT,
    ):
        """Initialize the fetcher worker pool and link it to a downstream ParserWorker."""
        super().__init__(concurrency)
        self._parserWorker = parserWorker
        self._timeout = timeout
        self.requester = None

    async def start(self):
        """Create the shared Requester session (if needed) and start concurrent fetch tasks."""
        if self.requester is None:
            self.requester = Requester(timeout=self._timeout)
        await super().start()

    async def stop(self):
        """Drain fetch tasks and close the shared Requester session."""
        try:
            await super().stop()
        finally:
            if self.requester is not None:
                await self.requester.close()
                self.requester = None

    async def putURL(self, url):
        """Enqueue a URL to be fetched."""
        await self.inQueue.put(url)

    async def _process(self, workerID: int):
        """Continuously pop URLs, fetch HTML, and forward non-empty responses to ParserWorker."""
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
                self._taskDone()
