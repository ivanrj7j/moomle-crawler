from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import src.config as config

from ..crawler import Requester
from ..exceptions import RequestFailed
from ..urlUtils import extractRawHost, groupHost
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


class RequesterWorker(Worker):
    def __init__(
        self,
        concurrency: int,
        timeout: float = config.TIMEOUT,
        connectorLimit: int | None = None,
        maxQueueSize: int = 0,
    ):
        """Initialize the fetcher worker pool with concurrency, request timeout, and connector limit."""
        super().__init__(concurrency)
        self._timeout = timeout
        self._connectorLimit = (
            connectorLimit if connectorLimit is not None else max(100, concurrency * 2)
        )
        self.inQueue = asyncio.Queue(maxsize=maxQueueSize)
        self.requester = None

    async def start(self, context: Context | None = None):
        """Create the shared Requester session (if needed) and start concurrent fetch tasks."""
        if self.requester is None:
            self.requester = Requester(
                timeout=self._timeout,
                context=context,
                connectorLimit=self._connectorLimit,
            )
        await super().start(context)

    async def stop(self):
        """Drain fetch tasks and close the shared Requester session."""
        try:
            await super().stop()
        finally:
            if self.requester is not None:
                await self.requester.close()
                self.requester = None

    async def putURL(self, url: str, fromPolite: bool = False):
        """Enqueue a URL to be fetched, flagging whether it already waited in Mercator."""
        await self.inQueue.put((url, fromPolite))

    async def _process(self, workerID: int):
        """Continuously pop URLs, fetch HTML, and forward non-empty responses to context.parserWorker."""
        while True:
            url, fromPolite = await self.inQueue.get()
            requeued = False
            startedAt: float | None = None
            hadError = False
            try:
                rawHost = extractRawHost(url)
                if self._context is not None and rawHost in self._context.deadHosts:
                    requeued = True
                    continue

                if (
                    not fromPolite
                    and self._context is not None
                    and self._context.frontier is not None
                    and self._context.frontier.isRateLimited(groupHost(rawHost))
                ):
                    # Host got 429'd while this fast URL waited in inQueue; defer to Mercator.
                    self._context.frontier.requeuePolite(url)
                    requeued = True
                    continue

                startedAt = self._markBusy(workerID, url)
                content = await self.requester.request(url)
                if (
                    content is not None
                    and self._context is not None
                    and self._context.parserWorker is not None
                ):
                    await self._context.parserWorker.postContent(content, url)
            except RequestFailed as error:
                hadError = True
                await self._log(str(error), level="WARNING", source="requester")
            except Exception as error:
                hadError = True
                await self._log(
                    f"Unexpected error for {url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="requester",
                )
            finally:
                if startedAt is not None:
                    self._markIdle(workerID, startedAt, error=hadError)
                if requeued:
                    self.inQueue.task_done()
                else:
                    self._taskDone()
