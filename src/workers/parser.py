from __future__ import annotations

import asyncio
import random
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

from ..parser import Parser
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context


def _parse(content, url):
    """Run synchronous HTML parsing, compression, and link extraction, returning thread CPU time."""
    cpuStart = time.thread_time()
    parser = Parser(content, url)
    compressed, extracted = parser.parse()
    cpuDelta = time.thread_time() - cpuStart
    return compressed, extracted, cpuDelta


class ParserWorker(Worker):
    def __init__(self, concurrency: int):
        """Initialize the parser worker pool with a dedicated thread executor."""
        super().__init__(concurrency)
        self._executor: ThreadPoolExecutor | None = None

    async def start(self, context: Context | None = None):
        """Create the dedicated ThreadPoolExecutor and start parser tasks."""
        if self._executor is None:
            self._executor = ThreadPoolExecutor(
                max_workers=self._concurrency,
                thread_name_prefix="moomle-parser",
            )
        await super().start(context)

    async def stop(self):
        """Drain parser tasks and shut down the dedicated ThreadPoolExecutor."""
        try:
            await super().stop()
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)
                self._executor = None

    async def postContent(self, content: str, url: str):
        """Enqueue raw HTML content and its source URL for parsing."""
        data = content, url
        await self.inQueue.put(data)

    async def _process(self, workerID: int):
        """Continuously pop (content, url) items, parse in the dedicated executor, and push results."""
        loop = asyncio.get_running_loop()
        while True:
            content, url = await self.inQueue.get()
            startedAt = self._markBusy(workerID, url)
            cpuDelta = 0.0
            hadError = False
            try:
                compressed, extracted, cpuDelta = await loop.run_in_executor(
                    self._executor, _parse, content, url
                )
                if self._context is not None:
                    if self._context.objectStorageWorker is not None:
                        await self._context.objectStorageWorker.postPage(
                            url, compressed
                        )
                    if self._context.postgresURLWorker is not None:
                        for discoveredUrl, _ in extracted:
                            await self._context.postgresURLWorker.postURL(discoveredUrl)
                    elif self._context.frontier is not None:
                        frontCount = (
                            self._context.frontier.politeFrontier.frontQueueCount
                        )
                        for discoveredUrl, _ in extracted:
                            self._context.frontier.push(
                                discoveredUrl, random.randrange(frontCount)
                            )
                await self.outQueue.put((compressed, extracted))
            except Exception as error:
                hadError = True
                await self._log(
                    f"Failed to parse {url}: {type(error).__name__}: {error}",
                    level="ERROR",
                    source="parser",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError, cpuDelta=cpuDelta)
                self._taskDone()
