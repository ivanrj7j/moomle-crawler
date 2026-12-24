import asyncio
from abc import ABC, abstractmethod
from asyncio.queues import Queue

from ..exceptions import AlreadyStarted


class Worker(ABC):
    def __init__(self, concurrency: int):
        self._concurrency = concurrency

        self.inQueue = Queue()
        self.outQueue = Queue()

        self.completed = 0
        self._tasks: list[asyncio.Task] = []

    def _taskDone(self):
        self.completed += 1
        self.inQueue.task_done()

    async def _put(self, data):
        await self.inQueue.put(data)

    async def _produce(self, data):
        await self.outQueue.put(data)

    async def start(self):
        if len(self._tasks) > 0:
            raise AlreadyStarted(f"There are {self._concurrency} tasks already")

        for workerID in range(self._concurrency):
            self._tasks.append(asyncio.create_task(self._process(workerID)))

    async def stop(self):
        await self.inQueue.join()
        for task in self._tasks:
            task.cancel()

        try:
            return await asyncio.gather(*self._tasks, return_exceptions=True)
        finally:
            self._tasks = []

    @abstractmethod
    async def _process(self, workerID: int):
        pass
