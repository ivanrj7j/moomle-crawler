import asyncio
from abc import ABC, abstractmethod
from asyncio.queues import Queue

from ..exceptions import AlreadyStarted


class Worker(ABC):
    def __init__(self, concurrency: int):
        """Initialize input/output queues, completion counter, and task list for the worker pool."""
        self._concurrency = concurrency

        self.inQueue = Queue()
        self.outQueue = Queue()

        self.completed = 0
        self._tasks: list[asyncio.Task] = []

    def _taskDone(self):
        """Increment the completed item count and signal inQueue.task_done()."""
        self.completed += 1
        self.inQueue.task_done()

    async def _put(self, data):
        """Enqueue an item onto the worker's input queue."""
        await self.inQueue.put(data)

    async def _produce(self, data):
        """Enqueue a processed result onto the worker's output queue."""
        await self.outQueue.put(data)

    async def start(self):
        """Spawn the configured number of concurrent worker tasks.

        Raises AlreadyStarted if worker tasks are already running.
        """
        if len(self._tasks) > 0:
            raise AlreadyStarted(f"There are {self._concurrency} tasks already")

        for workerID in range(self._concurrency):
            self._tasks.append(asyncio.create_task(self._process(workerID)))

    async def stop(self):
        """Wait for inQueue to drain, cancel all worker tasks, and reset task tracking."""
        await self.inQueue.join()
        for task in self._tasks:
            task.cancel()

        try:
            return await asyncio.gather(*self._tasks, return_exceptions=True)
        finally:
            self._tasks = []

    @abstractmethod
    async def _process(self, workerID: int):
        """Main loop run by each concurrent worker task to consume and process queue items."""
        pass
