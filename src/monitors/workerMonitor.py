import time

from ..workers.worker import Worker


class WorkerMonitor:
    def __init__(self, target: Worker):
        """Attach a monitor to target and record initial timestamp and completion count."""
        self._target = target
        self._lastTime = time.perf_counter()
        self._lastCompleted = target.completed

    def queueSize(self) -> int:
        """Return the number of items currently waiting in the worker's input queue."""
        return self._target.inQueue.qsize()

    def completionRate(self) -> float:
        """Return completed items/sec since the previous call (overall on first call)."""
        now = time.perf_counter()
        completed = self._target.completed

        elapsed = now - self._lastTime
        delta = completed - self._lastCompleted

        self._lastTime = now
        self._lastCompleted = completed

        return delta / elapsed if elapsed > 0 else 0.0
