from __future__ import annotations

import asyncio
import signal
from collections.abc import Awaitable, Callable
from typing import Any


def formatBytes(size: float) -> str:
    """Format a byte count into a compact human-readable string."""
    if size <= 0:
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(size)} B"
            return f"{size:.1f} {unit}"
        size /= 1024.0
    return f"{size:.1f} TB"


def drainQueueNowait(queue: asyncio.Queue[Any]) -> int:
    """Drop all currently queued items and call task_done() for each."""
    dropped = 0
    while True:
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            break
        queue.task_done()
        dropped += 1
    return dropped


def installSigintHandler(
    loop: asyncio.AbstractEventLoop,
    stopEvent: asyncio.Event,
    stopMessage: str,
    onForce: Callable[[], None] | None = None,
) -> Any:
    """Install a two-stage SIGINT handler: first sets stopEvent, second raises KeyboardInterrupt."""

    def _handler(signum, frame) -> None:
        if not stopEvent.is_set():
            loop.call_soon_threadsafe(stopEvent.set)
            if stopMessage:
                print(stopMessage)
        else:
            if onForce is not None:
                onForce()
            raise KeyboardInterrupt

    previous = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, _handler)
    return previous


async def relayQueue[T](
    srcQueue: asyncio.Queue[T],
    handler: Callable[[T], Awaitable[None]],
    stopEvent: asyncio.Event | None = None,
    drainOnCancel: bool = False,
) -> None:
    """Relay items from srcQueue to handler, calling task_done() only after handler completes."""
    try:
        while True:
            item = await srcQueue.get()
            try:
                if stopEvent is None or not stopEvent.is_set():
                    await handler(item)
            finally:
                srcQueue.task_done()
    finally:
        if drainOnCancel:
            while True:
                try:
                    item = srcQueue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                try:
                    if stopEvent is None or not stopEvent.is_set():
                        await handler(item)
                finally:
                    srcQueue.task_done()
