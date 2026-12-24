import asyncio
from datetime import datetime
from pathlib import Path

import src.config as config


class Logger:
    def __init__(
        self,
        logPath: str | Path = "moomle.log",
        flushSize: int = config.LOG_FLUSH_SIZE,
    ):
        """Initialize a buffered async logger that flushes every flushSize entries or on close().

        Bare filenames are placed inside config.LOG_DIR, which is created if missing.
        """
        path = Path(logPath)
        if not path.is_absolute() and path.parent == Path("."):
            path = Path(config.LOG_DIR) / path
        self._logPath = path
        self._logPath.parent.mkdir(parents=True, exist_ok=True)
        self._flushSize = flushSize
        self._buffer: list[str] = []
        self._lock = asyncio.Lock()

    async def log(
        self,
        message: str,
        level: str = "INFO",
        source: str = "app",
    ) -> None:
        """Append a timestamped log entry and flush to disk once flushSize is reached."""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        entry = f"{timestamp} | {level.upper()} | {source} | {message}"
        self._buffer.append(entry)
        if len(self._buffer) >= self._flushSize:
            await self.flush()

    def _writeLines(self, lines: list[str]) -> None:
        """Append buffered log lines to the target .log file."""
        self._logPath.parent.mkdir(parents=True, exist_ok=True)
        with self._logPath.open("a", encoding="utf-8") as file:
            file.write("\n".join(lines) + "\n")

    async def flush(self) -> None:
        """Write all currently buffered log entries to disk and clear the buffer."""
        async with self._lock:
            if not self._buffer:
                return
            batch = self._buffer
            self._buffer = []
            try:
                await asyncio.to_thread(self._writeLines, batch)
            except Exception:
                # Keep unwritten lines so a later flush or close() can retry.
                self._buffer = batch + self._buffer
                raise

    async def close(self) -> None:
        """Flush any remaining buffered log entries to disk."""
        await self.flush()
