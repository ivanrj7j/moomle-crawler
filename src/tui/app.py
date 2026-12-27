from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path

from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.widgets import Footer, RichLog, Static


class MoomleTUI(App):
    """Minimal live console showing parsed count, parse rate, request rate, and event stream."""

    CSS_PATH = Path(__file__).parent / "styles.tcss"
    TITLE = "MOOMLE"
    BINDINGS = [
        Binding("q", "quit_crawl", "Quit", show=True),
    ]

    def __init__(
        self,
        runLabel: str,
        target: int,
        crawlRunner: Callable[[MoomleTUI], Awaitable[None]],
    ):
        """Initialize the console with run label, parse target, and async crawler runner."""
        super().__init__()
        self._runLabel = runLabel
        self._target = target
        self._crawlRunner = crawlRunner
        self._crawlTask: asyncio.Task | None = None

        self._badge: Static | None = None
        self._clock: Static | None = None
        self._parsedVal: Static | None = None
        self._parseRateVal: Static | None = None
        self._reqRateVal: Static | None = None
        self._eventLog: RichLog | None = None

    def compose(self) -> ComposeResult:
        """Build the compact top bar, 3-card KPI row, event stream, and footer."""
        with Horizontal(id="top-bar"):
            yield Static("MOOMLE", id="brand-title")
            yield Static(f"RUN {self._runLabel}", id="run-label")
            self._badge = Static("STARTING", id="status-badge")
            yield self._badge
            yield Static("", id="bar-spacer")
            self._clock = Static("T+00:00.0", id="elapsed-clock")
            yield self._clock

        with Vertical(id="body"):
            with Horizontal(id="kpi-row"):
                with Vertical(classes="kpi-card red"):
                    yield Static("PARSED", classes="kpi-label")
                    self._parsedVal = Static(
                        f"0 / {self._target:,}", classes="kpi-value"
                    )
                    yield self._parsedVal
                    yield Static("target pages", classes="kpi-sub")

                with Vertical(classes="kpi-card yellow"):
                    yield Static("PARSE RATE", classes="kpi-label")
                    self._parseRateVal = Static("0.0 /s", classes="kpi-value")
                    yield self._parseRateVal
                    yield Static("pages per second", classes="kpi-sub")

                with Vertical(classes="kpi-card red"):
                    yield Static("REQUEST RATE", classes="kpi-label")
                    self._reqRateVal = Static("0.0 /s", classes="kpi-value")
                    yield self._reqRateVal
                    yield Static("requests per second", classes="kpi-sub")

            with Vertical(id="event-panel"):
                yield Static("EVENT STREAM", id="event-title")
                self._eventLog = RichLog(
                    id="event-log",
                    markup=True,
                    wrap=False,
                    auto_scroll=True,
                    max_lines=200,
                )
                yield self._eventLog

        yield Footer()

    async def on_mount(self) -> None:
        """Disable eager task factory (avoids aiokafka 0.15.0 GroupCoordinator._closing race) and start."""
        if self._crawlTask is not None:
            return
        asyncio.get_running_loop().set_task_factory(None)
        self._crawlTask = asyncio.create_task(self._runCrawl())

    async def _runCrawl(self) -> None:
        """Execute crawlRunner and surface terminal state in the console."""
        try:
            await self._crawlRunner(self)
        except asyncio.CancelledError:
            self.setStatus("STOPPED", "draining")
            raise
        except Exception as error:
            self.setStatus("ERROR", "error")
            self.addEvent(f"[#ff2800]ERROR[/] {type(error).__name__}: {error}")

    async def action_quit_crawl(self) -> None:
        """Cancel the running crawl cleanly so finally blocks flush, then exit."""
        if self._crawlTask is not None and not self._crawlTask.done():
            self.setStatus("DRAINING", "draining")
            self.addEvent("[#ffd000]STOP[/] Cancellation requested...")
            self._crawlTask.cancel()
            await asyncio.gather(self._crawlTask, return_exceptions=True)
        self.exit()

    def setStatus(self, label: str, variant: str = "live") -> None:
        """Update top status badge text and color variant."""
        if self._badge is None:
            return
        self._badge.update(label.upper())
        for cls in ("live", "draining", "complete", "error"):
            self._badge.remove_class(cls)
        if variant in ("live", "draining", "complete", "error"):
            self._badge.add_class(variant)

    def updateMetrics(self, payload: dict) -> None:
        """Refresh elapsed clock, parsed count, parse rate, and request rate."""
        snap = payload["snap"]
        stats = payload["stats"]
        reqW = snap["workers"]["requester"]
        parseW = snap["workers"]["parser"]

        elapsedSec = snap["elapsedSec"]
        mins = int(elapsedSec // 60)
        secs = elapsedSec - (mins * 60)
        if self._clock is not None:
            self._clock.update(f"T+{mins:02d}:{secs:04.1f}")
        if self._parsedVal is not None:
            self._parsedVal.update(f"{stats['parsed']:,} / {self._target:,}")
        if self._parseRateVal is not None:
            self._parseRateVal.update(f"{parseW['completedRate']:5.1f} /s")
        if self._reqRateVal is not None:
            self._reqRateVal.update(f"{reqW['completedRate']:5.1f} /s")

    def addEvent(self, message: str) -> None:
        """Append a Rich-formatted line to the event stream."""
        if self._eventLog is not None:
            self._eventLog.write(message)
