from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path

from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.widgets import Footer, ProgressBar, RichLog, Static, TabbedContent, TabPane

from .tabs import ResourceTab


class BaseConsoleTUI(App):
    """Shared two-tab dark console shell (MAIN + RESOURCES) reused across crawler and extraction."""

    CSS_PATH = Path(__file__).parent / "styles.tcss"
    TITLE = "MOOMLE"
    BINDINGS = [
        Binding("1", "show_tab('main')", "Main", show=True),
        Binding("2", "show_tab('resources')", "Resources", show=True),
        Binding("ctrl+c", "stop_run", "Stop & Drain", show=True, priority=True),
        Binding("q", "quit_run", "Quit", show=True),
    ]

    def __init__(
        self,
        runLabel: str,
        target: int | None,
        runner: Callable,
        brandTitle: str = "MOOMLE",
        progressLabel: str = "PROGRESS",
    ):
        """Initialize the shared console shell with run label, optional target, and async runner."""
        super().__init__()
        self._runLabel = runLabel
        self._target = target
        self._runner = runner
        self._brandTitle = brandTitle
        self._progressLabel = progressLabel
        self._runTask: asyncio.Task | None = None
        self.stopEvent = asyncio.Event()

        self._badge: Static | None = None
        self._clock: Static | None = None
        self._targetReadout: Static | None = None
        self._progressBar: ProgressBar | None = None
        self._progressPct: Static | None = None
        self._cards: dict[str, tuple[Static, Static]] = {}
        self._lines: dict[str, Static] = {}
        self._eventLog: RichLog | None = None
        self._tabs: TabbedContent | None = None
        self._resourceTab: ResourceTab | None = None

    def _buildCard(
        self,
        key: str,
        label: str,
        value: str,
        sub: str,
        accent: str = "red",
    ) -> Vertical:
        """Create a compact KPI card and store references to its value and sub-label."""
        valWidget = Static(value, classes="kpi-value")
        subWidget = Static(sub, classes="kpi-sub")
        self._cards[key] = (valWidget, subWidget)
        return Vertical(
            Static(label, classes="kpi-label"),
            valWidget,
            subWidget,
            classes=f"kpi-card {accent}",
        )

    def _updateCard(self, key: str, value: str, sub: str) -> None:
        """Update the primary value and sub-label of an existing KPI card."""
        valWidget, subWidget = self._cards[key]
        valWidget.update(value)
        subWidget.update(sub)

    def _buildPanel(
        self,
        title: str,
        fields: tuple[tuple[str, str], ...],
        accent: str = "",
    ) -> Vertical:
        """Create a key-value telemetry panel and register each Static line in self._lines."""
        cls = f"panel {accent}".strip()
        children: list[Static] = [Static(title, classes="panel-title")]
        for key, label in fields:
            widget = Static(f"{label} : --", classes="kv-line")
            self._lines[key] = widget
            children.append(widget)
        return Vertical(*children, classes=cls)

    def _buildProgressStrip(self) -> Horizontal:
        """Build the progress strip shared at the top of the MAIN tab."""
        pctText = "0.0%" if self._target is not None else "INF"
        self._progressBar = ProgressBar(
            total=max(1, self._target) if self._target is not None else None,
            show_eta=False,
            show_percentage=False,
            id="progress-bar",
        )
        self._progressPct = Static(pctText, id="progress-pct")
        return Horizontal(
            Static(self._progressLabel, id="progress-label"),
            self._progressBar,
            self._progressPct,
            id="progress-strip",
        )

    def _buildEventPanel(self) -> Vertical:
        """Build the scrolling event stream panel shared at the bottom of the MAIN tab."""
        self._eventLog = RichLog(
            id="event-log",
            markup=True,
            wrap=False,
            auto_scroll=True,
            max_lines=200,
        )
        return Vertical(
            Static("EVENT STREAM", id="event-title"),
            self._eventLog,
            id="event-panel",
        )

    def _buildResourceTab(self) -> ResourceTab:
        """Return the ResourceTab widget (override to customize DB panel labels)."""
        return ResourceTab()

    def _composeMain(self, targetText: str) -> ComposeResult:
        """Yield the contents of the MAIN tab (implemented by subclasses)."""
        raise NotImplementedError

    def compose(self) -> ComposeResult:
        """Compose the top bar, MAIN/RESOURCES tabbed content, and footer."""
        targetText = f"0 / {self._target:,}" if self._target is not None else "0 / ∞"
        with Horizontal(id="top-bar"):
            yield Static(self._brandTitle, id="brand-title")
            yield Static(f"RUN {self._runLabel}", id="run-label")
            self._badge = Static("STARTING", id="status-badge")
            yield self._badge
            yield Static("", id="bar-spacer")
            self._clock = Static("T+00:00.0", id="elapsed-clock")
            yield self._clock
            self._targetReadout = Static(targetText, id="target-readout")
            yield self._targetReadout

        self._tabs = TabbedContent(initial="main")
        with self._tabs:
            with TabPane("MAIN", id="main"):
                with Vertical(id="body"):
                    yield from self._composeMain(targetText)

            with TabPane("RESOURCES", id="resources"):
                self._resourceTab = self._buildResourceTab()
                yield self._resourceTab

        yield Footer()

    def _updateClockAndProgress(
        self,
        count: int,
        elapsedSec: float,
        isComplete: bool,
    ) -> str:
        """Update elapsed clock, target readout, and progress bar; return formatted target string."""
        mins = int(elapsedSec // 60)
        secs = elapsedSec - (mins * 60)
        if self._clock is not None:
            self._clock.update(f"T+{mins:02d}:{secs:04.1f}")
        targetDisplay = (
            f"{count:,} / {self._target:,}"
            if self._target is not None
            else f"{count:,} / ∞"
        )
        if self._targetReadout is not None:
            self._targetReadout.update(targetDisplay)

        if self._target is not None:
            pct = min(100.0, (count / max(1, self._target)) * 100.0)
            if self._progressBar is not None:
                self._progressBar.update(progress=min(count, self._target))
            if self._progressPct is not None:
                self._progressPct.update(f"{pct:5.1f}%")
        else:
            if isComplete and self._progressBar is not None:
                self._progressBar.update(total=max(1, count), progress=max(1, count))
            if self._progressPct is not None:
                self._progressPct.update("DONE" if isComplete else "INF")
        return targetDisplay

    async def on_mount(self) -> None:
        """Disable eager task factory (avoids aiokafka 0.15.0 GroupCoordinator._closing race) and start."""
        if self._runTask is not None:
            return
        asyncio.get_running_loop().set_task_factory(None)
        self._runTask = asyncio.create_task(self._executeRunner())

    async def _executeRunner(self) -> None:
        """Execute the pipeline runner and surface terminal status in the console."""
        try:
            coro: Awaitable[None] = self._runner(self)
            await coro
        except asyncio.CancelledError:
            self.setStatus("STOPPED", "draining")
            raise
        except Exception as error:
            self.setStatus("ERROR", "error")
            self.addEvent(f"[#ff2800]ERROR[/] {type(error).__name__}: {error}")

    def action_show_tab(self, tabId: str) -> None:
        """Switch the active console tab."""
        if self._tabs is not None:
            self._tabs.active = tabId

    def action_stop_run(self) -> None:
        """Request graceful stop & drain on Ctrl+C; exit if the run is already finished."""
        if self._runTask is None or self._runTask.done():
            self.exit()
            return
        if not self.stopEvent.is_set():
            self.stopEvent.set()
            self.setStatus("DRAINING", "draining")
            self.addEvent(
                "[#ffd000]STOP[/] Ctrl+C received — stopping and draining in-flight tasks..."
            )
        else:
            self.addEvent(
                "[#8c7d76]WAIT[/] Drain already in progress; press q to force exit."
            )

    async def action_quit_run(self) -> None:
        """Drain cleanly if still running (or cancel if already draining) and exit."""
        if self._runTask is not None and not self._runTask.done():
            self.setStatus("DRAINING", "draining")
            if not self.stopEvent.is_set():
                self.stopEvent.set()
                self.addEvent("[#ffd000]STOP[/] Draining before exit...")
            else:
                self.addEvent("[#ffd000]STOP[/] Force-cancelling remaining drain...")
                self._runTask.cancel()
            await asyncio.gather(self._runTask, return_exceptions=True)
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

    def updateStorage(self, payload: dict) -> None:
        """Forward live Postgres, SeaweedFS, and Kafka snapshots to the Resources tab."""
        if self._resourceTab is not None:
            self._resourceTab.updateStorage(payload)

    def addEvent(self, message: str) -> None:
        """Append a Rich-formatted line to the event stream."""
        if self._eventLog is not None:
            self._eventLog.write(message)
