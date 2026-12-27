from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path

from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.widgets import Footer, ProgressBar, RichLog, Static, TabbedContent, TabPane

from .tabs import ResourceTab


class MoomleTUI(App):
    """Live operations console displaying crawl throughput, workers, system, frontier, and storage telemetry."""

    CSS_PATH = Path(__file__).parent / "styles.tcss"
    TITLE = "MOOMLE"
    BINDINGS = [
        Binding("1", "show_tab('main')", "Main", show=True),
        Binding("2", "show_tab('resources')", "Resources", show=True),
        Binding("ctrl+c", "stop_crawl", "Stop & Drain", show=True, priority=True),
        Binding("q", "quit_crawl", "Quit", show=True),
    ]

    def __init__(
        self,
        runLabel: str,
        target: int | None,
        crawlRunner: Callable[[MoomleTUI], Awaitable[None]],
    ):
        """Initialize the console with run label, optional parse target (None = infinite), and runner."""
        super().__init__()
        self._runLabel = runLabel
        self._target = target
        self._crawlRunner = crawlRunner
        self._crawlTask: asyncio.Task | None = None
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

    def compose(self) -> ComposeResult:
        """Compose the top bar, progress strip, KPI rows, detail panels, event stream, and footer."""
        with Horizontal(id="top-bar"):
            yield Static("MOOMLE", id="brand-title")
            yield Static(f"RUN {self._runLabel}", id="run-label")
            self._badge = Static("STARTING", id="status-badge")
            yield self._badge
            yield Static("", id="bar-spacer")
            self._clock = Static("T+00:00.0", id="elapsed-clock")
            yield self._clock
            targetText = (
                f"0 / {self._target:,}" if self._target is not None else "0 / ∞"
            )
            self._targetReadout = Static(targetText, id="target-readout")
            yield self._targetReadout

        self._tabs = TabbedContent(initial="main")
        with self._tabs:
            with TabPane("MAIN", id="main"):
                with Vertical(id="body"):
                    with Horizontal(id="progress-strip"):
                        yield Static("CRAWL PROGRESS", id="progress-label")
                        self._progressBar = ProgressBar(
                            total=max(1, self._target)
                            if self._target is not None
                            else None,
                            show_eta=False,
                            show_percentage=False,
                            id="progress-bar",
                        )
                        yield self._progressBar
                        pctText = "0.0%" if self._target is not None else "INF"
                        self._progressPct = Static(pctText, id="progress-pct")
                        yield self._progressPct

                    with Horizontal(classes="kpi-row"):
                        yield self._buildCard(
                            "parsed",
                            "PARSED",
                            targetText,
                            "q=0 | out=0",
                            accent="red",
                        )
                        yield self._buildCard(
                            "parseRate",
                            "PARSE RATE",
                            "0.0 /s",
                            "pages per second",
                            accent="yellow",
                        )
                        yield self._buildCard(
                            "reqRate",
                            "REQUEST RATE",
                            "0.0 /s",
                            "0 total | q=0",
                            accent="red",
                        )

                    with Horizontal(classes="kpi-row"):
                        yield self._buildCard(
                            "reqW",
                            "FETCH POOL",
                            "0/0 (0%)",
                            "idle",
                            accent="yellow",
                        )
                        yield self._buildCard(
                            "parseW",
                            "PARSE POOL",
                            "0/0 (0%)",
                            "cpu=0%",
                            accent="red",
                        )
                        yield self._buildCard(
                            "net",
                            "NETWORK",
                            "0 KB/s",
                            "0 sockets",
                            accent="yellow",
                        )

                    with Horizontal(id="panel-row"):
                        with Vertical(classes="panel"):
                            yield Static("SYSTEM & LOOP", classes="panel-title")
                            self._lines["cpu"] = Static(
                                "CPU      : --", classes="kv-line"
                            )
                            self._lines["ram"] = Static(
                                "RAM      : --", classes="kv-line"
                            )
                            self._lines["loop"] = Static(
                                "LOOP LAG : --", classes="kv-line"
                            )
                            self._lines["oldest"] = Static(
                                "OLDEST   : --", classes="kv-line"
                            )
                            self._lines["seen"] = Static(
                                "SEEN     : --", classes="kv-line"
                            )
                            for key in ("cpu", "ram", "loop", "oldest", "seen"):
                                yield self._lines[key]

                        with Vertical(classes="panel yellow"):
                            yield Static("FRONTIER", classes="panel-title")
                            self._lines["fast"] = Static(
                                "FAST     : --", classes="kv-line"
                            )
                            self._lines["low"] = Static(
                                "LOW PRIO : --", classes="kv-line"
                            )
                            self._lines["polite"] = Static(
                                "POLITE   : --", classes="kv-line"
                            )
                            self._lines["limits"] = Static(
                                "429/DEAD : --", classes="kv-line"
                            )
                            self._lines["links"] = Static(
                                "LINKS    : --", classes="kv-line"
                            )
                            for key in ("fast", "low", "polite", "limits", "links"):
                                yield self._lines[key]

                        with Vertical(classes="panel"):
                            yield Static("STORAGE & QUEUES", classes="panel-title")
                            self._lines["pg"] = Static(
                                "POSTGRES : --", classes="kv-line"
                            )
                            self._lines["pgStatus"] = Static(
                                "CRAWLED  : --", classes="kv-line"
                            )
                            self._lines["s3"] = Static(
                                "S3 BLOBS : --", classes="kv-line"
                            )
                            self._lines["kafkaUrls"] = Static(
                                "KFK URLS : --", classes="kv-line"
                            )
                            self._lines["kafkaRaw"] = Static(
                                "KFK RAW  : --", classes="kv-line"
                            )
                            for key in (
                                "pg",
                                "pgStatus",
                                "s3",
                                "kafkaUrls",
                                "kafkaRaw",
                            ):
                                yield self._lines[key]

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

            with TabPane("RESOURCES", id="resources"):
                self._resourceTab = ResourceTab()
                yield self._resourceTab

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

    def action_show_tab(self, tabId: str) -> None:
        """Switch the active console tab."""
        if self._tabs is not None:
            self._tabs.active = tabId

    def action_stop_crawl(self) -> None:
        """Request graceful stop & drain on Ctrl+C; exit if the crawl is already finished."""
        if self._crawlTask is None or self._crawlTask.done():
            self.exit()
            return
        if not self.stopEvent.is_set():
            self.stopEvent.set()
            self.setStatus("DRAINING", "draining")
            self.addEvent(
                "[#ffd000]STOP[/] Ctrl+C received — stopping crawl and draining in-flight tasks..."
            )
        else:
            self.addEvent(
                "[#8c7d76]WAIT[/] Drain already in progress; press q to force exit."
            )

    async def action_quit_crawl(self) -> None:
        """Drain cleanly if still crawling (or cancel if already draining) and exit."""
        if self._crawlTask is not None and not self._crawlTask.done():
            self.setStatus("DRAINING", "draining")
            if not self.stopEvent.is_set():
                self.stopEvent.set()
                self.addEvent("[#ffd000]STOP[/] Draining before exit...")
            else:
                self.addEvent("[#ffd000]STOP[/] Force-cancelling remaining drain...")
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
        """Refresh top bar, progress bar, KPI cards, and all detail panels from snapshot payload."""
        snap = payload["snap"]
        stats = payload["stats"]
        cpu = snap["cpu"]
        mem = snap["memory"]
        net = snap["network"]
        loopInfo = snap["eventLoop"]
        reqW = snap["workers"]["requester"]
        parseW = snap["workers"]["parser"]
        fr = snap["frontier"]

        parsed = stats["parsed"]
        overall = payload.get("overall")
        elapsedSec = overall["totalElapsed"] if overall else snap["elapsedSec"]
        mins = int(elapsedSec // 60)
        secs = elapsedSec - (mins * 60)
        if self._clock is not None:
            self._clock.update(f"T+{mins:02d}:{secs:04.1f}")
        targetDisplay = (
            f"{parsed:,} / {self._target:,}"
            if self._target is not None
            else f"{parsed:,} / ∞"
        )
        if self._targetReadout is not None:
            self._targetReadout.update(targetDisplay)

        if self._target is not None:
            pct = min(100.0, (parsed / max(1, self._target)) * 100.0)
            if self._progressBar is not None:
                self._progressBar.update(progress=min(parsed, self._target))
            if self._progressPct is not None:
                self._progressPct.update(f"{pct:5.1f}%")
        else:
            if overall and self._progressBar is not None:
                self._progressBar.update(total=max(1, parsed), progress=max(1, parsed))
            if self._progressPct is not None:
                self._progressPct.update("DONE" if overall else "INF")

        if overall:
            self._updateCard(
                "parsed",
                targetDisplay if self._target is not None else f"{parsed:,}",
                f"in {overall['totalElapsed']:.2f}s total",
            )
            self._updateCard(
                "parseRate",
                f"{overall['parseRate']:5.1f} /s",
                f"overall avg | {parseW['avgTaskMs']:.1f}ms/p",
            )
            self._updateCard(
                "reqRate",
                f"{overall['reqRate']:5.1f} /s",
                f"{reqW['completed']:,} total | {overall['downloadElapsed']:.1f}s",
            )
            self._updateCard(
                "net",
                f"{overall['recvRateKbps']:.0f} KB/s",
                f"overall avg | {net['bytesRecv'] / (1024 * 1024):.1f} MB",
            )
        else:
            self._updateCard(
                "parsed",
                targetDisplay,
                f"q={parseW['inQueue']} | out={parseW['outQueue']}",
            )
            self._updateCard(
                "parseRate",
                f"{parseW['completedRate']:5.1f} /s",
                f"avg {parseW['avgTaskMs']:.1f}ms",
            )
            self._updateCard(
                "reqRate",
                f"{reqW['completedRate']:5.1f} /s",
                f"{reqW['completed']:,} total | q={reqW['inQueue']}",
            )
            self._updateCard(
                "net",
                f"{net['recvRateKbps']:.0f} KB/s",
                f"{net['openConnections']} sock | {net['bytesRecv'] / (1024 * 1024):.1f} MB",
            )
        self._updateCard(
            "reqW",
            f"{reqW['busyCount']}/{reqW['concurrency']} ({reqW['utilPct']:.0f}%)",
            f"avg {reqW['avgTaskMs']:.0f}ms",
        )
        self._updateCard(
            "parseW",
            f"{parseW['busyCount']}/{parseW['concurrency']} ({parseW['utilPct']:.0f}%)",
            f"cpu={parseW['cpuPct']:.0f}% | avg {parseW['avgTaskMs']:.1f}ms",
        )

        oldest = reqW["oldestInFlight"]
        oldestStr = (
            f"{oldest['elapsedSec']:.1f}s  {oldest['host']}" if oldest else "idle"
        )
        self._lines["cpu"].update(
            f"[#8c7d76]CPU      :[/] [bold]{cpu['processPct']:.0f}%[/] proc "
            f"([#ffd000]{cpu['processNormalizedPct']:.0f}%[/] norm) | sys {cpu['systemPct']:.0f}%"
        )
        self._lines["ram"].update(
            f"[#8c7d76]RAM      :[/] [bold]{mem['rssMb']:.0f} MB[/] "
            f"({mem['processPct']:.1f}% proc | {mem['systemPct']:.0f}% sys)"
        )
        lagColor = (
            "#ff2800"
            if loopInfo["lagMaxMs"] >= 200
            else "#ffd000"
            if loopInfo["lagMaxMs"] >= 80
            else "#f4f1ea"
        )
        self._lines["loop"].update(
            f"[#8c7d76]LOOP LAG :[/] [{lagColor}]{loopInfo['lagMaxMs']:.1f} ms[/] max "
            f"| {loopInfo['lagAvgMs']:.1f} ms avg | cpu {loopInfo['cpuPct']:.0f}%"
        )
        self._lines["oldest"].update(f"[#8c7d76]OLDEST   :[/] {oldestStr}")
        self._lines["seen"].update(
            f"[#8c7d76]SEEN     :[/] [bold]{fr['seenUrls']:,}[/] unique URLs"
        )

        self._lines["fast"].update(
            f"[#8c7d76]FAST     :[/] [bold]{fr['fastUrls']:,}[/] "
            f"([#ffd000]{fr['fastHosts']:,}[/] hosts)"
        )
        self._lines["low"].update(f"[#8c7d76]LOW PRIO :[/] {fr['lowUrls']:,}")
        self._lines["polite"].update(
            f"[#8c7d76]POLITE   :[/] {fr['politeTotal']:,} "
            f"(f={fr['politeFront']:,}, b={fr['politeBack']:,}, "
            f"h={fr['politeHosts']}/{fr['politeCap']})"
        )
        rlColor = "#ffd000" if fr["rateLimitedHosts"] > 0 else "#f4f1ea"
        deadColor = "#ff2800" if fr["deadHosts"] > 0 else "#f4f1ea"
        self._lines["limits"].update(
            f"[#8c7d76]429/DEAD :[/] [{rlColor}]{fr['rateLimitedHosts']} rate-limited[/] "
            f"| [{deadColor}]{fr['deadHosts']} dead[/]"
        )
        self._lines["links"].update(
            f"[#8c7d76]LINKS    :[/] {stats['links']:,} | "
            f"{stats['compressed'] / 1024:.1f} KB"
        )

        self._lines["pg"].update(
            f"[#8c7d76]POSTGRES :[/] [bold]{payload['pgSaved']:,}[/] saved "
            f"(q={payload['pgQueue']:,})"
        )
        self._lines["pgStatus"].update(
            f"[#8c7d76]CRAWLED  :[/] [bold]{payload['pgCrawled']:,}[/] marked "
            f"(q={payload['pgStatusQueue']:,})"
        )
        self._lines["s3"].update(
            f"[#8c7d76]S3 BLOBS :[/] [bold]{payload['s3Uploaded']:,}[/] "
            f"({payload['s3BytesMb']:.1f} MB, q={payload['s3Queue']:,})"
        )
        self._lines["kafkaUrls"].update(
            f"[#8c7d76]KFK URLS :[/] in={payload['kafkaIn']:,} | "
            f"active={payload['kafkaActive']:,} | out={payload['kafkaOut']:,}"
        )
        self._lines["kafkaRaw"].update(
            f"[#8c7d76]KFK RAW  :[/] active={payload['rawActive']:,} | "
            f"out={payload['rawOut']:,}"
        )

        if self._resourceTab is not None and not overall:
            self._resourceTab.updateMetrics(payload)

    def updateStorage(self, payload: dict) -> None:
        """Forward live Postgres, SeaweedFS, and Kafka snapshots to the Resources tab."""
        if self._resourceTab is not None:
            self._resourceTab.updateStorage(payload)

    def addEvent(self, message: str) -> None:
        """Append a Rich-formatted line to the event stream."""
        if self._eventLog is not None:
            self._eventLog.write(message)
