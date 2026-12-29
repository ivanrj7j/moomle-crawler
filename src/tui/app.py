from __future__ import annotations

from collections.abc import Awaitable, Callable

from textual.app import ComposeResult
from textual.containers import Horizontal

from .baseApp import BaseConsoleTUI


class MoomleTUI(BaseConsoleTUI):
    """Live operations console displaying crawl throughput, workers, system, frontier, and storage telemetry."""

    def __init__(
        self,
        runLabel: str,
        target: int | None,
        crawlRunner: Callable[[MoomleTUI], Awaitable[None]],
    ):
        """Initialize the crawler console with run label, optional parse target, and runner."""
        super().__init__(
            runLabel=runLabel,
            target=target,
            runner=crawlRunner,
            brandTitle="MOOMLE",
            progressLabel="CRAWL PROGRESS",
        )

    def _composeMain(self, targetText: str) -> ComposeResult:
        """Compose crawler progress strip, KPI rows, detail panels, and event stream."""
        yield self._buildProgressStrip()

        with Horizontal(classes="kpi-row"):
            yield self._buildCard(
                "parsed", "PARSED", targetText, "q=0 | out=0", accent="red"
            )
            yield self._buildCard(
                "parseRate", "PARSE RATE", "0.0 /s", "pages per second", accent="yellow"
            )
            yield self._buildCard(
                "reqRate", "REQUEST RATE", "0.0 /s", "0 total | q=0", accent="red"
            )

        with Horizontal(classes="kpi-row"):
            yield self._buildCard(
                "reqW", "FETCH POOL", "0/0 (0%)", "idle", accent="yellow"
            )
            yield self._buildCard(
                "parseW", "PARSE POOL", "0/0 (0%)", "cpu=0%", accent="red"
            )
            yield self._buildCard(
                "net", "NETWORK", "0 KB/s", "0 sockets", accent="yellow"
            )

        with Horizontal(id="panel-row"):
            yield self._buildPanel(
                "SYSTEM & LOOP",
                (
                    ("cpu", "CPU     "),
                    ("ram", "RAM     "),
                    ("loop", "LOOP LAG"),
                    ("oldest", "OLDEST  "),
                    ("seen", "SEEN    "),
                ),
            )
            yield self._buildPanel(
                "FRONTIER",
                (
                    ("fast", "FAST    "),
                    ("low", "LOW PRIO"),
                    ("polite", "POLITE  "),
                    ("limits", "429/DEAD"),
                    ("links", "LINKS   "),
                ),
                accent="yellow",
            )
            yield self._buildPanel(
                "STORAGE & QUEUES",
                (
                    ("pg", "POSTGRES"),
                    ("pgStatus", "CRAWLED "),
                    ("s3", "S3 BLOBS"),
                    ("kafkaUrls", "KFK URLS"),
                    ("kafkaRaw", "KFK RAW "),
                ),
            )

        yield self._buildEventPanel()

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
        targetDisplay = self._updateClockAndProgress(
            parsed, elapsedSec, isComplete=bool(overall)
        )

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
