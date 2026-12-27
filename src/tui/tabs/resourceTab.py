from __future__ import annotations

from textual.app import ComposeResult
from textual.containers import Horizontal, Vertical
from textual.widgets import Static

from ..widgets import BrailleGraph


def _formatBytes(numBytes: int) -> str:
    """Format byte counts concisely using binary units."""
    if numBytes >= 1024 * 1024 * 1024:
        return f"{numBytes / (1024 * 1024 * 1024):.2f} GB"
    if numBytes >= 1024 * 1024:
        return f"{numBytes / (1024 * 1024):.1f} MB"
    if numBytes >= 1024:
        return f"{numBytes / 1024:.1f} KB"
    return f"{numBytes} B"


class ResourceTab(Horizontal):
    """Two-column resource monitor: live 2x2 graphs on the left, DB/SeaweedFS/Kafka stats on the right."""

    def __init__(self):
        """Initialize graph widgets and right-column storage/queue readouts."""
        super().__init__(id="res-root")
        self._cpuGraph: BrailleGraph | None = None
        self._memGraph: BrailleGraph | None = None
        self._netGraph: BrailleGraph | None = None
        self._diskGraph: BrailleGraph | None = None
        self._dbLines: dict[str, Static] = {}
        self._s3Lines: dict[str, Static] = {}
        self._kafkaContainer: Vertical | None = None
        self._kafkaLines: dict[str, Static] = {}
        self._kafkaPlaceholder: Static | None = None

    def compose(self) -> ComposeResult:
        """Build left 2x2 graph grid and right stacked database/SeaweedFS/Kafka panels."""
        with Vertical(id="res-left"):
            with Horizontal(classes="graph-row"):
                self._cpuGraph = BrailleGraph(
                    "CPU",
                    primaryColor="#ff2800",
                    secondaryColor="#ffd000",
                    primaryMax=100.0,
                    secondaryMax=100.0,
                    accent="red",
                    footerText="[#ff2800]━[/] proc (norm)  [#ffd000]━[/] sys  |  0–100%",
                )
                yield self._cpuGraph
                self._memGraph = BrailleGraph(
                    "MEMORY",
                    primaryColor="#ffd000",
                    fillPrimary=False,
                    accent="yellow",
                    footerText="[#ffd000]━[/] process RSS (MB)  |  auto-scaled",
                )
                yield self._memGraph

            with Horizontal(classes="graph-row"):
                self._netGraph = BrailleGraph(
                    "NETWORK",
                    primaryColor="#ff2800",
                    secondaryColor="#ffd000",
                    accent="red",
                    footerText="[#ff2800]━[/] recv KB/s  [#ffd000]━[/] sockets  |  auto-scaled",
                )
                yield self._netGraph
                self._diskGraph = BrailleGraph(
                    "DISK",
                    primaryColor="#ffd000",
                    accent="yellow",
                    emptyText="NO DATA",
                    footerText="disk telemetry not enabled",
                )
                yield self._diskGraph

        with Vertical(id="res-right"):
            with Vertical(classes="side-panel"):
                yield Static("DATABASE (URLS)", classes="panel-title")
                for key, label in (
                    ("pending", "PENDING"),
                    ("queued", "QUEUED "),
                    ("crawled", "CRAWLED"),
                    ("done", "DONE   "),
                    ("failed", "FAILED "),
                    ("total", "TOTAL  "),
                ):
                    w = Static(f"[#8c7d76]{label} :[/] --", classes="kv-line")
                    self._dbLines[key] = w
                    yield w

            with Vertical(classes="side-panel yellow"):
                yield Static("SEAWEEDFS", classes="panel-title")
                for key, label in (
                    ("bucket", "BUCKET   "),
                    ("objects", "OBJECTS  "),
                    ("size", "USED SIZE"),
                    ("alloc", "ALLOCATED"),
                    ("volumes", "VOLUMES  "),
                ):
                    w = Static(f"[#8c7d76]{label} :[/] --", classes="kv-line")
                    self._s3Lines[key] = w
                    yield w

            with Vertical(classes="side-panel"):
                yield Static("KAFKA TOPICS", classes="panel-title")
                self._kafkaContainer = Vertical(id="kafka-topics-list")
                with self._kafkaContainer:
                    self._kafkaPlaceholder = Static(
                        "[#8c7d76]waiting for poll...[/]", classes="kv-line"
                    )
                    yield self._kafkaPlaceholder

    def updateMetrics(self, payload: dict) -> None:
        """Append the latest CPU, memory, and network/socket samples to the rolling graphs."""
        snap = payload["snap"]
        cpu = snap["cpu"]
        mem = snap["memory"]
        net = snap["network"]

        if self._cpuGraph is not None:
            self._cpuGraph.push(
                cpu["processNormalizedPct"],
                f"[#ff2800]{cpu['processNormalizedPct']:.0f}%[/] proc  "
                f"[#ffd000]{cpu['systemPct']:.0f}%[/] sys",
                secondaryValue=cpu["systemPct"],
            )

        if self._memGraph is not None:
            rssMb = mem["rssMb"]
            vmsMb = mem["vmsMb"]
            self._memGraph.push(
                rssMb,
                f"[#ffd000]{rssMb:.0f} MB[/] rss  ({mem['processPct']:.1f}% proc)",
                footerText=f"[#ffd000]━[/] process RSS (MB)  |  VMS {vmsMb:.0f} MB  |  auto-scaled",
            )

        if self._netGraph is not None:
            recvKbps = net["recvRateKbps"]
            sockets = float(net["openConnections"])
            self._netGraph.push(
                recvKbps,
                f"[#ff2800]{recvKbps:.0f} KB/s[/]  [#ffd000]{net['openConnections']}[/] sock",
                secondaryValue=sockets,
            )

        if self._diskGraph is not None:
            self._diskGraph.setReadout("[#8c7d76]--[/]")

    def updateStorage(self, payload: dict) -> None:
        """Refresh Postgres URL statuses, SeaweedFS bucket stats, and Kafka topic message counts."""
        dbCounts: dict[str, int] = payload.get("dbCounts", {})
        pending = dbCounts.get("pending", 0)
        queued = dbCounts.get("queued", 0)
        crawled = dbCounts.get("crawled", 0)
        done = dbCounts.get("done", 0)
        failed = dbCounts.get("failed", 0)
        total = sum(dbCounts.values())

        if self._dbLines:
            self._dbLines["pending"].update(
                f"[#8c7d76]PENDING :[/] [#ffd000][bold]{pending:,}[/][/]"
            )
            self._dbLines["queued"].update(f"[#8c7d76]QUEUED  :[/] [bold]{queued:,}[/]")
            self._dbLines["crawled"].update(
                f"[#8c7d76]CRAWLED :[/] [#ff2800][bold]{crawled:,}[/][/]"
            )
            self._dbLines["done"].update(
                f"[#8c7d76]DONE    :[/] [#ffd000][bold]{done:,}[/][/]"
            )
            self._dbLines["failed"].update(
                f"[#8c7d76]FAILED  :[/] [{'#ff2800' if failed else '#e6dfd9'}]{failed:,}[/]"
            )
            self._dbLines["total"].update(f"[#8c7d76]TOTAL   :[/] [bold]{total:,}[/]")

        s3 = payload.get("seaweed")
        if s3 and self._s3Lines:
            if s3.get("error"):
                self._s3Lines["bucket"].update(
                    f"[#8c7d76]BUCKET    :[/] {s3['bucket']}"
                )
                self._s3Lines["objects"].update(
                    f"[#8c7d76]OBJECTS   :[/] [#ff2800]{s3['error']}[/]"
                )
            else:
                self._s3Lines["bucket"].update(
                    f"[#8c7d76]BUCKET    :[/] [bold]{s3['bucket']}[/]"
                )
                self._s3Lines["objects"].update(
                    f"[#8c7d76]OBJECTS   :[/] [#ffd000][bold]{s3['objectCount']:,}[/][/]"
                )
                self._s3Lines["size"].update(
                    f"[#8c7d76]USED SIZE :[/] [#ff2800][bold]{_formatBytes(s3['sizeBytes'])}[/][/]"
                )
                self._s3Lines["alloc"].update(
                    f"[#8c7d76]ALLOCATED :[/] {_formatBytes(s3['allocatedBytes'])}"
                )
                delSuffix = (
                    f" ({s3['deletedCount']:,} del)" if s3.get("deletedCount") else ""
                )
                self._s3Lines["volumes"].update(
                    f"[#8c7d76]VOLUMES   :[/] {s3['volumeCount']}{delSuffix}"
                )

        kafka = payload.get("kafka")
        if kafka and self._kafkaContainer is not None:
            if self._kafkaPlaceholder is not None:
                self._kafkaPlaceholder.display = False
            if kafka.get("error"):
                errLine = f"[#ff2800]{kafka['error']}[/]"
                if "_error" not in self._kafkaLines:
                    widget = Static(errLine, classes="kv-line")
                    self._kafkaLines["_error"] = widget
                    self._kafkaContainer.mount(widget)
                else:
                    self._kafkaLines["_error"].update(errLine)
            else:
                if "_error" in self._kafkaLines:
                    self._kafkaLines.pop("_error").remove()
                topics: dict[str, dict] = kafka.get("topics", {})
                for name, info in topics.items():
                    text = (
                        f"[#8c7d76]{name:<16}:[/] [#ffd000][bold]{info['messages']:,}[/][/] "
                        f"[#8c7d76](p={info['partitions']})[/]"
                    )
                    if name not in self._kafkaLines:
                        widget = Static(text, classes="kv-line")
                        self._kafkaLines[name] = widget
                        self._kafkaContainer.mount(widget)
                    else:
                        self._kafkaLines[name].update(text)
                totalText = (
                    f"[#8c7d76]{'TOTAL':<16}:[/] [bold]{kafka['totalMessages']:,}[/]"
                )
                if "_total" not in self._kafkaLines:
                    widget = Static(totalText, classes="kv-line")
                    self._kafkaLines["_total"] = widget
                    self._kafkaContainer.mount(widget)
                else:
                    self._kafkaLines["_total"].update(totalText)
