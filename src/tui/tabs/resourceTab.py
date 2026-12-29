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


_DEFAULT_DB_FIELDS: tuple[tuple[str, str, str], ...] = (
    ("pending", "PENDING  ", "#ffd000"),
    ("queued", "QUEUED   ", "#f4f1ea"),
    ("crawled", "CRAWLED  ", "#ff2800"),
    ("extracted", "EXTRACTED", "#ffd000"),
    ("failed", "FAILED   ", "#ff2800"),
)


class ResourceTab(Horizontal):
    """Two-column resource monitor: live 2x2 graphs on the left, DB/SeaweedFS/Kafka stats on the right."""

    def __init__(
        self,
        dbTitle: str = "DATABASE (URLS)",
        dbFields: tuple[tuple[str, str, str], ...] | None = None,
    ):
        """Initialize graph widgets and right-column storage/queue readouts."""
        super().__init__(id="res-root")
        self._dbTitle = dbTitle
        self._dbFields = dbFields if dbFields is not None else _DEFAULT_DB_FIELDS
        self._cpuGraph: BrailleGraph | None = None
        self._memGraph: BrailleGraph | None = None
        self._netGraph: BrailleGraph | None = None
        self._diskGraph: BrailleGraph | None = None
        self._dbLines: dict[str, Static] = {}
        self._s3Container: Vertical | None = None
        self._s3Lines: dict[str, Static] = {}
        self._s3Placeholder: Static | None = None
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
                    primaryColor="#ff2800",
                    secondaryColor="#ffd000",
                    fillPrimary=False,
                    accent="yellow",
                    footerText="[#ff2800]━[/] read  [#ffd000]━[/] write (MB/s)  |  auto-scaled",
                )
                yield self._diskGraph

        with Vertical(id="res-right"):
            with Vertical(classes="side-panel"):
                yield Static(self._dbTitle, classes="panel-title")
                for key, label, _ in self._dbFields:
                    w = Static(f"[#8c7d76]{label} :[/] --", classes="kv-line")
                    self._dbLines[key] = w
                    yield w
                totalLabel = f"{'TOTAL':<{len(self._dbFields[0][1])}}"
                totalWidget = Static(
                    f"[#8c7d76]{totalLabel} :[/] --", classes="kv-line"
                )
                self._dbLines["total"] = totalWidget
                yield totalWidget

            with Vertical(classes="side-panel yellow"):
                yield Static("SEAWEEDFS", classes="panel-title")
                self._s3Container = Vertical(id="s3-buckets-list")
                with self._s3Container:
                    self._s3Placeholder = Static(
                        "[#8c7d76]waiting for poll...[/]", classes="kv-line"
                    )
                    yield self._s3Placeholder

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
            disk = snap.get("disk")
            if disk:
                readMbps = disk["readRateMbps"]
                writeMbps = disk["writeRateMbps"]
                self._diskGraph.push(
                    readMbps,
                    f"[#ff2800]{readMbps:.1f}[/] R  [#ffd000]{writeMbps:.1f}[/] W MB/s",
                    footerText=(
                        f"[#ff2800]━[/] R  [#ffd000]━[/] W (MB/s)  |  "
                        f"{disk['path']} {disk['usedGb']:.0f}/{disk['totalGb']:.0f} GB ({disk['usedPct']:.0f}%)"
                    ),
                    secondaryValue=writeMbps,
                )
            else:
                self._diskGraph.setReadout("[#8c7d76]--[/]")

    def _setS3Line(self, key: str, text: str) -> None:
        """Create or update a line inside the SEAWEEDFS side panel."""
        if self._s3Container is None:
            return
        if key not in self._s3Lines:
            widget = Static(text, classes="kv-line")
            self._s3Lines[key] = widget
            self._s3Container.mount(widget)
        else:
            self._s3Lines[key].update(text)

    def updateStorage(self, payload: dict) -> None:
        """Refresh Postgres statuses, SeaweedFS bucket stats, and Kafka topic message counts."""
        dbCounts: dict[str, int] = payload.get("dbCounts", {})
        total = sum(dbCounts.values())

        if self._dbLines:
            for key, label, color in self._dbFields:
                count = dbCounts.get(key, 0)
                if key == "failed" and not count:
                    valMarkup = f"[#e6dfd9]{count:,}[/]"
                else:
                    valMarkup = f"[{color}][bold]{count:,}[/][/]"
                self._dbLines[key].update(f"[#8c7d76]{label} :[/] {valMarkup}")
            totalLabel = f"{'TOTAL':<{len(self._dbFields[0][1])}}"
            self._dbLines["total"].update(
                f"[#8c7d76]{totalLabel} :[/] [bold]{total:,}[/]"
            )

        s3Buckets: dict[str, dict] | None = payload.get("seaweedBuckets")
        s3: dict | None = payload.get("seaweed")
        if s3Buckets and self._s3Container is not None:
            if self._s3Placeholder is not None:
                self._s3Placeholder.display = False
            for name, st in s3Buckets.items():
                if st.get("error"):
                    self._setS3Line(
                        name, f"[#8c7d76]{name:<14}:[/] [#ff2800]{st['error']}[/]"
                    )
                else:
                    delSuffix = (
                        f" ({st['deletedCount']:,} del)"
                        if st.get("deletedCount")
                        else ""
                    )
                    self._setS3Line(
                        name,
                        f"[#8c7d76]{name:<14}:[/] [#ffd000][bold]{st['objectCount']:,}[/][/] "
                        f"[#ff2800]{_formatBytes(st['sizeBytes'])}[/] "
                        f"[#8c7d76]v={st['volumeCount']}{delSuffix}[/]",
                    )
        elif s3 and self._s3Container is not None:
            if self._s3Placeholder is not None:
                self._s3Placeholder.display = False
            if s3.get("error"):
                self._setS3Line("bucket", f"[#8c7d76]BUCKET    :[/] {s3['bucket']}")
                self._setS3Line(
                    "objects", f"[#8c7d76]OBJECTS   :[/] [#ff2800]{s3['error']}[/]"
                )
            else:
                self._setS3Line(
                    "bucket", f"[#8c7d76]BUCKET    :[/] [bold]{s3['bucket']}[/]"
                )
                self._setS3Line(
                    "objects",
                    f"[#8c7d76]OBJECTS   :[/] [#ffd000][bold]{s3['objectCount']:,}[/][/]",
                )
                self._setS3Line(
                    "size",
                    f"[#8c7d76]USED SIZE :[/] [#ff2800][bold]{_formatBytes(s3['sizeBytes'])}[/][/]",
                )
                self._setS3Line(
                    "alloc",
                    f"[#8c7d76]ALLOCATED :[/] {_formatBytes(s3['allocatedBytes'])}",
                )
                delSuffix = (
                    f" ({s3['deletedCount']:,} del)" if s3.get("deletedCount") else ""
                )
                self._setS3Line(
                    "volumes",
                    f"[#8c7d76]VOLUMES   :[/] {s3['volumeCount']}{delSuffix}",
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
                    lag = info.get("lag")
                    lagPart = f" lag={lag:,}" if lag is not None else ""
                    text = (
                        f"[#8c7d76]{name:<16}:[/] [#ffd000][bold]{info['messages']:,}[/][/] "
                        f"[#8c7d76](p={info['partitions']}{lagPart})[/]"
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
