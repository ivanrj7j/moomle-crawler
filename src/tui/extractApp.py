from __future__ import annotations

from collections.abc import Awaitable, Callable

from textual.app import ComposeResult
from textual.containers import Horizontal

import src.config as config

from .baseApp import BaseConsoleTUI
from .tabs import ResourceTab

_RAW_PAGES_DB_FIELDS: tuple[tuple[str, str, str], ...] = (
    ("stored", "STORED   ", "#ffd000"),
    ("queued", "QUEUED   ", "#f4f1ea"),
    ("processed", "PROCESSED", "#ff2800"),
)


class ExtractTUI(BaseConsoleTUI):
    """Live operations console for the raw-pages extraction pipeline (MAIN + RESOURCES tabs)."""

    def __init__(
        self,
        runLabel: str,
        target: int | None,
        extractRunner: Callable[[ExtractTUI], Awaitable[None]],
    ):
        """Initialize the extraction console with run label, optional target, and runner."""
        super().__init__(
            runLabel=runLabel,
            target=target,
            runner=extractRunner,
            brandTitle="MOOMLE EXTRACT",
            progressLabel="EXTRACT PROGRESS",
        )

    def _buildResourceTab(self) -> ResourceTab:
        """Configure the shared ResourceTab for raw_pages counts."""
        return ResourceTab(
            dbTitle="DATABASE (RAW_PAGES)",
            dbFields=_RAW_PAGES_DB_FIELDS,
        )

    def _composeMain(self, targetText: str) -> ComposeResult:
        """Compose extraction progress strip, KPI rows, detail panels, and event stream."""
        yield self._buildProgressStrip()

        with Horizontal(classes="kpi-row"):
            yield self._buildCard(
                "extracted", "EXTRACTED", targetText, "0 uploaded", accent="red"
            )
            yield self._buildCard(
                "extractRate",
                "EXTRACT RATE",
                "0.0 /s",
                "avg 0.0ms/p",
                accent="yellow",
            )
            yield self._buildCard(
                "decompW", "FETCH POOL", "0/0 (0%)", "q=0 | out=0", accent="red"
            )

        with Horizontal(classes="kpi-row"):
            yield self._buildCard(
                "putW", "UPLOAD POOL", "0/0 (0%)", "q=0 | 0.0/s", accent="yellow"
            )
            yield self._buildCard(
                "delW", "DELETE POOL", "0/0 (0%)", "q=0 | 0.0/s", accent="red"
            )
            yield self._buildCard(
                "exec", "EXECUTOR", "--", "parent cpu=0%", accent="yellow"
            )

        with Horizontal(id="panel-row"):
            yield self._buildPanel(
                "SYSTEM & RATIOS",
                (
                    ("cpu", "CPU     "),
                    ("ram", "RAM     "),
                    ("loop", "LOOP LAG"),
                    ("htmlRatio", "HTML    "),
                    ("protoRatio", "PROTO   "),
                ),
            )
            yield self._buildPanel(
                "QUALITY & YIELD",
                (
                    ("words", "WORDS   "),
                    ("links", "LINKS   "),
                    ("jsonLd", "JSON-LD "),
                    ("flags", "NOIDX/EM"),
                    ("thinErr", "THIN/ERR"),
                ),
                accent="yellow",
            )
            yield self._buildPanel(
                "STORAGE & QUEUES",
                (
                    ("rawDb", "RAW DB  "),
                    ("marked", "MARKED  "),
                    ("parsedS3", "PARSED  "),
                    ("kfkRaw", "KFK RAW "),
                    ("deleted", "DELETED "),
                ),
            )

        yield self._buildEventPanel()

    def updateMetrics(self, payload: dict) -> None:
        """Refresh top bar, progress bar, KPI cards, and detail panels from extraction snapshot."""
        snap = payload["snap"]
        es = payload["extract"]
        stats = payload["stats"]
        ext = payload.get("external") or {}
        cpu = snap["cpu"]
        mem = snap["memory"]
        loopInfo = snap["eventLoop"]
        decW = snap["workers"]["decompress"]
        putW = snap["workers"]["upload"]
        delW = snap["workers"].get("delete")
        b = es["bytes"]
        q = es["quality"]
        errs = sum(es["errors"].values())

        extracted = stats["extracted"]
        overall = payload.get("overall")
        elapsedSec = overall["totalElapsed"] if overall else snap["elapsedSec"]
        targetDisplay = self._updateClockAndProgress(
            extracted, elapsedSec, isComplete=bool(overall)
        )

        if overall:
            self._updateCard(
                "extracted",
                targetDisplay if self._target is not None else f"{extracted:,}",
                f"in {overall['totalElapsed']:.2f}s | {stats['uploaded']:,} up",
            )
            self._updateCard(
                "extractRate",
                f"{overall['extractRate']:5.1f} /s",
                f"overall avg | {es['stages']['extract']['avgMs']:.1f}ms/p",
            )
        else:
            self._updateCard(
                "extracted",
                targetDisplay,
                f"{stats['uploaded']:,} up | {payload['marked']:,} db",
            )
            self._updateCard(
                "extractRate",
                f"{es['pagesPerSec']:5.1f} /s",
                f"avg {es['stages']['extract']['avgMs']:.1f}ms/p",
            )

        self._updateCard(
            "decompW",
            f"{decW['busyCount']}/{decW['concurrency']} ({decW['utilPct']:.0f}%)",
            f"q={decW['inQueue']} | out={decW['outQueue']} | {decW['completedRate']:.1f}/s",
        )
        self._updateCard(
            "putW",
            f"{putW['busyCount']}/{putW['concurrency']} ({putW['utilPct']:.0f}%)",
            f"q={putW['inQueue']} | {putW['completedRate']:.1f}/s",
        )
        if delW is not None:
            self._updateCard(
                "delW",
                f"{delW['busyCount']}/{delW['concurrency']} ({delW['utilPct']:.0f}%)",
                f"q={delW['inQueue']} | {delW['completedRate']:.1f}/s",
            )
        else:
            self._updateCard("delW", "DISABLED", "--keep-raw")

        procs = payload["processes"]
        execLabel = (
            f"{procs} proc / {payload['extractConc']} q"
            if procs > 0
            else f"{payload['extractConc']} threads"
        )
        self._updateCard(
            "exec",
            execLabel,
            f"sys {cpu['systemPct']:.0f}% | proc {cpu['processPct']:.0f}%",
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
            f"| {loopInfo['lagAvgMs']:.1f} ms avg"
        )
        self._lines["htmlRatio"].update(
            f"[#8c7d76]HTML     :[/] {b['htmlCompressed'] / (1024 * 1024):.1f} -> "
            f"{b['htmlDecompressed'] / (1024 * 1024):.1f} MB ({b['htmlExpandRatio']:.1f}x)"
        )
        self._lines["protoRatio"].update(
            f"[#8c7d76]PROTO    :[/] {b['protoRaw'] / (1024 * 1024):.1f} -> "
            f"[#ffd000]{b['protoCompressed'] / (1024 * 1024):.1f} MB[/] ({b['protoCompressRatio']:.1f}x)"
        )

        self._lines["words"].update(
            f"[#8c7d76]WORDS    :[/] [bold]{q['avgWords']:.1f}[/] avg/page"
        )
        self._lines["links"].update(
            f"[#8c7d76]LINKS    :[/] [bold]{q['avgLinks']:.1f}[/] avg "
            f"(in={q['internalLinks']:,}, ext={q['externalLinks']:,})"
        )
        self._lines["jsonLd"].update(
            f"[#8c7d76]JSON-LD  :[/] [bold]{q['jsonLdPages']:,}[/] pages"
        )
        self._lines["flags"].update(
            f"[#8c7d76]NOIDX/EM :[/] {q['noindex']:,} noindex | {q['emptyBody']:,} empty"
        )
        errColor = "#ff2800" if errs > 0 else "#f4f1ea"
        self._lines["thinErr"].update(
            f"[#8c7d76]THIN/ERR :[/] {q['thinPages']:,} thin | [{errColor}]{errs:,} err[/]"
        )

        rpCounts = (ext.get("rawPages") or {}).get("counts", {})
        swParsed = (ext.get("seaweed") or {}).get(config.S3_PARSED_BUCKET, {})
        kfkRaw = ((ext.get("kafka") or {}).get("topics") or {}).get(
            config.KAFKA_RAW_PAGES_TOPIC, {}
        )
        self._lines["rawDb"].update(
            f"[#8c7d76]RAW DB   :[/] s={rpCounts.get('stored', 0):,} | "
            f"q={rpCounts.get('queued', 0):,}"
        )
        self._lines["marked"].update(
            f"[#8c7d76]MARKED   :[/] [bold]{payload['marked']:,}[/] processed "
            f"(q={payload['markQueue']:,})"
        )
        self._lines["parsedS3"].update(
            f"[#8c7d76]PARSED   :[/] [bold]{swParsed.get('objectCount', 0):,}[/] "
            f"({swParsed.get('sizeBytes', 0) / (1024 * 1024):.1f} MB)"
        )
        self._lines["kfkRaw"].update(
            f"[#8c7d76]KFK RAW  :[/] msg={kfkRaw.get('messages', 0):,} | "
            f"lag={kfkRaw.get('lag', 0) or 0:,}"
        )
        self._lines["deleted"].update(
            f"[#8c7d76]DELETED  :[/] [bold]{payload['deleted']:,}[/] raw "
            f"(err={payload['deleteErrors']:,})"
        )

        if self._resourceTab is not None and not overall:
            self._resourceTab.updateMetrics(payload)
