import argparse
import asyncio
import random
import signal
import time
from pathlib import Path

import src.config as config
from src.context import Context
from src.frontier import URLFrontier
from src.logger import Logger
from src.monitors import KafkaMonitor, ResourceMonitor, SeaweedMonitor
from src.tui import MoomleTUI
from src.workers import (
    KafkaURLConsumerWorker,
    KafkaWorker,
    ObjectStorageWorker,
    ParserWorker,
    PostgresStatusWorker,
    PostgresURLWorker,
    RequesterWorker,
)

targetDownloads = 10000
runLabel = "c125-w125"
requesterConcurrency = config.REQUESTER_CONCURRENCY
parserConcurrency = config.PARSER_CONCURRENCY
frontQueueCount = 3
backQueueCount = requesterConcurrency * 3
fastPerPolite = config.FAST_REQUEST_RATIO
fastWindow = config.FAST_WINDOW
politenessDelay = config.POLITENESS_DELAY
politenessCooldown = config.POLITENESS_COOLDOWN
maxQueuedUrls = 5
reportInterval = 2.0
seedWaitTimeout = 4.0
seedFile = Path("seed.txt")


def loadSeeds(path: Path) -> list[str]:
    """Load non-empty seed URLs from a text file (one URL per line)."""
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def normalizeUrl(url: str) -> str | None:
    """Keep only http(s) URLs and strip fragment identifiers."""
    cleanUrl = url.split("#", 1)[0].strip()
    if cleanUrl.startswith(("http://", "https://")):
        return cleanUrl
    return None


def discardPending(queue: asyncio.Queue) -> None:
    """Drop unstarted items from queue so shutdown does not fetch extra pages."""
    while True:
        try:
            queue.get_nowait()
            queue.task_done()
        except asyncio.QueueEmpty:
            break


async def dispatchUrls(
    frontier: URLFrontier,
    requestWorker: RequesterWorker,
) -> None:
    """Pop ready URLs from URLFrontier and feed RequesterWorker with event-driven backpressure."""
    while True:
        url, fromPolite = await frontier.popWithSource()
        await requestWorker.putURL(url, fromPolite=fromPolite)


async def collectParsedStats(
    parserWorker: ParserWorker,
    stats: dict[str, int],
) -> None:
    """Drain parserWorker.outQueue and accumulate aggregate parse statistics."""
    while True:
        compressed, extracted = await parserWorker.outQueue.get()
        try:
            stats["parsed"] += 1
            stats["compressed"] += len(compressed)
            stats["links"] += len(extracted)
        finally:
            parserWorker.outQueue.task_done()


def buildProgressPayload(
    snap: dict,
    stats: dict[str, int],
    postgresURLWorker: PostgresURLWorker | None,
    postgresStatusWorker: PostgresStatusWorker | None,
    objectStorageWorker: ObjectStorageWorker | None,
    rawPageRefillerWorker: KafkaWorker | None,
    kafkaURLWorker: KafkaWorker | None,
    kafkaConsumerWorker: KafkaURLConsumerWorker | None,
) -> dict:
    """Bundle snapshot and pipeline worker counters for console and TUI reporting."""
    return {
        "snap": snap,
        "stats": dict(stats),
        "pgSaved": postgresURLWorker.completed if postgresURLWorker is not None else 0,
        "pgQueue": (
            postgresURLWorker.inQueue.qsize() if postgresURLWorker is not None else 0
        ),
        "pgCrawled": (
            postgresStatusWorker.completed if postgresStatusWorker is not None else 0
        ),
        "pgStatusQueue": (
            postgresStatusWorker.inQueue.qsize()
            if postgresStatusWorker is not None
            else 0
        ),
        "s3Uploaded": (
            objectStorageWorker.completed if objectStorageWorker is not None else 0
        ),
        "s3Queue": (
            objectStorageWorker.inQueue.qsize()
            if objectStorageWorker is not None
            else 0
        ),
        "s3BytesMb": (
            objectStorageWorker.bytesUploaded / (1024 * 1024)
            if objectStorageWorker is not None
            else 0.0
        ),
        "rawActive": (
            rawPageRefillerWorker.lastActive if rawPageRefillerWorker is not None else 0
        ),
        "rawOut": (
            rawPageRefillerWorker.completed if rawPageRefillerWorker is not None else 0
        ),
        "kafkaIn": (
            kafkaConsumerWorker.inQueue.qsize()
            if kafkaConsumerWorker is not None
            else 0
        ),
        "kafkaActive": kafkaURLWorker.lastActive if kafkaURLWorker is not None else 0,
        "kafkaOut": kafkaURLWorker.completed if kafkaURLWorker is not None else 0,
    }


async def reportProgress(
    resourceMonitor: ResourceMonitor,
    logger: Logger,
    stats: dict[str, int],
    postgresURLWorker: PostgresURLWorker | None = None,
    postgresStatusWorker: PostgresStatusWorker | None = None,
    objectStorageWorker: ObjectStorageWorker | None = None,
    rawPageRefillerWorker: KafkaWorker | None = None,
    kafkaURLWorker: KafkaWorker | None = None,
    kafkaConsumerWorker: KafkaURLConsumerWorker | None = None,
    tuiApp: MoomleTUI | None = None,
    target: int | None = targetDownloads,
) -> None:
    """Print/log a compact progress line and optionally push the payload to MoomleTUI."""
    # Keep log writes at reportInterval (2.0s), but refresh TUI more frequently.
    tuiInterval = 0.7 if tuiApp is not None else reportInterval
    lastLogAt = time.monotonic() - reportInterval
    firstTick = True
    while True:
        if not firstTick:
            await asyncio.sleep(tuiInterval)
        firstTick = False
        now = time.monotonic()
        shouldLog = (now - lastLogAt) >= reportInterval
        if shouldLog:
            lastLogAt = now
        snap = resourceMonitor.snapshot()
        cpu = snap["cpu"]
        mem = snap["memory"]
        net = snap["network"]
        loopInfo = snap["eventLoop"]
        reqW = snap["workers"]["requester"]
        parseW = snap["workers"]["parser"]
        fr = snap["frontier"]

        oldest = reqW["oldestInFlight"]
        oldestStr = (
            f" max={oldest['elapsedSec']:.1f}s {oldest['host']}" if oldest else ""
        )
        pgStr = (
            f"PG: {postgresURLWorker.completed:,} (q={postgresURLWorker.inQueue.qsize()}) | "
            if postgresURLWorker is not None
            else ""
        )
        s3Str = ""
        if objectStorageWorker is not None and rawPageRefillerWorker is not None:
            s3Str = (
                f"S3: {objectStorageWorker.completed:,} (q={objectStorageWorker.inQueue.qsize()}) "
                f"RawQ: {rawPageRefillerWorker.lastActive:,} | "
            )
        kafkaStr = ""
        if kafkaConsumerWorker is not None and kafkaURLWorker is not None:
            kafkaStr = (
                f"Kafka: in={kafkaConsumerWorker.inQueue.qsize():,} "
                f"active={kafkaURLWorker.lastActive:,} out={kafkaURLWorker.completed:,} | "
            )
        targetStr = str(target) if target is not None else "inf"
        line = (
            f"[{snap['elapsedSec']:6.1f}s] "
            f"Parsed: {stats['parsed']}/{targetStr} (q={parseW['inQueue']}, out={parseW['outQueue']}, {parseW['completedRate']:5.1f}/s) | "
            f"Reqs: {reqW['completed']} (q={reqW['inQueue']}, {reqW['completedRate']:5.1f}/s) | "
            f"ReqW: {reqW['busyCount']}/{reqW['concurrency']} ({reqW['utilPct']:.0f}%{oldestStr}) | "
            f"ParseW: {parseW['busyCount']}/{parseW['concurrency']} ({parseW['utilPct']:.0f}%, cpu={parseW['cpuPct']:.0f}%) | "
            f"CPU: {cpu['processPct']:.0f}%/{cpu['processNormalizedPct']:.0f}% | "
            f"RAM: {mem['rssMb']:.0f}MB | "
            f"Net: {net['openConnections']}s {net['recvRateKbps']:.0f}KB/s | "
            f"Loop: {loopInfo['lagMaxMs']:.1f}ms | "
            f"{pgStr}"
            f"{s3Str}"
            f"{kafkaStr}"
            f"Fast: {fr['fastUrls']:,} (h={fr['fastHosts']:,}) | Low: {fr['lowUrls']:,} | "
            f"Polite: {fr['politeTotal']:,} (f={fr['politeFront']:,}, b={fr['politeBack']:,}, h={fr['politeHosts']}/{fr['politeCap']}) | "
            f"429s: {fr['rateLimitedHosts']} | Dead: {fr['deadHosts']} | "
            f"Seen: {fr['seenUrls']:,}"
        )
        if tuiApp is not None:
            payload = buildProgressPayload(
                snap,
                stats,
                postgresURLWorker,
                postgresStatusWorker,
                objectStorageWorker,
                rawPageRefillerWorker,
                kafkaURLWorker,
                kafkaConsumerWorker,
            )
            tuiApp.updateMetrics(payload)
            if shouldLog:
                tuiApp.addEvent(
                    f"[#8c7d76][{snap['elapsedSec']:6.1f}s][/] "
                    f"parsed=[#ffd000]{stats['parsed']:,}[/] ({parseW['completedRate']:4.1f}/s) | "
                    f"reqs=[#ff2800]{reqW['completed']:,}[/] ({reqW['completedRate']:4.1f}/s) | "
                    f"lag={loopInfo['lagMaxMs']:.1f}ms | "
                    f"429={fr['rateLimitedHosts']} dead={fr['deadHosts']}"
                )
        else:
            print(line)
        if shouldLog:
            await logger.log(line, source="monitor")


async def monitorStorage(
    tuiApp: MoomleTUI,
    postgresURLWorker: PostgresURLWorker,
    seaweedMonitor: SeaweedMonitor,
    kafkaMonitor: KafkaMonitor,
    pollInterval: float = 3.0,
) -> None:
    """Periodically poll Postgres URL counts, SeaweedFS stats, and Kafka topic sizes for the TUI."""
    lastS3At = 0.0
    s3Snap: dict | None = None
    while True:
        try:
            dbCounts = await postgresURLWorker.getStatusCounts()
        except Exception:
            dbCounts = {}
        try:
            kafkaSnap = await kafkaMonitor.snapshot()
        except Exception as error:
            kafkaSnap = {
                "topics": {},
                "totalMessages": 0,
                "error": f"{type(error).__name__}: {error}",
            }
        now = time.monotonic()
        if s3Snap is None or (now - lastS3At) >= 6.0:
            lastS3At = now
            s3Snap = await seaweedMonitor.snapshot()
        tuiApp.updateStorage(
            {
                "dbCounts": dbCounts,
                "seaweed": s3Snap,
                "kafka": kafkaSnap,
            }
        )
        await asyncio.sleep(pollInterval)


def formatSnapshotSummary(snap: dict) -> str:
    """Format a concise end-of-run summary from a ResourceMonitor snapshot."""
    cpu = snap["cpu"]
    mem = snap["memory"]
    net = snap["network"]
    loopInfo = snap["eventLoop"]
    reqW = snap["workers"]["requester"]
    parseW = snap["workers"]["parser"]
    return (
        f"Resources: CPU proc={cpu['processPct']:.1f}% (norm={cpu['processNormalizedPct']:.1f}%), "
        f"sys={cpu['systemPct']:.1f}%, threads={len(cpu['threads'])} | "
        f"RAM rss={mem['rssMb']:.1f}MB (proc={mem['processPct']:.1f}%, sys={mem['systemPct']:.1f}%) | "
        f"Loop cpu={loopInfo['cpuPct']:.1f}%, lagMax={loopInfo['lagMaxMs']:.1f}ms | "
        f"Net sockets={net['openConnections']}, recv={net['bytesRecv'] / (1024 * 1024):.1f}MB, "
        f"sent={net['bytesSent'] / (1024 * 1024):.1f}MB | "
        f"ReqW avgTask={reqW['avgTaskMs']:.0f}ms, ParseW avgTask={parseW['avgTaskMs']:.1f}ms cpu={parseW['cpuPct']:.1f}%"
    )


async def runCrawl(
    tuiApp: MoomleTUI | None = None,
    limit: int | None = None,
) -> None:
    """Run the full crawler pipeline (infinite when limit is None), optionally inside MoomleTUI."""
    effectiveTarget = limit
    targetStr = str(effectiveTarget) if effectiveTarget is not None else "inf"
    stopEvent = tuiApp.stopEvent if tuiApp is not None else asyncio.Event()
    prevSigint = None
    sigintInstalled = False
    if tuiApp is None:
        loop = asyncio.get_running_loop()

        def _handleSigint(signum, frame) -> None:
            if not stopEvent.is_set():
                loop.call_soon_threadsafe(stopEvent.set)
                print(
                    "\nCtrl+C received — stopping crawl and draining in-flight tasks..."
                )
            else:
                raise KeyboardInterrupt

        prevSigint = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGINT, _handleSigint)
        sigintInstalled = True

    logger = Logger()
    parserWorker = ParserWorker(parserConcurrency)
    requestWorker = RequesterWorker(requesterConcurrency)
    postgresURLWorker = PostgresURLWorker()
    postgresStatusWorker = PostgresStatusWorker()
    objectStorageWorker = ObjectStorageWorker()
    rawPageRefillerWorker = KafkaWorker(mode="raw_pages")
    kafkaURLWorker = KafkaWorker(mode="urls")
    kafkaConsumerWorker = KafkaURLConsumerWorker()
    # Bounded queue gives instant event-driven backpressure with no polling sleep.
    requestWorker.inQueue = asyncio.Queue(maxsize=maxQueuedUrls)
    context = Context(
        logger=logger,
        requestWorker=requestWorker,
        parserWorker=parserWorker,
        postgresURLWorker=postgresURLWorker,
        postgresStatusWorker=postgresStatusWorker,
        objectStorageWorker=objectStorageWorker,
        rawPageRefillerWorker=rawPageRefillerWorker,
        kafkaURLWorker=kafkaURLWorker,
        kafkaConsumerWorker=kafkaConsumerWorker,
    )
    frontier = URLFrontier(
        context=context,
        f=frontQueueCount,
        b=backQueueCount,
        politenessDelay=politenessDelay,
        cooldown=politenessCooldown,
        fastPerPolite=fastPerPolite,
        fastWindow=fastWindow,
    )
    context.frontier = frontier

    seedUrls = [
        cleanUrl
        for rawUrl in loadSeeds(seedFile)
        if (cleanUrl := normalizeUrl(rawUrl)) is not None
    ]

    resourceMonitor = ResourceMonitor(
        context=context,
        workers={"requester": requestWorker, "parser": parserWorker},
    )
    seaweedMonitor = SeaweedMonitor() if tuiApp is not None else None
    kafkaMonitor = KafkaMonitor() if tuiApp is not None else None

    stats = {"parsed": 0, "compressed": 0, "links": 0}
    startTime = time.perf_counter()
    downloadDoneTime = startTime
    reporterTask: asyncio.Task | None = None
    storageTask: asyncio.Task | None = None
    dispatchTask: asyncio.Task | None = None
    enqueueTask: asyncio.Task | None = None
    finalSnap: dict | None = None
    storageSummary: str | None = None

    try:
        await logger.log(
            f"Crawler starting [{runLabel}] (target={targetStr}, seedCandidates={len(seedUrls)}, "
            f"reqConc={requesterConcurrency}, parseConc={parserConcurrency}, "
            f"maxQ={maxQueuedUrls}, ratio={fastPerPolite}:1, fastWindow={fastWindow}, "
            f"politeDelay={politenessDelay}, cooldown={politenessCooldown})",
            source="main",
        )
        if tuiApp is not None:
            tuiApp.setStatus("STARTING", "draining")
            tuiApp.addEvent(
                "[#ffd000]BOOT[/] Connecting to PostgreSQL, SeaweedFS, and Kafka..."
            )
        await resourceMonitor.start()
        await postgresURLWorker.start(context)
        if tuiApp is not None:
            tuiApp.addEvent("[#ffd000]READY[/] PostgreSQL connected")
        await postgresStatusWorker.start(context)
        await objectStorageWorker.start(context)
        await rawPageRefillerWorker.start(context)
        if tuiApp is not None:
            tuiApp.addEvent("[#ffd000]READY[/] SeaweedFS + raw-pages refiller ready")
        await kafkaURLWorker.start(context)
        if tuiApp is not None:
            tuiApp.addEvent("[#ffd000]READY[/] Kafka URL refiller ready")
        await kafkaConsumerWorker.start(context)
        if tuiApp is not None:
            tuiApp.addEvent("[#ffd000]READY[/] Kafka URL consumer ready")
        await parserWorker.start(context)
        await requestWorker.start(context)
        if tuiApp is not None:
            tuiApp.setStatus("LIVE", "live")
            tuiApp.addEvent("[#ff2800]LIVE[/] All workers started")

        enqueueTask = asyncio.create_task(collectParsedStats(parserWorker, stats))
        dispatchTask = asyncio.create_task(dispatchUrls(frontier, requestWorker))
        reporterTask = asyncio.create_task(
            reportProgress(
                resourceMonitor,
                logger,
                stats,
                postgresURLWorker=postgresURLWorker,
                postgresStatusWorker=postgresStatusWorker,
                objectStorageWorker=objectStorageWorker,
                rawPageRefillerWorker=rawPageRefillerWorker,
                kafkaURLWorker=kafkaURLWorker,
                kafkaConsumerWorker=kafkaConsumerWorker,
                tuiApp=tuiApp,
                target=effectiveTarget,
            )
        )
        if (
            tuiApp is not None
            and seaweedMonitor is not None
            and kafkaMonitor is not None
        ):
            storageTask = asyncio.create_task(
                monitorStorage(
                    tuiApp,
                    postgresURLWorker,
                    seaweedMonitor,
                    kafkaMonitor,
                )
            )

        # Wait briefly for Kafka/Postgres jobs; fall back to uncrawled seeds only if none arrive.
        seedDeadline = time.monotonic() + seedWaitTimeout
        gotJobs = False
        while time.monotonic() < seedDeadline:
            if (
                not frontier.isEmpty()
                or not kafkaConsumerWorker.inQueue.empty()
                or kafkaConsumerWorker.fetched > 0
            ):
                gotJobs = True
                break
            await asyncio.sleep(0.1)

        if not gotJobs:
            uncrawledSeeds = await postgresURLWorker.filterUncrawled(seedUrls)
            for cleanUrl in uncrawledSeeds:
                frontier.push(cleanUrl, random.randrange(frontQueueCount))
            seedMsg = (
                f"No Kafka jobs received within {seedWaitTimeout:.1f}s; "
                f"seeded {len(uncrawledSeeds)}/{len(seedUrls)} uncrawled URL(s)"
            )
            await logger.log(seedMsg, source="main")
            if tuiApp is not None:
                tuiApp.addEvent(f"[#ffd000]SEED[/] {seedMsg}")
        else:
            await logger.log(
                "Received jobs from Kafka; skipping seed.txt",
                source="main",
            )
            if tuiApp is not None:
                tuiApp.addEvent(
                    "[#ffd000]KAFKA[/] Received jobs from Kafka; skipping seed.txt"
                )

        # Stop when target is hit (finite mode) or when stopEvent (Ctrl+C) is triggered.
        idleTicks = 0
        while not stopEvent.is_set() and (
            effectiveTarget is None or stats["parsed"] < effectiveTarget
        ):
            await asyncio.sleep(0.05)
            if effectiveTarget is None:
                continue
            isDry = (
                frontier.isEmpty()
                and kafkaConsumerWorker.inQueue.empty()
                and postgresURLWorker.inQueue.empty()
                and postgresStatusWorker.inQueue.empty()
                and objectStorageWorker.inQueue.empty()
                and objectStorageWorker._metaQueue.empty()
                and requestWorker.inQueue.empty()
                and not any(s.isBusy for s in requestWorker.workerStats)
                and parserWorker.inQueue.empty()
                and not any(s.isBusy for s in parserWorker.workerStats)
                and parserWorker.outQueue.empty()
            )
            if isDry:
                idleTicks += 1
                # Wait up to 6s so cold-start Postgres -> Kafka -> consumer refills don't trigger early exit.
                if idleTicks >= 120:
                    break
            else:
                idleTicks = 0

        downloadDoneTime = time.perf_counter()
    finally:
        if sigintInstalled:
            signal.signal(signal.SIGINT, prevSigint)
        for task in (dispatchTask, reporterTask, storageTask):
            if task is not None:
                task.cancel()
        await asyncio.gather(
            *(t for t in (dispatchTask, reporterTask, storageTask) if t is not None),
            return_exceptions=True,
        )

        if stopEvent.is_set():
            drainMsg = f"Stop requested ({stats['parsed']:,} parsed), draining in-flight tasks..."
        elif effectiveTarget is not None and stats["parsed"] >= effectiveTarget:
            drainMsg = (
                f"Target reached ({stats['parsed']}/{effectiveTarget} parsed), "
                "waiting for in-flight tasks..."
            )
        else:
            drainMsg = f"Pipeline empty ({stats['parsed']:,} parsed), draining in-flight tasks..."
        if tuiApp is not None:
            tuiApp.setStatus("DRAINING", "draining")
            tuiApp.addEvent(f"[#ffd000]DRAIN[/] {drainMsg}")
        else:
            print(drainMsg)
        discardPending(requestWorker.inQueue)
        await requestWorker.stop()
        await parserWorker.stop()

        await kafkaConsumerWorker.stop()
        if enqueueTask is not None:
            await parserWorker.outQueue.join()
            enqueueTask.cancel()
            await asyncio.gather(enqueueTask, return_exceptions=True)

        # Flush S3 uploads + raw_pages metadata, then read live Kafka backlogs before stopping refillers.
        await objectStorageWorker.flushPending()
        try:
            kafkaLeft = await kafkaURLWorker.getActiveCount()
        except Exception:
            kafkaLeft = kafkaURLWorker.lastActive
        try:
            rawPagesLeft = await rawPageRefillerWorker.getActiveCount()
        except Exception:
            rawPagesLeft = rawPageRefillerWorker.lastActive
        await rawPageRefillerWorker.stop()
        await kafkaURLWorker.stop()
        await postgresURLWorker.flushPending()
        await postgresStatusWorker.flushPending()

        dbCounts: dict[str, int] = {}
        rawCounts: dict[str, int] = {}
        try:
            dbCounts = await postgresURLWorker.getStatusCounts()
            rawCounts = await objectStorageWorker.getStatusCounts()
        except Exception as error:
            await logger.log(
                f"Failed to query final Postgres counts: {type(error).__name__}: {error}",
                level="WARNING",
                source="main",
            )
        dbTotal = sum(dbCounts.values())
        breakdown = ", ".join(f"{k}={v:,}" for k, v in sorted(dbCounts.items()))
        rawTotal = sum(rawCounts.values())
        rawBreakdown = ", ".join(f"{k}={v:,}" for k, v in sorted(rawCounts.items()))
        storageSummary = (
            f"Storage: Kafka urls={kafkaLeft:,} | Kafka raw-pages={rawPagesLeft:,} | "
            f"S3 uploaded={objectStorageWorker.completed:,} ({objectStorageWorker.bytesUploaded / (1024 * 1024):.1f}MB) | "
            f"Postgres urls={dbTotal:,}"
            + (f" ({breakdown})" if breakdown else "")
            + f" | raw_pages={rawTotal:,}"
            + (f" ({rawBreakdown})" if rawBreakdown else "")
        )

        await objectStorageWorker.stop()
        await postgresStatusWorker.stop()
        await postgresURLWorker.stop()
        if seaweedMonitor is not None:
            await seaweedMonitor.stop()
        if kafkaMonitor is not None:
            await kafkaMonitor.stop()

        finalSnap = resourceMonitor.snapshot()
        await resourceMonitor.stop()
        summaryLine = formatSnapshotSummary(finalSnap)
        await logger.log(summaryLine, source="monitor")
        await logger.log(storageSummary, source="monitor")
        await logger.log(
            f"Crawler stopping (parsed={stats['parsed']}, reqs={requestWorker.completed}, seen={len(frontier.seen)})",
            source="main",
        )
        await logger.close()

    downloadElapsed = downloadDoneTime - startTime
    totalElapsed = time.perf_counter() - startTime
    downloadSpeed = (
        requestWorker.completed / downloadElapsed if downloadElapsed > 0 else 0.0
    )
    parseSpeed = stats["parsed"] / totalElapsed if totalElapsed > 0 else 0.0

    parsedLine = (
        f"Parsed:   {stats['parsed']}/{targetStr} in {downloadElapsed:.2f}s "
        f"({stats['parsed'] / downloadElapsed if downloadElapsed > 0 else 0.0:.2f} pages/sec) | "
        f"Downloads: {requestWorker.completed} ({downloadSpeed:.2f} req/sec)"
    )
    pipelineLine = (
        f"Pipeline: {requestWorker.completed} reqs | {stats['parsed']} total parsed in {totalElapsed:.2f}s "
        f"({parseSpeed:.2f} pages/sec) | "
        f"Unique URLs seen: {len(frontier.seen):,} | "
        f"Compressed: {stats['compressed'] / 1024:.1f} KB | "
        f"Links extracted: {stats['links']:,}"
    )
    if tuiApp is not None:
        if finalSnap is not None:
            finalPayload = buildProgressPayload(
                finalSnap,
                stats,
                postgresURLWorker,
                postgresStatusWorker,
                objectStorageWorker,
                rawPageRefillerWorker,
                kafkaURLWorker,
                kafkaConsumerWorker,
            )
            netBytesRecv = finalSnap["network"]["bytesRecv"]
            finalPayload["overall"] = {
                "parseRate": parseSpeed,
                "reqRate": downloadSpeed,
                "recvRateKbps": (
                    (netBytesRecv / 1024) / totalElapsed if totalElapsed > 0 else 0.0
                ),
                "downloadElapsed": downloadElapsed,
                "totalElapsed": totalElapsed,
            }
            tuiApp.updateMetrics(finalPayload)
        tuiApp.setStatus("COMPLETE", "complete")
        tuiApp.addEvent(f"[#ffd000]DONE[/] {parsedLine}")
        tuiApp.addEvent(f"[#ff2800]PIPE[/] {pipelineLine}")
        if finalSnap is not None:
            tuiApp.addEvent(f"[#a89f9a]SYS [/] {formatSnapshotSummary(finalSnap)}")
        if storageSummary is not None:
            tuiApp.addEvent(f"[#ffd000]STOR[/] {storageSummary}")
    else:
        print(parsedLine)
        print(pipelineLine)
        if finalSnap is not None:
            print(formatSnapshotSummary(finalSnap))
        if storageSummary is not None:
            print(storageSummary)


async def main(tui: bool = True, limit: int | None = None) -> None:
    """Run the crawler inside MoomleTUI (default) or plain console mode when tui=False."""
    if tui:
        app = MoomleTUI(
            runLabel=runLabel if limit is None else f"{runLabel}-lim{limit}",
            target=limit,
            crawlRunner=lambda app: runCrawl(tuiApp=app, limit=limit),
        )
        await app.run_async()
    else:
        await runCrawl(limit=limit)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description="Moomle web crawler")
    cli.add_argument(
        "--no-tui",
        action="store_true",
        help="Disable the interactive terminal console and use plain stdout",
    )
    cli.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Stop after parsing this many pages (default: infinite until Ctrl+C)",
    )
    args = cli.parse_args()
    if args.limit is not None and args.limit <= 0:
        cli.error("--limit must be a positive integer")
    asyncio.run(main(tui=not args.no_tui, limit=args.limit))
