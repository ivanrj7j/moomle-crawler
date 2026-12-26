import asyncio
import random
import time
from pathlib import Path

import src.config as config
from src.context import Context
from src.frontier import URLFrontier
from src.logger import Logger
from src.workers import Monitor, ParserWorker, RequesterWorker

targetDownloads = 10000
runLabel = "fast-window-50"
requesterConcurrency = 50
parserConcurrency = 50
frontQueueCount = 3
backQueueCount = requesterConcurrency * 3
fastPerPolite = config.FAST_REQUEST_RATIO
fastWindow = config.FAST_WINDOW
politenessDelay = config.POLITENESS_DELAY
politenessCooldown = config.POLITENESS_COOLDOWN
maxQueuedUrls = 5
reportInterval = 2.0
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


async def enqueueDiscovered(
    parserWorker: ParserWorker,
    frontier: URLFrontier,
    stats: dict[str, int],
) -> None:
    """Continuously drain parserWorker.outQueue and enqueue discovered URLs immediately."""
    while True:
        compressed, extracted = await parserWorker.outQueue.get()
        try:
            stats["parsed"] += 1
            stats["compressed"] += len(compressed)
            stats["links"] += len(extracted)

            for discoveredUrl, _ in extracted:
                cleanUrl = normalizeUrl(discoveredUrl)
                if cleanUrl is not None:
                    frontier.push(cleanUrl, random.randrange(frontQueueCount))
        finally:
            parserWorker.outQueue.task_done()


async def reportProgress(
    requestMonitor: Monitor,
    parserMonitor: Monitor,
    requestWorker: RequesterWorker,
    parserWorker: ParserWorker,
    frontier: URLFrontier,
    context: Context,
    logger: Logger,
    stats: dict[str, int],
    startTime: float,
) -> None:
    """Print and log exact queue sizes, jobs done, 429 hosts, and task rates at a fixed interval."""
    while True:
        await asyncio.sleep(reportInterval)
        elapsed = time.perf_counter() - startTime
        reqRate = requestMonitor.completionRate()
        parseRate = parserMonitor.completionRate()
        fastCount = frontier.fastCount
        politeFront = sum(len(q) for q in frontier.politeFrontier.front)
        politeBack = sum(len(q) for q in frontier.politeFrontier.back)
        politeTotal = politeFront + politeBack
        politeHosts = len(frontier.politeFrontier.hostMap)
        politeCap = frontier.politeFrontier.b
        outQ = parserWorker.outQueue.qsize()
        line = (
            f"[{elapsed:6.1f}s] "
            f"Parsed: {stats['parsed']}/{targetDownloads} (q={parserMonitor.queueSize()}, out={outQ}, {parseRate:5.1f}/s) | "
            f"Reqs: {requestWorker.completed} (q={requestMonitor.queueSize()}, {reqRate:5.1f}/s) | "
            f"Fast: {fastCount:,} (h={frontier.fastHostCount:,}) | Low: {len(frontier.lowPriorityQueue):,} | "
            f"Polite: {politeTotal:,} (f={politeFront:,}, b={politeBack:,}, h={politeHosts}/{politeCap}) | "
            f"429s: {len(context.rateLimitedHosts)} | Dead: {len(context.deadHosts)} | "
            f"Seen: {len(frontier.seen):,}"
        )
        print(line)
        await logger.log(line, source="monitor")


async def main() -> None:
    """Crawl from seed URLs using URLFrontier and stop at targetDownloads."""
    logger = Logger()
    parserWorker = ParserWorker(parserConcurrency)
    requestWorker = RequesterWorker(requesterConcurrency)
    # Bounded queue gives instant event-driven backpressure with no polling sleep.
    requestWorker.inQueue = asyncio.Queue(maxsize=maxQueuedUrls)
    context = Context(
        logger=logger,
        requestWorker=requestWorker,
        parserWorker=parserWorker,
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

    for rawUrl in loadSeeds(seedFile):
        cleanUrl = normalizeUrl(rawUrl)
        if cleanUrl is not None:
            frontier.push(cleanUrl, random.randrange(frontQueueCount))

    parserMonitor = Monitor(parserWorker)
    requestMonitor = Monitor(requestWorker)

    stats = {"parsed": 0, "compressed": 0, "links": 0}
    startTime = time.perf_counter()
    downloadDoneTime = startTime
    reporterTask: asyncio.Task | None = None
    dispatchTask: asyncio.Task | None = None
    enqueueTask: asyncio.Task | None = None

    try:
        await logger.log(
            f"Crawler starting [{runLabel}] (target={targetDownloads}, seeds={frontier.size()}, "
            f"reqConc={requesterConcurrency}, parseConc={parserConcurrency}, "
            f"maxQ={maxQueuedUrls}, ratio={fastPerPolite}:1, fastWindow={fastWindow}, "
            f"politeDelay={politenessDelay}, cooldown={politenessCooldown})",
            source="main",
        )
        await parserWorker.start(context)
        await requestWorker.start(context)

        enqueueTask = asyncio.create_task(
            enqueueDiscovered(parserWorker, frontier, stats)
        )
        dispatchTask = asyncio.create_task(dispatchUrls(frontier, requestWorker))
        reporterTask = asyncio.create_task(
            reportProgress(
                requestMonitor,
                parserMonitor,
                requestWorker,
                parserWorker,
                frontier,
                context,
                logger,
                stats,
                startTime,
            )
        )

        # Stop right when stats["parsed"] reaches targetDownloads.
        idleTicks = 0
        while stats["parsed"] < targetDownloads:
            await asyncio.sleep(0.05)
            isDry = (
                frontier.isEmpty()
                and requestWorker.inQueue.empty()
                and parserWorker.inQueue.empty()
                and parserWorker.outQueue.empty()
            )
            if isDry:
                idleTicks += 1
                if idleTicks >= 20:
                    break
            else:
                idleTicks = 0

        downloadDoneTime = time.perf_counter()
    finally:
        for task in (dispatchTask, reporterTask):
            if task is not None:
                task.cancel()
        await asyncio.gather(
            *(t for t in (dispatchTask, reporterTask) if t is not None),
            return_exceptions=True,
        )

        print(
            f"Target reached ({stats['parsed']}/{targetDownloads} parsed), "
            "waiting for in-flight tasks..."
        )
        discardPending(requestWorker.inQueue)
        await requestWorker.stop()
        await parserWorker.stop()

        if enqueueTask is not None:
            await parserWorker.outQueue.join()
            enqueueTask.cancel()
            await asyncio.gather(enqueueTask, return_exceptions=True)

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

    print(
        f"Parsed:   {stats['parsed']}/{targetDownloads} in {downloadElapsed:.2f}s "
        f"({stats['parsed'] / downloadElapsed if downloadElapsed > 0 else 0.0:.2f} pages/sec) | "
        f"Downloads: {requestWorker.completed} ({downloadSpeed:.2f} req/sec)"
    )
    print(
        f"Pipeline: {requestWorker.completed} reqs | {stats['parsed']} total parsed in {totalElapsed:.2f}s "
        f"({parseSpeed:.2f} pages/sec) | "
        f"Unique URLs seen: {len(frontier.seen):,} | "
        f"Compressed: {stats['compressed'] / 1024:.1f} KB | "
        f"Links extracted: {stats['links']:,}"
    )


if __name__ == "__main__":
    asyncio.run(main())
