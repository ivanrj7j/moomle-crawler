import asyncio
import time
from collections import deque
from pathlib import Path

from src.context import Context
from src.logger import Logger
from src.workers import Monitor, ParserWorker, RequesterWorker

targetPages = 1000
requesterConcurrency = 50
parserConcurrency = 20
maxQueuedUrls = 200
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


async def reportProgress(
    requestMonitor: Monitor,
    parserMonitor: Monitor,
    requestWorker: RequesterWorker,
    parserWorker: ParserWorker,
    parsedState: dict[str, int],
    seenUrls: set[str],
    frontier: deque[str],
    startTime: float,
) -> None:
    """Print queue sizes, jobs done, and task rates at a fixed interval."""
    while True:
        await asyncio.sleep(reportInterval)
        elapsed = time.perf_counter() - startTime
        reqRate = requestMonitor.completionRate()
        parseRate = parserMonitor.completionRate()
        print(
            f"[{elapsed:6.1f}s] "
            f"Parsed: {parsedState['count']}/{targetPages} | "
            f"Req done: {requestWorker.completed} (q={requestMonitor.queueSize()}, {reqRate:5.1f}/s) | "
            f"Parse done: {parserWorker.completed} (q={parserMonitor.queueSize()}, {parseRate:5.1f}/s) | "
            f"Frontier: {len(frontier):,} | Seen: {len(seenUrls):,}"
        )


async def main() -> None:
    """Crawl from seed URLs, feeding discovered links back until targetPages are parsed."""
    seedUrls = loadSeeds(seedFile)
    seenUrls: set[str] = set()
    frontier: deque[str] = deque()

    for rawUrl in seedUrls:
        cleanUrl = normalizeUrl(rawUrl)
        if cleanUrl is not None and cleanUrl not in seenUrls:
            seenUrls.add(cleanUrl)
            frontier.append(cleanUrl)

    logger = Logger()
    parserWorker = ParserWorker(parserConcurrency)
    requestWorker = RequesterWorker(requesterConcurrency)
    context = Context(
        logger=logger,
        requestWorker=requestWorker,
        parserWorker=parserWorker,
    )
    parserMonitor = Monitor(parserWorker)
    requestMonitor = Monitor(requestWorker)

    parsedState = {"count": 0}
    totalCompressed = 0
    totalLinks = 0
    startTime = time.perf_counter()
    reporterTask: asyncio.Task | None = None

    try:
        await parserWorker.start(context)
        await requestWorker.start(context)

        reporterTask = asyncio.create_task(
            reportProgress(
                requestMonitor,
                parserMonitor,
                requestWorker,
                parserWorker,
                parsedState,
                seenUrls,
                frontier,
                startTime,
            )
        )

        # Seed initial batch into RequesterWorker.
        while frontier and requestMonitor.queueSize() < maxQueuedUrls:
            await requestWorker.putURL(frontier.popleft())

        while parsedState["count"] < targetPages:
            # Top up RequesterWorker from discovered frontier URLs.
            while frontier and requestMonitor.queueSize() < maxQueuedUrls:
                await requestWorker.putURL(frontier.popleft())

            try:
                compressed, extracted = await asyncio.wait_for(
                    parserWorker.outQueue.get(), timeout=1.0
                )
            except TimeoutError:
                # Stop if the entire pipeline has completely run dry.
                if (
                    not frontier
                    and requestWorker.inQueue.empty()
                    and parserWorker.inQueue.empty()
                    and parserWorker.outQueue.empty()
                ):
                    break
                continue

            parserWorker.outQueue.task_done()
            parsedState["count"] += 1
            totalCompressed += len(compressed)
            totalLinks += len(extracted)

            for discoveredUrl, _ in extracted:
                cleanUrl = normalizeUrl(discoveredUrl)
                if cleanUrl is not None and cleanUrl not in seenUrls:
                    seenUrls.add(cleanUrl)
                    frontier.append(cleanUrl)
    finally:
        if reporterTask is not None:
            reporterTask.cancel()
            await asyncio.gather(reporterTask, return_exceptions=True)

        # Stop immediately instead of draining extra buffered URLs beyond targetPages.
        print(
            f"Target reached ({parsedState['count']}/{targetPages}), "
            "waiting for in-flight tasks..."
        )
        discardPending(requestWorker.inQueue)
        await requestWorker.stop()
        await parserWorker.stop()
        await logger.close()

    elapsed = time.perf_counter() - startTime
    pagesPerSec = parsedState["count"] / elapsed if elapsed > 0 else 0.0
    print(
        f"Done: {parsedState['count']}/{targetPages} parsed in {elapsed:.2f}s "
        f"({pagesPerSec:.2f} pages/sec) | "
        f"Req done: {requestWorker.completed} | "
        f"Parse done: {parserWorker.completed} | "
        f"Unique URLs seen: {len(seenUrls):,} | "
        f"Compressed: {totalCompressed / 1024:.1f} KB | "
        f"Links extracted: {totalLinks:,}"
    )


if __name__ == "__main__":
    asyncio.run(main())
