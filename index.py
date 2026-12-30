import argparse
import asyncio
import shutil
import signal
import time
from pathlib import Path

import asyncpg

import src.config as config
from src.context import Context
from src.indexing import SegmentMerger
from src.logger import Logger
from src.monitors import ResourceMonitor
from src.workers import (
    DocumentTokenizerWorker,
    ParsedPageReaderWorker,
    SegmentWriterWorker,
)

reportInterval = 2.0


def _drainQueueNowait(queue: asyncio.Queue) -> int:
    """Drop all unstarted items from an asyncio.Queue without blocking."""
    dropped = 0
    while True:
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            break
        queue.task_done()
        dropped += 1
    return dropped


async def _relayRawPages(
    reader: ParsedPageReaderWorker,
    tokenizer: DocumentTokenizerWorker,
    stopEvent: asyncio.Event,
) -> None:
    """Forward raw (key, zstdBytes) tuples from ParsedPageReaderWorker to DocumentTokenizerWorker."""
    while True:
        key, compressed = await reader.outQueue.get()
        reader.outQueue.task_done()
        if stopEvent.is_set():
            continue
        await tokenizer.enqueueRaw(key, compressed)


async def _relayTokenized(
    tokenizer: DocumentTokenizerWorker,
    writer: SegmentWriterWorker,
    stopEvent: asyncio.Event,
) -> None:
    """Forward TokenizedDocument items from DocumentTokenizerWorker to SegmentWriterWorker."""
    while True:
        doc = await tokenizer.outQueue.get()
        tokenizer.outQueue.task_done()
        if stopEvent.is_set():
            continue
        await writer.addDocument(doc)


async def _reportProgress(
    resourceMonitor: ResourceMonitor,
    reader: ParsedPageReaderWorker,
    tokenizer: DocumentTokenizerWorker,
    writer: SegmentWriterWorker,
    totalTarget: int,
    logger: Logger,
) -> None:
    """Print and log a compact progress line every reportInterval seconds."""
    firstTick = True
    while True:
        if not firstTick:
            await asyncio.sleep(reportInterval)
        firstTick = False

        snap = resourceMonitor.snapshot()
        cpu = snap["cpu"]
        mem = snap["memory"]
        loopInfo = snap["eventLoop"]
        readW = snap["workers"]["reader"]
        tokW = snap["workers"]["tokenizer"]
        segW = snap["workers"]["segmentWriter"]
        tst = tokenizer.stats()
        wst = writer.stats()
        rate = tst["processed"] / snap["elapsedSec"] if snap["elapsedSec"] > 0 else 0.0
        errs = reader.errors + tokenizer.errors + writer.errors

        line = (
            f"[{snap['elapsedSec']:6.1f}s] "
            f"Docs: {tst['processed']:,}/{totalTarget:,} ({rate:5.1f}/s) | "
            f"Indexed: {wst['docsIndexed']:,} (buf={wst['bufferedDocs']:,}, segs={wst['segmentsWritten']}, dup={wst['skippedDuplicates']:,}) | "
            f"ReadW: {readW['busyCount']}/{readW['concurrency']} (q={readW['inQueue']}, out={readW['outQueue']}) | "
            f"TokW: {tokW['busyCount']}/{tokW['concurrency']} (q={tokW['inQueue']}, out={tokW['outQueue']}) | "
            f"SegW: {segW['busyCount']}/{segW['concurrency']} (q={segW['inQueue']}) | "
            f"CPU: {cpu['processPct']:.0f}%/{cpu['processNormalizedPct']:.0f}% (sys {cpu['systemPct']:.0f}%) | "
            f"RAM: {mem['rssMb']:.0f}MB | "
            f"Loop: {loopInfo['lagMaxMs']:.1f}ms | "
            f"miss={reader.notFound} err={errs}"
        )
        print(line)
        await logger.log(line, source="monitor")


async def runIndexing(
    limit: int | None = None,
    fetchConcurrency: int = config.INDEX_FETCH_CONCURRENCY,
    processes: int = config.INDEX_PROCESSES,
    segmentDocs: int = config.INDEX_SEGMENT_DOCS,
    shardCount: int = config.INDEX_SHARD_COUNT,
    segmentsDir: str | Path = config.INDEX_SEGMENTS_DIR,
    outputDir: str | Path = config.INDEX_SHARDS_DIR,
    includePositions: bool = True,
    skipBuild: bool = False,
    skipMerge: bool = False,
) -> None:
    """Build immutable LSM segments from moomle-parsed and merge into authority-sorted shards."""
    stopEvent = asyncio.Event()
    forceStop = False
    loop = asyncio.get_running_loop()

    def _handleSigint(signum, frame) -> None:
        nonlocal forceStop
        if not stopEvent.is_set():
            loop.call_soon_threadsafe(stopEvent.set)
            print(
                "\nCtrl+C received — stopping feed, dropping unstarted backlog, "
                "and flushing current segment..."
            )
        else:
            forceStop = True
            print("\nSecond Ctrl+C received — forcing immediate exit...")
            raise KeyboardInterrupt

    prevSigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, _handleSigint)

    logger = Logger(logPath="index.log", flushSize=100)
    context = Context(logger=logger)
    segPath = Path(segmentsDir)
    outPath = Path(outputDir)
    startTime = time.perf_counter()
    interrupted = False

    pool: asyncpg.Pool | None = None
    try:
        if not skipBuild:
            pool = await asyncpg.create_pool(
                dsn=config.DATABASE_URL, min_size=1, max_size=3
            )
            if segPath.exists():
                shutil.rmtree(segPath)
            segPath.mkdir(parents=True, exist_ok=True)

            async with pool.acquire() as conn:
                processedCount = int(
                    await conn.fetchval(
                        "SELECT COUNT(*) FROM raw_pages WHERE status = 'processed'"
                    )
                )
                rankRows = await conn.fetch(
                    "SELECT authority_key, rank_score FROM authority_ranks"
                )
            authorityRanks = {
                r["authority_key"]: float(r["rank_score"]) for r in rankRows
            }
            totalTarget = (
                min(limit, processedCount) if limit is not None else processedCount
            )

            startMsg = (
                f"Index build starting (target={totalTarget:,}, procs={processes}, "
                f"fetchConc={fetchConcurrency}, segmentDocs={segmentDocs:,}, "
                f"positions={includePositions}, ranks={len(authorityRanks):,})"
            )
            print(startMsg)
            await logger.log(startMsg, source="index")

            reader = ParsedPageReaderWorker(
                concurrency=fetchConcurrency,
                rawOnly=True,
            )
            tokenizer = DocumentTokenizerWorker(
                authorityRanks=authorityRanks,
                processes=processes,
            )
            writer = SegmentWriterWorker(
                outputDir=segPath,
                segmentDocs=segmentDocs,
                includePositions=includePositions,
            )
            resourceMonitor = ResourceMonitor(
                context=context,
                workers={
                    "reader": reader,
                    "tokenizer": tokenizer,
                    "segmentWriter": writer,
                },
            )

            await resourceMonitor.start()
            await reader.start(context)
            await tokenizer.start(context)
            await writer.start(context)

            relayRawTask = asyncio.create_task(
                _relayRawPages(reader, tokenizer, stopEvent)
            )
            relayTokTask = asyncio.create_task(
                _relayTokenized(tokenizer, writer, stopEvent)
            )
            reporterTask = asyncio.create_task(
                _reportProgress(
                    resourceMonitor, reader, tokenizer, writer, totalTarget, logger
                )
            )
            feedTask: asyncio.Task | None = None

            try:

                async def _feedWithStop() -> int:
                    lastHash: bytes | None = None
                    enqueued = 0
                    batchSize = 5_000
                    while not stopEvent.is_set() and (
                        limit is None or enqueued < limit
                    ):
                        take = (
                            batchSize
                            if limit is None
                            else min(batchSize, limit - enqueued)
                        )
                        async with pool.acquire() as conn:
                            rows = await conn.fetch(
                                """
                                SELECT url_hash
                                FROM raw_pages
                                WHERE status = 'processed'
                                  AND ($1::bytea IS NULL OR url_hash > $1::bytea)
                                ORDER BY url_hash
                                LIMIT $2
                                """,
                                lastHash,
                                take,
                            )
                        if not rows:
                            break
                        for row in rows:
                            if stopEvent.is_set():
                                break
                            # Poll briefly so Ctrl+C unblocks immediately even when inQueue is full.
                            key = f"docs/{bytes(row['url_hash']).hex()}.pb.zst"
                            while not stopEvent.is_set():
                                try:
                                    reader.inQueue.put_nowait(key)
                                    enqueued += 1
                                    break
                                except asyncio.QueueFull:
                                    await asyncio.sleep(0.05)
                            if stopEvent.is_set():
                                break
                        lastHash = bytes(rows[-1]["url_hash"])
                    return enqueued

                feedTask = asyncio.create_task(_feedWithStop())
                stopWaitTask = asyncio.create_task(stopEvent.wait())
                done, _ = await asyncio.wait(
                    {feedTask, stopWaitTask},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if stopWaitTask in done:
                    interrupted = True
                    if not feedTask.done():
                        feedTask.cancel()
                        await asyncio.gather(feedTask, return_exceptions=True)
                    enqueued = 0
                    # Drop unstarted work immediately so shutdown completes in seconds.
                    _drainQueueNowait(reader.inQueue)
                    _drainQueueNowait(reader.outQueue)
                    _drainQueueNowait(tokenizer.inQueue)
                    _drainQueueNowait(tokenizer.outQueue)
                else:
                    stopWaitTask.cancel()
                    await asyncio.gather(stopWaitTask, return_exceptions=True)
                    enqueued = await feedTask
                    interrupted = stopEvent.is_set()

                if not interrupted:
                    await reader.flushPending()
                    while not reader.outQueue.empty() and not stopEvent.is_set():
                        await asyncio.sleep(0.05)
                    await tokenizer.flushPending()
                    while not tokenizer.outQueue.empty() and not stopEvent.is_set():
                        await asyncio.sleep(0.05)
                    await writer.flushPending()
                    interrupted = stopEvent.is_set()
                buildElapsed = time.perf_counter() - startTime
            finally:
                reporterTask.cancel()
                await asyncio.gather(reporterTask, return_exceptions=True)
                if feedTask is not None and not feedTask.done():
                    feedTask.cancel()
                    await asyncio.gather(feedTask, return_exceptions=True)
                relayRawTask.cancel()
                relayTokTask.cancel()
                await asyncio.gather(relayRawTask, relayTokTask, return_exceptions=True)
                await reader.stop()
                await tokenizer.stop(force=forceStop)
                if not forceStop:
                    await writer.stop()
                await resourceMonitor.stop()

            wst = writer.stats()
            tst = tokenizer.stats()
            buildLine = (
                f"Segments built: {wst['docsIndexed']:,}/{tst['processed']:,} docs in {buildElapsed:.2f}s "
                f"({tst['processed'] / buildElapsed if buildElapsed > 0 else 0.0:.1f} docs/s) | "
                f"segs={wst['segmentsWritten']} | dup={wst['skippedDuplicates']:,} "
                f"noindex={tst['skippedNoindex']:,} thin={tst['skippedThin']:,} "
                f"shell={tst['skippedShell']:,} | "
                f"miss={reader.notFound} err={reader.errors + tokenizer.errors + writer.errors}"
            )
            print(buildLine)
            await logger.log(buildLine, source="index")

            if interrupted:
                warnMsg = (
                    "Interrupted during segment build — skipping shard merge so "
                    "partial segments do not overwrite final shards."
                )
                print(warnMsg)
                await logger.log(warnMsg, level="WARNING", source="index")
                return
            if enqueued == 0 or wst["segmentsWritten"] == 0:
                emptyMsg = "No segments written — skipping shard merge."
                print(emptyMsg)
                await logger.log(emptyMsg, level="WARNING", source="index")
                return

        if not skipMerge:
            mergeStartMsg = f"Merging segments from '{segPath}' into {shardCount} shard(s) under '{outPath}'..."
            print(mergeStartMsg)
            await logger.log(mergeStartMsg, source="index")

            merger = SegmentMerger(
                segmentsDir=segPath,
                outputDir=outPath,
                shardCount=shardCount,
            )
            summary = await asyncio.to_thread(merger.merge)
            mergeLine = (
                f"Merged {summary['segmentsMerged']} segment(s), {summary['totalDocs']:,} docs "
                f"into {summary['shardCount']} shard(s) in {summary['elapsedSec']:.2f}s"
            )
            print(mergeLine)
            await logger.log(mergeLine, source="index")
            for sh in summary["shards"]:
                shLine = (
                    f"  shard_{sh['shardId']}: docs={sh['docCount']:,} "
                    f"terms={sh['termCount']:,} "
                    f"postings={sh['postingsMb']:.2f}MB "
                    f"positions={sh['positionsMb']:.2f}MB -> '{sh['path']}'"
                )
                print(shLine)
                await logger.log(shLine, source="index")

        totalLine = (
            f"Indexing pipeline complete in {time.perf_counter() - startTime:.2f}s"
        )
        print(totalLine)
        await logger.log(totalLine, source="index")
    finally:
        signal.signal(signal.SIGINT, prevSigint)
        if pool is not None:
            await pool.close()
        await logger.close()


def main() -> None:
    """Parse CLI options and run the standalone indexing pipeline."""
    cli = argparse.ArgumentParser(description="Moomle inverted indexing pipeline")
    cli.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Only index this many processed pages (default: all processed pages)",
    )
    cli.add_argument(
        "--fetch-conc",
        type=int,
        default=config.INDEX_FETCH_CONCURRENCY,
        help=f"Concurrent SeaweedFS fetch tasks (default: {config.INDEX_FETCH_CONCURRENCY})",
    )
    cli.add_argument(
        "--processes",
        type=int,
        default=config.INDEX_PROCESSES,
        help=f"Tokenizer worker processes (default: {config.INDEX_PROCESSES})",
    )
    cli.add_argument(
        "--segment-docs",
        type=int,
        default=config.INDEX_SEGMENT_DOCS,
        help=f"Documents per flushed LSM segment (default: {config.INDEX_SEGMENT_DOCS})",
    )
    cli.add_argument(
        "--shards",
        type=int,
        default=config.INDEX_SHARD_COUNT,
        help=f"Number of output horizontal shards (default: {config.INDEX_SHARD_COUNT})",
    )
    cli.add_argument(
        "--segments-dir",
        type=str,
        default=config.INDEX_SEGMENTS_DIR,
        help=f"Directory for intermediate LSM segments (default: {config.INDEX_SEGMENTS_DIR})",
    )
    cli.add_argument(
        "--output-dir",
        type=str,
        default=config.INDEX_SHARDS_DIR,
        help=f"Root directory for merged shard_0..shard_N folders (default: {config.INDEX_SHARDS_DIR})",
    )
    cli.add_argument(
        "--no-positions",
        action="store_true",
        help="Omit positions.bin to reduce disk and RAM footprint",
    )
    cli.add_argument(
        "--skip-build",
        action="store_true",
        help="Skip S3 segment building and only run SegmentMerger on existing segments",
    )
    cli.add_argument(
        "--skip-merge",
        action="store_true",
        help="Build intermediate LSM segments without running SegmentMerger",
    )
    args = cli.parse_args()
    if args.limit is not None and args.limit <= 0:
        cli.error("--limit must be a positive integer")
    if (
        args.fetch_conc <= 0
        or args.processes <= 0
        or args.segment_docs <= 0
        or args.shards <= 0
    ):
        cli.error("Concurrency, processes, segment-docs, and shards must be positive")

    asyncio.run(
        runIndexing(
            limit=args.limit,
            fetchConcurrency=args.fetch_conc,
            processes=args.processes,
            segmentDocs=args.segment_docs,
            shardCount=args.shards,
            segmentsDir=args.segments_dir,
            outputDir=args.output_dir,
            includePositions=not args.no_positions,
            skipBuild=args.skip_build,
            skipMerge=args.skip_merge,
        )
    )


if __name__ == "__main__":
    main()
