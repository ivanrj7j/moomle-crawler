import argparse
import asyncio
import shutil
import signal
import time
from pathlib import Path

import asyncpg

import src.config as config
from src.context import Context
from src.logger import Logger
from src.monitors import ResourceMonitor
from src.pagerank import AuthorityRankScorer
from src.workers import EdgeWriterWorker, ParsedPageReaderWorker

reportInterval = 2.0


async def _relayPages(
    reader: ParsedPageReaderWorker,
    writer: EdgeWriterWorker,
) -> None:
    """Forward decoded ExtractedPage messages from ParsedPageReaderWorker to EdgeWriterWorker."""
    try:
        while True:
            page = await reader.outQueue.get()
            try:
                await writer.addPage(page)
            finally:
                reader.outQueue.task_done()
    finally:
        while True:
            try:
                page = reader.outQueue.get_nowait()
            except asyncio.QueueEmpty:
                break
            try:
                await writer.addPage(page)
            finally:
                reader.outQueue.task_done()


async def _reportProgress(
    resourceMonitor: ResourceMonitor,
    reader: ParsedPageReaderWorker,
    writer: EdgeWriterWorker,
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
        edgeW = snap["workers"]["edgeWriter"]
        st = writer.stats()
        rate = (
            st["pagesProcessed"] / snap["elapsedSec"] if snap["elapsedSec"] > 0 else 0.0
        )
        errs = reader.errors + writer.errors

        line = (
            f"[{snap['elapsedSec']:6.1f}s] "
            f"Pages: {st['pagesProcessed']:,}/{totalTarget:,} ({rate:5.1f}/s) | "
            f"ReadW: {readW['busyCount']}/{readW['concurrency']} (q={readW['inQueue']}, out={readW['outQueue']}, {readW['completedRate']:5.1f}/s) | "
            f"EdgeW: {edgeW['busyCount']}/{edgeW['concurrency']} (q={edgeW['inQueue']}) | "
            f"Links: {st['linksSeen']:,} | "
            f"Edges: {st['edgesWritten']:,} (buf={st['uniqueEdgesInBuffer']:,}, shards={st['shardsWritten']}, self={st['skippedSelf']:,}) | "
            f"CPU: {cpu['processPct']:.0f}%/{cpu['processNormalizedPct']:.0f}% (sys {cpu['systemPct']:.0f}%) | "
            f"RAM: {mem['rssMb']:.0f}MB | "
            f"Loop: {loopInfo['lagMaxMs']:.1f}ms | "
            f"miss={reader.notFound} err={errs}"
        )
        print(line)
        await logger.log(line, source="monitor")


async def runPageRank(
    limit: int | None = None,
    fetchConcurrency: int = config.PAGERANK_FETCH_CONCURRENCY,
    flushEdgeThreshold: int = 500_000,
    edgesDir: str | Path = config.PAGERANK_EDGES_DIR,
    ranksPath: str | Path = config.PAGERANK_RANKS_PATH,
    damping: float = 0.85,
    maxIterations: int = 50,
    tolerance: float = 1e-6,
    nofollowWeight: float = 0.0,
    virtualOutFloor: float = 50.0,
    inDegreeBlend: bool = True,
    skipBuild: bool = False,
    syncDb: bool = True,
    replaceStale: bool = False,
) -> None:
    """Build authority edges from moomle-parsed, compute AuthorityRank in DuckDB, and sync to Postgres."""
    stopEvent = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handleSigint(signum, frame) -> None:
        if not stopEvent.is_set():
            loop.call_soon_threadsafe(stopEvent.set)
            print(
                "\nCtrl+C received — stopping feed and draining in-flight PageRank tasks..."
            )
        else:
            raise KeyboardInterrupt

    prevSigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, _handleSigint)

    logger = Logger(logPath="pagerank.log", flushSize=100)
    context = Context(logger=logger)
    edgesPath = Path(edgesDir)
    outputPath = Path(ranksPath)
    startTime = time.perf_counter()
    interrupted = False

    pool: asyncpg.Pool | None = None
    try:
        pool = await asyncpg.create_pool(
            dsn=config.DATABASE_URL, min_size=1, max_size=3
        )

        if not skipBuild:
            async with pool.acquire() as conn:
                processedCount = int(
                    await conn.fetchval(
                        "SELECT COUNT(*) FROM raw_pages WHERE status = 'processed'"
                    )
                )
            if edgesPath.exists():
                shutil.rmtree(edgesPath)
            edgesPath.mkdir(parents=True, exist_ok=True)
            totalTarget = (
                min(limit, processedCount) if limit is not None else processedCount
            )
            startMsg = (
                f"Edge build starting (target={totalTarget:,}, fetchConc={fetchConcurrency}, "
                f"flushEdges={flushEdgeThreshold:,}, edgesDir='{edgesPath}')"
            )
            print(startMsg)
            await logger.log(startMsg, source="pagerank")

            reader = ParsedPageReaderWorker(concurrency=fetchConcurrency)
            writer = EdgeWriterWorker(
                outputDir=edgesPath,
                flushEdgeThreshold=flushEdgeThreshold,
            )
            resourceMonitor = ResourceMonitor(
                context=context,
                workers={"reader": reader, "edgeWriter": writer},
            )

            await resourceMonitor.start()
            await reader.start(context)
            await writer.start(context)

            relayTask = asyncio.create_task(_relayPages(reader, writer))
            reporterTask = asyncio.create_task(
                _reportProgress(resourceMonitor, reader, writer, totalTarget, logger)
            )
            feedTask: asyncio.Task | None = None

            try:
                # Keyset-scan raw_pages while stopping promptly on Ctrl+C.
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
                            await reader.enqueueKey(
                                f"docs/{bytes(row['url_hash']).hex()}.pb.zst"
                            )
                            enqueued += 1
                        lastHash = bytes(rows[-1]["url_hash"])
                    return enqueued

                feedTask = asyncio.create_task(_feedWithStop())
                enqueued = await feedTask
                interrupted = stopEvent.is_set()

                await reader.flushPending()
                await reader.outQueue.join()
                await writer.flushPending()
                buildElapsed = time.perf_counter() - startTime
            finally:
                reporterTask.cancel()
                await asyncio.gather(reporterTask, return_exceptions=True)
                if feedTask is not None and not feedTask.done():
                    feedTask.cancel()
                    await asyncio.gather(feedTask, return_exceptions=True)
                relayTask.cancel()
                await asyncio.gather(relayTask, return_exceptions=True)
                await reader.stop()
                await writer.stop()
                await resourceMonitor.stop()

            st = writer.stats()
            buildLine = (
                f"Edges built: {st['pagesProcessed']:,} pages in {buildElapsed:.2f}s "
                f"({st['pagesProcessed'] / buildElapsed if buildElapsed > 0 else 0.0:.1f} pages/s) | "
                f"links={st['linksSeen']:,} | edges={st['edgesWritten']:,} | "
                f"shards={st['shardsWritten']} | skippedSelf={st['skippedSelf']:,} | "
                f"miss={reader.notFound} err={reader.errors + writer.errors}"
            )
            print(buildLine)
            await logger.log(buildLine, source="pagerank")

            if interrupted:
                warnMsg = (
                    "Interrupted during edge build — skipping scoring/sync so "
                    "partial shards do not overwrite authority_ranks."
                )
                print(warnMsg)
                await logger.log(warnMsg, level="WARNING", source="pagerank")
                return
            if enqueued == 0 or st["shardsWritten"] == 0:
                emptyMsg = "No edges written — skipping scoring and Postgres sync."
                print(emptyMsg)
                await logger.log(emptyMsg, level="WARNING", source="pagerank")
                return

        # Phase 2: DuckDB AuthorityRank/PageRank scoring.
        scorer = AuthorityRankScorer(
            edgesDir=edgesPath,
            outputPath=outputPath,
            damping=damping,
            maxIterations=maxIterations,
            tolerance=tolerance,
            nofollowWeight=nofollowWeight,
            virtualOutFloor=virtualOutFloor,
            inDegreeBlend=inDegreeBlend,
        )
        scoreStartMsg = (
            f"Scoring AuthorityRank via DuckDB (edges='{edgesPath}', "
            f"damping={damping}, maxIter={maxIterations}, nofollowWeight={nofollowWeight}, "
            f"virtualOutFloor={virtualOutFloor}, inDegreeBlend={inDegreeBlend})..."
        )
        print(scoreStartMsg)
        await logger.log(scoreStartMsg, source="pagerank")

        summary = await asyncio.to_thread(scorer.compute)
        scoreLine = (
            f"Scored: {summary['nodes']:,} nodes, {summary['edges']:,} edges | "
            f"folded={summary['foldedKeys']:,} | iters={summary['iterations']} "
            f"converged={summary['converged']} l1Delta={summary['l1Delta']} "
            f"in {summary['elapsedSec']:.2f}s -> '{outputPath}'"
        )
        print(scoreLine)
        await logger.log(scoreLine, source="pagerank")

        if summary["top10"]:
            print("Top 10 authorities:")
            await logger.log("Top 10 authorities:", source="pagerank")
            for idx, item in enumerate(summary["top10"], start=1):
                rowLine = (
                    f"  {idx:2d}. {item['authorityKey']:<34} "
                    f"score={item['rankScore']:.6f} log={item['logScore']:5.2f} "
                    f"in={item['inDegree']:,} out={item['outDegree']:,}"
                )
                print(rowLine)
                await logger.log(rowLine, source="pagerank")

        # Phase 3: Sync compact authority_ranks table to Postgres.
        if syncDb and summary["nodes"] > 0:
            tSync = time.perf_counter()
            synced = await scorer.syncToPostgres(
                pool=pool,
                replaceStale=replaceStale,
            )
            syncLine = (
                f"Synced {synced:,} rows into PostgreSQL authority_ranks "
                f"in {time.perf_counter() - tSync:.2f}s (replaceStale={replaceStale})"
            )
            print(syncLine)
            await logger.log(syncLine, source="pagerank")

        totalLine = (
            f"PageRank pipeline complete in {time.perf_counter() - startTime:.2f}s"
        )
        print(totalLine)
        await logger.log(totalLine, source="pagerank")
    finally:
        signal.signal(signal.SIGINT, prevSigint)
        if pool is not None:
            await pool.close()
        await logger.close()


def main() -> None:
    """Parse CLI options and run the standalone PageRank pipeline."""
    cli = argparse.ArgumentParser(description="Moomle AuthorityRank/PageRank pipeline")
    cli.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Only scan this many processed pages (default: all processed pages)",
    )
    cli.add_argument(
        "--fetch-conc",
        type=int,
        default=config.PAGERANK_FETCH_CONCURRENCY,
        help=f"Concurrent SeaweedFS fetch tasks (default: {config.PAGERANK_FETCH_CONCURRENCY})",
    )
    cli.add_argument(
        "--flush-edges",
        type=int,
        default=500_000,
        help="Unique edges buffered per Parquet shard before flushing (default: 500000)",
    )
    cli.add_argument(
        "--edges-dir",
        type=str,
        default=config.PAGERANK_EDGES_DIR,
        help=f"Directory for Parquet edge shards (default: {config.PAGERANK_EDGES_DIR})",
    )
    cli.add_argument(
        "--ranks-path",
        type=str,
        default=config.PAGERANK_RANKS_PATH,
        help=f"Output Parquet path for computed ranks (default: {config.PAGERANK_RANKS_PATH})",
    )
    cli.add_argument(
        "--damping",
        type=float,
        default=0.85,
        help="PageRank damping factor (default: 0.85)",
    )
    cli.add_argument(
        "--max-iter",
        type=int,
        default=50,
        help="Maximum power iterations (default: 50)",
    )
    cli.add_argument(
        "--tolerance",
        type=float,
        default=1e-6,
        help="L1 convergence tolerance (default: 1e-6)",
    )
    cli.add_argument(
        "--nofollow-weight",
        type=float,
        default=0.0,
        help="Weight multiplier for nofollow links (default: 0.0)",
    )
    cli.add_argument(
        "--virtual-out-floor",
        type=float,
        default=50.0,
        help="Virtual out-degree floor to damp partially crawled funnel hubs; 0 disables (default: 50.0)",
    )
    cli.add_argument(
        "--no-indegree-blend",
        action="store_true",
        help="Disable post-convergence LN(2 + inDegree) blending",
    )
    cli.add_argument(
        "--skip-build",
        action="store_true",
        help="Skip S3 edge building and re-score existing Parquet shards in --edges-dir",
    )
    cli.add_argument(
        "--no-sync",
        action="store_true",
        help="Write ranks.parquet without syncing to PostgreSQL authority_ranks",
    )
    cli.add_argument(
        "--replace-stale",
        action="store_true",
        help="Truncate authority_ranks inside the sync transaction before upserting",
    )
    args = cli.parse_args()
    if args.limit is not None and args.limit <= 0:
        cli.error("--limit must be a positive integer")
    if args.fetch_conc <= 0 or args.flush_edges <= 0 or args.max_iter <= 0:
        cli.error("Concurrency, flush-edges, and max-iter must be positive integers")

    if args.virtual_out_floor < 0.0:
        cli.error("--virtual-out-floor must be non-negative")

    asyncio.run(
        runPageRank(
            limit=args.limit,
            fetchConcurrency=args.fetch_conc,
            flushEdgeThreshold=args.flush_edges,
            edgesDir=args.edges_dir,
            ranksPath=args.ranks_path,
            damping=args.damping,
            maxIterations=args.max_iter,
            tolerance=args.tolerance,
            nofollowWeight=args.nofollow_weight,
            virtualOutFloor=args.virtual_out_floor,
            inDegreeBlend=not args.no_indegree_blend,
            skipBuild=args.skip_build,
            syncDb=not args.no_sync,
            replaceStale=args.replace_stale,
        )
    )


if __name__ == "__main__":
    main()
