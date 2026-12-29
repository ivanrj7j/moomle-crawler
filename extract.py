import argparse
import asyncio
import signal
import time
from concurrent.futures import ThreadPoolExecutor

import asyncpg

import src.config as config
from src.context import Context
from src.extractor import PageContentExtractor
from src.logger import Logger
from src.monitors import (
    ExtractionMonitor,
    KafkaMonitor,
    RawPagesMonitor,
    ResourceMonitor,
    SeaweedMonitor,
)
from src.workers import (
    ExtractedStorageWorker,
    KafkaWorker,
    ObjectDeleterWorker,
    RawPageDecompressorWorker,
)

reportInterval = 2.0
storagePollInterval = 6.0
processedBatchSize = config.RAW_PAGE_META_BATCH_SIZE
processedFlushInterval = config.RAW_PAGE_META_FLUSH_INTERVAL
staleQueuedSec = 3600.0

_MARK_PROCESSED_SQL = """
    UPDATE raw_pages
    SET status = 'processed', processed_at = now()
    WHERE url_hash = ANY($1::bytea[])
    RETURNING blob_key
"""

_REQUEUE_STALE_SQL = """
    UPDATE raw_pages
    SET status = 'stored', queued_at = NULL
    WHERE status = 'queued'
      AND queued_at < now() - make_interval(secs => $1::double precision)
"""


def _extractPage(
    extractor: PageContentExtractor,
    html: str,
    url: str,
    urlHash: bytes,
):
    """Run synchronous Lexbor extraction inside the thread executor and return (page, elapsedMs)."""
    t0 = time.perf_counter()
    page = extractor.extract(html, url, urlHash=urlHash)
    return page, (time.perf_counter() - t0) * 1000.0


def _fmtMb(numBytes: int) -> str:
    """Format bytes as MB with one decimal place."""
    return f"{numBytes / (1024 * 1024):.1f}MB"


async def runExtractLoop(
    decompressor: RawPageDecompressorWorker,
    extractedStorage: ExtractedStorageWorker,
    extractor: PageContentExtractor,
    executor: ThreadPoolExecutor,
    extractionMonitor: ExtractionMonitor,
    stats: dict[str, int],
    stopEvent: asyncio.Event,
    limit: int | None,
    logger: Logger,
) -> None:
    """Pull decompressed HTML from decompressor, extract Protobuf pages, and enqueue to S3."""
    loop = asyncio.get_running_loop()
    while not stopEvent.is_set() and (limit is None or stats["extracted"] < limit):
        try:
            item = await asyncio.wait_for(decompressor.outQueue.get(), timeout=0.2)
        except TimeoutError:
            continue
        decompressor.outQueue.task_done()
        extractionMonitor.recordDecompressed(
            item["size_bytes"], len(item["html"].encode("utf-8", errors="ignore"))
        )
        urlHashHex = item.get("url_hash", "")
        urlHashBytes = bytes.fromhex(urlHashHex) if urlHashHex else b""
        try:
            page, extMs = await loop.run_in_executor(
                executor,
                _extractPage,
                extractor,
                item["html"],
                item["url"],
                urlHashBytes,
            )
            extractionMonitor.recordStage("extract", extMs)
            extractionMonitor.recordPage(page)
            await extractedStorage.postPage(page)
            stats["extracted"] += 1
        except Exception as error:
            extractionMonitor.recordError("extract")
            await logger.log(
                f"Failed to extract {item['url']}: {type(error).__name__}: {error}",
                level="ERROR",
                source="extractor",
            )


async def _flushProcessed(
    pool: asyncpg.Pool,
    batch: list[bytes],
    stats: dict[str, int],
    logger: Logger,
    reason: str,
    objectDeleter: ObjectDeleterWorker | None = None,
) -> None:
    """Batch-mark extracted raw_pages rows as status='processed' and enqueue raw blobs for deletion."""
    if not batch:
        return
    t0 = time.perf_counter()
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(_MARK_PROCESSED_SQL, batch)
        updated = len(rows)
        stats["markedProcessed"] += updated
        if objectDeleter is not None and rows:
            blobKeys = [row["blob_key"] for row in rows if row["blob_key"]]
            await objectDeleter.deleteKeys(blobKeys)
        elapsedMs = (time.perf_counter() - t0) * 1000.0
        await logger.log(
            f"Marked {len(batch):,} raw_pages rows processed in {elapsedMs:.0f}ms "
            f"(reason={reason}, updated={updated:,}, total={stats['markedProcessed']:,})",
            source="raw-status",
        )
    except Exception as error:
        await logger.log(
            f"Failed to mark {len(batch):,} raw_pages rows processed (reason={reason}): "
            f"{type(error).__name__}: {error}",
            level="ERROR",
            source="raw-status",
        )


async def runMarkProcessedLoop(
    extractedStorage: ExtractedStorageWorker,
    pool: asyncpg.Pool,
    extractionMonitor: ExtractionMonitor,
    stats: dict[str, int],
    logger: Logger,
    objectDeleter: ObjectDeleterWorker | None = None,
) -> None:
    """Drain uploaded ExtractedStorageWorker pointers, mark raw_pages processed, and delete raw blobs."""
    buffer: list[bytes] = []
    lastFlush = time.monotonic()
    try:
        while True:
            if not buffer:
                pointer = await extractedStorage.outQueue.get()
                lastFlush = time.monotonic()
            else:
                remaining = processedFlushInterval - (time.monotonic() - lastFlush)
                if remaining <= 0:
                    batch = buffer
                    buffer = []
                    await _flushProcessed(
                        pool,
                        batch,
                        stats,
                        logger,
                        reason="timer",
                        objectDeleter=objectDeleter,
                    )
                    lastFlush = time.monotonic()
                    continue
                try:
                    pointer = await asyncio.wait_for(
                        extractedStorage.outQueue.get(), timeout=remaining
                    )
                except TimeoutError:
                    batch = buffer
                    buffer = []
                    await _flushProcessed(
                        pool,
                        batch,
                        stats,
                        logger,
                        reason="timer",
                        objectDeleter=objectDeleter,
                    )
                    lastFlush = time.monotonic()
                    continue

            extractedStorage.outQueue.task_done()
            extractionMonitor.recordUploaded(pointer["rawBytes"], pointer["sizeBytes"])
            stats["uploaded"] += 1
            if pointer.get("urlHash"):
                buffer.append(bytes.fromhex(pointer["urlHash"]))
            if len(buffer) >= processedBatchSize:
                batch = buffer
                buffer = []
                await _flushProcessed(
                    pool,
                    batch,
                    stats,
                    logger,
                    reason="batch",
                    objectDeleter=objectDeleter,
                )
                lastFlush = time.monotonic()
    finally:
        # Drain any remaining items already sitting in outQueue before exiting.
        while True:
            try:
                pointer = extractedStorage.outQueue.get_nowait()
            except asyncio.QueueEmpty:
                break
            extractedStorage.outQueue.task_done()
            extractionMonitor.recordUploaded(pointer["rawBytes"], pointer["sizeBytes"])
            stats["uploaded"] += 1
            if pointer.get("urlHash"):
                buffer.append(bytes.fromhex(pointer["urlHash"]))
        if buffer:
            await _flushProcessed(
                pool,
                buffer,
                stats,
                logger,
                reason="shutdown",
                objectDeleter=objectDeleter,
            )


async def pollExternalMonitors(
    rawPagesMonitor: RawPagesMonitor,
    seaweedMonitor: SeaweedMonitor,
    kafkaMonitor: KafkaMonitor,
    cache: dict,
) -> None:
    """Periodically refresh Postgres raw_pages, SeaweedFS buckets, and Kafka lag snapshots."""
    while True:
        cache["rawPages"] = await rawPagesMonitor.snapshot()
        cache["seaweed"] = await seaweedMonitor.snapshotBuckets()
        cache["kafka"] = await kafkaMonitor.snapshot()
        await asyncio.sleep(storagePollInterval)


async def reportProgress(
    resourceMonitor: ResourceMonitor,
    extractionMonitor: ExtractionMonitor,
    externalCache: dict,
    stats: dict[str, int],
    logger: Logger,
    limit: int | None,
) -> None:
    """Print and log a compact --no-tui style telemetry line every reportInterval seconds."""
    targetStr = str(limit) if limit is not None else "inf"
    firstTick = True
    while True:
        if not firstTick:
            await asyncio.sleep(reportInterval)
        firstTick = False

        snap = resourceMonitor.snapshot()
        es = extractionMonitor.snapshot()
        cpu = snap["cpu"]
        mem = snap["memory"]
        loopInfo = snap["eventLoop"]
        decW = snap["workers"]["decompress"]
        putW = snap["workers"]["upload"]
        delW = snap["workers"].get("delete")
        b = es["bytes"]
        q = es["quality"]
        errs = sum(es["errors"].values())

        rp = externalCache.get("rawPages") or {}
        rpCounts = rp.get("counts", {})
        sw = externalCache.get("seaweed") or {}
        swParsed = sw.get(config.S3_PARSED_BUCKET, {})
        kfk = (externalCache.get("kafka") or {}).get("topics", {})
        kfkRaw = kfk.get(config.KAFKA_RAW_PAGES_TOPIC, {})

        delPart = (
            f"DelW: {delW['busyCount']}/{delW['concurrency']} (q={delW['inQueue']}, {delW['completedRate']:5.1f}/s) | "
            if delW is not None
            else ""
        )

        line = (
            f"[{snap['elapsedSec']:6.1f}s] "
            f"Extracted: {stats['extracted']:,}/{targetStr} ({es['pagesPerSec']:5.1f}/s) | "
            f"DecompW: {decW['busyCount']}/{decW['concurrency']} (q={decW['inQueue']}, out={decW['outQueue']}, {decW['completedRate']:5.1f}/s) | "
            f"PutW: {putW['busyCount']}/{putW['concurrency']} (q={putW['inQueue']}, {putW['completedRate']:5.1f}/s) | "
            f"{delPart}"
            f"CPU: {cpu['processPct']:.0f}%/{cpu['processNormalizedPct']:.0f}% | "
            f"RAM: {mem['rssMb']:.0f}MB | "
            f"Loop: {loopInfo['lagMaxMs']:.1f}ms | "
            f"Ext: {es['stages']['extract']['avgMs']:.1f}ms | "
            f"Ratio: html={b['htmlExpandRatio']:.1f}x pb={b['protoCompressRatio']:.1f}x | "
            f"RawDB: s={rpCounts.get('stored', 0):,} q={rpCounts.get('queued', 0):,} p={rpCounts.get('processed', 0):,} | "
            f"RawKfk: msg={kfkRaw.get('messages', 0):,} lag={kfkRaw.get('lag', 0) or 0:,} | "
            f"ParsedS3: {swParsed.get('objectCount', 0):,} ({_fmtMb(swParsed.get('sizeBytes', 0))}) | "
            f"Qual: noidx={q['noindex']} empty={q['emptyBody']} thin={q['thinPages']} err={errs}"
        )
        print(line)
        await logger.log(line, source="monitor")


async def runExtraction(
    limit: int | None = None,
    requeueStale: bool = False,
    extractConcurrency: int = 8,
    decompressConcurrency: int = config.RAW_PAGE_DECOMPRESS_CONCURRENCY,
    uploadConcurrency: int = config.S3_PARSED_UPLOAD_CONCURRENCY,
    deleteConcurrency: int = config.S3_DELETE_CONCURRENCY,
    keepRaw: bool = False,
) -> None:
    """Run the standalone raw-pages extraction pipeline until limit or Ctrl+C."""
    stopEvent = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handleSigint(signum, frame) -> None:
        if not stopEvent.is_set():
            loop.call_soon_threadsafe(stopEvent.set)
            print(
                "\nCtrl+C received — stopping extraction and draining in-flight tasks..."
            )
        else:
            raise KeyboardInterrupt

    prevSigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, _handleSigint)

    logger = Logger(logPath="extract.log", flushSize=100)
    context = Context(logger=logger)
    pool = await asyncpg.create_pool(dsn=config.DATABASE_URL, min_size=1, max_size=4)

    refiller = KafkaWorker(mode="raw_pages")
    decompressor = RawPageDecompressorWorker(concurrency=decompressConcurrency)
    extractedStorage = ExtractedStorageWorker(concurrency=uploadConcurrency)
    objectDeleter = (
        None if keepRaw else ObjectDeleterWorker(concurrency=deleteConcurrency)
    )
    extractor = PageContentExtractor()
    executor = ThreadPoolExecutor(
        max_workers=extractConcurrency,
        thread_name_prefix="moomle-extract",
    )

    monitoredWorkers = {"decompress": decompressor, "upload": extractedStorage}
    if objectDeleter is not None:
        monitoredWorkers["delete"] = objectDeleter
    resourceMonitor = ResourceMonitor(
        context=context,
        workers=monitoredWorkers,
    )
    extractionMonitor = ExtractionMonitor()
    rawPagesMonitor = RawPagesMonitor(pool=pool)
    seaweedMonitor = SeaweedMonitor()
    kafkaMonitor = KafkaMonitor()

    stats = {"extracted": 0, "uploaded": 0, "markedProcessed": 0}
    externalCache: dict = {}
    startTime = time.perf_counter()

    extractTasks: list[asyncio.Task] = []
    markTask: asyncio.Task | None = None
    reporterTask: asyncio.Task | None = None
    extPollTask: asyncio.Task | None = None

    try:
        if requeueStale:
            async with pool.acquire() as conn:
                status = await conn.execute(_REQUEUE_STALE_SQL, staleQueuedSec)
            requeued = int(status.rsplit(" ", 1)[-1]) if status else 0
            msg = f"Requeued {requeued:,} stale raw_pages rows back to 'stored' (older than {staleQueuedSec:.0f}s)"
            print(msg)
            await logger.log(msg, source="extract")
        else:
            rpSnap = await rawPagesMonitor.snapshot()
            if rpSnap["expiringSoonCount"] > 0:
                warn = (
                    f"WARNING: {rpSnap['expiringSoonCount']:,} raw_pages rows have been 'queued' "
                    f"for up to {rpSnap['oldestQueuedAgeSec'] / 3600:.1f}h "
                    "(re-run with --requeue-stale to move expired rows back to 'stored')"
                )
                print(warn)
                await logger.log(warn, level="WARNING", source="extract")

        targetStr = str(limit) if limit is not None else "inf"
        await logger.log(
            f"Extraction starting (limit={targetStr}, extractConc={extractConcurrency}, "
            f"decompressConc={decompressConcurrency}, uploadConc={uploadConcurrency}, "
            f"deleteConc={0 if keepRaw else deleteConcurrency}, keepRaw={keepRaw})",
            source="extract",
        )

        # Share the pool across the refiller so all Postgres queries use one small pool.
        refiller._pool = pool
        refiller._ownsPool = False

        await resourceMonitor.start()
        await refiller.start(context)
        await decompressor.start(context)
        await extractedStorage.start(context)
        if objectDeleter is not None:
            await objectDeleter.start(context)

        externalCache["rawPages"] = await rawPagesMonitor.snapshot()
        externalCache["seaweed"] = await seaweedMonitor.snapshotBuckets()
        externalCache["kafka"] = await kafkaMonitor.snapshot()

        extractTasks = [
            asyncio.create_task(
                runExtractLoop(
                    decompressor,
                    extractedStorage,
                    extractor,
                    executor,
                    extractionMonitor,
                    stats,
                    stopEvent,
                    limit,
                    logger,
                )
            )
            for _ in range(extractConcurrency)
        ]
        markTask = asyncio.create_task(
            runMarkProcessedLoop(
                extractedStorage,
                pool,
                extractionMonitor,
                stats,
                logger,
                objectDeleter=objectDeleter,
            )
        )
        extPollTask = asyncio.create_task(
            pollExternalMonitors(
                rawPagesMonitor, seaweedMonitor, kafkaMonitor, externalCache
            )
        )
        reporterTask = asyncio.create_task(
            reportProgress(
                resourceMonitor,
                extractionMonitor,
                externalCache,
                stats,
                logger,
                limit,
            )
        )

        while not stopEvent.is_set() and (limit is None or stats["extracted"] < limit):
            await asyncio.sleep(0.1)
    finally:
        signal.signal(signal.SIGINT, prevSigint)
        stopEvent.set()

        for task in (reporterTask, extPollTask):
            if task is not None:
                task.cancel()
        await asyncio.gather(
            *(t for t in (reporterTask, extPollTask) if t is not None),
            return_exceptions=True,
        )

        drainMsg = f"Draining extraction pipeline ({stats['extracted']:,} extracted)..."
        print(drainMsg)
        await decompressor.stop()
        if extractTasks:
            await asyncio.gather(*extractTasks, return_exceptions=True)
        await extractedStorage.flushPending()
        await extractedStorage.stop()
        if markTask is not None:
            markTask.cancel()
            await asyncio.gather(markTask, return_exceptions=True)
        # Drain deletions only after markTask flushes its final shutdown batch.
        if objectDeleter is not None:
            await objectDeleter.stop()
        await refiller.stop()

        finalRes = resourceMonitor.snapshot()
        await resourceMonitor.stop()
        finalExt = extractionMonitor.snapshot()
        finalRp = await rawPagesMonitor.snapshot()
        finalSw = await seaweedMonitor.snapshotBuckets()
        finalKfk = await kafkaMonitor.snapshot()

        await seaweedMonitor.stop()
        await kafkaMonitor.stop()
        await rawPagesMonitor.stop()
        executor.shutdown(wait=True)
        await pool.close()

        elapsed = time.perf_counter() - startTime
        b = finalExt["bytes"]
        q = finalExt["quality"]
        rpCounts = finalRp.get("counts", {})
        rpBreak = ", ".join(f"{k}={v:,}" for k, v in sorted(rpCounts.items()))
        swPages = finalSw.get(config.S3_BUCKET, {})
        swParsed = finalSw.get(config.S3_PARSED_BUCKET, {})
        kfkRaw = (finalKfk.get("topics") or {}).get(config.KAFKA_RAW_PAGES_TOPIC, {})

        deletedSummary = (
            f" | Deleted raw: {objectDeleter.deleted:,} (miss={objectDeleter.notFound:,}, err={objectDeleter.errors:,})"
            if objectDeleter is not None
            else " | Deleted raw: disabled (--keep-raw)"
        )
        summaryLine = (
            f"Extracted: {stats['extracted']:,}/{str(limit) if limit is not None else 'inf'} "
            f"in {elapsed:.2f}s ({stats['extracted'] / elapsed if elapsed > 0 else 0.0:.2f} pages/sec) | "
            f"Uploaded: {stats['uploaded']:,} | Marked processed: {stats['markedProcessed']:,}"
            f"{deletedSummary}"
        )
        bytesLine = (
            f"Bytes:     HTML {_fmtMb(b['htmlCompressed'])} -> {_fmtMb(b['htmlDecompressed'])} "
            f"({b['htmlExpandRatio']:.2f}x) | "
            f"Proto {_fmtMb(b['protoRaw'])} -> {_fmtMb(b['protoCompressed'])} "
            f"({b['protoCompressRatio']:.2f}x) | "
            f"Extract avg={finalExt['stages']['extract']['avgMs']:.1f}ms max={finalExt['stages']['extract']['maxMs']:.1f}ms"
        )
        qualityLine = (
            f"Quality:   avgWords={q['avgWords']:.1f} | avgLinks={q['avgLinks']:.1f} "
            f"(in={q['internalLinks']:,}, ext={q['externalLinks']:,}, nofollow={q['nofollowLinks']:,}) | "
            f"noindex={q['noindex']:,} | empty={q['emptyBody']:,} | thin={q['thinPages']:,} | "
            f"jsonLd={q['jsonLdPages']:,} | errors={finalExt['errors']}"
        )
        resLine = (
            f"Resources: CPU proc={finalRes['cpu']['processPct']:.1f}% (norm={finalRes['cpu']['processNormalizedPct']:.1f}%), "
            f"sys={finalRes['cpu']['systemPct']:.1f}% | RAM rss={finalRes['memory']['rssMb']:.1f}MB | "
            f"Loop lagMax={finalRes['eventLoop']['lagMaxMs']:.1f}ms"
        )
        storageLine = (
            f"Storage:   Kafka raw-pages={kfkRaw.get('messages', 0):,} (lag={kfkRaw.get('lag', 0) or 0:,}) | "
            f"S3 {config.S3_BUCKET}={swPages.get('objectCount', 0):,} ({_fmtMb(swPages.get('sizeBytes', 0))}) | "
            f"S3 {config.S3_PARSED_BUCKET}={swParsed.get('objectCount', 0):,} ({_fmtMb(swParsed.get('sizeBytes', 0))}) | "
            f"Postgres raw_pages={finalRp.get('total', 0):,}"
            + (f" ({rpBreak})" if rpBreak else "")
        )
        for line in (summaryLine, bytesLine, qualityLine, resLine, storageLine):
            print(line)
            await logger.log(line, source="monitor")
        await logger.close()


def main() -> None:
    """Parse CLI options and launch the standalone extraction pipeline."""
    cli = argparse.ArgumentParser(description="Moomle raw-pages extraction pipeline")
    cli.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Stop after extracting this many pages (default: infinite until Ctrl+C)",
    )
    cli.add_argument(
        "--requeue-stale",
        action="store_true",
        help="Move raw_pages rows stuck in 'queued' > 1h back to 'stored' before starting",
    )
    cli.add_argument(
        "--extract-conc",
        type=int,
        default=8,
        help="Concurrent PageContentExtractor tasks/threads (default: 8)",
    )
    cli.add_argument(
        "--decompress-conc",
        type=int,
        default=config.RAW_PAGE_DECOMPRESS_CONCURRENCY,
        help=f"Concurrent SeaweedFS fetch + decompress tasks (default: {config.RAW_PAGE_DECOMPRESS_CONCURRENCY})",
    )
    cli.add_argument(
        "--upload-conc",
        type=int,
        default=config.S3_PARSED_UPLOAD_CONCURRENCY,
        help=f"Concurrent Protobuf compress + S3 upload tasks (default: {config.S3_PARSED_UPLOAD_CONCURRENCY})",
    )
    cli.add_argument(
        "--delete-conc",
        type=int,
        default=config.S3_DELETE_CONCURRENCY,
        help=f"Concurrent raw-page S3 delete tasks (default: {config.S3_DELETE_CONCURRENCY})",
    )
    cli.add_argument(
        "--keep-raw",
        action="store_true",
        help="Keep raw HTML blobs in moomle-pages after marking rows processed",
    )
    args = cli.parse_args()
    if args.limit is not None and args.limit <= 0:
        cli.error("--limit must be a positive integer")
    if (
        args.extract_conc <= 0
        or args.decompress_conc <= 0
        or args.upload_conc <= 0
        or args.delete_conc <= 0
    ):
        cli.error("Concurrency values must be positive integers")

    asyncio.run(
        runExtraction(
            limit=args.limit,
            requeueStale=args.requeue_stale,
            extractConcurrency=args.extract_conc,
            decompressConcurrency=args.decompress_conc,
            uploadConcurrency=args.upload_conc,
            deleteConcurrency=args.delete_conc,
            keepRaw=args.keep_raw,
        )
    )


if __name__ == "__main__":
    main()
