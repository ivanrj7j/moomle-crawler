from __future__ import annotations

import asyncio
import json
import signal
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import index as indexScript
import pagerank as pagerankScript
from src.extractor import workerProcess
from src.frontier.urlFrontier import URLFrontier
from src.indexing.shardSearcher import ShardSearcher
from src.indexing.termIndex import TermIndex
from src.urlUtils import groupHost
from src.workers.documentTokenizer import DocumentTokenizerWorker
from src.workers.kafka import KafkaWorker
from src.workers.objectStorage import ObjectStorageWorker
from src.workers.postgres import PostgresURLWorker
from src.workers.postgresStatus import PostgresStatusWorker
from src.workers.rawPageDecompressor import RawPageDecompressorWorker


class _FakeConnCtx:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *_exc):
        return False


class _FakePool:
    def __init__(self, conn):
        self._conn = conn
        self.closed = False

    def acquire(self):
        return _FakeConnCtx(self._conn)

    async def close(self):
        self.closed = True


class _TrackableFile:
    def __init__(self, realFile):
        self._real = realFile
        self.closed = False

    def fileno(self):
        return self._real.fileno()

    def close(self):
        self.closed = True
        self._real.close()

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False

    def __getattr__(self, name):
        return getattr(self._real, name)


def _writeMinimalShard(shardDir: Path, *, includeBlockSize: bool = True) -> None:
    shardDir.mkdir(parents=True, exist_ok=True)
    manifest: dict[str, object] = {
        "docCount": 0,
        "termCount": 0,
        "avgdl": 1.0,
    }
    if includeBlockSize:
        manifest["docStoreBlockSize"] = 32
    (shardDir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (shardDir / "docstore.idx").write_bytes(b"")
    (shardDir / "docmeta.bin").write_bytes(b"")
    (shardDir / "postings.bin").write_bytes(b"")
    (shardDir / "positions.bin").write_bytes(b"")
    (shardDir / "docstore.bin").write_bytes(b"")
    (shardDir / "terms.bin").write_bytes(b"")


class TestUrlAndHostParsing(unittest.TestCase):
    def test_parseKeyAndNetloc_querySlashWithoutPath(self):
        frontier = URLFrontier(MagicMock())
        key, host = frontier._parseKeyAndNetloc("https://example.com?next=/foo")
        self.assertEqual(host, "example.com")
        self.assertEqual(key, "example.com?next=/foo")

    def test_parseKeyAndNetloc_stripsFragment(self):
        frontier = URLFrontier(MagicMock())
        keyPlain, _ = frontier._parseKeyAndNetloc("https://example.com/page?a=1")
        keyFrag, _ = frontier._parseKeyAndNetloc(
            "https://example.com/page?a=1#section-2"
        )
        self.assertEqual(keyFrag, keyPlain)

        keyAuthFrag, _ = frontier._parseKeyAndNetloc("https://example.com#top")
        self.assertEqual(keyAuthFrag, "example.com")

    def test_groupHost_preservesIpv6(self):
        self.assertEqual(groupHost("[::1]:8080"), "::1")
        self.assertEqual(groupHost("::1"), "::1")
        self.assertEqual(groupHost("2001:db8::1"), "2001:db8::1")
        self.assertEqual(groupHost("127.0.0.1:8000"), "127.0.0.1")
        self.assertEqual(groupHost("sub.example.co.uk:443"), "example.co.uk")


class TestExtractSigint(unittest.TestCase):
    def test_initExtractWorker_ignoresSigint(self):
        prev = signal.getsignal(signal.SIGINT)
        prevExtractor = workerProcess._PROCESS_EXTRACTOR
        try:
            signal.signal(signal.SIGINT, signal.default_int_handler)
            workerProcess.initExtractWorker()
            self.assertIs(signal.getsignal(signal.SIGINT), signal.SIG_IGN)
        finally:
            signal.signal(signal.SIGINT, prev)
            workerProcess._PROCESS_EXTRACTOR = prevExtractor


class TestAsyncLifecycleBugs(unittest.IsolatedAsyncioTestCase):
    async def test_indexRelayRawPages_taskDoneAfterEnqueue(self):
        reader = MagicMock()
        reader.outQueue = asyncio.Queue()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def blockedEnqueue(_key, _compressed):
            entered.set()
            await release.wait()

        tokenizer = MagicMock()
        tokenizer.enqueueRaw = AsyncMock(side_effect=blockedEnqueue)
        stopEvent = asyncio.Event()

        await reader.outQueue.put(("docs/a.pb.zst", b"data"))
        task = asyncio.create_task(
            indexScript._relayRawPages(reader, tokenizer, stopEvent)
        )
        try:
            await asyncio.wait_for(entered.wait(), timeout=1.0)
            self.assertEqual(reader.outQueue._unfinished_tasks, 1)
            release.set()
            await asyncio.wait_for(reader.outQueue.join(), timeout=1.0)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_indexRelayTokenized_taskDoneAfterEnqueue(self):
        tokenizer = MagicMock()
        tokenizer.outQueue = asyncio.Queue()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def blockedAdd(_doc):
            entered.set()
            await release.wait()

        writer = MagicMock()
        writer.addDocument = AsyncMock(side_effect=blockedAdd)
        stopEvent = asyncio.Event()

        await tokenizer.outQueue.put(object())
        task = asyncio.create_task(
            indexScript._relayTokenized(tokenizer, writer, stopEvent)
        )
        try:
            await asyncio.wait_for(entered.wait(), timeout=1.0)
            self.assertEqual(tokenizer.outQueue._unfinished_tasks, 1)
            release.set()
            await asyncio.wait_for(tokenizer.outQueue.join(), timeout=1.0)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_pagerankRelayPages_taskDoneAfterEnqueue(self):
        reader = MagicMock()
        reader.outQueue = asyncio.Queue()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def blockedAdd(_page):
            entered.set()
            await release.wait()

        writer = MagicMock()
        writer.addPage = AsyncMock(side_effect=blockedAdd)

        await reader.outQueue.put(object())
        task = asyncio.create_task(pagerankScript._relayPages(reader, writer))
        try:
            await asyncio.wait_for(entered.wait(), timeout=1.0)
            self.assertEqual(reader.outQueue._unfinished_tasks, 1)
            release.set()
            await asyncio.wait_for(reader.outQueue.join(), timeout=1.0)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_documentTokenizer_forceStop_doesNotWaitOnInQueueJoin(self):
        worker = DocumentTokenizerWorker(concurrency=1, processes=1)
        fakeExecutor = MagicMock()
        worker._executor = fakeExecutor
        await worker.inQueue.put(("docs/stuck.pb.zst", b"x"))

        # Without force=True fix, super().stop() hangs forever awaiting inQueue.join().
        await asyncio.wait_for(worker.stop(force=True), timeout=1.0)
        fakeExecutor.shutdown.assert_called_once_with(wait=False, cancel_futures=True)
        self.assertIsNone(worker._executor)

    async def test_postgresURLWorker_rebufferOnError(self):
        conn = MagicMock()
        conn.execute = AsyncMock(side_effect=RuntimeError("db down"))
        worker = PostgresURLWorker()
        worker._pool = _FakePool(conn)
        row = (b"\x01" * 16, "https://example.com/", "example.com", 0)
        worker._buffer = [row]

        await worker._flush("test")
        self.assertEqual(worker._buffer, [row])
        self.assertEqual(worker.workerStats[0].errors, 1)

    async def test_postgresStatusWorker_rebufferOnError(self):
        conn = MagicMock()
        conn.execute = AsyncMock(side_effect=RuntimeError("db down"))
        worker = PostgresStatusWorker()
        worker._pool = _FakePool(conn)
        key = b"\x02" * 16
        worker._buffer = [key]

        await worker._flush("test")
        self.assertEqual(worker._buffer, [key])
        self.assertEqual(worker.workerStats[0].errors, 1)

    async def test_objectStorageWorker_rebufferMetaOnError(self):
        conn = MagicMock()
        conn.execute = AsyncMock(side_effect=RuntimeError("db down"))
        worker = ObjectStorageWorker()
        worker._pool = _FakePool(conn)
        row = (b"\x03" * 16, "https://example.com/", "pages/03.zst", 42)
        worker._metaBuffer = [row]

        await worker._flushMeta("test")
        self.assertEqual(worker._metaBuffer, [row])

    async def test_kafkaWorker_partialStartCleansUp(self):
        fakeProducer = AsyncMock()
        fakeAdmin = AsyncMock()
        fakeAdmin.start = AsyncMock(side_effect=RuntimeError("admin failed"))
        fakePool = _FakePool(MagicMock())

        worker = KafkaWorker()
        with (
            patch(
                "src.workers.kafka.asyncpg.create_pool",
                new=AsyncMock(return_value=fakePool),
            ),
            patch("src.workers.kafka.AIOKafkaProducer", return_value=fakeProducer),
            patch("src.workers.kafka.AIOKafkaAdminClient", return_value=fakeAdmin),
        ):
            with self.assertRaises(RuntimeError):
                await worker.start()

        fakeProducer.stop.assert_awaited_once()
        self.assertTrue(fakePool.closed)
        self.assertIsNone(worker._producer)
        self.assertIsNone(worker._admin)
        self.assertIsNone(worker._pool)

    async def test_rawPageDecompressor_partialStartShutsDownExecutor(self):
        fakeConsumer = AsyncMock()
        fakeConsumer.start = AsyncMock(side_effect=RuntimeError("kafka down"))
        fakeExecutor = MagicMock()

        worker = RawPageDecompressorWorker(rawOnly=False)
        with (
            patch(
                "src.workers.rawPageDecompressor.buildS3Store", return_value=object()
            ),
            patch(
                "src.workers.rawPageDecompressor.ThreadPoolExecutor",
                return_value=fakeExecutor,
            ),
            patch(
                "src.workers.rawPageDecompressor.AIOKafkaConsumer",
                return_value=fakeConsumer,
            ),
        ):
            with self.assertRaises(RuntimeError):
                await worker.start()

        fakeExecutor.shutdown.assert_called_once_with(wait=False, cancel_futures=True)
        self.assertIsNone(worker._executor)
        self.assertIsNone(worker._consumer)

    async def test_rawPageDecompressor_emitsRawBytes(self):
        import compression.zstd as zstd

        rawHtml = b"<html><body>hello world</body></html>"
        compressed = zstd.compress(rawHtml)

        fakeResult = MagicMock()
        fakeResult.bytes_async = AsyncMock(return_value=compressed)

        worker = RawPageDecompressorWorker(concurrency=1, rawOnly=False)
        worker._store = object()
        worker._executor = None

        await worker.inQueue.put(
            {
                "url_hash": "aa",
                "url": "https://example.com/",
                "blob_key": "pages/aa.zst",
            }
        )
        with patch(
            "src.workers.rawPageDecompressor.obs.get_async",
            new=AsyncMock(return_value=fakeResult),
        ):
            task = asyncio.create_task(worker._process(0))
            item = await asyncio.wait_for(worker.outQueue.get(), timeout=2.0)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        self.assertEqual(item["raw_bytes"], len(rawHtml))

    async def test_pagerank_preservesEdgesOnDbError(self):
        with tempfile.TemporaryDirectory() as tmp:
            edgesDir = Path(tmp) / "edges"
            edgesDir.mkdir()
            sentinel = edgesDir / "part-000.parquet"
            sentinel.write_bytes(b"keep-me")

            conn = MagicMock()
            conn.execute = AsyncMock()
            conn.fetchval = AsyncMock(side_effect=RuntimeError("db error"))
            fakePool = _FakePool(conn)

            with patch(
                "pagerank.asyncpg.create_pool", new=AsyncMock(return_value=fakePool)
            ):
                with self.assertRaises(RuntimeError):
                    await pagerankScript.runPageRank(
                        edgesDir=str(edgesDir),
                        ranksPath=str(Path(tmp) / "ranks.parquet"),
                        skipBuild=False,
                        syncDb=False,
                        reset=True,
                    )

            self.assertTrue(sentinel.exists())


class TestIndexResourceCleanup(unittest.TestCase):
    def test_termIndex_closesFileOnMmapFailure(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            # Header: magic=MTIX, version=1, stride=32, anchorCount=0
            (d / "terms.idx").write_bytes(
                b"MTIX\x01\x00\x00\x00\x20\x00\x00\x00\x00\x00\x00\x00"
            )
            termsPath = d / "terms.bin"
            termsPath.write_bytes(b"abc")

            tracked: list[_TrackableFile] = []
            origOpen = Path.open

            def fakeOpen(selfPath, *args, **kwargs):
                fh = origOpen(selfPath, *args, **kwargs)
                if selfPath == termsPath:
                    tf = _TrackableFile(fh)
                    tracked.append(tf)
                    return tf
                return fh

            with (
                patch.object(Path, "open", new=fakeOpen),
                patch(
                    "src.indexing.termIndex.mmap.mmap",
                    side_effect=OSError("mmap failed"),
                ),
            ):
                with self.assertRaises(OSError):
                    TermIndex(d)

            self.assertEqual(len(tracked), 1)
            self.assertTrue(tracked[0].closed)

    def test_shardSearcher_closesHandlesOnPartialInitFailure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            s0 = root / "shard_0"
            s1 = root / "shard_1"
            _writeMinimalShard(s0)
            _writeMinimalShard(s1)

            tracked: list[_TrackableFile] = []
            origOpen = Path.open

            def fakeOpen(selfPath, *args, **kwargs):
                if selfPath == s1 / "postings.bin":
                    raise OSError("boom on shard 1")
                fh = origOpen(selfPath, *args, **kwargs)
                if selfPath.suffix == ".bin" and selfPath.parent == s0:
                    tf = _TrackableFile(fh)
                    tracked.append(tf)
                    return tf
                return fh

            with patch.object(Path, "open", new=fakeOpen):
                with self.assertRaises(OSError):
                    ShardSearcher(root)

            self.assertGreaterEqual(len(tracked), 1)
            self.assertTrue(all(tf.closed for tf in tracked))

    def test_shardSearcher_missingDocStoreBlockSizeRaises(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _writeMinimalShard(root / "shard_0", includeBlockSize=False)
            with self.assertRaises(ValueError):
                ShardSearcher(root)


if __name__ == "__main__":
    unittest.main()
