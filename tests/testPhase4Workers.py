from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock, MagicMock

from compression import zstd

from src.db import (
    COUNT_PROCESSED_RAW_PAGES_SQL,
    RAW_PAGE_STATUS_COUNTS_SQL,
    SCAN_PROCESSED_RAW_PAGES_SQL,
    attachOrCreatePool,
)
from src.extractor.workerProcess import (
    REQUEUE_STALE_SQL,
    extractPage,
    extractPageBytes,
    initExtractWorker,
)
from src.frontier.mercatorFrontier import MercatorFrontier
from src.models import ExtractedPage, PageMetadata
from src.pagerank.edgeBuilder import EdgeBuilder
from src.storage import decompressExtractedPage, parsedDocKey, rawPageKey
from src.workers.kafka import KafkaWorker
from src.workers.objectStorage import ObjectStorageWorker
from src.workers.parsedPageReader import ParsedPageReaderWorker
from src.workers.requester import RequesterWorker
from src.workers.segmentWriter import SegmentWriterWorker


class _FakeConnCtx:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *_exc):
        return False


class _FakePool:
    def __init__(self, conn=None):
        self._conn = conn
        self.closed = False

    def acquire(self):
        return _FakeConnCtx(self._conn)

    async def close(self):
        self.closed = True


class TestDbAndStorageHelpers(unittest.IsolatedAsyncioTestCase):
    def test_sql_and_keys(self):
        self.assertIn("raw_pages", COUNT_PROCESSED_RAW_PAGES_SQL)
        self.assertIn("ORDER BY url_hash", SCAN_PROCESSED_RAW_PAGES_SQL)
        self.assertIn("GROUP BY status", RAW_PAGE_STATUS_COUNTS_SQL)
        self.assertIn("raw_pages", REQUEUE_STALE_SQL)
        self.assertEqual(rawPageKey("ab12"), "pages/ab12.zst")
        self.assertEqual(parsedDocKey("cd34"), "docs/cd34.pb.zst")

    def test_decompressExtractedPage_roundtrip(self):
        page = ExtractedPage(
            url="https://example.com/",
            metadata=PageMetadata(title="Hello"),
            body="world",
        )
        compressed = zstd.compress(page.SerializeToString())
        decoded = decompressExtractedPage(compressed)
        self.assertEqual(decoded.url, "https://example.com/")
        self.assertEqual(decoded.metadata.title, "Hello")

    async def test_attachOrCreatePool_prefersExisting(self):
        fakePool = _FakePool()
        pool, owns = await attachOrCreatePool(fakePool, "postgresql://unused")
        self.assertIs(pool, fakePool)
        self.assertFalse(owns)


class TestWorkerPublicApis(unittest.IsolatedAsyncioTestCase):
    def test_kafkaWorker_acceptsPoolParam(self):
        fakePool = _FakePool()
        worker = KafkaWorker(pool=fakePool)
        self.assertIs(worker._pool, fakePool)
        self.assertFalse(worker._ownsPool)

    def test_requesterWorker_acceptsMaxQueueSize(self):
        worker = RequesterWorker(concurrency=4, maxQueueSize=7)
        self.assertEqual(worker.inQueue.maxsize, 7)

    async def test_parsedPageReader_feedFromPostgres_respectsStopEvent(self):
        conn = MagicMock()
        conn.fetch = AsyncMock(
            return_value=[{"url_hash": b"\x01" * 16}, {"url_hash": b"\x02" * 16}]
        )
        pool = _FakePool(conn)
        reader = ParsedPageReaderWorker()
        stopEvent = asyncio.Event()
        stopEvent.set()
        enqueued = await reader.feedFromPostgres(pool, stopEvent=stopEvent)
        self.assertEqual(enqueued, 0)
        self.assertTrue(reader.inQueue.empty())

    async def test_objectStorageWorker_metaSavedCountsDedupedRows(self):
        conn = MagicMock()
        conn.execute = AsyncMock(return_value="INSERT 0 1")
        worker = ObjectStorageWorker()
        worker._pool = _FakePool(conn)
        dupKey = b"\x09" * 16
        worker._metaBuffer = [
            (dupKey, "https://example.com/", "pages/09.zst", 10),
            (dupKey, "https://example.com/", "pages/09.zst", 20),
        ]
        await worker._flushMeta("test")
        self.assertEqual(worker.metaSaved, 1)

    def test_publicProperties(self):
        edgeBuilder = EdgeBuilder(outputDir="data/test_edges", flushEdgeThreshold=1234)
        self.assertEqual(edgeBuilder.flushEdgeThreshold, 1234)
        self.assertEqual(edgeBuilder.outputDir.name, "test_edges")

        segWriter = SegmentWriterWorker(
            outputDir="data/test_segs", includePositions=False
        )
        self.assertFalse(segWriter.includePositions)

        frontier = MercatorFrontier(f=3, b=9)
        self.assertEqual(frontier.frontQueueCount, 3)
        self.assertEqual(frontier.backQueueCap, 9)
        self.assertEqual(frontier.frontTotal, 0)
        self.assertEqual(frontier.backTotal, 0)
        self.assertEqual(frontier.hostMapCount, 0)

    def test_extractorWorkerProcess_exports(self):
        self.assertTrue(callable(initExtractWorker))
        self.assertTrue(callable(extractPage))
        self.assertTrue(callable(extractPageBytes))

        initExtractWorker()
        html = (
            b"<html><head><title>Test</title></head><body>"
            + b"hello " * 200
            + b"</body></html>"
        )
        compressedHtml = zstd.compress(html)
        protoCompressed, protoRawLen, rawHtmlLen, elapsedMs, summary = extractPageBytes(
            compressedHtml, "https://example.com/", b"\x01" * 16, 3
        )
        self.assertEqual(rawHtmlLen, len(html))
        self.assertEqual(protoRawLen, len(zstd.decompress(protoCompressed)))
        self.assertGreaterEqual(elapsedMs, 0.0)
        self.assertEqual(len(summary), 8)


if __name__ == "__main__":
    unittest.main()
