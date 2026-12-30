from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from src.db import (
    COUNT_UNRANKED_RAW_PAGES_SQL,
    ENSURE_PAGERANK_AT_COLUMN_SQL,
    ENSURE_UNRANKED_INDEX_SQL,
    RESET_PAGERANK_AT_SQL,
    SCAN_UNRANKED_RAW_PAGES_SQL,
    ensurePageRankProgressSchema,
)
from src.models import ExtractedPage, OutboundLink, PageMetadata
from src.pagerank.edgeBuilder import EdgeBuilder
from src.workers.edgeWriter import EdgeWriterWorker
from src.workers.parsedPageReader import ParsedPageReaderWorker
from src.workers.postgresStatus import PostgresStatusWorker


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

    def acquire(self):
        return _FakeConnCtx(self._conn)


def _makePage(idx: int, dst: str = "https://other.org/x") -> ExtractedPage:
    return ExtractedPage(
        urlHash=idx.to_bytes(16, "big"),
        url=f"https://example{idx}.com/page",
        metadata=PageMetadata(title=f"Page {idx}"),
        outboundLinks=[OutboundLink(url=dst, isInternal=False)],
    )


class TestPageRankProgressSchema(unittest.IsolatedAsyncioTestCase):
    def test_sqlConstants(self):
        self.assertIn("pagerank_at", ENSURE_PAGERANK_AT_COLUMN_SQL)
        self.assertIn("idx_raw_pages_unranked", ENSURE_UNRANKED_INDEX_SQL)
        self.assertIn("pagerank_at = NULL", RESET_PAGERANK_AT_SQL)
        self.assertIn("pagerank_at IS NULL", COUNT_UNRANKED_RAW_PAGES_SQL)
        self.assertIn("pagerank_at IS NULL", SCAN_UNRANKED_RAW_PAGES_SQL)

    async def test_ensurePageRankProgressSchema_runsIdempotentSql(self):
        conn = MagicMock()
        conn.execute = AsyncMock()
        await ensurePageRankProgressSchema(_FakePool(conn))
        self.assertEqual(conn.execute.await_count, 2)


class TestPageRankStatusAndReader(unittest.IsolatedAsyncioTestCase):
    async def test_pagerankMode_updatesPagerankAt(self):
        conn = MagicMock()
        conn.execute = AsyncMock(return_value="UPDATE 2")
        worker = PostgresStatusWorker(mode="pagerank", pool=_FakePool(conn))
        h1 = b"\x11" * 16
        h2 = b"\x22" * 16
        await worker.markPageRankedBatch([h1, h2])
        self.assertEqual(worker.inQueue.qsize(), 2)
        worker._buffer = [h1, h2]
        await worker._flush("test")
        sqlUsed = conn.execute.await_args.args[0]
        self.assertIn("pagerank_at = now()", sqlUsed)
        self.assertEqual(worker.completed, 2)

    async def test_feedFromPostgres_onlyUnrankedUsesFilteredSql(self):
        conn = MagicMock()
        conn.fetch = AsyncMock(return_value=[])
        reader = ParsedPageReaderWorker()
        await reader.feedFromPostgres(_FakePool(conn), onlyUnranked=True)
        sqlUsed = conn.fetch.await_args.args[0]
        self.assertIn("pagerank_at IS NULL", sqlUsed)


class TestEdgeBuilderAndWriterResume(unittest.IsolatedAsyncioTestCase):
    def test_edgeBuilder_resumesShardNumberingWithoutOverwriting(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            existing = root / "edges_00003.parquet"
            existing.write_bytes(b"existing-shard")

            eb = EdgeBuilder(outputDir=root, flushEdgeThreshold=10, resume=True)
            eb.addPage(_makePage(1))
            shardPath = eb.flush()
            self.assertEqual(shardPath, root / "edges_00004.parquet")
            self.assertEqual(existing.read_bytes(), b"existing-shard")

    async def test_edgeWriter_callsOnShardFlushedOnlyAfterFlush(self):
        flushed: list[list[bytes]] = []

        async def onFlushed(hashes: list[bytes]) -> None:
            flushed.append(list(hashes))

        with tempfile.TemporaryDirectory() as tmp:
            writer = EdgeWriterWorker(
                outputDir=tmp,
                flushEdgeThreshold=2,
                onShardFlushed=onFlushed,
            )
            await writer.start()
            p1 = _makePage(1, "https://target1.org/a")
            p2 = _makePage(2, "https://target2.org/b")
            p3 = _makePage(3, "https://target3.org/c")
            try:
                await writer.addPage(p1)
                await writer.flushPending()
                # Below threshold (1 edge < 2), shard not flushed yet.
                self.assertEqual(flushed, [])
                await writer.addPage(p2)
                await writer.flushPending()
                self.assertEqual(len(flushed), 1)
                self.assertEqual(set(flushed[0]), {p1.urlHash, p2.urlHash})
                await writer.addPage(p3)
                await writer.flushPending()
            finally:
                await writer.stop()

            # Final p3 flushed on stop().
            self.assertEqual(len(flushed), 2)
            self.assertEqual(flushed[1], [p3.urlHash])


if __name__ == "__main__":
    unittest.main()
