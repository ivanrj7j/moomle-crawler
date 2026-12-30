from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from src.db import (
    COUNT_UNINDEXED_RAW_PAGES_SQL,
    ENSURE_INDEXED_AT_COLUMN_SQL,
    ENSURE_UNINDEXED_INDEX_SQL,
    RESET_INDEXED_AT_SQL,
    SCAN_UNINDEXED_RAW_PAGES_SQL,
    ensureIndexProgressSchema,
)
from src.workers.documentTokenizer import (
    DocumentTokenizerWorker,
    TokenizedDocument,
    urlHashFromBlobKey,
)
from src.workers.parsedPageReader import ParsedPageReaderWorker
from src.workers.postgresStatus import PostgresStatusWorker
from src.workers.segmentWriter import SegmentWriterWorker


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


def _makeDoc(idx: int, contentHash: bytes | None = None) -> TokenizedDocument:
    return TokenizedDocument(
        urlHash=idx.to_bytes(16, "big"),
        contentHash=(
            contentHash if contentHash is not None else (1000 + idx).to_bytes(16, "big")
        ),
        url=f"https://example.com/{idx}",
        title=f"Title {idx}",
        snippet="hello world example snippet",
        lang="en",
        authorityScore=0.1 * idx,
        fields={"body": ["hello", "world", "example", "page", "index"]},
    )


class TestIndexProgressSchema(unittest.IsolatedAsyncioTestCase):
    def test_sqlConstants(self):
        self.assertIn("indexed_at", ENSURE_INDEXED_AT_COLUMN_SQL)
        self.assertIn("idx_raw_pages_unindexed", ENSURE_UNINDEXED_INDEX_SQL)
        self.assertIn("indexed_at = NULL", RESET_INDEXED_AT_SQL)
        self.assertIn("indexed_at IS NULL", COUNT_UNINDEXED_RAW_PAGES_SQL)
        self.assertIn("indexed_at IS NULL", SCAN_UNINDEXED_RAW_PAGES_SQL)

    async def test_ensureIndexProgressSchema_runsIdempotentSql(self):
        conn = MagicMock()
        conn.execute = AsyncMock()
        await ensureIndexProgressSchema(_FakePool(conn))
        self.assertEqual(conn.execute.await_count, 2)


class TestPostgresStatusIndexedMode(unittest.IsolatedAsyncioTestCase):
    async def test_indexedMode_updatesIndexedAt(self):
        conn = MagicMock()
        conn.execute = AsyncMock(return_value="UPDATE 2")
        worker = PostgresStatusWorker(mode="indexed", pool=_FakePool(conn))
        h1 = b"\x01" * 16
        h2 = b"\x02" * 16
        await worker.markIndexed(h1)
        await worker.markIndexed(h2.hex())
        self.assertEqual(worker.inQueue.qsize(), 2)
        worker._buffer = [h1, h2]
        await worker._flush("test")
        sqlUsed = conn.execute.await_args.args[0]
        self.assertIn("indexed_at = now()", sqlUsed)
        self.assertEqual(worker.completed, 2)


class TestParsedPageReaderUnindexed(unittest.IsolatedAsyncioTestCase):
    async def test_feedFromPostgres_onlyUnindexedUsesFilteredSql(self):
        conn = MagicMock()
        conn.fetch = AsyncMock(return_value=[])
        reader = ParsedPageReaderWorker()
        await reader.feedFromPostgres(_FakePool(conn), onlyUnindexed=True)
        sqlUsed = conn.fetch.await_args.args[0]
        self.assertIn("indexed_at IS NULL", sqlUsed)

    async def test_feedFromPostgres_defaultScansAllProcessed(self):
        conn = MagicMock()
        conn.fetch = AsyncMock(return_value=[])
        reader = ParsedPageReaderWorker()
        await reader.feedFromPostgres(_FakePool(conn))
        sqlUsed = conn.fetch.await_args.args[0]
        self.assertNotIn("indexed_at", sqlUsed)


class TestTokenizerSkippedCallback(unittest.IsolatedAsyncioTestCase):
    def test_urlHashFromBlobKey(self):
        h = (b"\xab" * 16).hex()
        self.assertEqual(urlHashFromBlobKey(f"docs/{h}.pb.zst"), b"\xab" * 16)
        self.assertIsNone(urlHashFromBlobKey("invalid-key"))

    async def test_documentTokenizer_callsOnSkippedForFilteredDoc(self):
        skipped: list[bytes] = []

        async def recordSkipped(urlHash: bytes) -> None:
            skipped.append(urlHash)

        worker = DocumentTokenizerWorker(
            processes=1,
            onSkipped=recordSkipped,
        )
        worker._executor = MagicMock()
        digest = b"\xcd" * 16
        key = f"docs/{digest.hex()}.pb.zst"

        async def fakeRunInExecutor(_exec, _fn, batch):
            return [(k, "noindex", None, None) for k, _ in batch]

        loop = asyncio.get_running_loop()
        origRun = loop.run_in_executor
        loop.run_in_executor = fakeRunInExecutor
        try:
            await worker.inQueue.put((key, b"compressed"))
            task = asyncio.create_task(worker._process(0))
            await asyncio.wait_for(worker.inQueue.join(), timeout=1.0)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        finally:
            loop.run_in_executor = origRun

        self.assertEqual(skipped, [digest])
        self.assertEqual(worker.skippedNoindex, 1)


class TestSegmentWriterResumeAndFlushCallback(unittest.IsolatedAsyncioTestCase):
    async def test_resumesSegmentNumberingWithoutOverwriting(self):
        with tempfile.TemporaryDirectory() as tmp:
            segRoot = Path(tmp)
            existing = segRoot / "seg_00004"
            existing.mkdir()
            (existing / "manifest.json").write_text(
                json.dumps({"docCount": 1}), encoding="utf-8"
            )

            writer = SegmentWriterWorker(outputDir=segRoot, segmentDocs=2, resume=True)
            await writer.start()
            try:
                await writer.addDocument(_makeDoc(1))
                await writer.flushPending()
            finally:
                await writer.stop()

            self.assertEqual(writer.writtenSegments, [segRoot / "seg_00005"])
            self.assertTrue((existing / "manifest.json").exists())

    async def test_onSegmentFlushedIncludesIndexedAndDuplicateHashesOnlyAfterFlush(
        self,
    ):
        flushedBatches: list[list[bytes]] = []

        async def onFlushed(hashes: list[bytes]) -> None:
            flushedBatches.append(list(hashes))

        with tempfile.TemporaryDirectory() as tmp:
            writer = SegmentWriterWorker(
                outputDir=tmp,
                segmentDocs=2,
                onSegmentFlushed=onFlushed,
            )
            await writer.start()
            dupContent = b"\xee" * 16
            d1 = _makeDoc(1, contentHash=dupContent)
            d2 = _makeDoc(2, contentHash=dupContent)  # duplicate of d1
            d3 = _makeDoc(3)
            try:
                await writer.addDocument(d1)
                await writer.addDocument(d2)
                await writer.flushPending()
                # Segment not flushed yet (only 1 unique doc), so callback must NOT fire yet.
                self.assertEqual(flushedBatches, [])
                await writer.addDocument(d3)
                await writer.flushPending()
                self.assertEqual(len(flushedBatches), 1)
                self.assertEqual(
                    set(flushedBatches[0]), {d1.urlHash, d2.urlHash, d3.urlHash}
                )
            finally:
                await writer.stop()


if __name__ == "__main__":
    unittest.main()
