from __future__ import annotations

import asyncio
import unittest
from unittest.mock import MagicMock

from compression import zstd

import src.config as config
from src.models import ExtractedPage, PageMetadata
from src.workers.documentTokenizer import (
    DocumentTokenizerWorker,
    TokenizedDocument,
    _decodeFilterTokenizeBatch,
    _initTokenizerProcess,
)


def _sampleDoc(idx: int) -> TokenizedDocument:
    return TokenizedDocument(
        urlHash=idx.to_bytes(16, "big"),
        contentHash=(100 + idx).to_bytes(16, "big"),
        url=f"https://example.com/{idx}",
        title=f"Title {idx}",
        snippet="snippet",
        lang="en",
        authorityScore=0.5,
        fields={"body": ["hello", "world"]},
    )


class TestTokenizerBatching(unittest.IsolatedAsyncioTestCase):
    def test_updatedConfigDefaults(self):
        self.assertEqual(config.INDEX_PROCESSES, 8)
        self.assertEqual(config.INDEX_FETCH_CONCURRENCY, 48)
        self.assertEqual(config.INDEX_TOKENIZE_BATCH_SIZE, 16)

    def test_decodeFilterTokenizeBatch_isolatesCorruptItem(self):
        _initTokenizerProcess({}, True, False, 10)
        goodPage = ExtractedPage(
            urlHash=b"\x01" * 16,
            url="https://example.com/good",
            metadata=PageMetadata(title="Good Article", lang="en"),
            body="hello world " * 20,
            wordCount=40,
        )
        goodBlob = zstd.compress(goodPage.SerializeToString())
        badKey = f"docs/{(b'\x02' * 16).hex()}.pb.zst"
        goodKey = f"docs/{(b'\x01' * 16).hex()}.pb.zst"

        results = _decodeFilterTokenizeBatch(
            [(badKey, b"not-zstd"), (goodKey, goodBlob)]
        )
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0][0], badKey)
        self.assertEqual(results[0][1], "error")
        self.assertIsNone(results[0][2])
        self.assertIsNotNone(results[0][3])

        self.assertEqual(results[1][0], goodKey)
        self.assertEqual(results[1][1], "ok")
        self.assertIsInstance(results[1][2], TokenizedDocument)
        self.assertIsNone(results[1][3])

    async def test_workerBatchesQueuedItemsAndHandlesMixedResults(self):
        skipped: list[bytes] = []
        calls: list[list[str]] = []

        async def recordSkipped(digest: bytes) -> None:
            skipped.append(digest)

        worker = DocumentTokenizerWorker(
            processes=1,
            batchSize=4,
            onSkipped=recordSkipped,
        )
        worker._executor = MagicMock()

        hOk = b"\x01" * 16
        hSkip = b"\x02" * 16
        hErr = b"\x03" * 16
        docOk = _sampleDoc(1)

        async def fakeRunInExecutor(_exec, _fn, batch):
            calls.append([k for k, _ in batch])
            return [
                (f"docs/{hOk.hex()}.pb.zst", "ok", docOk, None),
                (f"docs/{hSkip.hex()}.pb.zst", "noindex", None, None),
                (f"docs/{hErr.hex()}.pb.zst", "error", None, "ValueError: bad"),
            ]

        loop = asyncio.get_running_loop()
        origRun = loop.run_in_executor
        loop.run_in_executor = fakeRunInExecutor
        try:
            await worker.enqueueRaw(f"docs/{hOk.hex()}.pb.zst", b"a")
            await worker.enqueueRaw(f"docs/{hSkip.hex()}.pb.zst", b"b")
            await worker.enqueueRaw(f"docs/{hErr.hex()}.pb.zst", b"c")
            task = asyncio.create_task(worker._process(0))
            await asyncio.wait_for(worker.inQueue.join(), timeout=1.0)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        finally:
            loop.run_in_executor = origRun

        # All 3 queued items dispatched in a single executor batch call.
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(calls[0]), 3)
        self.assertEqual(worker.tokenized, 1)
        self.assertEqual(worker.skippedNoindex, 1)
        self.assertEqual(worker.errors, 1)
        self.assertEqual(worker.processed, 2)
        self.assertEqual(skipped, [hSkip])
        self.assertEqual(worker.outQueue.qsize(), 1)


if __name__ == "__main__":
    unittest.main()
