from __future__ import annotations

import asyncio
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from src.workers.documentTokenizer import TokenizedDocument
from src.workers.segmentWriter import SegmentWriterWorker


def _makeDoc(idx: int, contentHash: bytes | None = None) -> TokenizedDocument:
    return TokenizedDocument(
        urlHash=idx.to_bytes(16, "big"),
        contentHash=(
            contentHash
            if contentHash is not None
            else (10_000 + idx).to_bytes(16, "big")
        ),
        url=f"https://example.com/{idx}",
        title=f"Title {idx}",
        snippet="hello world example snippet",
        lang="en",
        authorityScore=0.1 * idx,
        fields={"title": ["hello", f"t{idx}"], "body": ["hello", "world", f"doc{idx}"]},
    )


class TestSegmentWriterDoubleBuffer(unittest.IsolatedAsyncioTestCase):
    async def test_overlapsFlushWithNextBufferIngestion(self):
        flushStarted = threading.Event()
        releaseFlush = threading.Event()
        flushedBatches: list[list[bytes]] = []

        async def onFlushed(hashes: list[bytes]) -> None:
            flushedBatches.append(list(hashes))

        def slowWrite(builder, displayByHash, segDirStr):
            segDir = Path(segDirStr)
            if segDir.name == "seg_00000":
                flushStarted.set()
                releaseFlush.wait(timeout=2.0)
            seg = builder.buildSegment(sortByAuthority=True, resetAfter=False)
            ordered = [displayByHash[d.urlHash] for d in seg.docs]
            from src.indexing import writeSegmentFiles

            return writeSegmentFiles(seg, ordered, segDir)

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch(
                "src.workers.segmentWriter._buildAndWriteSegment",
                side_effect=slowWrite,
            ),
        ):
            writer = SegmentWriterWorker(
                outputDir=tmp,
                segmentDocs=2,
                useProcessFlush=False,
                onSegmentFlushed=onFlushed,
            )
            await writer.start()
            try:
                # Trigger segment 0 flush (docs 1, 2).
                await writer.addDocument(_makeDoc(1))
                await writer.addDocument(_makeDoc(2))
                await asyncio.wait_for(writer.inQueue.join(), timeout=2.0)

                # Wait until background flush for segment 0 is blocked inside slowWrite.
                self.assertTrue(flushStarted.wait(timeout=2.0))
                self.assertTrue(writer.isFlushing)

                # Buffer #2 MUST accept doc 3 even while segment 0 is still flushing.
                await writer.addDocument(_makeDoc(3))
                await asyncio.wait_for(writer.inQueue.join(), timeout=2.0)
                self.assertEqual(writer.stats()["bufferedDocs"], 1)
                self.assertEqual(writer.stats()["flushing"], 1)
                self.assertEqual(flushedBatches, [])

                # Release segment 0 flush and wait for completion.
                releaseFlush.set()
                await asyncio.wait_for(writer.flushPending(), timeout=2.0)
                self.assertFalse(writer.isFlushing)
                self.assertEqual(len(flushedBatches), 1)
                self.assertEqual(
                    set(flushedBatches[0]),
                    {_makeDoc(1).urlHash, _makeDoc(2).urlHash},
                )
            finally:
                releaseFlush.set()
                await writer.stop()

            self.assertEqual(len(flushedBatches), 2)
            self.assertEqual(flushedBatches[1], [_makeDoc(3).urlHash])
            self.assertEqual(
                [p.name for p in writer.writtenSegments],
                ["seg_00000", "seg_00001"],
            )

    async def test_backpressuresAtMostTwoBuffersAndPreservesCallbackOrder(self):
        activeFlushes = 0
        maxConcurrentFlushes = 0
        lock = threading.Lock()
        flushedBatches: list[list[bytes]] = []

        async def onFlushed(hashes: list[bytes]) -> None:
            flushedBatches.append(list(hashes))

        def slowWrite(builder, displayByHash, segDirStr):
            nonlocal activeFlushes, maxConcurrentFlushes
            with lock:
                activeFlushes += 1
                maxConcurrentFlushes = max(maxConcurrentFlushes, activeFlushes)
            try:
                time.sleep(0.08)
                seg = builder.buildSegment(sortByAuthority=True, resetAfter=False)
                ordered = [displayByHash[d.urlHash] for d in seg.docs]
                from src.indexing import writeSegmentFiles

                return writeSegmentFiles(seg, ordered, Path(segDirStr))
            finally:
                with lock:
                    activeFlushes -= 1

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch(
                "src.workers.segmentWriter._buildAndWriteSegment",
                side_effect=slowWrite,
            ),
        ):
            writer = SegmentWriterWorker(
                outputDir=tmp,
                segmentDocs=2,
                useProcessFlush=False,
                onSegmentFlushed=onFlushed,
            )
            await writer.start()
            try:
                for i in range(1, 7):
                    await writer.addDocument(_makeDoc(i))
                await asyncio.wait_for(writer.flushPending(), timeout=5.0)
            finally:
                await writer.stop()

            self.assertEqual(maxConcurrentFlushes, 1)
            self.assertEqual(len(flushedBatches), 3)
            self.assertEqual(
                flushedBatches[0], [_makeDoc(1).urlHash, _makeDoc(2).urlHash]
            )
            self.assertEqual(
                flushedBatches[1], [_makeDoc(3).urlHash, _makeDoc(4).urlHash]
            )
            self.assertEqual(
                flushedBatches[2], [_makeDoc(5).urlHash, _makeDoc(6).urlHash]
            )

    async def test_failedBackgroundFlushDoesNotMarkHashesIndexed(self):
        flushedBatches: list[list[bytes]] = []

        async def onFlushed(hashes: list[bytes]) -> None:
            flushedBatches.append(list(hashes))

        def failFirst(builder, displayByHash, segDirStr):
            segDir = Path(segDirStr)
            if segDir.name == "seg_00000":
                raise OSError("simulated disk full")
            seg = builder.buildSegment(sortByAuthority=True, resetAfter=False)
            ordered = [displayByHash[d.urlHash] for d in seg.docs]
            from src.indexing import writeSegmentFiles

            return writeSegmentFiles(seg, ordered, segDir)

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch(
                "src.workers.segmentWriter._buildAndWriteSegment",
                side_effect=failFirst,
            ),
        ):
            writer = SegmentWriterWorker(
                outputDir=tmp,
                segmentDocs=2,
                useProcessFlush=False,
                onSegmentFlushed=onFlushed,
            )
            await writer.start()
            try:
                await writer.addDocument(_makeDoc(1))
                await writer.addDocument(_makeDoc(2))
                await writer.addDocument(_makeDoc(3))
                await writer.addDocument(_makeDoc(4))
                await asyncio.wait_for(writer.flushPending(), timeout=2.0)
            finally:
                await writer.stop()

            self.assertEqual(writer.errors, 1)
            self.assertEqual(len(flushedBatches), 1)
            self.assertEqual(
                flushedBatches[0], [_makeDoc(3).urlHash, _makeDoc(4).urlHash]
            )
            self.assertEqual([p.name for p in writer.writtenSegments], ["seg_00001"])

    async def test_processFlushWritesValidSegmentFiles(self):
        flushedBatches: list[list[bytes]] = []

        async def onFlushed(hashes: list[bytes]) -> None:
            flushedBatches.append(list(hashes))

        with tempfile.TemporaryDirectory() as tmp:
            writer = SegmentWriterWorker(
                outputDir=tmp,
                segmentDocs=2,
                useProcessFlush=True,
                onSegmentFlushed=onFlushed,
            )
            await writer.start()
            try:
                await writer.addDocument(_makeDoc(1))
                await writer.addDocument(_makeDoc(2))
                await writer.addDocument(_makeDoc(3))
                await asyncio.wait_for(writer.flushPending(), timeout=15.0)
            finally:
                await writer.stop()

            self.assertEqual(writer.errors, 0)
            self.assertEqual(len(writer.writtenSegments), 2)
            seg0 = Path(tmp) / "seg_00000"
            manifest = json.loads((seg0 / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["docCount"], 2)
            self.assertTrue((seg0 / "postings.bin").is_file())
            self.assertTrue((seg0 / "positions.bin").is_file())
            self.assertTrue((seg0 / "terms.bin").is_file())
            self.assertEqual(len(flushedBatches), 2)
            self.assertEqual(
                flushedBatches[0], [_makeDoc(1).urlHash, _makeDoc(2).urlHash]
            )
            self.assertEqual(flushedBatches[1], [_makeDoc(3).urlHash])


if __name__ == "__main__":
    unittest.main()
