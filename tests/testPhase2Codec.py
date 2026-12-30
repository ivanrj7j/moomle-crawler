from __future__ import annotations

import ast
import math
import unittest
from pathlib import Path

from src.indexing import (
    PostingCursor,
    evalShardBmw,
    extractPositionsForDocs,
    readDocMetaArrays,
)
from src.indexing import codec as indexCodec
from src.indexing.segmentIO import unpackPositionList, unpackPostingBlocks
from src.indexing.segmentMerger import SegmentMerger
from src.workers.documentTokenizer import TokenizedDocument
from src.workers.segmentWriter import SegmentWriterWorker


class TestIndexCodec(unittest.TestCase):
    def test_varint_roundtrip(self):
        values = [0, 1, 127, 128, 255, 16_383, 16_384, 1_000_000, (1 << 31) - 1]
        buf = bytearray()
        for v in values:
            indexCodec.encodeVarint(v, buf)
        raw = bytes(buf)
        decoded = indexCodec.decodeVarints(raw)
        self.assertEqual(decoded, values)
        self.assertEqual(indexCodec.decodeVarintsSlice(raw, 0, len(raw)), values)

    def test_delta_varint_roundtrip(self):
        values = [0, 5, 5, 133, 10_000, 623_452]
        raw = indexCodec.encodeDeltaVarints(values)
        self.assertEqual(indexCodec.decodeDeltaVarints(raw), values)
        self.assertEqual(indexCodec.decodeDeltaVarintsSlice(raw, 0, len(raw)), values)

    def test_bm25_helpers(self):
        idf = indexCodec.bm25Idf(1000, 10)
        self.assertAlmostEqual(
            idf, math.log(1.0 + (1000 - 10 + 0.5) / (10 + 0.5)), places=12
        )
        score = indexCodec.bm25fImpact(idf, 3.5, 120, 100.0, 1.2, 0.75)
        self.assertGreater(score, 0.0)
        self.assertEqual(indexCodec.bm25fImpact(idf, 0.0, 120, 100.0, 1.2, 0.75), 0.0)
        self.assertEqual(indexCodec.bm25fImpact(0.0, 3.5, 120, 100.0, 1.2, 0.75), 0.0)

    def test_pack_posting_blocks_and_positions(self):
        entries = [(2, 1.5, 1), (10, 4.0, 3), (200, 70_000.0, 63)]
        docLengths = {2: 50, 10: 100, 200: 150}
        idf = indexCodec.bm25Idf(500, len(entries))
        packed, blockCount, termMax = indexCodec.packPostingBlocksBytes(
            entries=entries,
            docLengths=docLengths,
            avgDocLength=100.0,
            idf=idf,
            k1=1.2,
            b=0.75,
            blockSize=2,
        )
        self.assertEqual(blockCount, 2)
        self.assertGreater(termMax, 0.0)
        blocks = unpackPostingBlocks(packed, blockCount)
        self.assertEqual([b.docCount for b in blocks], [2, 1])
        self.assertEqual(blocks[0].decodeDocIds(), [2, 10])
        self.assertEqual(blocks[1].decodeDocIds(), [200])
        self.assertEqual(blocks[0].decodeFieldMasks(), [1, 3])
        self.assertEqual(blocks[1].decodeFieldMasks(), [63])

        rawPos0 = indexCodec.encodeDeltaVarints([1, 4, 9])
        rawPos1 = indexCodec.encodeDeltaVarints([0, 15])
        packedPos = indexCodec.packPositionRawBytes([(2, rawPos0), (200, rawPos1)])
        posList = unpackPositionList(packedPos)
        self.assertEqual(posList.decode(), [(2, [1, 4, 9]), (200, [0, 15])])

    def test_public_exports_present(self):
        self.assertTrue(callable(evalShardBmw))
        self.assertTrue(callable(PostingCursor))
        self.assertTrue(callable(extractPositionsForDocs))
        self.assertTrue(callable(readDocMetaArrays))


class TestIndexingHygiene(unittest.TestCase):
    def test_no_cross_module_private_imports_in_indexing(self):
        indexingDir = Path("src/indexing")
        offenders: list[str] = []
        for pyFile in sorted(indexingDir.glob("*.py")):
            tree = ast.parse(pyFile.read_text(encoding="utf-8"), filename=str(pyFile))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.level >= 1:
                    for alias in node.names:
                        if alias.name.startswith("_"):
                            offenders.append(
                                f"{pyFile.name}:{node.lineno}:{alias.name}"
                            )
        self.assertEqual(offenders, [], f"Private cross-module imports: {offenders}")

    def test_consistent_config_import_style(self):
        indexingDir = Path("src/indexing")
        offenders: list[str] = []
        for pyFile in sorted(indexingDir.glob("*.py")):
            tree = ast.parse(pyFile.read_text(encoding="utf-8"), filename=str(pyFile))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module == "src.config":
                    offenders.append(f"{pyFile.name}:{node.lineno}")
        self.assertEqual(
            offenders, [], f"Use `import src.config as config`: {offenders}"
        )


class TestSegmentWriterAndMerger(unittest.TestCase):
    def test_segmentWriter_boundsSeenContentHashes(self):
        writer = SegmentWriterWorker(
            outputDir="data/tmp_unused_test_segs",
            segmentDocs=100,
            maxSeenHashes=3,
        )
        for i in range(5):
            doc = TokenizedDocument(
                urlHash=i.to_bytes(16, "big"),
                contentHash=(100 + i).to_bytes(16, "big"),
                url=f"https://example.com/{i}",
                title=f"Title {i}",
                snippet="hello world",
                lang="en",
                authorityScore=0.1,
                fields={"body": ["hello", "world", "test"]},
            )
            writer._addAndMaybeFlushSync(doc)
        self.assertLessEqual(len(writer._seenContentHashes), 3)

    def test_segmentMerger_acceptsLogFn(self):
        messages: list[str] = []
        merger = SegmentMerger(
            segmentsDir="nonexistent_segs",
            outputDir="nonexistent_out",
            logFn=messages.append,
        )
        merger._logFn("hello")
        self.assertEqual(messages, ["hello"])


if __name__ == "__main__":
    unittest.main()
