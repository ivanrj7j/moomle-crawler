from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from src.indexing import (
    DisplayDoc,
    IndexBuilder,
    Reranker,
    SegmentMerger,
    ShardSearcher,
    writeSegmentFiles,
)


def _buildTestShards(rootDir: Path, shardCount: int = 6, docCount: int = 48) -> Path:
    segsDir = rootDir / "segments"
    shardsDir = rootDir / "shards"
    builder = IndexBuilder(blockSize=8, includePositions=True)
    displays: list[DisplayDoc] = []

    vocabPool = [
        ["alpha", "beta", "search", "engine"],
        ["python", "search", "indexing", "alpha"],
        ["climate", "change", "science", "report"],
        ["alpha", "gamma", "delta", "search"],
        ["neural", "vector", "ranking", "beta"],
        ["quick", "brown", "fox", "jumps"],
    ]

    for i in range(docCount):
        urlHash = i.to_bytes(16, "big")
        words = list(vocabPool[i % len(vocabPool)])
        if i % 3 == 0:
            words.extend(["exact", "phrase", "match"])
        if i % 5 == 0:
            words.extend(["rareterm", str(i)])
        # Vary authority sharply so global minLog/maxLog differs from per-shard bounds.
        auth = 1e-6 * ((i + 1) ** 3) if i % 7 != 0 else 0.05 * (i + 1)
        builder.addDocument(
            urlHash=urlHash,
            fields={
                "title": words[:2],
                "url": ["example", f"doc{i}"],
                "body": words + ["common", "term"] * ((i % 4) + 1),
            },
            authorityScore=auth,
            lang="en",
        )
        displays.append(
            DisplayDoc(
                url=f"https://site{i % 9}.example.com/page-{i}",
                title=f"Document {i}: {' '.join(words[:2])}",
                snippet=f"Snippet for document {i} about {' '.join(words)}",
                lang="en",
            )
        )

    seg = builder.buildSegment(sortByAuthority=True, resetAfter=True)
    orderedDisplay = [displays[int.from_bytes(d.urlHash, "big")] for d in seg.docs]
    writeSegmentFiles(seg, orderedDisplay, segsDir / "seg_00000")

    merger = SegmentMerger(
        segmentsDir=segsDir,
        outputDir=shardsDir,
        shardCount=shardCount,
        blockSize=8,
        logFn=lambda _msg: None,
    )
    merger.merge()
    return shardsDir


class TestParallelShardSearcher(unittest.TestCase):
    def test_parallelMatchesSequentialExactParity(self):
        with tempfile.TemporaryDirectory() as tmp:
            shardsDir = _buildTestShards(Path(tmp), shardCount=6, docCount=48)
            queries = [
                ("alpha", ["alpha"]),
                ("exact phrase match", ["exact", "phrase", "match"]),
                ("search engine alpha", ["search", "engine", "alpha"]),
                ("rareterm", ["rareterm"]),
                ("climate change", ["climate", "change"]),
            ]

            with (
                ShardSearcher(shardsDir, parallelWorkers=1) as seq,
                ShardSearcher(shardsDir, parallelWorkers=3) as par,
            ):
                self.assertEqual(par.shardCount, seq.shardCount)
                self.assertEqual(par.totalDocs, seq.totalDocs)
                self.assertEqual(par.shardNames, seq.shardNames)
                self.assertEqual(par.workerCount, 3)

                reranker = Reranker()
                for qText, qTokens in queries:
                    seqHits, seqDf = seq.lookupTerms(qTokens)
                    parHits, parDf = par.lookupTerms(qTokens)
                    self.assertEqual(parDf, seqDf)
                    self.assertEqual(parHits, seqHits)

                    seqIdf = seq.computeGlobalIdf(seqDf)
                    parIdf = par.computeGlobalIdf(parDf)
                    self.assertEqual(parIdf, seqIdf)

                    for topK in (5, 25):
                        seqCands, seqStats = seq.searchCandidates(
                            qTokens,
                            topK=topK,
                            termHitsByShard=seqHits,
                            globalIdf=seqIdf,
                        )
                        parCands, parStats = par.searchCandidates(
                            qTokens,
                            topK=topK,
                            termHitsByShard=parHits,
                            globalIdf=parIdf,
                        )
                        self.assertEqual(len(parCands), len(seqCands))
                        for sc, pc in zip(seqCands, parCands, strict=True):
                            self.assertEqual(pc.shardName, sc.shardName)
                            self.assertEqual(pc.shardIdx, sc.shardIdx)
                            self.assertEqual(pc.docId, sc.docId)
                            self.assertAlmostEqual(pc.bm25, sc.bm25, places=10)
                            self.assertAlmostEqual(pc.prLog, sc.prLog, places=10)
                            self.assertAlmostEqual(
                                pc.finalScore, sc.finalScore, places=10
                            )
                            self.assertEqual(pc.fieldMask, sc.fieldMask)
                            self.assertEqual(pc.fieldHits, sc.fieldHits)
                        self.assertEqual(
                            parStats["postingsTotal"], seqStats["postingsTotal"]
                        )

                    seqDocs = seq.hydrate(seqCands)
                    parDocs = par.hydrate(parCands)
                    self.assertEqual(parDocs, seqDocs)

                    seqPos, _, seqPosBytes = seq.fetchPositionsForCandidates(
                        seqCands, qTokens, termHitsByShard=seqHits
                    )
                    parPos, _, parPosBytes = par.fetchPositionsForCandidates(
                        parCands, qTokens, termHitsByShard=parHits
                    )
                    self.assertEqual(parPos, seqPos)
                    self.assertEqual(parPosBytes, seqPosBytes)

                    seqRes, seqMeta = reranker.rerank(
                        qText, qTokens, seqCands, seqDocs, posData=seqPos, topK=10
                    )
                    parRes, parMeta = reranker.rerank(
                        qText, qTokens, parCands, parDocs, posData=parPos, topK=10
                    )
                    self.assertEqual(parMeta, seqMeta)
                    self.assertEqual(
                        [(r.shardName, r.docId, r.url) for r in parRes],
                        [(r.shardName, r.docId, r.url) for r in seqRes],
                    )

    def test_parallelMoreWorkersThanShardsClampsGracefully(self):
        with tempfile.TemporaryDirectory() as tmp:
            shardsDir = _buildTestShards(Path(tmp), shardCount=2, docCount=20)
            with (
                ShardSearcher(shardsDir, parallelWorkers=1) as seq,
                ShardSearcher(shardsDir, parallelWorkers=8) as par,
            ):
                self.assertEqual(par.workerCount, 2)
                seqCands, _ = seq.searchCandidates(["alpha", "search"], topK=10)
                parCands, _ = par.searchCandidates(["alpha", "search"], topK=10)
                self.assertEqual(
                    [(c.shardName, c.docId) for c in parCands],
                    [(c.shardName, c.docId) for c in seqCands],
                )

    def test_parallelHandlesNoMatchQuery(self):
        with tempfile.TemporaryDirectory() as tmp:
            shardsDir = _buildTestShards(Path(tmp), shardCount=3, docCount=15)
            with ShardSearcher(shardsDir, parallelWorkers=2) as par:
                hits, df = par.lookupTerms(["nonexistentxyz"])
                self.assertEqual(df, {})
                self.assertTrue(all(not h for h in hits))
                cands, stats = par.searchCandidates(
                    ["nonexistentxyz"], termHitsByShard=hits, globalIdf={}
                )
                self.assertEqual(cands, [])
                self.assertEqual(stats["postingsTotal"], 0)
                self.assertEqual(par.hydrate([]), [])
                pos, _, pbytes = par.fetchPositionsForCandidates([], ["a", "b"])
                self.assertEqual(pos, {})
                self.assertEqual(pbytes, 0)

    def test_parallelValidationAndSingleShardStaysInProcess(self):
        with tempfile.TemporaryDirectory() as tmp:
            shardsDir = _buildTestShards(Path(tmp), shardCount=1, docCount=10)
            with self.assertRaises(ValueError):
                ShardSearcher(shardsDir, parallelWorkers=0)
            with ShardSearcher(shardsDir, parallelWorkers=4) as par:
                self.assertEqual(par.workerCount, 1)
                self.assertEqual(par._executors, [])


if __name__ == "__main__":
    unittest.main()
