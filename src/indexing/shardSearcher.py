from __future__ import annotations

import json
import math
import mmap
import multiprocessing as mp
import signal
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path

from compression import zstd

import src.config as config

from .bmwSearch import evalShardBmw
from .codec import (
    DOCSTORE_IDX_STRUCT,
    TERM_FIXED_STRUCT,
    TERM_LEN_STRUCT,
    bm25Idf,
)
from .indexBuilder import DEFAULT_FIELD_BITS
from .postingCursor import PostingCursor, extractPositionsForDocs, readDocMetaArrays
from .segmentIO import DisplayDoc, TermBinEntry, readSegmentManifest
from .termIndex import TERM_INDEX_FILENAME, TermIndex

_TERM_LEN_UNPACK = TERM_LEN_STRUCT.unpack_from
_TERM_FIXED_SIZE = TERM_FIXED_STRUCT.size
_TERM_FIXED_UNPACK = TERM_FIXED_STRUCT.unpack_from
_DOCSTORE_IDX_SIZE = DOCSTORE_IDX_STRUCT.size
_DOCSTORE_IDX_UNPACK = DOCSTORE_IDX_STRUCT.unpack_from

_BIT_LABELS: list[tuple[int, str]] = [
    (DEFAULT_FIELD_BITS["title"], "T"),
    (DEFAULT_FIELD_BITS["h1"], "H1"),
    (DEFAULT_FIELD_BITS["url"], "U"),
    (DEFAULT_FIELD_BITS["h2h3"], "H2"),
    (DEFAULT_FIELD_BITS["description"], "D"),
    (DEFAULT_FIELD_BITS["body"], "B"),
]


def formatFieldMask(mask: int) -> str:
    """Format a posting field bitmask into a compact label string (e.g. 'T+H1+B')."""
    return "+".join(lbl for bit, lbl in _BIT_LABELS if mask & bit)


@dataclass(slots=True)
class SearchCandidate:
    """Compact candidate scored during Phase 2 Block-Max WAND retrieval."""

    shardName: str
    shardIdx: int
    docId: int
    bm25: float
    prLog: float
    prBoost: float
    finalScore: float
    fieldHits: int
    fieldMask: int
    authorityScore: float


def _emptySearchStats() -> dict:
    return {
        "readMs": 0.0,
        "bmwMs": 0.0,
        "coreMs": 0.0,
        "totalBlocks": 0,
        "blocksDecoded": 0,
        "postingsTotal": 0,
        "postingsDecoded": 0,
        "docsScored": 0,
        "docsEvaluated": 0,
        "shallowSkips": 0,
        "postBytesKB": 0.0,
    }


def _scanTermsBinFast(
    shardDir: Path, targetBytes: set[bytes], maxTermBytes: bytes
) -> dict[str, TermBinEntry]:
    """Single-pass scan of terms.bin using raw byte comparisons and unpack_from."""
    data = (shardDir / "terms.bin").read_bytes()
    size = len(data)
    remaining = len(targetBytes)
    found: dict[str, TermBinEntry] = {}
    pos = 0

    while pos < size:
        (termLen,) = _TERM_LEN_UNPACK(data, pos)
        pos += 2
        termRaw = data[pos : pos + termLen]
        pos += termLen

        if termRaw in targetBytes:
            vals = _TERM_FIXED_UNPACK(data, pos)
            termStr = termRaw.decode("utf-8")
            found[termStr] = TermBinEntry(termStr, *vals)
            remaining -= 1
            if remaining == 0:
                break
        elif termRaw > maxTermBytes:
            break
        pos += _TERM_FIXED_SIZE

    return found


# Per-process persistent shard searcher owned by each dedicated scatter-gather worker.
_WORKER_SEARCHER: ShardSearcher | None = None


def _initShardWorker(shardDirStrs: list[str], globalShardIndices: list[int]) -> None:
    """Open assigned shards once inside a dedicated worker process (ignores SIGINT)."""
    global _WORKER_SEARCHER
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _WORKER_SEARCHER = ShardSearcher._fromLocalShards(
        [Path(p) for p in shardDirStrs],
        globalShardIndices,
    )


def _workerGetMeta() -> tuple[float, float]:
    assert _WORKER_SEARCHER is not None
    return _WORKER_SEARCHER._minLog, _WORKER_SEARCHER._maxLog


def _workerSetPrBounds(minLog: float, maxLog: float) -> None:
    assert _WORKER_SEARCHER is not None
    _WORKER_SEARCHER._setPrBounds(minLog, maxLog)


def _workerLookupTerms(
    uniqTerms: list[str],
) -> list[tuple[int, dict[str, TermBinEntry]]]:
    assert _WORKER_SEARCHER is not None
    ws = _WORKER_SEARCHER
    hitsByLocal, _ = ws._lookupTermsLocal(uniqTerms)
    return [
        (gIdx, found)
        for gIdx, found in zip(ws._globalShardIndices, hitsByLocal, strict=True)
    ]


def _workerSearchCandidates(
    uniqueTerms: list[str],
    topK: int,
    prAlpha: float,
    hitsByGlobalIdx: dict[int, dict[str, TermBinEntry]],
    globalIdf: dict[str, float],
) -> tuple[list[SearchCandidate], dict]:
    assert _WORKER_SEARCHER is not None
    ws = _WORKER_SEARCHER
    hitsByLocal = [hitsByGlobalIdx.get(gIdx, {}) for gIdx in ws._globalShardIndices]
    return ws._searchCandidatesLocal(
        uniqueTerms,
        topK=topK,
        prAlpha=prAlpha,
        termHitsByShard=hitsByLocal,
        globalIdf=globalIdf,
    )


def _workerFetchPositions(
    targetsByGlobalIdx: dict[int, dict[str, set[int]]],
    entriesByGlobalIdx: dict[int, dict[str, TermBinEntry]],
) -> tuple[dict[tuple[str, int], dict[str, list[int]]], int]:
    assert _WORKER_SEARCHER is not None
    return _WORKER_SEARCHER._fetchPositionsLocal(targetsByGlobalIdx, entriesByGlobalIdx)


def _workerHydrate(reqs: list[tuple[int, int, int]]) -> list[tuple[int, DisplayDoc]]:
    assert _WORKER_SEARCHER is not None
    return _WORKER_SEARCHER._hydrateIndexedLocal(reqs)


def _workerClose() -> None:
    global _WORKER_SEARCHER
    if _WORKER_SEARCHER is not None:
        _WORKER_SEARCHER.close()
        _WORKER_SEARCHER = None


class ShardSearcher:
    """Read-only searcher across authority-sorted horizontal shards using exact Block-Max WAND.

    When `parallelWorkers > 1` and more than one shard is present, spawns dedicated
    persistent worker processes (one per shard group) for true GIL-free scatter-gather
    across term lookup, BMW scoring, positions extraction, and mmap hydration.
    """

    def __init__(
        self,
        shardsRoot: str | Path = config.INDEX_SHARDS_DIR,
        parallelWorkers: int = 1,
    ):
        if parallelWorkers <= 0:
            raise ValueError("parallelWorkers must be positive")

        self._shardsRoot = Path(shardsRoot)
        shardDirs = sorted(
            p
            for p in self._shardsRoot.iterdir()
            if p.is_dir()
            and p.name.startswith("shard_")
            and (p / "manifest.json").is_file()
        )
        if not shardDirs:
            raise FileNotFoundError(
                f"No shard directories found under {self._shardsRoot}"
            )

        self._initEmptyState()
        self._shardDirs = shardDirs
        self._shardNames = [d.name for d in shardDirs]
        self._manifests = [readSegmentManifest(d) for d in shardDirs]
        self._totalDocs = sum(int(m["docCount"]) for m in self._manifests)
        self._blockSizes = self._extractBlockSizes(shardDirs, self._manifests)

        if parallelWorkers > 1 and len(shardDirs) > 1:
            self._initParallelWorkers(shardDirs, parallelWorkers)
        else:
            self._workerCount = 1
            self._globalShardIndices = list(range(len(shardDirs)))
            self._globalToLocal = {i: i for i in self._globalShardIndices}
            self._openLocalHandles(shardDirs)

    @classmethod
    def _fromLocalShards(
        cls, shardDirs: list[Path], globalShardIndices: list[int]
    ) -> ShardSearcher:
        """Internal constructor used by worker processes for their assigned shard slice."""
        inst = cls.__new__(cls)
        inst._initEmptyState()
        inst._shardsRoot = shardDirs[0].parent
        inst._shardDirs = shardDirs
        inst._shardNames = [d.name for d in shardDirs]
        inst._manifests = [readSegmentManifest(d) for d in shardDirs]
        inst._totalDocs = sum(int(m["docCount"]) for m in inst._manifests)
        inst._blockSizes = cls._extractBlockSizes(shardDirs, inst._manifests)
        inst._workerCount = 1
        inst._globalShardIndices = list(globalShardIndices)
        inst._globalToLocal = {
            gIdx: lIdx for lIdx, gIdx in enumerate(globalShardIndices)
        }
        inst._openLocalHandles(shardDirs)
        return inst

    def _initEmptyState(self) -> None:
        self._postFiles: list[object] = []
        self._posFiles: list[object | None] = []
        self._docStoreFiles: list[object] = []
        self._docStoreMmaps: list[mmap.mmap | None] = []
        self._termIndices: list[TermIndex | None] = []
        self._idxData: list[bytes] = []
        self._auths: list[list[float]] = []
        self._lens: list[list[int]] = []
        self._prLogs: list[list[float]] = []
        self._minLog = float("inf")
        self._maxLog = float("-inf")
        self._executors: list[ProcessPoolExecutor] = []
        self._shardToWorker: list[int] = []
        self._workerShardIndices: list[list[int]] = []
        self._workerCount = 1
        self._globalShardIndices: list[int] = []
        self._globalToLocal: dict[int, int] = {}

    @staticmethod
    def _extractBlockSizes(shardDirs: list[Path], manifests: list[dict]) -> list[int]:
        blockSizes: list[int] = []
        for d, m in zip(shardDirs, manifests, strict=True):
            if "docStoreBlockSize" not in m:
                raise ValueError(
                    f"Missing 'docStoreBlockSize' in manifest for shard '{d}'"
                )
            blockSizes.append(int(m["docStoreBlockSize"]))
        return blockSizes

    def _openLocalHandles(self, shardDirs: list[Path]) -> None:
        self._idxData = [(d / "docstore.idx").read_bytes() for d in shardDirs]

        minLog, maxLog = float("inf"), float("-inf")
        for sDir in shardDirs:
            auths, lens = readDocMetaArrays(sDir)
            self._auths.append(auths)
            self._lens.append(lens)
            for a in auths:
                lv = math.log10(a + 1e-12)
                if lv < minLog:
                    minLog = lv
                if lv > maxLog:
                    maxLog = lv

        self._setPrBounds(minLog, maxLog)

        try:
            for d in shardDirs:
                self._postFiles.append((d / "postings.bin").open("rb"))
                posPath = d / "positions.bin"
                self._posFiles.append(posPath.open("rb") if posPath.is_file() else None)
                dsFile = (d / "docstore.bin").open("rb")
                self._docStoreFiles.append(dsFile)
                self._docStoreMmaps.append(
                    mmap.mmap(dsFile.fileno(), 0, access=mmap.ACCESS_READ)
                    if (d / "docstore.bin").stat().st_size > 0
                    else None
                )
                idxPath = d / TERM_INDEX_FILENAME
                self._termIndices.append(TermIndex(d) if idxPath.is_file() else None)
        except BaseException:
            self.close()
            raise

    def _setPrBounds(self, minLog: float, maxLog: float) -> None:
        """Compute normalized 0..10 log PageRank arrays using global bounds."""
        self._minLog = minLog
        self._maxLog = maxLog
        if not math.isfinite(minLog) or not math.isfinite(maxLog):
            self._prLogs = [[0.0] * len(auths) for auths in self._auths]
            return
        span = max(1e-12, maxLog - minLog)
        self._prLogs = [
            [10.0 * (math.log10(a + 1e-12) - minLog) / span for a in auths]
            for auths in self._auths
        ]

    def _initParallelWorkers(self, shardDirs: list[Path], parallelWorkers: int) -> None:
        workerCount = min(parallelWorkers, len(shardDirs))
        self._workerCount = workerCount
        groups: list[list[int]] = [[] for _ in range(workerCount)]
        self._shardToWorker = [0] * len(shardDirs)
        for gIdx in range(len(shardDirs)):
            wIdx = gIdx % workerCount
            groups[wIdx].append(gIdx)
            self._shardToWorker[gIdx] = wIdx
        self._workerShardIndices = groups

        spawnCtx = mp.get_context("spawn")
        try:
            for group in groups:
                groupDirStrs = [str(shardDirs[gIdx]) for gIdx in group]
                ex = ProcessPoolExecutor(
                    max_workers=1,
                    mp_context=spawnCtx,
                    initializer=_initShardWorker,
                    initargs=(groupDirStrs, group),
                )
                self._executors.append(ex)

            metaFuts = [ex.submit(_workerGetMeta) for ex in self._executors]
            bounds = [f.result() for f in metaFuts]
            globalMin = min(b[0] for b in bounds)
            globalMax = max(b[1] for b in bounds)
            self._minLog = globalMin
            self._maxLog = globalMax

            if math.isfinite(globalMin) and math.isfinite(globalMax):
                boundFuts = [
                    ex.submit(_workerSetPrBounds, globalMin, globalMax)
                    for ex in self._executors
                ]
                for f in boundFuts:
                    f.result()
        except BaseException:
            self.close()
            raise

    @property
    def shardCount(self) -> int:
        return len(self._shardDirs)

    @property
    def workerCount(self) -> int:
        return self._workerCount

    @property
    def totalDocs(self) -> int:
        return self._totalDocs

    @property
    def shardNames(self) -> list[str]:
        return list(self._shardNames)

    def close(self) -> None:
        """Close all open shard file handles, memory mappings, and worker processes."""
        executors = self._executors
        self._executors = []
        if executors:
            closeFuts = []
            for ex in executors:
                try:
                    closeFuts.append(ex.submit(_workerClose))
                except Exception:
                    pass
            for f in closeFuts:
                try:
                    f.result(timeout=5.0)
                except Exception:
                    pass
            for ex in executors:
                ex.shutdown(wait=True)

        for ti in self._termIndices:
            if ti is not None:
                ti.close()
        self._termIndices.clear()
        for mm in self._docStoreMmaps:
            if mm is not None:
                mm.close()
        self._docStoreMmaps.clear()
        for f in (*self._postFiles, *self._posFiles, *self._docStoreFiles):
            if f is not None:
                f.close()
        self._postFiles.clear()
        self._posFiles.clear()
        self._docStoreFiles.clear()

    def __enter__(self) -> ShardSearcher:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def _lookupTermsLocal(
        self, terms: set[str] | list[str]
    ) -> tuple[list[dict[str, TermBinEntry]], dict[str, int]]:
        uniq = set(terms)
        if not uniq:
            return [{} for _ in self._shardDirs], {}
        targetBytes = {t.encode("utf-8") for t in uniq}
        maxTermBytes = max(targetBytes)
        hitsByShard: list[dict[str, TermBinEntry]] = []
        globalDf: dict[str, int] = defaultdict(int)
        for sDir, ti in zip(self._shardDirs, self._termIndices, strict=True):
            found = (
                ti.lookupMany(uniq)
                if ti is not None
                else _scanTermsBinFast(sDir, targetBytes, maxTermBytes)
            )
            hitsByShard.append(found)
            for t, entry in found.items():
                globalDf[t] += entry.docFreq
        return hitsByShard, dict(globalDf)

    def lookupTerms(
        self, terms: set[str] | list[str]
    ) -> tuple[list[dict[str, TermBinEntry]], dict[str, int]]:
        """Resolve TermBinEntry headers across shards via terms.idx (falls back to linear scan)."""
        uniq = list(set(terms))
        if not uniq:
            return [{} for _ in self._shardDirs], {}
        if not self._executors:
            return self._lookupTermsLocal(uniq)

        futs = [ex.submit(_workerLookupTerms, uniq) for ex in self._executors]
        hitsByShard: list[dict[str, TermBinEntry]] = [{} for _ in self._shardDirs]
        globalDf: dict[str, int] = defaultdict(int)
        for f in futs:
            for gIdx, found in f.result():
                hitsByShard[gIdx] = found
                for t, entry in found.items():
                    globalDf[t] += entry.docFreq
        return hitsByShard, dict(globalDf)

    def computeGlobalIdf(self, globalDf: dict[str, int]) -> dict[str, float]:
        """Compute global BM25F IDF values matching SegmentMerger."""
        n = self._totalDocs
        return {t: bm25Idf(n, df) for t, df in globalDf.items()}

    def _searchCandidatesLocal(
        self,
        uniqueTerms: list[str],
        topK: int,
        prAlpha: float,
        termHitsByShard: list[dict[str, TermBinEntry]],
        globalIdf: dict[str, float],
    ) -> tuple[list[SearchCandidate], dict]:
        tRead = tBmw = 0.0
        postBytes = totalBlks = decBlks = totPosts = decPosts = scored = ev = sk = 0
        globalHeap: list[tuple] = []

        for lIdx, (manifest, pf) in enumerate(
            zip(self._manifests, self._postFiles, strict=True)
        ):
            gIdx = self._globalShardIndices[lIdx]
            foundAll = termHitsByShard[lIdx]
            activeTerms = [t for t in uniqueTerms if t in foundAll]
            if not activeTerms:
                continue

            cursors: list[PostingCursor] = []
            decodeFirst = len(activeTerms) > 1
            for term in activeTerms:
                entry = foundAll[term]
                tr0 = time.perf_counter()
                pf.seek(entry.postOffset)
                rawPost = pf.read(entry.postByteLen)
                tRead += time.perf_counter() - tr0
                postBytes += entry.postByteLen
                totPosts += entry.docFreq
                totalBlks += entry.blockCount

                tb0 = time.perf_counter()
                cursors.append(
                    PostingCursor(
                        rawPost, entry, globalIdf[term], decodeFirst=decodeFirst
                    )
                )
                tBmw += time.perf_counter() - tb0

            tb1 = time.perf_counter()
            sEv, sSk = evalShardBmw(
                cursors,
                gIdx,
                self._auths[lIdx],
                self._lens[lIdx],
                self._prLogs[lIdx],
                float(manifest["avgDocLength"]) or 1.0,
                float(manifest["k1"]),
                float(manifest["b"]),
                prAlpha,
                globalHeap,
                topK,
            )
            tBmw += time.perf_counter() - tb1
            ev += sEv
            sk += sSk
            for c in cursors:
                decBlks += c.blocksDecoded
                decPosts += c.postingsDecoded
                scored += c.docsScored

        tSort0 = time.perf_counter()
        globalHeap.sort(key=lambda t: (-t[0], -t[1], -t[2]))
        candidates = [
            SearchCandidate(
                shardName=self._shardNames[self._globalToLocal[t[3]]],
                shardIdx=t[3],
                docId=t[4],
                bm25=t[5],
                prLog=t[6],
                prBoost=prAlpha * t[6],
                finalScore=t[0],
                fieldHits=t[7],
                fieldMask=t[8],
                authorityScore=t[1],
            )
            for t in globalHeap
        ]
        tBmw += time.perf_counter() - tSort0

        return candidates, {
            "readMs": round(tRead * 1000.0, 2),
            "bmwMs": round(tBmw * 1000.0, 2),
            "coreMs": round((tRead + tBmw) * 1000.0, 2),
            "totalBlocks": totalBlks,
            "blocksDecoded": decBlks,
            "postingsTotal": totPosts,
            "postingsDecoded": decPosts,
            "docsScored": scored,
            "docsEvaluated": ev,
            "shallowSkips": sk,
            "postBytesKB": round(postBytes / 1024.0, 1),
        }

    def searchCandidates(
        self,
        queryTokens: list[str],
        topK: int = config.SEARCH_TOP_K,
        prAlpha: float = config.SEARCH_PR_ALPHA,
        termHitsByShard: list[dict[str, TermBinEntry]] | None = None,
        globalIdf: dict[str, float] | None = None,
    ) -> tuple[list[SearchCandidate], dict]:
        """Execute Phase 2 exact Block-Max WAND retrieval across all shards."""
        uniqueTerms = list(dict.fromkeys(queryTokens))
        if not uniqueTerms:
            return [], _emptySearchStats()

        if termHitsByShard is None:
            termHitsByShard, globalDf = self.lookupTerms(uniqueTerms)
            globalIdf = self.computeGlobalIdf(globalDf)
        elif globalIdf is None:
            dfMap: dict[str, int] = defaultdict(int)
            for found in termHitsByShard:
                for t in uniqueTerms:
                    if (e := found.get(t)) is not None:
                        dfMap[t] += e.docFreq
            globalIdf = self.computeGlobalIdf(dfMap)

        if not self._executors:
            return self._searchCandidatesLocal(
                uniqueTerms, topK, prAlpha, termHitsByShard, globalIdf
            )

        tCore0 = time.perf_counter()
        futs = []
        for wIdx, shardIndices in enumerate(self._workerShardIndices):
            workerHits = {
                gIdx: termHitsByShard[gIdx]
                for gIdx in shardIndices
                if any(t in termHitsByShard[gIdx] for t in uniqueTerms)
            }
            if not workerHits:
                continue
            futs.append(
                self._executors[wIdx].submit(
                    _workerSearchCandidates,
                    uniqueTerms,
                    topK,
                    prAlpha,
                    workerHits,
                    globalIdf,
                )
            )

        if not futs:
            return [], _emptySearchStats()

        merged: list[SearchCandidate] = []
        maxReadMs = maxBmwMs = 0.0
        agg = _emptySearchStats()
        for f in futs:
            localCands, st = f.result()
            merged.extend(localCands)
            if st["readMs"] > maxReadMs:
                maxReadMs = st["readMs"]
            if st["bmwMs"] > maxBmwMs:
                maxBmwMs = st["bmwMs"]
            agg["totalBlocks"] += st["totalBlocks"]
            agg["blocksDecoded"] += st["blocksDecoded"]
            agg["postingsTotal"] += st["postingsTotal"]
            agg["postingsDecoded"] += st["postingsDecoded"]
            agg["docsScored"] += st["docsScored"]
            agg["docsEvaluated"] += st["docsEvaluated"]
            agg["shallowSkips"] += st["shallowSkips"]
            agg["postBytesKB"] = round(agg["postBytesKB"] + st["postBytesKB"], 1)

        merged.sort(key=lambda c: (-c.finalScore, -c.authorityScore, c.docId))
        topCandidates = merged[:topK]
        agg["readMs"] = round(maxReadMs, 2)
        agg["bmwMs"] = round(maxBmwMs, 2)
        agg["coreMs"] = round((time.perf_counter() - tCore0) * 1000.0, 2)
        return topCandidates, agg

    def _fetchPositionsLocal(
        self,
        targetsByGlobalIdx: dict[int, dict[str, set[int]]],
        entriesByGlobalIdx: dict[int, dict[str, TermBinEntry]],
    ) -> tuple[dict[tuple[str, int], dict[str, list[int]]], int]:
        bytesRead = 0
        posData: dict[tuple[str, int], dict[str, list[int]]] = defaultdict(dict)
        for gIdx, termTargets in targetsByGlobalIdx.items():
            lIdx = self._globalToLocal[gIdx]
            posf = self._posFiles[lIdx]
            if posf is None:
                continue
            entries = entriesByGlobalIdx.get(gIdx, {})
            sName = self._shardNames[lIdx]
            for term, targets in termTargets.items():
                entry = entries.get(term)
                if not targets or entry is None or entry.posByteLen == 0:
                    continue
                posf.seek(entry.posOffset)
                rawPos = posf.read(entry.posByteLen)
                bytesRead += entry.posByteLen
                for docId, positions in extractPositionsForDocs(
                    rawPos, targets
                ).items():
                    posData[(sName, docId)][term] = positions
        return dict(posData), bytesRead

    def fetchPositionsForCandidates(
        self,
        candidates: list[SearchCandidate],
        queryTokens: list[str],
        termHitsByShard: list[dict[str, TermBinEntry]] | None = None,
    ) -> tuple[dict[tuple[str, int], dict[str, list[int]]], float, int]:
        """Load body positions from positions.bin only for the given candidates."""
        uniqTerms = list(dict.fromkeys(queryTokens))
        if not candidates or len(queryTokens) < 2:
            return {}, 0.0, 0
        if termHitsByShard is None:
            termHitsByShard, _ = self.lookupTerms(uniqTerms)

        targetsByGlobal: dict[int, dict[str, set[int]]] = defaultdict(
            lambda: defaultdict(set)
        )
        for c in candidates:
            for t in uniqTerms:
                targetsByGlobal[c.shardIdx][t].add(c.docId)

        t0 = time.perf_counter()
        if not self._executors:
            entriesByGlobal = {gIdx: termHitsByShard[gIdx] for gIdx in targetsByGlobal}
            posData, bytesRead = self._fetchPositionsLocal(
                targetsByGlobal, entriesByGlobal
            )
            return posData, (time.perf_counter() - t0) * 1000.0, bytesRead

        byWorker: dict[int, dict[int, dict[str, set[int]]]] = defaultdict(dict)
        for gIdx, termTargets in targetsByGlobal.items():
            byWorker[self._shardToWorker[gIdx]][gIdx] = dict(termTargets)

        futs = [
            self._executors[wIdx].submit(
                _workerFetchPositions,
                wTargets,
                {gIdx: termHitsByShard[gIdx] for gIdx in wTargets},
            )
            for wIdx, wTargets in byWorker.items()
        ]
        mergedPos: dict[tuple[str, int], dict[str, list[int]]] = {}
        totalBytes = 0
        for f in futs:
            wPos, wBytes = f.result()
            mergedPos.update(wPos)
            totalBytes += wBytes
        return mergedPos, (time.perf_counter() - t0) * 1000.0, totalBytes

    def _hydrateIndexedLocal(
        self, reqs: list[tuple[int, int, int]]
    ) -> list[tuple[int, DisplayDoc]]:
        groups: dict[tuple[int, int], list[tuple[int, int]]] = defaultdict(list)
        for outIdx, gIdx, docId in reqs:
            lIdx = self._globalToLocal[gIdx]
            bs = self._blockSizes[lIdx]
            groups[(lIdx, docId // bs)].append((outIdx, docId % bs))

        out: list[tuple[int, DisplayDoc]] = []
        for lIdx, blkIdx in sorted(groups):
            mm = self._docStoreMmaps[lIdx]
            if mm is None:
                continue
            offset, blen = _DOCSTORE_IDX_UNPACK(
                self._idxData[lIdx], blkIdx * _DOCSTORE_IDX_SIZE
            )
            with memoryview(mm)[offset : offset + blen] as compView:
                lines = zstd.decompress(compView).splitlines()
            for outIdx, inBlock in groups[(lIdx, blkIdx)]:
                obj = json.loads(lines[inBlock])
                out.append(
                    (
                        outIdx,
                        DisplayDoc(
                            url=obj["url"],
                            title=obj["title"],
                            snippet=obj["snippet"],
                            lang=obj.get("lang", ""),
                        ),
                    )
                )
        return out

    def hydrate(self, candidates: list[SearchCandidate]) -> list[DisplayDoc]:
        """Hydrate DisplayDocs via mmap, grouped by block, JSON-parsing only requested rows."""
        if not candidates:
            return []

        out: list[DisplayDoc | None] = [None] * len(candidates)
        if not self._executors:
            reqs = [(i, c.shardIdx, c.docId) for i, c in enumerate(candidates)]
            for outIdx, doc in self._hydrateIndexedLocal(reqs):
                out[outIdx] = doc
            return out  # type: ignore[return-value]

        byWorker: dict[int, list[tuple[int, int, int]]] = defaultdict(list)
        for i, c in enumerate(candidates):
            byWorker[self._shardToWorker[c.shardIdx]].append((i, c.shardIdx, c.docId))

        futs = [
            self._executors[wIdx].submit(_workerHydrate, wReqs)
            for wIdx, wReqs in byWorker.items()
        ]
        for f in futs:
            for outIdx, doc in f.result():
                out[outIdx] = doc
        return out  # type: ignore[return-value]
