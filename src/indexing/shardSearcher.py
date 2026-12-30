from __future__ import annotations

import json
import math
import mmap
import struct
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from compression import zstd

from src.config import INDEX_SHARDS_DIR, SEARCH_PR_ALPHA, SEARCH_TOP_K

from .bmwSearch import evalShardBmw
from .indexBuilder import DEFAULT_FIELD_BITS
from .postingCursor import PostingCursor, extractPositionsForDocs, readDocMetaArrays
from .segmentIO import (
    _DOCSTORE_IDX_STRUCT,
    _TERM_FIXED_STRUCT,
    DisplayDoc,
    TermBinEntry,
    readSegmentManifest,
)
from .termIndex import TERM_INDEX_FILENAME, TermIndex

_TERM_LEN_UNPACK = struct.Struct("<H").unpack_from
_TERM_FIXED_SIZE = _TERM_FIXED_STRUCT.size
_TERM_FIXED_UNPACK = _TERM_FIXED_STRUCT.unpack_from
_DOCSTORE_IDX_SIZE = _DOCSTORE_IDX_STRUCT.size
_DOCSTORE_IDX_UNPACK = _DOCSTORE_IDX_STRUCT.unpack_from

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


class ShardSearcher:
    """Read-only searcher across authority-sorted horizontal shards using exact Block-Max WAND."""

    def __init__(self, shardsRoot: str | Path = INDEX_SHARDS_DIR):
        self._shardsRoot = Path(shardsRoot)
        self._shardDirs = sorted(
            p
            for p in self._shardsRoot.iterdir()
            if p.is_dir()
            and p.name.startswith("shard_")
            and (p / "manifest.json").is_file()
        )
        if not self._shardDirs:
            raise FileNotFoundError(
                f"No shard directories found under {self._shardsRoot}"
            )

        self._shardNames = [d.name for d in self._shardDirs]
        self._manifests = [readSegmentManifest(d) for d in self._shardDirs]
        self._totalDocs = sum(int(m["docCount"]) for m in self._manifests)
        self._blockSizes: list[int] = []
        for d, m in zip(self._shardDirs, self._manifests, strict=True):
            if "docStoreBlockSize" not in m:
                raise ValueError(
                    f"Missing 'docStoreBlockSize' in manifest for shard '{d}'"
                )
            self._blockSizes.append(int(m["docStoreBlockSize"]))
        self._idxData = [(d / "docstore.idx").read_bytes() for d in self._shardDirs]

        self._auths: list[list[float]] = []
        self._lens: list[list[int]] = []
        minLog, maxLog = float("inf"), float("-inf")
        for sDir in self._shardDirs:
            auths, lens = readDocMetaArrays(sDir)
            self._auths.append(auths)
            self._lens.append(lens)
            for a in auths:
                lv = math.log10(a + 1e-12)
                if lv < minLog:
                    minLog = lv
                if lv > maxLog:
                    maxLog = lv

        span = max(1e-12, maxLog - minLog)
        self._prLogs = [
            [10.0 * (math.log10(a + 1e-12) - minLog) / span for a in auths]
            for auths in self._auths
        ]

        self._postFiles: list[object] = []
        self._posFiles: list[object | None] = []
        self._docStoreFiles: list[object] = []
        self._docStoreMmaps: list[mmap.mmap | None] = []
        self._termIndices: list[TermIndex | None] = []
        try:
            for d in self._shardDirs:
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

    @property
    def shardCount(self) -> int:
        return len(self._shardDirs)

    @property
    def totalDocs(self) -> int:
        return self._totalDocs

    @property
    def shardNames(self) -> list[str]:
        return list(self._shardNames)

    def close(self) -> None:
        """Close all open shard file handles and memory mappings."""
        for ti in self._termIndices:
            if ti is not None:
                ti.close()
        for mm in self._docStoreMmaps:
            if mm is not None:
                mm.close()
        for f in (*self._postFiles, *self._posFiles, *self._docStoreFiles):
            if f is not None:
                f.close()

    def __enter__(self) -> ShardSearcher:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def lookupTerms(
        self, terms: set[str] | list[str]
    ) -> tuple[list[dict[str, TermBinEntry]], dict[str, int]]:
        """Resolve TermBinEntry headers across shards via terms.idx (falls back to linear scan)."""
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

    def computeGlobalIdf(self, globalDf: dict[str, int]) -> dict[str, float]:
        """Compute global BM25F IDF values matching SegmentMerger."""
        n = self._totalDocs
        return {
            t: math.log(1.0 + (n - df + 0.5) / (df + 0.5)) for t, df in globalDf.items()
        }

    def searchCandidates(
        self,
        queryTokens: list[str],
        topK: int = SEARCH_TOP_K,
        prAlpha: float = SEARCH_PR_ALPHA,
        termHitsByShard: list[dict[str, TermBinEntry]] | None = None,
        globalIdf: dict[str, float] | None = None,
    ) -> tuple[list[SearchCandidate], dict]:
        """Execute Phase 2 exact Block-Max WAND retrieval across all shards."""
        uniqueTerms = list(dict.fromkeys(queryTokens))
        if not uniqueTerms:
            return [], {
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

        tRead = tBmw = 0.0
        postBytes = totalBlks = decBlks = totPosts = decPosts = scored = ev = sk = 0
        globalHeap: list[tuple] = []

        for sIdx, (manifest, pf) in enumerate(
            zip(self._manifests, self._postFiles, strict=True)
        ):
            foundAll = termHitsByShard[sIdx]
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
                sIdx,
                self._auths[sIdx],
                self._lens[sIdx],
                self._prLogs[sIdx],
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
                shardName=self._shardNames[t[3]],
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

        needed: dict[tuple[int, str], set[int]] = defaultdict(set)
        for c in candidates:
            for t in uniqTerms:
                needed[(c.shardIdx, t)].add(c.docId)

        t0 = time.perf_counter()
        bytesRead = 0
        posData: dict[tuple[str, int], dict[str, list[int]]] = defaultdict(dict)
        for sIdx, posf in enumerate(self._posFiles):
            if posf is None:
                continue
            entries, sName = termHitsByShard[sIdx], self._shardNames[sIdx]
            for term in uniqTerms:
                targets, entry = needed.get((sIdx, term)), entries.get(term)
                if not targets or entry is None or entry.posByteLen == 0:
                    continue
                posf.seek(entry.posOffset)
                rawPos = posf.read(entry.posByteLen)
                bytesRead += entry.posByteLen
                for docId, positions in extractPositionsForDocs(
                    rawPos, targets
                ).items():
                    posData[(sName, docId)][term] = positions

        return dict(posData), (time.perf_counter() - t0) * 1000.0, bytesRead

    def hydrate(self, candidates: list[SearchCandidate]) -> list[DisplayDoc]:
        """Hydrate DisplayDocs via mmap, grouped by block, JSON-parsing only requested rows."""
        if not candidates:
            return []

        groups: dict[tuple[int, int], list[tuple[int, int]]] = defaultdict(list)
        for outIdx, c in enumerate(candidates):
            bs = self._blockSizes[c.shardIdx]
            groups[(c.shardIdx, c.docId // bs)].append((outIdx, c.docId % bs))

        out: list[DisplayDoc | None] = [None] * len(candidates)
        for sIdx, blkIdx in sorted(groups):
            mm = self._docStoreMmaps[sIdx]
            if mm is None:
                continue
            offset, blen = _DOCSTORE_IDX_UNPACK(
                self._idxData[sIdx], blkIdx * _DOCSTORE_IDX_SIZE
            )
            with memoryview(mm)[offset : offset + blen] as compView:
                lines = zstd.decompress(compView).splitlines()
            for outIdx, inBlock in groups[(sIdx, blkIdx)]:
                obj = json.loads(lines[inBlock])
                out[outIdx] = DisplayDoc(
                    url=obj["url"],
                    title=obj["title"],
                    snippet=obj["snippet"],
                    lang=obj.get("lang", ""),
                )

        return out  # type: ignore[return-value]
