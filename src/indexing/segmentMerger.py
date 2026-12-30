from __future__ import annotations

import heapq
import json
import math
import shutil
import struct
import time
from collections import Counter
from pathlib import Path

from .indexBuilder import DocMeta, TermInfo
from .segmentIO import (
    DOCSTORE_BLOCK_SIZE,
    DisplayDoc,
    TermBinEntry,
    iterTermsBin,
    packPositionList,
    packPostingBlocks,
    readDocMeta,
    readDocStoreRecord,
    readSegmentManifest,
    unpackPositionList,
    unpackPostingBlocks,
    writeDocMeta,
    writeDocStore,
    writeTermEntry,
)

_F16_STRUCT = struct.Struct("<e")
_F16_MAX = 65500.0


def _bm25fImpact(
    idf: float,
    weightedTf: float,
    docLength: int,
    avgDocLength: float,
    k1: float,
    b: float,
) -> float:
    """Compute per-posting BM25F score bound for Block-Max WAND headers."""
    if weightedTf <= 0.0 or idf <= 0.0:
        return 0.0
    lenNorm = (docLength / avgDocLength) if avgDocLength > 0.0 else 1.0
    denom = weightedTf + k1 * (1.0 - b + b * lenNorm)
    return idf * (weightedTf * (k1 + 1.0)) / denom


def _packMergedPostingBlocks(
    entries: list[tuple[int, float, int]],
    docLengths: list[int],
    avgDocLength: float,
    idf: float,
    k1: float,
    b: float,
    blockSize: int,
) -> tuple[bytes, int, float]:
    """Pack sorted (shardDocId, qWtf, fieldMask) postings into BMW 128-doc blocks."""
    from .indexBuilder import PostingBlock

    blocks: list[PostingBlock] = []
    termMax = 0.0

    for start in range(0, len(entries), blockSize):
        chunk = entries[start : start + blockSize]
        docBuf = bytearray()
        maskBuf = bytearray()
        tfBuf = bytearray(len(chunk) * 2)
        prevDoc = 0
        blockMax = 0.0

        for posIdx, (docId, wtf, mask) in enumerate(chunk):
            delta = docId - prevDoc
            while delta >= 0x80:
                docBuf.append((delta & 0x7F) | 0x80)
                delta >>= 7
            docBuf.append(delta)
            prevDoc = docId

            clamped = _F16_MAX if wtf > _F16_MAX else wtf
            _F16_STRUCT.pack_into(tfBuf, posIdx * 2, clamped)
            qWtf = _F16_STRUCT.unpack_from(tfBuf, posIdx * 2)[0]

            m = mask
            while m >= 0x80:
                maskBuf.append((m & 0x7F) | 0x80)
                m >>= 7
            maskBuf.append(m)

            score = _bm25fImpact(idf, qWtf, docLengths[docId], avgDocLength, k1, b)
            if score > blockMax:
                blockMax = score

        if blockMax > termMax:
            termMax = blockMax

        blocks.append(
            PostingBlock(
                lastDocId=chunk[-1][0],
                docCount=len(chunk),
                maxScore=round(blockMax, 6),
                docIdsData=bytes(docBuf),
                weightedTfsData=bytes(tfBuf),
                fieldMasksData=bytes(maskBuf),
            )
        )

    return packPostingBlocks(blocks), len(blocks), round(termMax, 6)


def _packMergedPositionList(entries: list[tuple[int, list[int]]]) -> bytes:
    """Pack sorted (shardDocId, positions) entries into a single serialized PositionList."""
    from .indexBuilder import PositionList, encodeDeltaVarints

    docBuf = bytearray()
    lenBuf = bytearray()
    dataBuf = bytearray()
    prevDoc = 0

    for docId, pList in entries:
        delta = docId - prevDoc
        while delta >= 0x80:
            docBuf.append((delta & 0x7F) | 0x80)
            delta >>= 7
        docBuf.append(delta)
        prevDoc = docId

        if len(pList) > 1:
            pList.sort()
        chunk = encodeDeltaVarints(pList)
        lv = len(chunk)
        while lv >= 0x80:
            lenBuf.append((lv & 0x7F) | 0x80)
            lv >>= 7
        lenBuf.append(lv)
        dataBuf.extend(chunk)

    return packPositionList(
        PositionList(
            docIdsData=bytes(docBuf),
            lengthsData=bytes(lenBuf),
            positionsData=bytes(dataBuf),
        )
    )


class SegmentMerger:
    """K-way merges flushed LSM segments into authority-ordered horizontal serving shards."""

    def __init__(
        self,
        segmentsDir: str | Path,
        outputDir: str | Path,
        shardCount: int = 4,
        blockSize: int = 128,
        k1: float = 1.2,
        b: float = 0.75,
    ):
        """Configure input segment directory, output shard root, and shard count."""
        if shardCount <= 0:
            raise ValueError("shardCount must be positive")
        if blockSize <= 0:
            raise ValueError("blockSize must be positive")

        self._segmentsDir = Path(segmentsDir)
        self._outputDir = Path(outputDir)
        self._shardCount = shardCount
        self._blockSize = blockSize
        self._k1 = float(k1)
        self._b = float(b)

    def _discoverSegments(self) -> list[Path]:
        """Return sorted list of valid flushed segment directories."""
        if not self._segmentsDir.is_dir():
            return []
        return sorted(
            p
            for p in self._segmentsDir.iterdir()
            if p.is_dir() and (p / "manifest.json").is_file()
        )

    def merge(self, cleanOutput: bool = True) -> dict:
        """Merge all segments into shard_0..shard_{N-1} ordered by descending authorityScore."""
        t0 = time.perf_counter()
        segDirs = self._discoverSegments()
        if not segDirs:
            return {
                "segmentsMerged": 0,
                "totalDocs": 0,
                "shardCount": self._shardCount,
                "shards": [],
                "elapsedSec": round(time.perf_counter() - t0, 3),
            }

        manifests = [readSegmentManifest(d) for d in segDirs]
        includePositions = any(bool(m.get("includePositions")) for m in manifests)

        # 1. Load all DocMeta records across segments and assign global authority-sorted
        #    (shardId, shardDocId) so high-authority documents sit at the front of every shard.
        allRefs: list[tuple[int, int, DocMeta]] = []
        fieldSums: Counter[str] = Counter()
        totalLengthSum = 0

        for segIdx, segDir in enumerate(segDirs):
            docs = readDocMeta(segDir)
            for localDocId, meta in enumerate(docs):
                allRefs.append((segIdx, localDocId, meta))
                for fname, flen in meta.fieldLengths.items():
                    fieldSums[fname] += flen
                totalLengthSum += meta.totalLength

        totalDocs = len(allRefs)
        allRefs.sort(key=lambda item: (-item[2].authorityScore, item[0], item[1]))

        shardCount = self._shardCount
        shardDocs: list[list[DocMeta]] = [[] for _ in range(shardCount)]
        shardDocLengths: list[list[int]] = [[] for _ in range(shardCount)]
        shardFieldSums: list[Counter[str]] = [Counter() for _ in range(shardCount)]
        shardTotalLen: list[int] = [0] * shardCount
        shardSourceRefs: list[list[tuple[int, int]]] = [[] for _ in range(shardCount)]
        docMap: list[list[tuple[int, int]]] = [
            [(0, 0)] * int(manifests[s]["docCount"]) for s in range(len(segDirs))
        ]

        for globalId, (segIdx, localDocId, meta) in enumerate(allRefs):
            sId = globalId % shardCount
            localShardId = len(shardDocs[sId])
            docMap[segIdx][localDocId] = (sId, localShardId)
            shardDocs[sId].append(
                DocMeta(
                    docId=localShardId,
                    urlHash=meta.urlHash,
                    authorityScore=meta.authorityScore,
                    fieldLengths=meta.fieldLengths,
                    totalLength=meta.totalLength,
                    lang=meta.lang,
                )
            )
            shardDocLengths[sId].append(meta.totalLength)
            for fname, flen in meta.fieldLengths.items():
                shardFieldSums[sId][fname] += flen
            shardTotalLen[sId] += meta.totalLength
            shardSourceRefs[sId].append((segIdx, localDocId))

        del allRefs

        # 2. Prepare shard directories and write docmeta.bin + docstore.bin per shard.
        shardDirs: list[Path] = []
        for sId in range(shardCount):
            sDir = self._outputDir / f"shard_{sId}"
            if cleanOutput and sDir.exists():
                shutil.rmtree(sDir)
            sDir.mkdir(parents=True, exist_ok=True)
            shardDirs.append(sDir)

            writeDocMeta(shardDocs[sId], sDir)
            # Load display docs cleanly via per-segment docstore cache only when hydrating each shard.
            displayList: list[DisplayDoc] = [
                readDocStoreRecord(
                    segDirs[segIdx],
                    localDocId,
                    blockSize=int(
                        manifests[segIdx].get("docStoreBlockSize", DOCSTORE_BLOCK_SIZE)
                    ),
                )
                for segIdx, localDocId in shardSourceRefs[sId]
            ]
            writeDocStore(displayList, sDir)
            del displayList

        # 3. K-way merge terms.bin across all segments, streaming postings/positions per shard.
        globalAvgLen = (totalLengthSum / totalDocs) if totalDocs > 0 else 1.0
        termIters = [iterTermsBin(d) for d in segDirs]
        postFiles = [(d / "postings.bin").open("rb") for d in segDirs]
        posFiles = [
            (d / "positions.bin").open("rb")
            if bool(manifests[i].get("includePositions"))
            and (d / "positions.bin").is_file()
            else None
            for i, d in enumerate(segDirs)
        ]

        outTerms = [(d / "terms.bin").open("wb") for d in shardDirs]
        outPosts = [(d / "postings.bin").open("wb") for d in shardDirs]
        outPoss = [
            (d / "positions.bin").open("wb") if includePositions else None
            for d in shardDirs
        ]
        postOffsets = [0] * shardCount
        posOffsets = [0] * shardCount
        shardTermCounts = [0] * shardCount

        heap: list[tuple[str, int, TermBinEntry]] = []
        for segIdx, it in enumerate(termIters):
            entry = next(it, None)
            if entry is not None:
                heapq.heappush(heap, (entry.term, segIdx, entry))

        try:
            while heap:
                currentTerm = heap[0][0]
                group: list[tuple[int, TermBinEntry]] = []
                while heap and heap[0][0] == currentTerm:
                    _, segIdx, entry = heapq.heappop(heap)
                    group.append((segIdx, entry))
                    nxt = next(termIters[segIdx], None)
                    if nxt is not None:
                        heapq.heappush(heap, (nxt.term, segIdx, nxt))

                # Collect postings & positions per shard for this single term.
                byShardPost: list[list[tuple[int, float, int]]] = [
                    [] for _ in range(shardCount)
                ]
                byShardPos: list[list[tuple[int, list[int]]]] | None = (
                    [[] for _ in range(shardCount)] if includePositions else None
                )
                globalDf = 0
                shardTotalTf = [0] * shardCount

                for segIdx, entry in group:
                    pf = postFiles[segIdx]
                    pf.seek(entry.postOffset)
                    blocks = unpackPostingBlocks(
                        pf.read(entry.postByteLen), entry.blockCount
                    )
                    segMap = docMap[segIdx]
                    for blk in blocks:
                        dids = blk.decodeDocIds()
                        wtfs = blk.decodeWeightedTfs()
                        masks = blk.decodeFieldMasks()
                        for localId, wtf, mask in zip(dids, wtfs, masks, strict=True):
                            sId, shardDocId = segMap[localId]
                            byShardPost[sId].append((shardDocId, wtf, mask))
                            globalDf += 1
                            shardTotalTf[sId] += max(1, int(round(wtf)))

                    posF = posFiles[segIdx]
                    if (
                        byShardPos is not None
                        and posF is not None
                        and entry.posByteLen > 0
                    ):
                        posF.seek(entry.posOffset)
                        posObj = unpackPositionList(posF.read(entry.posByteLen))
                        for localId, pList in posObj.decode():
                            sId, shardDocId = segMap[localId]
                            byShardPos[sId].append((shardDocId, pList))

                # Exact global BM25F IDF shared across every shard.
                globalIdf = math.log(
                    1.0 + (totalDocs - globalDf + 0.5) / (globalDf + 0.5)
                )

                for sId in range(shardCount):
                    entries = byShardPost[sId]
                    if not entries:
                        continue
                    entries.sort(key=lambda e: e[0])
                    avgLen = (
                        shardTotalLen[sId] / len(shardDocs[sId])
                        if shardDocs[sId]
                        else globalAvgLen
                    )
                    postChunk, blockCount, maxScore = _packMergedPostingBlocks(
                        entries=entries,
                        docLengths=shardDocLengths[sId],
                        avgDocLength=avgLen,
                        idf=globalIdf,
                        k1=self._k1,
                        b=self._b,
                        blockSize=self._blockSize,
                    )
                    outPosts[sId].write(postChunk)
                    postLen = len(postChunk)

                    posLen = 0
                    if (
                        byShardPos is not None
                        and outPoss[sId] is not None
                        and byShardPos[sId]
                    ):
                        pEntries = byShardPos[sId]
                        pEntries.sort(key=lambda e: e[0])
                        posChunk = _packMergedPositionList(pEntries)
                        outPoss[sId].write(posChunk)
                        posLen = len(posChunk)

                    info = TermInfo(
                        term=currentTerm,
                        docFreq=len(entries),
                        totalTf=shardTotalTf[sId],
                        idf=round(globalIdf, 6),
                        maxScore=maxScore,
                    )
                    writeTermEntry(
                        outTerms[sId],
                        term=currentTerm,
                        info=info,
                        postOffset=postOffsets[sId],
                        postByteLen=postLen,
                        blockCount=blockCount,
                        posOffset=posOffsets[sId],
                        posByteLen=posLen,
                    )
                    postOffsets[sId] += postLen
                    posOffsets[sId] += posLen
                    shardTermCounts[sId] += 1
        finally:
            for f in postFiles:
                f.close()
            for f in posFiles:
                if f is not None:
                    f.close()
            for f in outTerms:
                f.close()
            for f in outPosts:
                f.close()
            for f in outPoss:
                if f is not None:
                    f.close()

        # 4. Write per-shard manifests.
        shardSummaries: list[dict] = []
        for sId, sDir in enumerate(shardDirs):
            sDocCount = len(shardDocs[sId])
            sAvgLen = (shardTotalLen[sId] / sDocCount) if sDocCount else 0.0
            sManifest = {
                "shardId": sId,
                "docCount": sDocCount,
                "globalDocCount": totalDocs,
                "termCount": shardTermCounts[sId],
                "avgFieldLengths": {
                    k: v / sDocCount for k, v in shardFieldSums[sId].items()
                }
                if sDocCount
                else {},
                "avgDocLength": sAvgLen,
                "blockSize": self._blockSize,
                "k1": self._k1,
                "b": self._b,
                "includePositions": includePositions,
                "docStoreBlockSize": DOCSTORE_BLOCK_SIZE,
            }
            (sDir / "manifest.json").write_text(
                json.dumps(sManifest, indent=2), encoding="utf-8"
            )
            shardSummaries.append(
                {
                    "shardId": sId,
                    "path": str(sDir),
                    "docCount": sDocCount,
                    "termCount": shardTermCounts[sId],
                    "postingsMb": round(postOffsets[sId] / (1024 * 1024), 2),
                    "positionsMb": round(posOffsets[sId] / (1024 * 1024), 2),
                }
            )

        return {
            "segmentsMerged": len(segDirs),
            "totalDocs": totalDocs,
            "shardCount": shardCount,
            "shards": shardSummaries,
            "elapsedSec": round(time.perf_counter() - t0, 3),
        }
