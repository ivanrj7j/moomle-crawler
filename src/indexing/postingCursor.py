from __future__ import annotations

from pathlib import Path

from .indexBuilder import _F16_STRUCT, decodeDeltaVarints
from .segmentIO import (
    _DOCMETA_STRUCT,
    _POS_HDR_STRUCT,
    _POST_BLK_HDR_STRUCT,
    TermBinEntry,
)

BOUND_EPS = 1e-5
INF_DOC = 0x7FFFFFFF

_HDR_SIZE = _POST_BLK_HDR_STRUCT.size
_HDR_UNPACK = _POST_BLK_HDR_STRUCT.unpack_from
_F16_UNPACK = _F16_STRUCT.unpack_from
_POS_HDR_SIZE = _POS_HDR_STRUCT.size
_POS_HDR_UNPACK = _POS_HDR_STRUCT.unpack_from


def decodeDeltaVarintsSlice(data: bytes, start: int, end: int) -> list[int]:
    """Decode delta+varint docIds from a slice of raw postings.bin bytes."""
    out: list[int] = []
    append = out.append
    idx = start
    prev = 0
    while idx < end:
        byte = data[idx]
        idx += 1
        if byte < 0x80:
            prev += byte
            append(prev)
        else:
            res = byte & 0x7F
            shift = 7
            while True:
                b = data[idx]
                idx += 1
                res |= (b & 0x7F) << shift
                if b < 0x80:
                    break
                shift += 7
            prev += res
            append(prev)
    return out


def decodeVarintsSlice(data: bytes, start: int, end: int) -> list[int]:
    """Decode unsigned LEB128 varints from a slice of raw bytes."""
    out: list[int] = []
    append = out.append
    idx = start
    while idx < end:
        byte = data[idx]
        idx += 1
        if byte < 0x80:
            append(byte)
        else:
            res = byte & 0x7F
            shift = 7
            while True:
                b = data[idx]
                idx += 1
                res |= (b & 0x7F) << shift
                if b < 0x80:
                    break
                shift += 7
            append(res)
    return out


def _parseBlockHeaders(
    data: bytes, blockCount: int
) -> tuple[list[int], list[float], list[int], list[int], list[int], list[int]]:
    """Parse only fixed block headers from postings.bin without decoding payloads."""
    lastIds = [0] * blockCount
    maxScores = [0.0] * blockCount
    docOffs = [0] * blockCount
    docLens = [0] * blockCount
    tfOffs = [0] * blockCount
    maskOffs = [0] * blockCount
    idx = 0
    for i in range(blockCount):
        lastDocId, _docCount, maxScore, docLen, tfLen, maskLen = _HDR_UNPACK(data, idx)
        idx += _HDR_SIZE
        lastIds[i] = lastDocId
        maxScores[i] = maxScore
        docOffs[i] = idx
        docLens[i] = docLen
        idx += docLen
        tfOffs[i] = idx
        idx += tfLen
        maskOffs[i] = idx
        idx += maskLen
    return lastIds, maxScores, docOffs, docLens, tfOffs, maskOffs


def extractPositionsForDocs(
    rawPos: bytes, targetDocIds: set[int]
) -> dict[int, list[int]]:
    """Decode body positions only for targetDocIds from a positions.bin term slice."""
    if not rawPos or not targetDocIds:
        return {}
    docLen, lenLen, _posLen = _POS_HDR_UNPACK(rawPos, 0)
    idx = _POS_HDR_SIZE
    docIds = decodeDeltaVarints(rawPos[idx : idx + docLen])
    idx += docLen
    byteLens = decodeVarintsSlice(rawPos, idx, idx + lenLen)
    offset = idx + lenLen
    maxTarget = max(targetDocIds)

    out: dict[int, list[int]] = {}
    for docId, blen in zip(docIds, byteLens, strict=True):
        if docId > maxTarget:
            break
        if docId in targetDocIds:
            out[docId] = decodeDeltaVarints(rawPos[offset : offset + blen])
        offset += blen
    return out


def readDocMetaArrays(shardDir: Path) -> tuple[list[float], list[int]]:
    """Load only (authorityScore, totalLength) arrays directly from docmeta.bin."""
    data = (shardDir / "docmeta.bin").read_bytes()
    end = len(data)
    recSize = _DOCMETA_STRUCT.size
    unpackRec = _DOCMETA_STRUCT.unpack_from
    auths: list[float] = []
    lens: list[int] = []
    idx = 0
    while idx < end:
        _h, auth, totalLen, _t, _h1, _u, _h2, _d, _b, langLen = unpackRec(data, idx)
        idx += recSize + langLen
        auths.append(auth)
        lens.append(totalLen)
    return auths, lens


def _findBlockIndex(lastIds: list[int], start: int, target: int) -> int:
    """Return first block index >= start whose lastDocId >= target (or len(lastIds))."""
    bc = len(lastIds)
    if bc - start > 16:
        lo, hi = start, bc
        while lo < hi:
            mid = (lo + hi) >> 1
            if lastIds[mid] < target:
                lo = mid + 1
            else:
                hi = mid
        return lo
    idx = start
    while idx < bc and lastIds[idx] < target:
        idx += 1
    return idx


class PostingCursor:
    """Exact Block-Max WAND cursor over one term's postings.bin slice in one shard."""

    __slots__ = (
        "data",
        "blockCount",
        "termMax",
        "idf",
        "lastIds",
        "maxScores",
        "docOffs",
        "docLens",
        "tfOffs",
        "maskOffs",
        "blkIdx",
        "decodedBlk",
        "docIds",
        "tfOff",
        "maskOff",
        "maskEnd",
        "masks",
        "pos",
        "blkLen",
        "curDoc",
        "blocksDecoded",
        "postingsDecoded",
        "docsScored",
    )

    def __init__(
        self, data: bytes, entry: TermBinEntry, idf: float, decodeFirst: bool = True
    ):
        self.data = data
        self.blockCount = entry.blockCount
        self.termMax = entry.maxScore + BOUND_EPS
        self.idf = idf
        (
            self.lastIds,
            self.maxScores,
            self.docOffs,
            self.docLens,
            self.tfOffs,
            self.maskOffs,
        ) = _parseBlockHeaders(data, entry.blockCount)
        self.blkIdx = 0
        self.decodedBlk = -1
        self.docIds: list[int] = []
        self.tfOff = 0
        self.maskOff = 0
        self.maskEnd = 0
        self.masks: list[int] | None = None
        self.pos = 0
        self.blkLen = 0
        self.curDoc = INF_DOC
        self.blocksDecoded = 0
        self.postingsDecoded = 0
        self.docsScored = 0
        if decodeFirst and self.blockCount > 0:
            self.decodeBlock(0)

    def decodeBlock(self, bi: int) -> None:
        """Decode block bi's docIds lazily (fieldMasks decoded only if a doc in bi is scored)."""
        self.blkIdx = bi
        dOff, dLen = self.docOffs[bi], self.docLens[bi]
        self.docIds = decodeDeltaVarintsSlice(self.data, dOff, dOff + dLen)
        self.tfOff = self.tfOffs[bi]
        self.maskOff = self.maskOffs[bi]
        self.maskEnd = (
            self.docOffs[bi + 1] - _HDR_SIZE
            if bi + 1 < self.blockCount
            else len(self.data)
        )
        self.masks = None
        self.blkLen = len(self.docIds)
        self.pos = 0
        self.decodedBlk = bi
        self.curDoc = self.docIds[0]
        self.blocksDecoded += 1
        self.postingsDecoded += self.blkLen

    def nextDoc(self) -> int:
        p = self.pos + 1
        if p < self.blkLen:
            self.pos = p
            self.curDoc = self.docIds[p]
            return self.curDoc
        bi = self.blkIdx + 1
        if bi >= self.blockCount:
            self.blkIdx = bi
            self.curDoc = INF_DOC
            return INF_DOC
        self.decodeBlock(bi)
        return self.curDoc

    def advanceTo(self, target: int) -> int:
        if self.curDoc >= target:
            return self.curDoc
        if self.lastIds[self.blkIdx] < target:
            bi = _findBlockIndex(self.lastIds, self.blkIdx + 1, target)
            if bi >= self.blockCount:
                self.blkIdx = self.blockCount
                self.curDoc = INF_DOC
                return INF_DOC
            self.decodeBlock(bi)
            if self.curDoc >= target:
                return self.curDoc

        docIds = self.docIds
        p, n = self.pos + 1, self.blkLen
        while p < n and docIds[p] < target:
            p += 1
        if p < n:
            self.pos = p
            self.curDoc = docIds[p]
            return self.curDoc
        return self.nextDoc()

    def peekBlockMax(self, target: int) -> tuple[float, int]:
        """Return (blockMaxScore + eps, blockLastDocId) covering target without mutating curDoc."""
        if self.blkIdx >= self.blockCount:
            return 0.0, INF_DOC
        if self.lastIds[self.blkIdx] >= target:
            return self.maxScores[self.blkIdx] + BOUND_EPS, self.lastIds[self.blkIdx]
        bi = _findBlockIndex(self.lastIds, self.blkIdx + 1, target)
        if bi >= self.blockCount:
            return 0.0, INF_DOC
        return self.maxScores[bi] + BOUND_EPS, self.lastIds[bi]

    def currentScore(
        self, lens: list[int], baseNorm: float, slopeNorm: float, k1Plus1: float
    ) -> float:
        wtf = _F16_UNPACK(self.data, self.tfOff + (self.pos << 1))[0]
        self.docsScored += 1
        return (
            self.idf
            * (wtf * k1Plus1)
            / (wtf + baseNorm + slopeNorm * lens[self.curDoc])
        )

    def currentMask(self) -> int:
        masks = self.masks
        if masks is None:
            masks = decodeVarintsSlice(self.data, self.maskOff, self.maskEnd)
            self.masks = masks
        return masks[self.pos]
