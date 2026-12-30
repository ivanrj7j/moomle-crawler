from __future__ import annotations

import math
import struct
from array import array
from collections import Counter, defaultdict
from dataclasses import dataclass

DEFAULT_FIELD_WEIGHTS: dict[str, float] = {
    "title": 5.0,
    "h1": 3.5,
    "url": 2.5,
    "h2h3": 2.0,
    "description": 1.5,
    "body": 1.0,
}

DEFAULT_FIELD_BITS: dict[str, int] = {
    "title": 1 << 0,
    "h1": 1 << 1,
    "url": 1 << 2,
    "h2h3": 1 << 3,
    "description": 1 << 4,
    "body": 1 << 5,
}

_F16_STRUCT = struct.Struct("<e")
_F16_MAX = 65500.0


def encodeVarint(value: int, buf: bytearray) -> None:
    """Append an unsigned integer as LEB128 varint bytes to buf."""
    v = value
    while v >= 0x80:
        buf.append((v & 0x7F) | 0x80)
        v >>= 7
    buf.append(v)


def decodeVarint(buf: bytes | bytearray, offset: int) -> tuple[int, int]:
    """Decode one unsigned LEB128 varint from buf at offset, returning (value, nextOffset)."""
    result = 0
    shift = 0
    idx = offset
    while True:
        byte = buf[idx]
        idx += 1
        result |= (byte & 0x7F) << shift
        if byte < 0x80:
            return result, idx
        shift += 7


def encodeDeltaVarints(values: list[int] | array[int]) -> bytes:
    """Delta- and varint-encode a non-decreasing sequence of non-negative integers."""
    buf = bytearray()
    prev = 0
    for val in values:
        delta = val - prev
        while delta >= 0x80:
            buf.append((delta & 0x7F) | 0x80)
            delta >>= 7
        buf.append(delta)
        prev = val
    return bytes(buf)


def decodeDeltaVarints(data: bytes | bytearray) -> list[int]:
    """Decode a byte buffer written by encodeDeltaVarints back into a list of ints."""
    out: list[int] = []
    idx = 0
    end = len(data)
    prev = 0
    while idx < end:
        result = 0
        shift = 0
        while True:
            byte = data[idx]
            idx += 1
            result |= (byte & 0x7F) << shift
            if byte < 0x80:
                break
            shift += 7
        prev += result
        out.append(prev)
    return out


def _encodeVarintList(values: list[int]) -> bytes:
    """Varint-encode an arbitrary list of non-negative integers."""
    buf = bytearray()
    for val in values:
        v = val
        while v >= 0x80:
            buf.append((v & 0x7F) | 0x80)
            v >>= 7
        buf.append(v)
    return bytes(buf)


def _decodeVarintList(data: bytes | bytearray) -> list[int]:
    """Decode a byte buffer written by _encodeVarintList."""
    out: list[int] = []
    idx = 0
    end = len(data)
    while idx < end:
        val, idx = decodeVarint(data, idx)
        out.append(val)
    return out


@dataclass(slots=True)
class DocMeta:
    """Compact per-document metadata corresponding to docmeta.bin."""

    docId: int
    urlHash: bytes
    authorityScore: float
    fieldLengths: dict[str, int]
    totalLength: int
    lang: str


@dataclass(slots=True)
class TermInfo:
    """Dictionary entry statistics corresponding to terms.fst."""

    term: str
    docFreq: int
    totalTf: int
    idf: float
    maxScore: float


@dataclass(slots=True)
class PostingBlock:
    """Byte-packed block (default 128 docs) ready for SIMD-BP128 + Block-Max WAND."""

    lastDocId: int
    docCount: int
    maxScore: float
    docIdsData: bytes
    weightedTfsData: bytes
    fieldMasksData: bytes

    def decodeDocIds(self) -> list[int]:
        """Decode delta+varint docIds in ascending order."""
        return decodeDeltaVarints(self.docIdsData)

    def decodeWeightedTfs(self) -> list[float]:
        """Decode packed float16 field-weighted term frequencies."""
        return [val for (val,) in _F16_STRUCT.iter_unpack(self.weightedTfsData)]

    def decodeFieldMasks(self) -> list[int]:
        """Decode varint-packed per-posting field bitmasks."""
        return _decodeVarintList(self.fieldMasksData)

    def byteSize(self) -> int:
        """Return total encoded payload size in bytes."""
        return (
            len(self.docIdsData) + len(self.weightedTfsData) + len(self.fieldMasksData)
        )


@dataclass(slots=True)
class PositionList:
    """Byte-packed position lists for one term across all documents (positions.bin)."""

    docIdsData: bytes
    lengthsData: bytes
    positionsData: bytes

    def decode(self) -> list[tuple[int, list[int]]]:
        """Decode into sorted (docId, positions) pairs."""
        docIds = decodeDeltaVarints(self.docIdsData)
        byteLengths = _decodeVarintList(self.lengthsData)
        out: list[tuple[int, list[int]]] = []
        offset = 0
        for docId, blen in zip(docIds, byteLengths, strict=True):
            chunk = self.positionsData[offset : offset + blen]
            offset += blen
            out.append((docId, decodeDeltaVarints(chunk)))
        return out

    def byteSize(self) -> int:
        """Return total encoded payload size in bytes."""
        return len(self.docIdsData) + len(self.lengthsData) + len(self.positionsData)


@dataclass(slots=True)
class IndexSegment:
    """Immutable compact inverted index segment ready for a storage worker to persist."""

    docCount: int
    termCount: int
    avgFieldLengths: dict[str, float]
    avgDocLength: float
    blockSize: int
    k1: float
    b: float
    docs: list[DocMeta]
    terms: dict[str, TermInfo]
    postings: dict[str, list[PostingBlock]]
    positions: dict[str, PositionList]

    def encodedByteSize(self) -> dict[str, int]:
        """Return total encoded payload bytes across postings and positions."""
        postBytes = sum(
            blk.byteSize() for blocks in self.postings.values() for blk in blocks
        )
        posBytes = sum(pl.byteSize() for pl in self.positions.values())
        return {
            "postingsBytes": postBytes,
            "positionsBytes": posBytes,
            "totalBytes": postBytes + posBytes,
        }


class IndexBuilder:
    """Memory-efficient inverted index builder backed by flat typed arrays and varint bytearrays.

    Handles zero disk/DB/S3 I/O by design so a dedicated storage worker can flush
    built IndexSegment objects straight to disk or object storage.
    """

    def __init__(
        self,
        fieldWeights: dict[str, float] | None = None,
        blockSize: int = 128,
        k1: float = 1.2,
        b: float = 0.75,
        includePositions: bool = True,
        positionField: str = "body",
    ):
        """Configure BM25F field weights, block-max size, and optional position tracking."""
        if blockSize <= 0:
            raise ValueError("blockSize must be positive")
        if k1 < 0.0:
            raise ValueError("k1 must be non-negative")
        if not (0.0 <= b <= 1.0):
            raise ValueError("b must be between 0 and 1")

        self._fieldWeights = (
            dict(fieldWeights)
            if fieldWeights is not None
            else dict(DEFAULT_FIELD_WEIGHTS)
        )
        self._fieldBits = {
            name: DEFAULT_FIELD_BITS.get(name, 1 << idx)
            for idx, name in enumerate(self._fieldWeights)
        }
        self._blockSize = blockSize
        self._k1 = float(k1)
        self._b = float(b)
        self._includePositions = includePositions
        self._positionField = positionField

        # Document metadata and term interning table.
        self._docs: list[DocMeta] = []
        self._fieldLengthSums: Counter[str] = Counter()
        self._totalLengthSum = 0
        self._termToId: dict[str, int] = {}
        self._idToTerm: list[str] = []
        self._termDocFreq = array("I")
        self._termTotalTf = array("I")

        # Flat typed posting buffers (no per-posting Python objects).
        self._postTermIds = array("I")
        self._postDocIds = array("I")
        self._postWeightedTfs = array("f")
        self._postFieldMasks = array("I")

        # Flat delta+varint bytearray position buffer + compact slice tables.
        self._posTermIds = array("I")
        self._posDocIds = array("I")
        self._posOffsets = array("I")
        self._posLengths = array("I")
        self._posBytes = bytearray()
        self._posDocCounts = array("I")

    def _internTerm(self, term: str) -> int:
        """Return compact integer termId, registering the term if unseen."""
        tid = self._termToId.get(term)
        if tid is None:
            tid = len(self._idToTerm)
            self._termToId[term] = tid
            self._idToTerm.append(term)
            self._termDocFreq.append(0)
            self._termTotalTf.append(0)
            self._posDocCounts.append(0)
        return tid

    def addDocument(
        self,
        urlHash: bytes,
        fields: dict[str, list[str]],
        authorityScore: float = 0.0,
        lang: str = "",
        positions: list[tuple[str, int]] | None = None,
    ) -> int:
        """Index one already-tokenized document and return its assigned local docId."""
        docId = len(self._docs)
        fieldLengths: dict[str, int] = {}
        totalLength = 0

        termWeightedTf: dict[str, float] = defaultdict(float)
        termRawTf: Counter[str] = Counter()
        termMask: dict[str, int] = defaultdict(int)

        for fieldName, tokens in fields.items():
            length = len(tokens)
            fieldLengths[fieldName] = length
            if length == 0:
                continue

            weight = self._fieldWeights.get(fieldName, 1.0)
            bit = self._fieldBits.get(fieldName, 0)
            self._fieldLengthSums[fieldName] += length
            totalLength += length

            counts = Counter(tokens)
            for term, tf in counts.items():
                termWeightedTf[term] += weight * tf
                termRawTf[term] += tf
                termMask[term] |= bit

        self._totalLengthSum += totalLength
        self._docs.append(
            DocMeta(
                docId=docId,
                urlHash=urlHash,
                authorityScore=float(authorityScore),
                fieldLengths=fieldLengths,
                totalLength=totalLength,
                lang=lang,
            )
        )

        # Append postings directly into flat typed arrays.
        pTermIds = self._postTermIds
        pDocIds = self._postDocIds
        pWeighted = self._postWeightedTfs
        pMasks = self._postFieldMasks
        tDf = self._termDocFreq
        tTotal = self._termTotalTf

        for term, weightedTf in termWeightedTf.items():
            tid = self._internTerm(term)
            pTermIds.append(tid)
            pDocIds.append(docId)
            pWeighted.append(weightedTf)
            pMasks.append(termMask[term])
            tDf[tid] += 1
            tTotal[tid] += termRawTf[term]

        # Delta+varint encode positions straight into the single flat bytearray.
        if self._includePositions:
            termPos: dict[str, list[int]] = defaultdict(list)
            if positions is not None:
                for tok, pos in positions:
                    termPos[tok].append(pos)
            else:
                bodyTokens = fields.get(self._positionField)
                if bodyTokens:
                    for pos, tok in enumerate(bodyTokens):
                        termPos[tok].append(pos)

            posBuf = self._posBytes
            posTids = self._posTermIds
            posDids = self._posDocIds
            posOffs = self._posOffsets
            posLens = self._posLengths
            posCounts = self._posDocCounts

            for term, posList in termPos.items():
                tid = self._internTerm(term)
                if len(posList) > 1:
                    posList.sort()
                startOff = len(posBuf)
                prev = 0
                for p in posList:
                    delta = p - prev
                    while delta >= 0x80:
                        posBuf.append((delta & 0x7F) | 0x80)
                        delta >>= 7
                    posBuf.append(delta)
                    prev = p
                posTids.append(tid)
                posDids.append(docId)
                posOffs.append(startOff)
                posLens.append(len(posBuf) - startOff)
                posCounts[tid] += 1

        return docId

    def addTokens(
        self,
        urlHash: bytes,
        tokens: list[str],
        fieldName: str = "body",
        authorityScore: float = 0.0,
        lang: str = "",
        positions: list[tuple[str, int]] | None = None,
    ) -> int:
        """Convenience wrapper to index a single flat token list under one field."""
        return self.addDocument(
            urlHash=urlHash,
            fields={fieldName: tokens},
            authorityScore=authorityScore,
            lang=lang,
            positions=positions,
        )

    def _bm25fScore(
        self, idf: float, weightedTf: float, docLength: int, avgDocLength: float
    ) -> float:
        """Compute per-posting BM25F impact score used for Block-Max WAND upper bounds."""
        if weightedTf <= 0.0 or idf <= 0.0:
            return 0.0
        lenNorm = (docLength / avgDocLength) if avgDocLength > 0.0 else 1.0
        denom = weightedTf + self._k1 * (1.0 - self._b + self._b * lenNorm)
        return idf * (weightedTf * (self._k1 + 1.0)) / denom

    @staticmethod
    def _buildCsrOrder(
        termIds: array[int], counts: array[int]
    ) -> tuple[array[int], array[int]]:
        """Group flat buffer indices by termId in O(N) using two compact uint32 arrays."""
        termCount = len(counts)
        offsets = array("I", [0]) * (termCount + 1)
        acc = 0
        for tid in range(termCount):
            offsets[tid] = acc
            acc += counts[tid]
        offsets[termCount] = acc

        cursor = array("I", offsets[:termCount])
        order = array("I", [0]) * len(termIds)
        for idx, tid in enumerate(termIds):
            pos = cursor[tid]
            order[pos] = idx
            cursor[tid] = pos + 1
        return offsets, order

    def buildSegment(
        self, sortByAuthority: bool = True, resetAfter: bool = False
    ) -> IndexSegment:
        """Finalize buffered documents into a compact byte-packed IndexSegment.

        When sortByAuthority is True (default), docIds are remapped in descending
        authorityScore order so high-authority documents sit at the front of every
        posting list.
        """
        docCount = len(self._docs)
        if docCount == 0:
            segment = IndexSegment(
                docCount=0,
                termCount=0,
                avgFieldLengths={},
                avgDocLength=0.0,
                blockSize=self._blockSize,
                k1=self._k1,
                b=self._b,
                docs=[],
                terms={},
                postings={},
                positions={},
            )
            if resetAfter:
                self.reset()
            return segment

        avgFieldLengths = {
            name: total / docCount for name, total in self._fieldLengthSums.items()
        }
        avgDocLength = self._totalLengthSum / docCount

        # Remap docIds in descending authorityScore order when requested.
        if sortByAuthority:
            orderDocs = sorted(
                range(docCount),
                key=lambda oldId: (-self._docs[oldId].authorityScore, oldId),
            )
            idMap = array("I", [0]) * docCount
            docs: list[DocMeta] = []
            for newId, oldId in enumerate(orderDocs):
                idMap[oldId] = newId
                oldMeta = self._docs[oldId]
                docs.append(
                    DocMeta(
                        docId=newId,
                        urlHash=oldMeta.urlHash,
                        authorityScore=oldMeta.authorityScore,
                        fieldLengths=dict(oldMeta.fieldLengths),
                        totalLength=oldMeta.totalLength,
                        lang=oldMeta.lang,
                    )
                )
        else:
            idMap = array("I", range(docCount))
            docs = [
                DocMeta(
                    docId=m.docId,
                    urlHash=m.urlHash,
                    authorityScore=m.authorityScore,
                    fieldLengths=dict(m.fieldLengths),
                    totalLength=m.totalLength,
                    lang=m.lang,
                )
                for m in self._docs
            ]

        docLengths = [d.totalLength for d in docs]
        blockSize = self._blockSize

        # Build O(N) CSR grouping for postings and (optionally) positions.
        postOffsets, postOrder = self._buildCsrOrder(
            self._postTermIds, self._termDocFreq
        )
        posOffsets: array[int] | None = None
        posOrder: array[int] | None = None
        if self._includePositions and self._posTermIds:
            posOffsets, posOrder = self._buildCsrOrder(
                self._posTermIds, self._posDocCounts
            )

        pDocIds = self._postDocIds
        pWeighted = self._postWeightedTfs
        pMasks = self._postFieldMasks
        tTotal = self._termTotalTf
        posDids = self._posDocIds
        posOffs = self._posOffsets
        posLens = self._posLengths
        posBytes = self._posBytes

        sortedTermIds = sorted(
            range(len(self._idToTerm)), key=lambda tid: self._idToTerm[tid]
        )

        terms: dict[str, TermInfo] = {}
        postingsOut: dict[str, list[PostingBlock]] = {}
        positionsOut: dict[str, PositionList] = {}

        for tid in sortedTermIds:
            term = self._idToTerm[tid]
            start = postOffsets[tid]
            end = postOffsets[tid + 1]
            df = end - start
            if df == 0:
                continue

            if sortByAuthority:
                entries = [
                    (idMap[pDocIds[i]], pWeighted[i], pMasks[i])
                    for i in postOrder[start:end]
                ]
                entries.sort(key=lambda e: e[0])
            else:
                entries = [
                    (pDocIds[i], pWeighted[i], pMasks[i]) for i in postOrder[start:end]
                ]

            idf = math.log(1.0 + (docCount - df + 0.5) / (df + 0.5))
            blocks: list[PostingBlock] = []
            termMaxScore = 0.0

            for bStart in range(0, df, blockSize):
                chunk = entries[bStart : bStart + blockSize]
                docBuf = bytearray()
                maskBuf = bytearray()
                tfBuf = bytearray(len(chunk) * 2)
                prevDoc = 0
                blockMax = 0.0

                for posIdx, (docId, wtf, mask) in enumerate(chunk):
                    # Delta-varint docId
                    delta = docId - prevDoc
                    while delta >= 0x80:
                        docBuf.append((delta & 0x7F) | 0x80)
                        delta >>= 7
                    docBuf.append(delta)
                    prevDoc = docId

                    # Packed float16 weightedTf (clamped to avoid inf overflow; use
                    # the exact quantized value for Block-Max WAND upper-bound safety).
                    clampedWtf = _F16_MAX if wtf > _F16_MAX else wtf
                    _F16_STRUCT.pack_into(tfBuf, posIdx * 2, clampedWtf)
                    qWtf = _F16_STRUCT.unpack_from(tfBuf, posIdx * 2)[0]

                    # Varint fieldMask
                    m = mask
                    while m >= 0x80:
                        maskBuf.append((m & 0x7F) | 0x80)
                        m >>= 7
                    maskBuf.append(m)

                    score = self._bm25fScore(idf, qWtf, docLengths[docId], avgDocLength)
                    if score > blockMax:
                        blockMax = score

                if blockMax > termMaxScore:
                    termMaxScore = blockMax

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

            terms[term] = TermInfo(
                term=term,
                docFreq=df,
                totalTf=int(tTotal[tid]),
                idf=round(idf, 6),
                maxScore=round(termMaxScore, 6),
            )
            postingsOut[term] = blocks

            # Pack per-term positions into one compact PositionList (bytearray-backed).
            if posOffsets is not None and posOrder is not None:
                pStart = posOffsets[tid]
                pEnd = posOffsets[tid + 1]
                if pEnd > pStart:
                    if sortByAuthority:
                        pEntries = [
                            (idMap[posDids[i]], posOffs[i], posLens[i])
                            for i in posOrder[pStart:pEnd]
                        ]
                        pEntries.sort(key=lambda e: e[0])
                    else:
                        pEntries = [
                            (posDids[i], posOffs[i], posLens[i])
                            for i in posOrder[pStart:pEnd]
                        ]

                    pDocBuf = bytearray()
                    pLenBuf = bytearray()
                    pDataBuf = bytearray()
                    prevP = 0
                    for pDocId, off, blen in pEntries:
                        delta = pDocId - prevP
                        while delta >= 0x80:
                            pDocBuf.append((delta & 0x7F) | 0x80)
                            delta >>= 7
                        pDocBuf.append(delta)
                        prevP = pDocId

                        lv = blen
                        while lv >= 0x80:
                            pLenBuf.append((lv & 0x7F) | 0x80)
                            lv >>= 7
                        pLenBuf.append(lv)

                        pDataBuf.extend(posBytes[off : off + blen])

                    positionsOut[term] = PositionList(
                        docIdsData=bytes(pDocBuf),
                        lengthsData=bytes(pLenBuf),
                        positionsData=bytes(pDataBuf),
                    )

        segment = IndexSegment(
            docCount=docCount,
            termCount=len(terms),
            avgFieldLengths=avgFieldLengths,
            avgDocLength=avgDocLength,
            blockSize=blockSize,
            k1=self._k1,
            b=self._b,
            docs=docs,
            terms=terms,
            postings=postingsOut,
            positions=positionsOut,
        )
        if resetAfter:
            self.reset()
        return segment

    def reset(self) -> None:
        """Clear buffered arrays so the builder can start assembling the next LSM segment."""
        self._docs.clear()
        self._fieldLengthSums.clear()
        self._totalLengthSum = 0
        self._termToId.clear()
        self._idToTerm.clear()
        self._termDocFreq = array("I")
        self._termTotalTf = array("I")
        self._postTermIds = array("I")
        self._postDocIds = array("I")
        self._postWeightedTfs = array("f")
        self._postFieldMasks = array("I")
        self._posTermIds = array("I")
        self._posDocIds = array("I")
        self._posOffsets = array("I")
        self._posLengths = array("I")
        self._posBytes = bytearray()
        self._posDocCounts = array("I")

    def stats(self) -> dict[str, int | float]:
        """Return lightweight counters describing the currently buffered documents."""
        docCount = len(self._docs)
        return {
            "docCount": docCount,
            "uniqueTerms": len(self._idToTerm),
            "postingCount": len(self._postDocIds),
            "positionEntries": len(self._posDocIds),
            "positionBytes": len(self._posBytes),
            "avgDocLength": (self._totalLengthSum / docCount) if docCount > 0 else 0.0,
        }
