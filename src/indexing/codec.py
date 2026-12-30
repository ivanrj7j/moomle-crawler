from __future__ import annotations

import math
import struct
from array import array
from collections.abc import Mapping, Sequence

# Shared little-endian binary format constants for segment and shard files.
F16_STRUCT = struct.Struct("<e")
F16_MAX = 65500.0
TERM_LEN_STRUCT = struct.Struct("<H")
TERM_FIXED_STRUCT = struct.Struct("<IIffQIIQI")
POST_BLK_HDR_STRUCT = struct.Struct("<IHfIII")
POS_HDR_STRUCT = struct.Struct("<III")
DOCMETA_STRUCT = struct.Struct("<16sdIHHHHHIB")
DOCSTORE_IDX_STRUCT = struct.Struct("<QI")

_F16_PACK_INTO = F16_STRUCT.pack_into
_F16_UNPACK_FROM = F16_STRUCT.unpack_from
_POST_BLK_HDR_PACK = POST_BLK_HDR_STRUCT.pack
_POS_HDR_PACK = POS_HDR_STRUCT.pack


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


def encodeVarints(values: Sequence[int]) -> bytes:
    """Varint-encode an arbitrary sequence of non-negative integers."""
    buf = bytearray()
    for val in values:
        encodeVarint(val, buf)
    return bytes(buf)


def decodeVarintsSlice(data: bytes | bytearray, start: int, end: int) -> list[int]:
    """Decode unsigned LEB128 varints from a slice [start, end) of raw bytes."""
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


def decodeVarints(data: bytes | bytearray) -> list[int]:
    """Decode unsigned LEB128 varints into a list of ints."""
    return decodeVarintsSlice(data, 0, len(data))


def encodeDeltaVarints(values: Sequence[int] | array[int]) -> bytes:
    """Delta- and varint-encode a non-decreasing sequence of non-negative integers."""
    buf = bytearray()
    prev = 0
    for val in values:
        encodeVarint(val - prev, buf)
        prev = val
    return bytes(buf)


def decodeDeltaVarintsSlice(data: bytes | bytearray, start: int, end: int) -> list[int]:
    """Decode delta+varint integers from a slice [start, end) of raw bytes."""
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


def decodeDeltaVarints(data: bytes | bytearray) -> list[int]:
    """Decode a byte buffer written by encodeDeltaVarints back into a list of ints."""
    return decodeDeltaVarintsSlice(data, 0, len(data))


def bm25Idf(docCount: int, docFreq: int) -> float:
    """Compute BM25 IDF value matching both segment builds and global search."""
    return math.log(1.0 + (docCount - docFreq + 0.5) / (docFreq + 0.5))


def bm25fImpact(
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


def encodePostingBlockChunk(
    chunk: Sequence[tuple[int, float, int]],
    docLengths: Sequence[int] | Mapping[int, int],
    avgDocLength: float,
    idf: float,
    k1: float,
    b: float,
) -> tuple[bytes, bytes, bytes, float]:
    """Encode one block of (docId, weightedTf, fieldMask) triples and return exact float16 maxScore."""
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

        clamped = F16_MAX if wtf > F16_MAX else wtf
        _F16_PACK_INTO(tfBuf, posIdx * 2, clamped)
        qWtf = _F16_UNPACK_FROM(tfBuf, posIdx * 2)[0]

        m = mask
        while m >= 0x80:
            maskBuf.append((m & 0x7F) | 0x80)
            m >>= 7
        maskBuf.append(m)

        score = bm25fImpact(idf, qWtf, docLengths[docId], avgDocLength, k1, b)
        if score > blockMax:
            blockMax = score

    return bytes(docBuf), bytes(tfBuf), bytes(maskBuf), blockMax


def packPostingBlocksBytes(
    entries: Sequence[tuple[int, float, int]],
    docLengths: Sequence[int] | Mapping[int, int],
    avgDocLength: float,
    idf: float,
    k1: float,
    b: float,
    blockSize: int,
) -> tuple[bytes, int, float]:
    """Pack sorted (docId, weightedTf, fieldMask) postings directly into postings.bin bytes."""
    out = bytearray()
    blockCount = 0
    termMax = 0.0

    for start in range(0, len(entries), blockSize):
        chunk = entries[start : start + blockSize]
        docData, tfData, maskData, blockMax = encodePostingBlockChunk(
            chunk, docLengths, avgDocLength, idf, k1, b
        )
        if blockMax > termMax:
            termMax = blockMax

        out.extend(
            _POST_BLK_HDR_PACK(
                chunk[-1][0],
                len(chunk),
                round(blockMax, 6),
                len(docData),
                len(tfData),
                len(maskData),
            )
        )
        out.extend(docData)
        out.extend(tfData)
        out.extend(maskData)
        blockCount += 1

    return bytes(out), blockCount, round(termMax, 6)


def packPositionRawBytes(entries: Sequence[tuple[int, bytes]]) -> bytes:
    """Pack sorted (docId, rawDeltaVarintPosBytes) pairs into positions.bin bytes."""
    docBuf = bytearray()
    lenBuf = bytearray()
    dataBuf = bytearray()
    prevDoc = 0

    for docId, rawChunk in entries:
        encodeVarint(docId - prevDoc, docBuf)
        prevDoc = docId
        encodeVarint(len(rawChunk), lenBuf)
        dataBuf.extend(rawChunk)

    return (
        _POS_HDR_PACK(len(docBuf), len(lenBuf), len(dataBuf))
        + docBuf
        + lenBuf
        + dataBuf
    )
