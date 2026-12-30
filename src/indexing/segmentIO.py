from __future__ import annotations

import json
import struct
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from compression import zstd

from .indexBuilder import DocMeta, IndexSegment, PositionList, PostingBlock, TermInfo

# Fixed binary headers (little-endian) shared between SegmentWriterWorker & SegmentMerger.
_TERM_FIXED_STRUCT = struct.Struct("<IIffQIIQI")
_POST_BLK_HDR_STRUCT = struct.Struct("<IHfIII")
_POS_HDR_STRUCT = struct.Struct("<III")
_DOCMETA_STRUCT = struct.Struct("<16sdIHHHHHIB")
_DOCSTORE_IDX_STRUCT = struct.Struct("<QI")

DOCSTORE_BLOCK_SIZE = 128


@dataclass(slots=True)
class DisplayDoc:
    """Human-readable display card stored in zstd-blocked docstore.bin."""

    url: str
    title: str
    snippet: str
    lang: str = ""


@dataclass(slots=True)
class TermBinEntry:
    """Disk header entry read from terms.bin."""

    term: str
    docFreq: int
    totalTf: int
    idf: float
    maxScore: float
    postOffset: int
    postByteLen: int
    blockCount: int
    posOffset: int
    posByteLen: int


def writeDocStore(
    docs: list[DisplayDoc],
    outDir: Path,
    blockSize: int = DOCSTORE_BLOCK_SIZE,
    compressionLevel: int = 3,
) -> int:
    """Write display docs into zstd-compressed docstore.bin + fixed-width docstore.idx."""
    dataPath = outDir / "docstore.bin"
    idxPath = outDir / "docstore.idx"
    offset = 0
    with dataPath.open("wb") as df, idxPath.open("wb") as ix:
        for start in range(0, len(docs), blockSize):
            chunk = docs[start : start + blockSize]
            lines = [
                json.dumps(
                    {
                        "url": d.url,
                        "title": d.title,
                        "snippet": d.snippet,
                        "lang": d.lang,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                for d in chunk
            ]
            compressed = zstd.compress(
                "\n".join(lines).encode("utf-8"), level=compressionLevel
            )
            df.write(compressed)
            blen = len(compressed)
            ix.write(_DOCSTORE_IDX_STRUCT.pack(offset, blen))
            offset += blen
    return offset


def readDocStoreRecord(
    segDir: Path, docId: int, blockSize: int = DOCSTORE_BLOCK_SIZE
) -> DisplayDoc:
    """O(1) seek and decompress a single display record from docstore.bin."""
    blockIdx = docId // blockSize
    inBlockIdx = docId % blockSize
    with (segDir / "docstore.idx").open("rb") as ix:
        ix.seek(blockIdx * _DOCSTORE_IDX_STRUCT.size)
        offset, blen = _DOCSTORE_IDX_STRUCT.unpack(ix.read(_DOCSTORE_IDX_STRUCT.size))
    with (segDir / "docstore.bin").open("rb") as df:
        df.seek(offset)
        raw = zstd.decompress(df.read(blen))
    line = raw.splitlines()[inBlockIdx]
    obj = json.loads(line)
    return DisplayDoc(
        url=obj["url"],
        title=obj["title"],
        snippet=obj["snippet"],
        lang=obj.get("lang", ""),
    )


def iterDocStoreRecords(segDir: Path) -> Iterator[DisplayDoc]:
    """Stream all DisplayDoc records sequentially from docstore.bin (decompresses each block once)."""
    idxSize = _DOCSTORE_IDX_STRUCT.size
    idxData = (segDir / "docstore.idx").read_bytes()
    with (segDir / "docstore.bin").open("rb") as df:
        for pos in range(0, len(idxData), idxSize):
            offset, blen = _DOCSTORE_IDX_STRUCT.unpack_from(idxData, pos)
            df.seek(offset)
            raw = zstd.decompress(df.read(blen))
            for line in raw.splitlines():
                obj = json.loads(line)
                yield DisplayDoc(
                    url=obj["url"],
                    title=obj["title"],
                    snippet=obj["snippet"],
                    lang=obj.get("lang", ""),
                )


def writeDocMeta(docs: list[DocMeta], outDir: Path) -> None:
    """Write compact DocMeta records into docmeta.bin."""
    with (outDir / "docmeta.bin").open("wb") as f:
        for d in docs:
            fl = d.fieldLengths
            langBytes = d.lang.encode("utf-8")[:255]
            f.write(
                _DOCMETA_STRUCT.pack(
                    d.urlHash.ljust(16, b"\x00")[:16],
                    d.authorityScore,
                    d.totalLength,
                    min(65535, fl.get("title", 0)),
                    min(65535, fl.get("h1", 0)),
                    min(65535, fl.get("url", 0)),
                    min(65535, fl.get("h2h3", 0)),
                    min(65535, fl.get("description", 0)),
                    fl.get("body", 0),
                    len(langBytes),
                )
            )
            if langBytes:
                f.write(langBytes)


def readDocMeta(segDir: Path) -> list[DocMeta]:
    """Read all DocMeta records sequentially from docmeta.bin."""
    out: list[DocMeta] = []
    recSize = _DOCMETA_STRUCT.size
    data = (segDir / "docmeta.bin").read_bytes()
    idx = 0
    end = len(data)
    docId = 0
    while idx < end:
        (
            urlHash,
            authorityScore,
            totalLength,
            titleLen,
            h1Len,
            urlLen,
            h2h3Len,
            descLen,
            bodyLen,
            langLen,
        ) = _DOCMETA_STRUCT.unpack_from(data, idx)
        idx += recSize
        lang = data[idx : idx + langLen].decode("utf-8") if langLen else ""
        idx += langLen
        out.append(
            DocMeta(
                docId=docId,
                urlHash=urlHash,
                authorityScore=authorityScore,
                fieldLengths={
                    "title": titleLen,
                    "h1": h1Len,
                    "url": urlLen,
                    "h2h3": h2h3Len,
                    "description": descLen,
                    "body": bodyLen,
                },
                totalLength=totalLength,
                lang=lang,
            )
        )
        docId += 1
    return out


def packPostingBlocks(blocks: list[PostingBlock]) -> bytes:
    """Serialize a term's PostingBlock list into contiguous bytes for postings.bin."""
    buf = bytearray()
    for blk in blocks:
        buf.extend(
            _POST_BLK_HDR_STRUCT.pack(
                blk.lastDocId,
                blk.docCount,
                blk.maxScore,
                len(blk.docIdsData),
                len(blk.weightedTfsData),
                len(blk.fieldMasksData),
            )
        )
        buf.extend(blk.docIdsData)
        buf.extend(blk.weightedTfsData)
        buf.extend(blk.fieldMasksData)
    return bytes(buf)


def unpackPostingBlocks(data: bytes, blockCount: int) -> list[PostingBlock]:
    """Deserialize blockCount PostingBlocks from a slice of postings.bin."""
    hdrSize = _POST_BLK_HDR_STRUCT.size
    blocks: list[PostingBlock] = []
    idx = 0
    for _ in range(blockCount):
        lastDocId, docCount, maxScore, docLen, tfLen, maskLen = (
            _POST_BLK_HDR_STRUCT.unpack_from(data, idx)
        )
        idx += hdrSize
        docIdsData = data[idx : idx + docLen]
        idx += docLen
        weightedTfsData = data[idx : idx + tfLen]
        idx += tfLen
        fieldMasksData = data[idx : idx + maskLen]
        idx += maskLen
        blocks.append(
            PostingBlock(
                lastDocId=lastDocId,
                docCount=docCount,
                maxScore=maxScore,
                docIdsData=docIdsData,
                weightedTfsData=weightedTfsData,
                fieldMasksData=fieldMasksData,
            )
        )
    return blocks


def packPositionList(posList: PositionList) -> bytes:
    """Serialize a term's PositionList for positions.bin."""
    hdr = _POS_HDR_STRUCT.pack(
        len(posList.docIdsData),
        len(posList.lengthsData),
        len(posList.positionsData),
    )
    return hdr + posList.docIdsData + posList.lengthsData + posList.positionsData


def unpackPositionList(data: bytes) -> PositionList:
    """Deserialize a single PositionList from a slice of positions.bin."""
    hdrSize = _POS_HDR_STRUCT.size
    docLen, lenLen, posLen = _POS_HDR_STRUCT.unpack_from(data, 0)
    idx = hdrSize
    docIdsData = data[idx : idx + docLen]
    idx += docLen
    lengthsData = data[idx : idx + lenLen]
    idx += lenLen
    positionsData = data[idx : idx + posLen]
    return PositionList(
        docIdsData=docIdsData,
        lengthsData=lengthsData,
        positionsData=positionsData,
    )


def writeTermEntry(
    f,
    term: str,
    info: TermInfo,
    postOffset: int,
    postByteLen: int,
    blockCount: int,
    posOffset: int,
    posByteLen: int,
) -> None:
    """Write one sorted dictionary record to terms.bin."""
    termBytes = term.encode("utf-8")
    f.write(struct.pack("<H", len(termBytes)))
    f.write(termBytes)
    f.write(
        _TERM_FIXED_STRUCT.pack(
            info.docFreq,
            info.totalTf,
            info.idf,
            info.maxScore,
            postOffset,
            postByteLen,
            blockCount,
            posOffset,
            posByteLen,
        )
    )


def iterTermsBin(segDir: Path) -> Iterator[TermBinEntry]:
    """Stream sorted TermBinEntry headers sequentially from terms.bin."""
    fixedSize = _TERM_FIXED_STRUCT.size
    u16 = struct.Struct("<H")
    with (segDir / "terms.bin").open("rb") as f:
        while True:
            lenRaw = f.read(2)
            if not lenRaw:
                break
            (termLen,) = u16.unpack(lenRaw)
            term = f.read(termLen).decode("utf-8")
            (
                docFreq,
                totalTf,
                idf,
                maxScore,
                postOffset,
                postByteLen,
                blockCount,
                posOffset,
                posByteLen,
            ) = _TERM_FIXED_STRUCT.unpack(f.read(fixedSize))
            yield TermBinEntry(
                term=term,
                docFreq=docFreq,
                totalTf=totalTf,
                idf=idf,
                maxScore=maxScore,
                postOffset=postOffset,
                postByteLen=postByteLen,
                blockCount=blockCount,
                posOffset=posOffset,
                posByteLen=posByteLen,
            )


def writeSegmentFiles(
    segment: IndexSegment,
    displayDocs: list[DisplayDoc],
    outDir: str | Path,
    shardId: int | None = None,
) -> dict[str, int]:
    """Persist an IndexSegment + matching displayDocs to a directory atomically by convention."""
    target = Path(outDir)
    target.mkdir(parents=True, exist_ok=True)

    # Align displayDocs with segment.docs ordering (remapped if sortByAuthority=True).
    includePositions = bool(segment.positions)
    writeDocMeta(segment.docs, target)
    docStoreBytes = writeDocStore(displayDocs, target)

    postOffset = 0
    posOffset = 0
    termsPath = target / "terms.bin"
    postPath = target / "postings.bin"
    posPath = target / "positions.bin"

    posFile = posPath.open("wb") if includePositions else None
    try:
        with termsPath.open("wb") as tf, postPath.open("wb") as pf:
            for term, info in segment.terms.items():
                blocks = segment.postings[term]
                postChunk = packPostingBlocks(blocks)
                pf.write(postChunk)
                postLen = len(postChunk)

                posLen = 0
                if posFile is not None and term in segment.positions:
                    posChunk = packPositionList(segment.positions[term])
                    posFile.write(posChunk)
                    posLen = len(posChunk)

                writeTermEntry(
                    tf,
                    term=term,
                    info=info,
                    postOffset=postOffset,
                    postByteLen=postLen,
                    blockCount=len(blocks),
                    posOffset=posOffset,
                    posByteLen=posLen,
                )
                postOffset += postLen
                posOffset += posLen
    finally:
        if posFile is not None:
            posFile.close()

    manifest = {
        "docCount": segment.docCount,
        "termCount": segment.termCount,
        "avgFieldLengths": segment.avgFieldLengths,
        "avgDocLength": segment.avgDocLength,
        "blockSize": segment.blockSize,
        "k1": segment.k1,
        "b": segment.b,
        "includePositions": includePositions,
        "docStoreBlockSize": DOCSTORE_BLOCK_SIZE,
    }
    if shardId is not None:
        manifest["shardId"] = shardId
    (target / "manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )

    return {
        "docCount": segment.docCount,
        "termCount": segment.termCount,
        "postingsBytes": postOffset,
        "positionsBytes": posOffset,
        "docStoreBytes": docStoreBytes,
        "termsBytes": termsPath.stat().st_size,
    }


def readSegmentManifest(segDir: str | Path) -> dict:
    """Load manifest.json from a segment or final shard directory."""
    return json.loads((Path(segDir) / "manifest.json").read_text(encoding="utf-8"))
