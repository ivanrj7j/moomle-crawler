from __future__ import annotations

import mmap
import os
import struct
from bisect import bisect_right
from pathlib import Path

import src.config as config

from .codec import TERM_FIXED_STRUCT, TERM_LEN_STRUCT
from .segmentIO import TermBinEntry

_MAGIC = b"MTIX"
_VERSION = 1
_HDR_STRUCT = struct.Struct("<4sIII")
_TERM_LEN_STRUCT = TERM_LEN_STRUCT
_TERM_LEN_UNPACK = TERM_LEN_STRUCT.unpack_from
_TERM_FIXED_SIZE = TERM_FIXED_STRUCT.size
_TERM_FIXED_UNPACK = TERM_FIXED_STRUCT.unpack_from
_ANCHOR_OFF_STRUCT = struct.Struct("<Q")
_ANCHOR_OFF_UNPACK = _ANCHOR_OFF_STRUCT.unpack_from

TERM_INDEX_FILENAME = "terms.idx"


def buildShardTermIndex(
    shardDir: str | Path, stride: int | None = None
) -> dict[str, int]:
    """Build a compact sparse sorted-block index (terms.idx) over a shard's terms.bin.

    Mirrors Lucene's .tip -> .tim two-tier dictionary: one anchor byte string and
    terms.bin offset is recorded every `stride` terms so runtime lookups run via
    C-speed bisect + a tiny mmap block scan instead of scanning the full dictionary.
    """
    if stride is None:
        stride = config.TERM_INDEX_STRIDE
    if stride <= 0:
        raise ValueError("stride must be positive")

    targetDir = Path(shardDir)
    termsPath = targetDir / "terms.bin"
    idxPath = targetDir / TERM_INDEX_FILENAME
    tmpPath = targetDir / f"{TERM_INDEX_FILENAME}.tmp"

    data = termsPath.read_bytes()
    size = len(data)
    pos = 0
    termCount = 0
    anchorCount = 0
    buf = bytearray(_HDR_STRUCT.size)

    while pos < size:
        entryStart = pos
        (termLen,) = _TERM_LEN_UNPACK(data, pos)
        pos += 2
        termRaw = data[pos : pos + termLen]
        pos += termLen + _TERM_FIXED_SIZE

        if termCount % stride == 0:
            buf.extend(_TERM_LEN_STRUCT.pack(termLen))
            buf.extend(termRaw)
            buf.extend(_ANCHOR_OFF_STRUCT.pack(entryStart))
            anchorCount += 1
        termCount += 1

    _HDR_STRUCT.pack_into(buf, 0, _MAGIC, _VERSION, stride, anchorCount)
    tmpPath.write_bytes(buf)
    os.replace(tmpPath, idxPath)

    return {
        "termCount": termCount,
        "anchorCount": anchorCount,
        "stride": stride,
        "indexBytes": len(buf),
    }


class TermIndex:
    """Memory-mapped sparse term dictionary for O(log A + stride) exact lookups in terms.bin."""

    def __init__(self, shardDir: str | Path):
        self._shardDir = Path(shardDir)
        idxPath = self._shardDir / TERM_INDEX_FILENAME
        termsPath = self._shardDir / "terms.bin"

        idxData = idxPath.read_bytes()
        magic, version, stride, anchorCount = _HDR_STRUCT.unpack_from(idxData, 0)
        if magic != _MAGIC or version != _VERSION:
            raise ValueError(
                f"Invalid term index header in {idxPath}: magic={magic!r}, version={version}"
            )

        anchors: list[bytes] = []
        offsets: list[int] = []
        pos = _HDR_STRUCT.size
        for _ in range(anchorCount):
            (termLen,) = _TERM_LEN_UNPACK(idxData, pos)
            pos += 2
            anchors.append(idxData[pos : pos + termLen])
            pos += termLen
            (off,) = _ANCHOR_OFF_UNPACK(idxData, pos)
            pos += 8
            offsets.append(off)

        self._stride = stride
        self._anchors = anchors
        self._offsets = offsets
        self._termsFile = termsPath.open("rb")
        try:
            self._termsSize = termsPath.stat().st_size
            self._mmap: mmap.mmap | None = (
                mmap.mmap(self._termsFile.fileno(), 0, access=mmap.ACCESS_READ)
                if self._termsSize > 0
                else None
            )
        except BaseException:
            self._termsFile.close()
            raise

    @property
    def anchorCount(self) -> int:
        return len(self._anchors)

    @property
    def stride(self) -> int:
        return self._stride

    def close(self) -> None:
        if self._mmap is not None:
            self._mmap.close()
            self._mmap = None
        self._termsFile.close()

    def __enter__(self) -> TermIndex:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def lookup(self, term: str) -> TermBinEntry | None:
        """Look up one exact term in terms.bin via bisect + bounded mmap block scan."""
        mm = self._mmap
        if mm is None or not self._anchors:
            return None

        target = term.encode("utf-8")
        anchorIdx = bisect_right(self._anchors, target) - 1
        if anchorIdx < 0:
            return None

        pos = self._offsets[anchorIdx]
        size = self._termsSize
        limit = self._stride

        for _ in range(limit):
            if pos >= size:
                return None
            (termLen,) = _TERM_LEN_UNPACK(mm, pos)
            pos += 2
            termRaw = mm[pos : pos + termLen]
            pos += termLen

            if termRaw == target:
                vals = _TERM_FIXED_UNPACK(mm, pos)
                return TermBinEntry(term, *vals)
            if termRaw > target:
                return None
            pos += _TERM_FIXED_SIZE

        return None

    def lookupMany(self, terms: set[str] | list[str]) -> dict[str, TermBinEntry]:
        """Resolve multiple exact terms into a {term: TermBinEntry} mapping."""
        out: dict[str, TermBinEntry] = {}
        for term in set(terms):
            entry = self.lookup(term)
            if entry is not None:
                out[term] = entry
        return out
