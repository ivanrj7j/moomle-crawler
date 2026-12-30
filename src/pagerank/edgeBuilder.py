from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

import src.config as config

from .authorityKey import (
    DEFAULT_RULES_PATH,
    AuthorityRules,
    authorityKey,
    loadAuthorityRules,
)

if TYPE_CHECKING:
    from ..models import ExtractedPage

EDGE_SCHEMA = pa.schema(
    [
        ("srcKey", pa.string()),
        ("dstKey", pa.string()),
        ("linkCount", pa.uint32()),
        ("nofollowCount", pa.uint32()),
    ]
)


class EdgeBuilder:
    """Extracts authorityKey-level outbound edges from ExtractedPage messages into Parquet shards."""

    def __init__(
        self,
        outputDir: str | Path = config.PAGERANK_EDGES_DIR,
        flushEdgeThreshold: int = 500_000,
        includeSelfLoops: bool = False,
        compression: str = "zstd",
        shardPrefix: str = "edges",
        rules: AuthorityRules | None = None,
        rulesPath: str | Path = DEFAULT_RULES_PATH,
        resume: bool = True,
    ):
        """Initialize the edge aggregator and Parquet shard output settings."""
        if flushEdgeThreshold <= 0:
            raise ValueError("flushEdgeThreshold must be positive")
        self._outputDir = Path(outputDir)
        self._flushEdgeThreshold = flushEdgeThreshold
        self._includeSelfLoops = includeSelfLoops
        self._compression = compression
        self._shardPrefix = shardPrefix
        self._resume = resume
        self._rules = rules if rules is not None else loadAuthorityRules(rulesPath)

        # Aggregate (srcKey, dstKey) -> [linkCount, nofollowCount] inside each shard.
        self._counts: dict[tuple[str, str], list[int]] = {}
        self._writtenShards: list[Path] = []
        self._authorityCache: dict[str, str] = {}
        self._pendingUrlHashes: list[bytes] = []
        self._flushedUrlHashes: list[bytes] = []
        self._nextShardIndex = self._scanNextShardIndex() if resume else 0

        self.pagesProcessed = 0
        self.linksSeen = 0
        self.edgesWritten = 0
        self.skippedSelf = 0
        self.skippedEmpty = 0

    def _scanNextShardIndex(self) -> int:
        """Scan existing Parquet edge shards so resumed runs never overwrite prior shards."""
        prefix = f"{self._shardPrefix}_"
        maxIdx = -1
        if not self._outputDir.is_dir():
            return 0
        for entry in self._outputDir.iterdir():
            if (
                not entry.is_file()
                or not entry.name.startswith(prefix)
                or entry.suffix != ".parquet"
            ):
                continue
            stemSuffix = entry.stem[len(prefix) :]
            if stemSuffix.isdigit():
                maxIdx = max(maxIdx, int(stemSuffix))
        return maxIdx + 1

    def takeFlushedHashes(self) -> list[bytes]:
        """Pop all url_hash digests from shards that have safely flushed to disk."""
        if not self._flushedUrlHashes:
            return []
        hashes = self._flushedUrlHashes
        self._flushedUrlHashes = []
        return hashes

    @property
    def outputDir(self) -> Path:
        return self._outputDir

    @property
    def flushEdgeThreshold(self) -> int:
        return self._flushEdgeThreshold

    def __enter__(self) -> EdgeBuilder:
        """Enter context manager."""
        return self

    def __exit__(self, excType, excVal, excTb) -> None:
        """Flush any remaining buffered edges on context exit."""
        self.close()

    def _resolveKey(self, url: str) -> str:
        """Resolve authorityKey with a small bounded cache to avoid repeat parsing."""
        cached = self._authorityCache.get(url)
        if cached is not None:
            return cached
        key = authorityKey(url, rules=self._rules)
        if len(self._authorityCache) >= 100_000:
            self._authorityCache.clear()
        self._authorityCache[url] = key
        return key

    def addLink(
        self,
        srcKey: str,
        dstUrl: str,
        *,
        nofollow: bool = False,
    ) -> bool:
        """Record a single outbound edge from srcKey to dstUrl; return True if kept."""
        self.linksSeen += 1
        if not srcKey or not dstUrl:
            self.skippedEmpty += 1
            return False

        dstKey = self._resolveKey(dstUrl)
        if not dstKey:
            self.skippedEmpty += 1
            return False
        if not self._includeSelfLoops and srcKey == dstKey:
            self.skippedSelf += 1
            return False

        pair = (srcKey, dstKey)
        entry = self._counts.get(pair)
        if entry is None:
            self._counts[pair] = [1, 1 if nofollow else 0]
        else:
            entry[0] += 1
            if nofollow:
                entry[1] += 1
        return True

    def addPage(self, page: ExtractedPage) -> int:
        """Extract all outbound edges from an ExtractedPage and auto-flush when threshold is met."""
        self.pagesProcessed += 1
        if page.urlHash:
            self._pendingUrlHashes.append(bytes(page.urlHash))
        srcKey = authorityKey(page.url, rules=self._rules)
        if not srcKey:
            return 0

        added = 0
        for link in page.outboundLinks:
            if self.addLink(srcKey, link.url, nofollow=link.nofollow):
                added += 1

        if len(self._counts) >= self._flushEdgeThreshold:
            self.flush()
        return added

    def flush(self) -> Path | None:
        """Write buffered aggregated edges to a compressed Parquet shard and clear the buffer."""
        if not self._counts:
            return None

        self._outputDir.mkdir(parents=True, exist_ok=True)
        shardIdx = self._nextShardIndex
        shardPath = self._outputDir / f"{self._shardPrefix}_{shardIdx:05d}.parquet"

        srcKeys: list[str] = []
        dstKeys: list[str] = []
        linkCounts: list[int] = []
        nofollowCounts: list[int] = []
        for (srcKey, dstKey), (cnt, nfCnt) in self._counts.items():
            srcKeys.append(srcKey)
            dstKeys.append(dstKey)
            linkCounts.append(cnt)
            nofollowCounts.append(nfCnt)

        table = pa.table(
            {
                "srcKey": pa.array(srcKeys, type=pa.string()),
                "dstKey": pa.array(dstKeys, type=pa.string()),
                "linkCount": pa.array(linkCounts, type=pa.uint32()),
                "nofollowCount": pa.array(nofollowCounts, type=pa.uint32()),
            },
            schema=EDGE_SCHEMA,
        )
        pq.write_table(table, shardPath, compression=self._compression)

        self._nextShardIndex += 1
        self.edgesWritten += len(self._counts)
        self._counts.clear()
        self._writtenShards.append(shardPath)
        if self._pendingUrlHashes:
            self._flushedUrlHashes.extend(self._pendingUrlHashes)
            self._pendingUrlHashes.clear()
        return shardPath

    def close(self) -> list[Path]:
        """Flush any remaining edges and release any remaining pending hashes."""
        self.flush()
        if self._pendingUrlHashes:
            self._flushedUrlHashes.extend(self._pendingUrlHashes)
            self._pendingUrlHashes.clear()
        return list(self._writtenShards)

    def stats(self) -> dict[str, int]:
        """Return cumulative extraction, filtering, and Parquet shard counters."""
        return {
            "pagesProcessed": self.pagesProcessed,
            "linksSeen": self.linksSeen,
            "uniqueEdgesInBuffer": len(self._counts),
            "edgesWritten": self.edgesWritten,
            "shardsWritten": len(self._writtenShards),
            "skippedSelf": self.skippedSelf,
            "skippedEmpty": self.skippedEmpty,
        }
