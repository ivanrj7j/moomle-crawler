from __future__ import annotations

import aiohttp

import src.config as config


class SeaweedMonitor:
    """Queries SeaweedFS master /vol/status for live object count and storage size."""

    def __init__(
        self,
        masterUrl: str = config.SEAWEED_MASTER_URL,
        bucket: str = config.S3_BUCKET,
        timeoutSec: float = 5.0,
    ):
        """Initialize SeaweedFS volume monitor for the given master URL and bucket collection."""
        self._masterUrl = masterUrl.rstrip("/")
        self._bucket = bucket
        self._timeout = aiohttp.ClientTimeout(total=timeoutSec)
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        """Open the shared HTTP session used to poll the SeaweedFS master."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self._timeout)

    async def stop(self) -> None:
        """Close the HTTP session."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _fetchVolumes(self) -> tuple[dict | None, str | None]:
        """Fetch raw /vol/status JSON from the SeaweedFS master."""
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        url = f"{self._masterUrl}/vol/status"
        try:
            async with self._session.get(url) as resp:
                resp.raise_for_status()
                return await resp.json(), None
        except Exception as error:
            return None, f"{type(error).__name__}: {error}"

    def _aggregateBucket(self, data: dict, bucket: str) -> dict:
        """Sum live object count, bytes, allocated bytes, and volume count for bucket."""
        fileCount = 0
        deleteCount = 0
        allocatedBytes = 0
        deletedBytes = 0
        volumeCount = 0

        dataCenters = data.get("Volumes", {}).get("DataCenters", {}) or {}
        for racks in dataCenters.values():
            for nodes in (racks or {}).values():
                for vols in (nodes or {}).values():
                    for vol in vols or []:
                        if vol.get("Collection") != bucket:
                            continue
                        fileCount += int(vol.get("FileCount", 0))
                        deleteCount += int(vol.get("DeleteCount", 0))
                        allocatedBytes += int(vol.get("Size", 0))
                        deletedBytes += int(vol.get("DeletedByteCount", 0))
                        volumeCount += 1

        return {
            "bucket": bucket,
            "objectCount": max(0, fileCount - deleteCount),
            "sizeBytes": max(0, allocatedBytes - deletedBytes),
            "allocatedBytes": allocatedBytes,
            "deletedCount": deleteCount,
            "deletedBytes": deletedBytes,
            "volumeCount": volumeCount,
            "error": None,
        }

    def _errorResult(self, bucket: str, error: str) -> dict:
        """Return a zeroed bucket snapshot carrying the fetch error string."""
        return {
            "bucket": bucket,
            "objectCount": 0,
            "sizeBytes": 0,
            "allocatedBytes": 0,
            "deletedCount": 0,
            "deletedBytes": 0,
            "volumeCount": 0,
            "error": error,
        }

    async def snapshot(self) -> dict:
        """Return live object count, live bytes, allocated bytes, and volume count for bucket."""
        data, error = await self._fetchVolumes()
        if error is not None or data is None:
            return self._errorResult(self._bucket, error or "unknown error")
        return self._aggregateBucket(data, self._bucket)

    async def snapshotBuckets(
        self,
        buckets: tuple[str, ...] = (config.S3_BUCKET, config.S3_PARSED_BUCKET),
    ) -> dict[str, dict]:
        """Return {bucket: stats} for multiple buckets using a single /vol/status call."""
        data, error = await self._fetchVolumes()
        if error is not None or data is None:
            return {b: self._errorResult(b, error or "unknown error") for b in buckets}
        return {b: self._aggregateBucket(data, b) for b in buckets}
