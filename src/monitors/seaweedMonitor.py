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

    async def snapshot(self) -> dict:
        """Return live object count, live bytes, allocated bytes, and volume count for bucket."""
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        url = f"{self._masterUrl}/vol/status"
        try:
            async with self._session.get(url) as resp:
                resp.raise_for_status()
                data = await resp.json()
        except Exception as error:
            return {
                "bucket": self._bucket,
                "objectCount": 0,
                "sizeBytes": 0,
                "allocatedBytes": 0,
                "deletedCount": 0,
                "deletedBytes": 0,
                "volumeCount": 0,
                "error": f"{type(error).__name__}: {error}",
            }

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
                        if vol.get("Collection") != self._bucket:
                            continue
                        fileCount += int(vol.get("FileCount", 0))
                        deleteCount += int(vol.get("DeleteCount", 0))
                        allocatedBytes += int(vol.get("Size", 0))
                        deletedBytes += int(vol.get("DeletedByteCount", 0))
                        volumeCount += 1

        return {
            "bucket": self._bucket,
            "objectCount": max(0, fileCount - deleteCount),
            "sizeBytes": max(0, allocatedBytes - deletedBytes),
            "allocatedBytes": allocatedBytes,
            "deletedCount": deleteCount,
            "deletedBytes": deletedBytes,
            "volumeCount": volumeCount,
            "error": None,
        }
