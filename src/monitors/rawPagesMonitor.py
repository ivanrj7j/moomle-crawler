from __future__ import annotations

import asyncpg

import src.config as config

_STATUS_SQL = """
    SELECT status, count(*) AS cnt
    FROM raw_pages
    GROUP BY status
"""

_QUEUED_AGE_SQL = """
    SELECT
        COALESCE(EXTRACT(EPOCH FROM (now() - min(queued_at))), 0) AS oldest_age_sec,
        count(*) FILTER (
            WHERE queued_at < now() - make_interval(secs => $1::double precision)
        ) AS expiring_soon
    FROM raw_pages
    WHERE status = 'queued'
"""


class RawPagesMonitor:
    """Monitors raw_pages lifecycle counts and oldest queued_at age against Kafka retention."""

    def __init__(
        self,
        dsn: str = config.DATABASE_URL,
        pool: asyncpg.Pool | None = None,
        staleWarnSec: float = 3000.0,
    ):
        """Initialize the raw_pages Postgres monitor (reuses pool if provided)."""
        self._dsn = dsn
        self._pool = pool
        self._ownsPool = False
        self._staleWarnSec = staleWarnSec

    async def start(self) -> None:
        """Open a small asyncpg pool if one was not supplied."""
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                dsn=self._dsn, min_size=1, max_size=2
            )
            self._ownsPool = True

    async def stop(self) -> None:
        """Close the pool only if owned by this monitor."""
        if self._ownsPool and self._pool is not None:
            await self._pool.close()
            self._pool = None
            self._ownsPool = False

    async def snapshot(self) -> dict:
        """Return status counts, total rows, oldest queued age, and expiring-soon count."""
        if self._pool is None:
            await self.start()
        assert self._pool is not None

        try:
            async with self._pool.acquire() as conn:
                statusRows = await conn.fetch(_STATUS_SQL)
                ageRow = await conn.fetchrow(_QUEUED_AGE_SQL, self._staleWarnSec)
        except Exception as error:
            return {
                "counts": {},
                "total": 0,
                "oldestQueuedAgeSec": 0.0,
                "expiringSoonCount": 0,
                "error": f"{type(error).__name__}: {error}",
            }

        counts = {row["status"]: int(row["cnt"]) for row in statusRows}
        return {
            "counts": counts,
            "total": sum(counts.values()),
            "oldestQueuedAgeSec": round(
                float(ageRow["oldest_age_sec"]) if ageRow is not None else 0.0, 1
            ),
            "expiringSoonCount": (
                int(ageRow["expiring_soon"]) if ageRow is not None else 0
            ),
            "error": None,
        }
