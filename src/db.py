from __future__ import annotations

import asyncpg

COUNT_PROCESSED_RAW_PAGES_SQL = (
    "SELECT COUNT(*) FROM raw_pages WHERE status = 'processed'"
)

SCAN_PROCESSED_RAW_PAGES_SQL = """
    SELECT url_hash
    FROM raw_pages
    WHERE status = 'processed'
      AND ($1::bytea IS NULL OR url_hash > $1::bytea)
    ORDER BY url_hash
    LIMIT $2
"""

RAW_PAGE_STATUS_COUNTS_SQL = (
    "SELECT status, count(*) AS cnt FROM raw_pages GROUP BY status"
)


async def attachOrCreatePool(
    existing: asyncpg.Pool | None,
    dsn: str,
    *,
    minSize: int = 1,
    maxSize: int = 2,
) -> tuple[asyncpg.Pool, bool]:
    """Return (pool, ownsPool), reusing existing if provided or opening a new pool."""
    if existing is not None:
        return existing, False
    pool = await asyncpg.create_pool(dsn=dsn, min_size=minSize, max_size=maxSize)
    return pool, True
