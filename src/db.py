from __future__ import annotations

import asyncpg

COUNT_PROCESSED_RAW_PAGES_SQL = (
    "SELECT COUNT(*) FROM raw_pages WHERE status = 'processed'"
)

COUNT_UNINDEXED_RAW_PAGES_SQL = (
    "SELECT COUNT(*) FROM raw_pages WHERE status = 'processed' AND indexed_at IS NULL"
)

COUNT_UNRANKED_RAW_PAGES_SQL = (
    "SELECT COUNT(*) FROM raw_pages WHERE status = 'processed' AND pagerank_at IS NULL"
)

SCAN_PROCESSED_RAW_PAGES_SQL = """
    SELECT url_hash
    FROM raw_pages
    WHERE status = 'processed'
      AND ($1::bytea IS NULL OR url_hash > $1::bytea)
    ORDER BY url_hash
    LIMIT $2
"""

SCAN_UNINDEXED_RAW_PAGES_SQL = """
    SELECT url_hash
    FROM raw_pages
    WHERE status = 'processed'
      AND indexed_at IS NULL
      AND ($1::bytea IS NULL OR url_hash > $1::bytea)
    ORDER BY url_hash
    LIMIT $2
"""

SCAN_UNRANKED_RAW_PAGES_SQL = """
    SELECT url_hash
    FROM raw_pages
    WHERE status = 'processed'
      AND pagerank_at IS NULL
      AND ($1::bytea IS NULL OR url_hash > $1::bytea)
    ORDER BY url_hash
    LIMIT $2
"""

RAW_PAGE_STATUS_COUNTS_SQL = (
    "SELECT status, count(*) AS cnt FROM raw_pages GROUP BY status"
)

ENSURE_INDEXED_AT_COLUMN_SQL = (
    "ALTER TABLE raw_pages ADD COLUMN IF NOT EXISTS indexed_at TIMESTAMPTZ"
)

ENSURE_UNINDEXED_INDEX_SQL = """
    CREATE INDEX IF NOT EXISTS idx_raw_pages_unindexed
        ON raw_pages (url_hash)
        WHERE status = 'processed' AND indexed_at IS NULL
"""

RESET_INDEXED_AT_SQL = (
    "UPDATE raw_pages SET indexed_at = NULL WHERE indexed_at IS NOT NULL"
)


ENSURE_PAGERANK_AT_COLUMN_SQL = (
    "ALTER TABLE raw_pages ADD COLUMN IF NOT EXISTS pagerank_at TIMESTAMPTZ"
)

ENSURE_UNRANKED_INDEX_SQL = """
    CREATE INDEX IF NOT EXISTS idx_raw_pages_unranked
        ON raw_pages (url_hash)
        WHERE status = 'processed' AND pagerank_at IS NULL
"""

RESET_PAGERANK_AT_SQL = (
    "UPDATE raw_pages SET pagerank_at = NULL WHERE pagerank_at IS NOT NULL"
)


async def ensureIndexProgressSchema(pool: asyncpg.Pool) -> None:
    """Idempotently add raw_pages.indexed_at and its partial index for resumable indexing."""
    async with pool.acquire() as conn:
        await conn.execute(ENSURE_INDEXED_AT_COLUMN_SQL)
        await conn.execute(ENSURE_UNINDEXED_INDEX_SQL)


async def ensurePageRankProgressSchema(pool: asyncpg.Pool) -> None:
    """Idempotently add raw_pages.pagerank_at and its partial index for resumable PageRank."""
    async with pool.acquire() as conn:
        await conn.execute(ENSURE_PAGERANK_AT_COLUMN_SQL)
        await conn.execute(ENSURE_UNRANKED_INDEX_SQL)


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
