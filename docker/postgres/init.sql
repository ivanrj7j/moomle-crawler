-- Moomle persistent URL registry schema.
CREATE TABLE IF NOT EXISTS urls (
    url_hash        BYTEA PRIMARY KEY,
    url             TEXT NOT NULL,
    host            TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'queued', 'crawled', 'extracted', 'failed')),
    priority        SMALLINT NOT NULL DEFAULT 0,
    discovered_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    queued_at       TIMESTAMPTZ,
    last_crawled_at TIMESTAMPTZ
);

-- Partial index keeps Kafka refill queries fast as total table size grows.
CREATE INDEX IF NOT EXISTS idx_urls_pending_dispatch
    ON urls (priority, discovered_at)
    WHERE status = 'pending';

-- Claim-check metadata for compressed HTML blobs stored in SeaweedFS (S3).
CREATE TABLE IF NOT EXISTS raw_pages (
    url_hash     BYTEA PRIMARY KEY,
    url          TEXT NOT NULL,
    blob_key     TEXT NOT NULL,
    size_bytes   INTEGER NOT NULL,
    status       TEXT NOT NULL DEFAULT 'stored'
                     CHECK (status IN ('stored', 'queued', 'processed', 'failed')),
    fetched_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    queued_at    TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,
    indexed_at   TIMESTAMPTZ,
    pagerank_at  TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_raw_pages_stored_dispatch
    ON raw_pages (fetched_at)
    WHERE status = 'stored';

CREATE INDEX IF NOT EXISTS idx_raw_pages_unindexed
    ON raw_pages (url_hash)
    WHERE status = 'processed' AND indexed_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_raw_pages_unranked
    ON raw_pages (url_hash)
    WHERE status = 'processed' AND pagerank_at IS NULL;

-- Computed AuthorityRank/PageRank scores synced from DuckDB batch runs.
CREATE TABLE IF NOT EXISTS authority_ranks (
    authority_key     TEXT PRIMARY KEY,
    rank_score        DOUBLE PRECISION NOT NULL,
    log_score         REAL NOT NULL,
    in_degree         INTEGER NOT NULL DEFAULT 0,
    out_degree        INTEGER NOT NULL DEFAULT 0,
    dofollow_in_links BIGINT NOT NULL DEFAULT 0,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_authority_ranks_score
    ON authority_ranks (rank_score DESC);
