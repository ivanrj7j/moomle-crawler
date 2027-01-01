import os
from pathlib import Path

_DEFAULT_ENV_PATH = Path(__file__).resolve().parent.parent / ".env"


def _loadDotEnv(path: Path = _DEFAULT_ENV_PATH) -> None:
    """Populate os.environ from a local .env file for keys not already set."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


_loadDotEnv()

# --- Crawler & Network ---
# Total per-request timeout in seconds (connect + read + body).
TIMEOUT = 15
# Maximum number of concurrent HTTP requests in RequesterWorker.
REQUESTER_CONCURRENCY = 250
# Default HTTP headers sent with every crawl request.
DEFAULT_HEADERS = {
    "User-Agent": "moomle/0.1.0 (educational search engine; https://github.com/ivanrj7j/moomle)"
}

# --- Parser & Compression ---
# Number of worker threads in ParserWorker for HTML parsing, extraction, and compression.
PARSER_CONCURRENCY = 16
# Zstandard compression level used when storing parsed HTML bodies (higher = smaller, slower).
COMPRESSION_LEVEL = 6

# --- Frontier & Politeness ---
# Number of fast-queue URLs dispatched per polite (429'd) URL when both queues are ready.
FAST_REQUEST_RATIO = 4
# Maximum number of distinct active hosts rotated through the fast-queue round-robin ring.
FAST_WINDOW = 250
# Latency-based dynamic tiering thresholds (EWMA ms and minimum ok ratio).
HOST_FAST_LATENCY_MS = 800.0
HOST_SLOW_LATENCY_MS = 2500.0
HOST_FAST_MIN_OK_RATE = 0.80
HOST_TIER_EWMA_ALPHA = 0.30
# Fast-tier pops dispatched per normal/unseen pop when both tiers are non-empty.
HOST_FAST_BURST_RATIO = 3
# Base delay (seconds) between consecutive requests to a rate-limited host in MercatorFrontier.
POLITENESS_DELAY = 0.8
# Seconds a host remains in the polite queue after its most recent HTTP 429 response.
POLITENESS_COOLDOWN = 60
# Multiplier applied on consecutive debounced HTTP 429 responses.
BACKOFF_FACTOR = 2.0
# Upper cap (seconds) for exponential backoff and Retry-After delays.
MAX_BACKOFF_DELAY = 60.0
# Maximum queued URLs retained in MercatorFrontier per rate-limited host (prevents polite-queue bloat).
MAX_POLITE_PER_HOST = 200

# --- Circuit Breaker ---
# Consecutive hard failures (401/403/405/5xx/timeouts/SSL/network) before marking a host dead.
CIRCUIT_BREAKER_STREAK = 5
# Minimum total outcomes (ok + fail) before evaluating the failure-ratio breaker.
CIRCUIT_BREAKER_MIN_REQUESTS = 10
# Failure ratio (including soft 404/410/400) that trips the breaker once MIN_REQUESTS is met.
CIRCUIT_BREAKER_FAIL_RATIO = 0.8

# --- PostgreSQL ---
# Asyncpg connection DSN (loaded from environment or local .env).
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://moomle:change_me_local_dev@localhost:5432/moomle",
)
# Number of discovered URLs buffered before batch-inserting into Postgres.
POSTGRES_URL_BATCH_SIZE = 2_000
# Maximum seconds to wait after the first buffered URL before flushing a partial batch to Postgres.
POSTGRES_URL_FLUSH_INTERVAL = 5.0
# Maximum canonical URL keys cached in memory by PostgresURLWorker to curb RAM growth on long runs.
POSTGRES_SUBMITTED_KEYS_MAX = 250_000
# Number of crawled URLs buffered before batch-updating status='crawled' in Postgres.
POSTGRES_MARK_CRAWLED_BATCH_SIZE = 1000
# Number of uploaded raw-page metadata rows buffered before batch-inserting into Postgres.
RAW_PAGE_META_BATCH_SIZE = 500
# Maximum seconds to wait after the first raw-page metadata row before flushing to Postgres.
RAW_PAGE_META_FLUSH_INTERVAL = 5.0

# --- SeaweedFS (S3-Compatible Object Storage) ---
# HTTP endpoint for the S3-compatible object store.
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:8333")
# SeaweedFS master HTTP endpoint used by SeaweedMonitor (/vol/status).
SEAWEED_MASTER_URL = os.getenv("SEAWEED_MASTER_URL", "http://localhost:9333")
# Bucket holding zstd-compressed HTML blobs (pages/<url_hash>.zst).
S3_BUCKET = os.getenv("S3_BUCKET", "moomle-pages")
# Bucket holding zstd-compressed Protobuf ExtractedPage blobs (docs/<urlHash>.pb.zst).
S3_PARSED_BUCKET = os.getenv("S3_PARSED_BUCKET", "moomle-parsed")
# Optional S3 credentials (leave empty for unauthenticated local SeaweedFS).
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "")
# Number of concurrent async S3 upload tasks in ObjectStorageWorker.
S3_UPLOAD_CONCURRENCY = 16
# Number of concurrent serialize/compress/upload tasks in ExtractedStorageWorker.
S3_PARSED_UPLOAD_CONCURRENCY = 24
# Number of concurrent async S3 delete tasks in ObjectDeleterWorker.
S3_DELETE_CONCURRENCY = 24

# --- Apache Kafka ---
# Comma-separated broker addresses (overridable via environment variable).
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
# Topic used to dispatch crawl jobs from PostgreSQL to crawler consumers.
KAFKA_URLS_TOPIC = "urls-to-crawl"
# Target number of active (unconsumed) URL messages kept in Kafka by the refiller.
KAFKA_TARGET_ACTIVE_URLS = 100_000
# Maximum number of pending rows claimed from PostgreSQL per refill pass.
KAFKA_REFILL_BATCH_SIZE = 25_000
# Multiplier applied to claim size to build a diverse host-interleaving candidate window in Postgres.
KAFKA_CLAIM_WINDOW_MULTIPLIER = 2
# Maximum URLs claimed per host from one Postgres candidate window (overflow is demoted in priority; None/0 disables).
KAFKA_CLAIM_MAX_PER_HOST = 15
# Seconds between Kafka backlog checks in the refiller loop.
KAFKA_REFILL_INTERVAL = 5.0
# Consumer group ID used by KafkaURLConsumerWorker (and queried by the refiller for lag).
KAFKA_CONSUMER_GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP_ID", "moomle-crawler")
# Target number of jobs kept pre-fetched in RAM by KafkaURLConsumerWorker (and frontier high-water mark).
KAFKA_JOB_BUFFER_SIZE = 30_000
# Where a brand-new consumer group starts reading when no offset is committed yet ("earliest" | "latest").
KAFKA_AUTO_OFFSET_RESET = "earliest"
# Topic carrying JSON claim-check pointers for compressed HTML blobs in SeaweedFS.
KAFKA_RAW_PAGES_TOPIC = "raw-pages"
# Consumer group ID of downstream raw-page processing workers (queried by RawPageRefillerWorker for lag).
KAFKA_RAW_PAGES_GROUP_ID = os.getenv(
    "KAFKA_RAW_PAGES_GROUP_ID", "moomle-raw-pages-processor"
)
# Target number of active (unconsumed) claim-check pointers kept in Kafka raw-pages.
KAFKA_RAW_PAGES_TARGET_ACTIVE = 5_000
# Maximum number of stored raw_pages rows claimed from PostgreSQL per refill pass.
KAFKA_RAW_PAGES_REFILL_BATCH_SIZE = 2_500
# Seconds between raw-pages Kafka backlog checks.
KAFKA_RAW_PAGES_REFILL_INTERVAL = 5.0
# Concurrent SeaweedFS fetch + zstd decompress tasks in RawPageDecompressorWorker.
RAW_PAGE_DECOMPRESS_CONCURRENCY = 48
# Bounded in-memory queue size for pointers/decompressed HTML (~300 KB/page avg uncompressed).
RAW_PAGE_DECOMPRESS_BUFFER_SIZE = 256

# --- PageRank ---
# Concurrent SeaweedFS fetch + decode tasks when reading moomle-parsed documents.
PAGERANK_FETCH_CONCURRENCY = 48
# Bounded in-memory queue depth for fetched Protobuf documents and edge writer input.
PAGERANK_BUFFER_SIZE = 512
# Local directory for intermediate zstd-compressed Parquet edge shards.
PAGERANK_EDGES_DIR = "data/pagerank/edges"
# Local Parquet snapshot path for computed AuthorityRank/PageRank scores.
PAGERANK_RANKS_PATH = "data/pagerank/ranks.parquet"

# --- Indexing ---
# Concurrent SeaweedFS fetch tasks when streaming raw .pb.zst documents into the indexer.
INDEX_FETCH_CONCURRENCY = 48
# Bounded in-memory queue depth between reader, tokenizer pool, and segment writer.
INDEX_BUFFER_SIZE = 4096
# Worker processes for parallel zstd decode + Protobuf parse + tokenization (matched to physical cores).
INDEX_PROCESSES = 8
# Raw documents batched per ProcessPoolExecutor call to amortize Windows spawn IPC/pickling overhead.
INDEX_TOKENIZE_BATCH_SIZE = 16
# Documents buffered per immutable LSM segment before flushing to disk.
INDEX_SEGMENT_DOCS = 5_000
# Number of horizontal output shards created by SegmentMerger (docId % shardCount).
INDEX_SHARD_COUNT = 12
# Local directory holding intermediate flushed LSM segments.
INDEX_SEGMENTS_DIR = "data/index/segments"
# Local directory holding final merged serving shards (shard_0..shard_N).
INDEX_SHARDS_DIR = "data/index"

# --- Search & Ranking ---
# Candidate pool depth retrieved per query from the shards via Block-Max WAND.
SEARCH_TOP_K = 150
# Default number of final hydrated results returned for page 1.
SEARCH_RESULTS_LIMIT = 10
# PageRank log-authority weight applied during hybrid BM25F scoring (final = bm25f + alpha * prLog).
SEARCH_PR_ALPHA = 0.12
# Maximum number of results allowed from a single site on page 1 (target domain gets +1 on domain queries).
SEARCH_HOST_CAP = 2
# Sparse term-index anchor stride (1 anchor stored in terms.idx every N terms in terms.bin).
TERM_INDEX_STRIDE = 32
# Persistent worker processes used by ShardSearcher for parallel multi-shard scatter-gather.
SEARCH_WORKERS = 6

# --- Logging ---
# Directory where buffered log files are written.
LOG_DIR = "logs"
# Number of buffered log entries accumulated before flushing to disk.
LOG_FLUSH_SIZE = 1000
