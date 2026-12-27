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
REQUESTER_CONCURRENCY = 125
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
FAST_WINDOW = 125
# Base delay (seconds) between consecutive requests to a rate-limited host in MercatorFrontier.
POLITENESS_DELAY = 0.8
# Seconds a host remains in the polite queue after its most recent HTTP 429 response.
POLITENESS_COOLDOWN = 60
# Multiplier applied on consecutive debounced HTTP 429 responses.
BACKOFF_FACTOR = 2.0
# Upper cap (seconds) for exponential backoff and Retry-After delays.
MAX_BACKOFF_DELAY = 60.0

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
POSTGRES_URL_BATCH_SIZE = 10_000
# Maximum seconds to wait after the first buffered URL before flushing a partial batch to Postgres.
POSTGRES_URL_FLUSH_INTERVAL = 10.0
# Number of crawled URLs buffered before batch-updating status='crawled' in Postgres.
POSTGRES_MARK_CRAWLED_BATCH_SIZE = 1000

# --- Apache Kafka ---
# Comma-separated broker addresses (overridable via environment variable).
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
# Topic used to dispatch crawl jobs from PostgreSQL to crawler consumers.
KAFKA_URLS_TOPIC = "urls-to-crawl"
# Target number of active (unconsumed) URL messages kept in Kafka by the refiller.
KAFKA_TARGET_ACTIVE_URLS = 100_000
# Maximum number of pending rows claimed from PostgreSQL per refill pass.
KAFKA_REFILL_BATCH_SIZE = 25_000
# Seconds between Kafka backlog checks in the refiller loop.
KAFKA_REFILL_INTERVAL = 5.0
# Consumer group ID used by KafkaURLConsumerWorker (and queried by the refiller for lag).
KAFKA_CONSUMER_GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP_ID", "moomle-crawler")
# Target number of jobs kept pre-fetched in RAM by KafkaURLConsumerWorker (and frontier high-water mark).
KAFKA_JOB_BUFFER_SIZE = 30_000
# Where a brand-new consumer group starts reading when no offset is committed yet ("earliest" | "latest").
KAFKA_AUTO_OFFSET_RESET = "earliest"

# --- Logging ---
# Directory where buffered log files are written.
LOG_DIR = "logs"
# Number of buffered log entries accumulated before flushing to disk.
LOG_FLUSH_SIZE = 1000
