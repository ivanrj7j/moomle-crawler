# Configuration Reference (`src/config.py`)

All runtime constants live in `src/config.py`. On import, `_loadDotEnv()` populates unset environment variables from a local `.env` file (copied from `.env.example`), so environment variables take precedence over defaults.

---

## Crawler & Network

| Constant | Default | Description |
| --- | --- | --- |
| `TIMEOUT` | `15` | Total per-request timeout in seconds (connect + read + body) |
| `REQUESTER_CONCURRENCY` | `125` | Maximum concurrent HTTP requests in `RequesterWorker` |
| `DEFAULT_HEADERS` | `{"User-Agent": "moomle/0.1.0 ..."}` | Default HTTP headers sent on every crawl request |

## Parser & Compression

| Constant | Default | Description |
| --- | --- | --- |
| `PARSER_CONCURRENCY` | `16` | Worker threads/tasks in `ParserWorker` for HTML parsing, extraction, and compression |
| `COMPRESSION_LEVEL` | `6` | `zstd` compression level used when compressing parsed/raw HTML bodies (higher = smaller, slower) |

## Frontier & Politeness

| Constant | Default | Description |
| --- | --- | --- |
| `FAST_REQUEST_RATIO` | `4` | Fast-queue URLs dispatched per polite (`429`'d) URL when both queues are ready |
| `FAST_WINDOW` | `125` | Max distinct active hosts rotated through the O(1) fast-queue round-robin ring |
| `POLITENESS_DELAY` | `0.8` | Base delay (seconds) between consecutive requests to a rate-limited host in `MercatorFrontier` |
| `POLITENESS_COOLDOWN` | `60` | Seconds a host stays in the polite queue after its most recent HTTP `429` |
| `BACKOFF_FACTOR` | `2.0` | Exponential multiplier on consecutive debounced HTTP `429` responses |
| `MAX_BACKOFF_DELAY` | `60.0` | Upper cap (seconds) for exponential backoff and `Retry-After` delays |
| `MAX_POLITE_PER_HOST` | `200` | Maximum queued URLs retained per rate-limited host in `MercatorFrontier` |

## Circuit Breaker

| Constant | Default | Description |
| --- | --- | --- |
| `CIRCUIT_BREAKER_STREAK` | `5` | Consecutive hard failures (`401`/`403`/`405`/`5xx`/timeouts/SSL/network) before marking a host dead |
| `CIRCUIT_BREAKER_MIN_REQUESTS` | `10` | Minimum total outcomes (`ok + fail`) before evaluating the failure-ratio breaker |
| `CIRCUIT_BREAKER_FAIL_RATIO` | `0.8` | Failure ratio (including soft `404`/`410`/`400`) that trips the breaker once min requests are met |

## PostgreSQL

| Constant | Default | Env Override | Description |
| --- | --- | --- | --- |
| `DATABASE_URL` | `postgresql://moomle:change_me_local_dev@localhost:5432/moomle` | `DATABASE_URL` | `asyncpg` connection DSN |
| `POSTGRES_URL_BATCH_SIZE` | `2_000` | — | Discovered URLs buffered before batch-inserting into `urls` |
| `POSTGRES_URL_FLUSH_INTERVAL` | `5.0` | — | Max seconds to wait before flushing a partial URL batch |
| `POSTGRES_SUBMITTED_KEYS_MAX` | `250_000` | — | Rolling LRU cap on canonical URL keys cached in `PostgresURLWorker` |
| `POSTGRES_MARK_CRAWLED_BATCH_SIZE` | `1000` | — | Crawled URLs buffered before batch-updating `status='crawled'` |
| `RAW_PAGE_META_BATCH_SIZE` | `500` | — | Uploaded raw-page metadata rows buffered before batch-inserting |
| `RAW_PAGE_META_FLUSH_INTERVAL` | `5.0` | — | Max seconds before flushing a partial raw-page metadata batch |

## SeaweedFS (S3-Compatible Object Storage)

| Constant | Default | Env Override | Description |
| --- | --- | --- | --- |
| `S3_ENDPOINT` | `http://localhost:8333` | `S3_ENDPOINT` | S3-compatible HTTP endpoint |
| `SEAWEED_MASTER_URL` | `http://localhost:9333` | `SEAWEED_MASTER_URL` | SeaweedFS master endpoint polled by `SeaweedMonitor` (`/vol/status`) |
| `S3_BUCKET` | `moomle-pages` | `S3_BUCKET` | Temporary bucket for `zstd`-compressed raw HTML (`pages/<url_hash>.zst`) |
| `S3_PARSED_BUCKET` | `moomle-parsed` | `S3_PARSED_BUCKET` | Canonical bucket for `zstd`-compressed Protobuf `ExtractedPage` blobs (`docs/<urlHash>.pb.zst`) |
| `S3_ACCESS_KEY` | `""` | `S3_ACCESS_KEY` | Optional S3 access key (empty for local unauthenticated SeaweedFS) |
| `S3_SECRET_KEY` | `""` | `S3_SECRET_KEY` | Optional S3 secret key |
| `S3_UPLOAD_CONCURRENCY` | `16` | — | Concurrent async S3 uploads in `ObjectStorageWorker` |
| `S3_PARSED_UPLOAD_CONCURRENCY` | `24` | — | Concurrent serialize/compress/upload tasks in `ExtractedStorageWorker` |
| `S3_DELETE_CONCURRENCY` | `24` | — | Concurrent async S3 deletes in `ObjectDeleterWorker` |

## Apache Kafka

| Constant | Default | Env Override | Description |
| --- | --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9094` | `KAFKA_BOOTSTRAP_SERVERS` | Comma-separated Kafka broker addresses |
| `KAFKA_URLS_TOPIC` | `urls-to-crawl` | — | Host-keyed topic dispatching crawl jobs to consumers |
| `KAFKA_TARGET_ACTIVE_URLS` | `100_000` | — | Active (unconsumed) URL target maintained by the refiller |
| `KAFKA_REFILL_BATCH_SIZE` | `25_000` | — | Max pending rows claimed from PostgreSQL per refill pass |
| `KAFKA_CLAIM_WINDOW_MULTIPLIER` | `2` | — | Candidate-window multiplier used for host-interleaved claiming |
| `KAFKA_REFILL_INTERVAL` | `5.0` | — | Seconds between Kafka backlog checks in the URL refiller |
| `KAFKA_CONSUMER_GROUP_ID` | `moomle-crawler` | `KAFKA_CONSUMER_GROUP_ID` | Consumer group ID for `KafkaURLConsumerWorker` |
| `KAFKA_JOB_BUFFER_SIZE` | `30_000` | — | Pre-fetched crawl jobs held in RAM by `KafkaURLConsumerWorker` |
| `KAFKA_AUTO_OFFSET_RESET` | `"earliest"` | — | Starting offset when a consumer group has no committed offset |
| `KAFKA_RAW_PAGES_TOPIC` | `raw-pages` | — | Topic carrying JSON claim-check pointers for raw HTML blobs |
| `KAFKA_RAW_PAGES_GROUP_ID` | `moomle-raw-pages-processor` | `KAFKA_RAW_PAGES_GROUP_ID` | Consumer group ID for downstream extraction workers |
| `KAFKA_RAW_PAGES_TARGET_ACTIVE` | `5_000` | — | Active claim-check pointer target maintained in `raw-pages` |
| `KAFKA_RAW_PAGES_REFILL_BATCH_SIZE` | `2_500` | — | Max stored `raw_pages` rows claimed per refill pass |
| `KAFKA_RAW_PAGES_REFILL_INTERVAL` | `5.0` | — | Seconds between `raw-pages` backlog checks |
| `RAW_PAGE_DECOMPRESS_CONCURRENCY` | `48` | — | Concurrent fetch + decompress tasks in `RawPageDecompressorWorker` |
| `RAW_PAGE_DECOMPRESS_BUFFER_SIZE` | `256` | — | Bounded queue depth for decompressed HTML (~300 KB avg each) |

## PageRank

| Constant | Default | Description |
| --- | --- | --- |
| `PAGERANK_FETCH_CONCURRENCY` | `48` | Concurrent SeaweedFS fetch + decode tasks when scanning `moomle-parsed` |
| `PAGERANK_BUFFER_SIZE` | `512` | Bounded queue depth for fetched Protobuf docs and edge-writer input |
| `PAGERANK_EDGES_DIR` | `"data/pagerank/edges"` | Local directory for intermediate `zstd`-compressed Parquet edge shards |
| `PAGERANK_RANKS_PATH` | `"data/pagerank/ranks.parquet"` | Local Parquet snapshot path for computed AuthorityRank scores |

## Indexing

| Constant | Default | Description |
| --- | --- | --- |
| `INDEX_FETCH_CONCURRENCY` | `96` | Concurrent SeaweedFS fetch tasks streaming raw `.pb.zst` docs into `index.py` |
| `INDEX_BUFFER_SIZE` | `4096` | Bounded queue depth between reader, tokenizer pool, and segment writer |
| `INDEX_PROCESSES` | `12` | Worker processes for parallel `zstd` decode, Protobuf parse, and tokenization |
| `INDEX_SEGMENT_DOCS` | `5_000` | Documents buffered per immutable LSM segment before flushing |
| `INDEX_SHARD_COUNT` | `4` | Number of horizontal shards output by `SegmentMerger` (`docId % shardCount`) |
| `INDEX_SEGMENTS_DIR` | `"data/index/segments"` | Local directory holding intermediate flushed LSM segments |
| `INDEX_SHARDS_DIR` | `"data/index"` | Local root directory holding merged shards (`shard_0..shard_{N-1}`) |

## Search & Ranking

| Constant | Default | Description |
| --- | --- | --- |
| `SEARCH_TOP_K` | `150` | Candidate pool depth retrieved via Block-Max WAND before reranking |
| `SEARCH_RESULTS_LIMIT` | `10` | Default final hydrated results returned for page 1 |
| `SEARCH_PR_ALPHA` | `0.12` | PageRank log-authority weight (`final = bm25f + alpha * prLog`) |
| `SEARCH_HOST_CAP` | `2` | Max results allowed per site on page 1 (target domain gets `+1` on domain queries) |
| `TERM_INDEX_STRIDE` | `32` | Sparse `terms.idx` anchor stride (1 anchor stored every N sorted terms in `terms.bin`) |

## Logging

| Constant | Default | Description |
| --- | --- | --- |
| `LOG_DIR` | `"logs"` | Output directory for buffered log files (auto-created, gitignored) |
| `LOG_FLUSH_SIZE` | `1000` | Buffered log entries accumulated before flushing to disk |
