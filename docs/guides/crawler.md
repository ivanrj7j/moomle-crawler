# Crawler Guide (`main.py`)

`main.py` runs the asynchronous web crawler with a hybrid `URLFrontier` (O(1) windowed round-robin fast ring + `MercatorFrontier` for HTTP `429` cooldowns + low-priority archive queue), per-host circuit breaker, Kafka/PostgreSQL/SeaweedFS persistence, and an interactive Textual TUI.

## Prerequisites

- Dependencies installed via `uv sync`
- Docker services running (`docker compose up -d`): PostgreSQL, Apache Kafka (KRaft), and SeaweedFS
- Seed URLs in `seed.txt` (one `http(s)` URL per line) and optional regex filters in `blacklist.txt`

## How to Run

```bash
# Default: infinite crawl with interactive Textual TUI
uv run python main.py

# Stop after parsing 10,000 pages
uv run python main.py --limit 10000

# Plain stdout logging (no TUI)
uv run python main.py --no-tui --limit 5000
```

Press **`Ctrl+C`** once to stop feeding new URLs and drain in-flight tasks gracefully; press twice to force-exit. Logs are written to `logs/moomle.log`.

## CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--no-tui` | `False` | Disable the interactive terminal UI and log to plain stdout |
| `--limit <N>` | `None` | Stop after parsing `N` pages (must be positive; default runs until `Ctrl+C`) |

## Script-Level Defaults (`main.py`)

| Variable | Default | Description |
| --- | --- | --- |
| `targetDownloads` | `10000` | Default target counter shown when not overridden by CLI |
| `runLabel` | `"c125-w125"` | Run identifier printed in startup logs and the TUI header |
| `requesterConcurrency` | `config.REQUESTER_CONCURRENCY` | Concurrent HTTP fetch workers (`TCPConnector` uses `max(100, concurrency * 2)`) |
| `parserConcurrency` | `config.PARSER_CONCURRENCY` | Concurrent parse/compress tasks and dedicated parser threads |
| `frontQueueCount` | `3` | Priority front queues inside `MercatorFrontier` |
| `backQueueCount` | `requesterConcurrency * 3` | Max active host back queues in `MercatorFrontier` |
| `fastPerPolite` | `config.FAST_REQUEST_RATIO` | Fast-to-polite pop ratio when both queues are ready |
| `fastWindow` | `config.FAST_WINDOW` | Max distinct hosts rotated through the fast-queue active ring |
| `politenessDelay` | `config.POLITENESS_DELAY` | Minimum delay between consecutive requests to a rate-limited host |
| `politenessCooldown` | `config.POLITENESS_COOLDOWN` | Duration a host stays in `MercatorFrontier` after an HTTP `429` |
| `maxQueuedUrls` | `5` | Bounded `requestWorker.inQueue` depth for backpressure |
| `reportInterval` | `2.0` | Seconds between progress log lines |
| `seedWaitTimeout` | `4.0` | Seconds to wait for initial seed URLs before starting normal refill |
| `seedFile` | `Path("seed.txt")` | Seed URL file path |

## Related `src/config.py` Sections

See [configuration.md](configuration.md) for exact defaults and descriptions of:
- **Crawler & Network:** `TIMEOUT`, `REQUESTER_CONCURRENCY`, `DEFAULT_HEADERS`
- **Parser & Compression:** `PARSER_CONCURRENCY`, `COMPRESSION_LEVEL`
- **Frontier & Politeness:** `FAST_REQUEST_RATIO`, `FAST_WINDOW`, `POLITENESS_DELAY`, `POLITENESS_COOLDOWN`, `BACKOFF_FACTOR`, `MAX_BACKOFF_DELAY`, `MAX_POLITE_PER_HOST`
- **Circuit Breaker:** `CIRCUIT_BREAKER_STREAK`, `CIRCUIT_BREAKER_MIN_REQUESTS`, `CIRCUIT_BREAKER_FAIL_RATIO`
- **PostgreSQL, SeaweedFS & Kafka:** URL batching, `S3_BUCKET`, `KAFKA_URLS_TOPIC`, `KAFKA_RAW_PAGES_TOPIC`

## Operational Notes

- Use `blacklist.txt` to block noisy/binary/non-HTML hosts without restarting code changes.
- Host-interleaved claiming in PostgreSQL (`_CLAIM_SQL`) and the bounded 250k rolling LRU (`POSTGRES_SUBMITTED_KEYS_MAX`) prevent head-of-line stalls and unbounded RAM growth on long crawls.
- The TUI provides two tabs (`MAIN` and `RESOURCES`) including live CPU, RAM, network, and disk I/O Braille graphs.
