# Moomle Crawler

![Python](https://img.shields.io/badge/Python-3.14-3776AB?logo=python&logoColor=white)
![uv](https://img.shields.io/badge/uv-managed-DE5FE9?logo=uv&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Rust](https://img.shields.io/badge/Rust-PyO3%20%2F%20Index-000000?logo=rust&logoColor=white)
![Ruff](https://img.shields.io/badge/code%20style-ruff-D7FF64?logo=ruff&logoColor=black)
![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit&logoColor=white)

## About the Project

**Moomle** is a horizontally scalable, containerized web crawler and distributed search engine engineered for high single-node efficiency and millisecond-scale query latency on commodity hardware.

Traditional open-source search engines and multi-worker crawlers often bog down under database row-lock contention (`SELECT ... FOR UPDATE`), raw HTML storage bloat, and heavy batch Hadoop/MapReduce pipelines with multi-second query times. Moomle replaces those bottlenecks with:

- **Host-keyed event streaming** via **Apache Kafka (KRaft)** and local per-domain politeness min-heaps for lock-free horizontal scaling.
- **High-throughput async crawling** using `aiohttp`, C-accelerated HTML5 parsing (`selectolax` / Lexbor), and ephemeral **`zstd`-compressed** HTML streams to cut persistent storage overhead by over 85%.
- **Pre-fetch semantic frontier filtering** in **Rust (PyO3)** paired with a memory-mapped Bloom filter and closed-loop **EWMA** domain politeness throttling to avoid wasting bandwidth on low-value boilerplate pages.
- **Millisecond distributed retrieval** via sharded, memory-mapped **Rust LSM** inverted indexes using **FST** term dictionaries, **SIMD-BP128** compression, **Block-Max WAND** pruning, offline **PageRank + BM25F**, and broker-level semantic reranking.

This repository hosts the Moomle crawler, parsing/compression pipeline, runtime utilities, and local Docker infrastructure. For the full architectural design and benchmarks plan, see [docs/Moomle_ Web Crawler and Search Engine (Project Proposal).pdf](docs/Moomle_%20Web%20Crawler%20and%20Search%20Engine%20(Project%20Proposal).pdf).

---

## Installation & Setup

### Prerequisites

- **Git**
- **[uv](https://docs.astral.sh/uv/)** (manages Python and dependencies automatically)
- **Python 3.14** (required for stdlib `compression.zstd` — pinned in `.python-version` and installed automatically by `uv`)
- **Docker Desktop** *(optional for now — needed to run Kafka and PostgreSQL)*

### 1. Clone the Repository

```bash
git clone https://github.com/ivanrj7j/moomle-crawler.git
cd moomle-crawler
```

### 2. Install Python Dependencies

```bash
uv sync
```

This creates `.venv/` and installs everything locked in `uv.lock` (including dev tools like `ruff` and `pre-commit`).

### 3. Configure Environment Variables *(for Docker services)*

Copy `.env.example` to `.env` and update `POSTGRES_PASSWORD` (and any ports if needed):

**PowerShell (Windows):**
```powershell
Copy-Item .env.example .env
```

**macOS / Linux:**
```bash
cp .env.example .env
```

### 4. Start Kafka & PostgreSQL *(optional)*

```bash
docker compose up -d
docker compose ps
docker compose logs kafka-init
```

This starts:
- **Kafka (KRaft)** on `localhost:9094` (internal container listener: `kafka:9092`)
- **Kafka topics** via `kafka-init`:
  - `urls-to-crawl` (4 partitions)
  - `raw-pages` (4 partitions, 1-hour retention, capped at ~900 MB/partition)
  - `parsed-documents` (4 partitions)
- **PostgreSQL 17** on `localhost:5432` initialized from `docker/postgres/init.sql` (`documents` and `domain_stats` tables)

*(Note: `main.py` currently runs purely in-memory and does not require Kafka/PostgreSQL to be up yet.)*

### 5. Run the Crawler

```bash
uv run main.py
```

`main.py` loads `seed.txt`, spawns the `RequesterWorker` and `ParserWorker` pools, prints queue depth and completion rates every `reportInterval` seconds, stops once `targetPages` pages are parsed, and writes logs to `logs/moomle.log`.

---

## Configuration

### `src/config.py`

| Setting | Default | Description |
| :--- | :--- | :--- |
| `COMPRESSION_LEVEL` | `6` | `zstd` compression level used by `Compressor` |
| `TIMEOUT` | `15` | Default HTTP request timeout (seconds) for `Requester` / `RequesterWorker` |
| `LOG_DIR` | `"logs"` | Default directory for log files (auto-created, gitignored) |
| `LOG_FLUSH_SIZE` | `1000` | Number of buffered log entries before auto-flushing to disk |
| `DEFAULT_HEADERS` | `moomle/0.1.0 ...` | Default `User-Agent` header sent on requests |

### `main.py`

| Setting | Default | Description |
| :--- | :--- | :--- |
| `targetPages` | `1000` | Stop once this many pages have been parsed |
| `requesterConcurrency` | `20` | Number of concurrent fetch tasks |
| `parserConcurrency` | `10` | Number of concurrent parse/compress tasks |
| `maxQueuedUrls` | `200` | Max pending URLs buffered in `requestWorker.inQueue` |
| `reportInterval` | `2.0` | Seconds between progress log lines |
| `seedFile` | `Path("seed.txt")` | Seed URL list (one URL per line) |

---

## Development

### Pre-commit Hooks

Install the Git hooks (managed through `uv` — runs `ruff check --fix`, `ruff format`, `uv lock --check`, `pre-commit-hooks`, and `gitleaks`):

```bash
uv run --frozen pre-commit install
uv run --frozen pre-commit install-hooks
```

Run checks manually:

```bash
uv run --frozen ruff check src/ main.py
uv run --frozen pre-commit run --all-files
```

*(Code convention: custom identifiers use `camelCase`, and `F401` is ignored in `__init__.py` so plain package re-exports work without `__all__`.)*

---

## Project Structure

```text
moomle-crawler/
├── docker/
│   └── postgres/
│       └── init.sql            # Initial documents & domain_stats schema
├── docs/
│   └── Moomle_ Web Crawler and Search Engine (Project Proposal).pdf
├── src/
│   ├── crawler/
│   │   └── requester.py        # Shared aiohttp ClientSession wrapper
│   ├── exceptions/
│   │   └── crawler.py          # RequestFailed, AlreadyStarted
│   ├── parser/
│   │   ├── compressor.py       # zstd HTML compressor
│   │   ├── parser.py           # Combined DOM parse, compress, link extract
│   │   ├── urlExtractor.py     # Anchor extraction via selectolax
│   │   └── urlParser.py        # URL validation, joining & blocker rules
│   ├── workers/
│   │   ├── monitor.py          # Queue depth & completion rate monitor
│   │   ├── parser.py           # ParserWorker (offloads via asyncio.to_thread)
│   │   ├── requester.py        # RequesterWorker (shared Requester pool)
│   │   └── worker.py           # Abstract Worker base class
│   ├── config.py               # Central runtime constants
│   ├── context.py              # Shared Context dataclass
│   └── logger.py               # Buffered async Logger (writes to logs/)
├── .env.example                # Template environment variables for Docker
├── .pre-commit-config.yaml     # Pre-commit hooks (uv + ruff + gitleaks)
├── .python-version             # Pinned Python 3.14
├── docker-compose.yml          # Kafka (KRaft) + kafka-init + PostgreSQL 17
├── main.py                     # Seed frontier crawl runner
├── pyproject.toml              # Project metadata, dependencies & ruff config
├── seed.txt                    # 77 verified crawler-friendly seed URLs
└── uv.lock                     # Locked dependency graph
```

## Authors

- Ivan Raphel Jaison
- Mathew Antony
- Ananya Gopal
