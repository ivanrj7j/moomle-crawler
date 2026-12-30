# Moomle

![Python](https://img.shields.io/badge/Python-3.14-3776AB?logo=python&logoColor=white)
![uv](https://img.shields.io/badge/uv-managed-DE5FE9?logo=uv&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![SeaweedFS](https://img.shields.io/badge/SeaweedFS-S3-2496ED)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0-FFF000?logo=duckdb&logoColor=black)
![Ruff](https://img.shields.io/badge/code%20style-ruff-D7FF64?logo=ruff&logoColor=black)
![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit&logoColor=white)

**Moomle** is a single-node-efficient, horizontally scalable web crawler and ranked search engine built on commodity hardware. It replaces lock-heavy database queues, raw HTML bloat, and batch MapReduce jobs with host-keyed Kafka streams, async Python workers, C-accelerated HTML parsing (`selectolax`), `zstd`-compressed Protobuf storage on SeaweedFS, DuckDB authority ranking, and an authority-sorted sharded inverted index with exact **Block-Max WAND** pruning.

For the full project proposal and progress report, see:
- [Project Proposal PDF](docs/Moomle_%20Web%20Crawler%20and%20Search%20Engine%20(Project%20Proposal).pdf)
- [Technical Progress Report (XeLaTeX)](docs/moomle_progress_report.tex)

---

## Documentation & Guides

Detailed usage instructions, CLI flags, runtime behavior, and configuration references live under **[docs/guides/](docs/guides/README.md)**:

- **[Crawler Guide](docs/guides/crawler.md)** — running and tuning `main.py`
- **[Extractor Guide](docs/guides/extractor.md)** — running `extract.py` (HTML → Protobuf `.pb.zst`)
- **[PageRank Guide](docs/guides/pagerank.md)** — running `pagerank.py` (`authorityKey` + DuckDB scoring)
- **[Indexing & Search Guide](docs/guides/indexing.md)** — running `index.py`, shard layout, and querying via `ShardSearcher` + `Reranker`
- **[Configuration Reference](docs/guides/configuration.md)** — all `src/config.py` constants and `.env` overrides

Dated engineering logs and deep analysis live in [`docs/logs/`](docs/logs/) and [`docs/findings/`](docs/findings/).

---

## Quick Start

### Prerequisites

- **Git**
- **[uv](https://docs.astral.sh/uv/)** (installs Python 3.14 from `.python-version` automatically)
- **Docker Desktop** (for PostgreSQL, Apache Kafka, and SeaweedFS)

### 1. Clone & Install

```bash
git clone https://github.com/ivanrj7j/moomle-crawler.git
cd moomle-crawler
uv sync
```

### 2. Configure Environment

```powershell
# PowerShell (Windows)
Copy-Item .env.example .env
```

```bash
# macOS / Linux
cp .env.example .env
```

Set `POSTGRES_PASSWORD` (and any custom ports/URLs) in `.env`.

### 3. Start Infrastructure Services

```bash
docker compose up -d
docker compose ps
```

Starts:
- **PostgreSQL 17** (`postgres-moomle`) — `urls`, `raw_pages`, `authority_ranks`
- **Apache Kafka (KRaft)** (`moomle-kafka`, `:9094`) — `urls-to-crawl`, `raw-pages`, `parsed-documents`
- **SeaweedFS S3** (`moomle-seaweedfs`, `:8333` / master `:9333`) — `moomle-pages` (temp raw HTML) and `moomle-parsed` (canonical `.pb.zst` docs)

### 4. Run the Pipeline

Each stage runs independently — see the linked guide above for flags and options:

1. `uv run python main.py` — crawl pages into PostgreSQL + SeaweedFS ([guide](docs/guides/crawler.md))
2. `uv run python extract.py` — extract clean Protobuf documents ([guide](docs/guides/extractor.md))
3. `uv run python pagerank.py` — compute multi-tenant AuthorityRank in DuckDB ([guide](docs/guides/pagerank.md))
4. `uv run python index.py` — build 4 authority-sorted search shards + `terms.idx` ([guide](docs/guides/indexing.md))

---

## Development

```bash
# Install pre-commit hooks (ruff lint/format, gitleaks, uv.lock check)
uv run --frozen pre-commit install
uv run --frozen pre-commit install-hooks

# Run checks manually
uv run --frozen ruff check src/ main.py extract.py pagerank.py index.py
uv run --frozen pre-commit run --all-files
```

---

## Project Structure

```text
moomle-crawler/
├── docker/postgres/init.sql    # Database schema initialization
├── docs/
│   ├── guides/                 # Per-script guides & full config reference
│   ├── findings/               # Web graph EDA & search validation reports
│   ├── logs/                   # Dated engineering logs
│   ├── moomle_progress_report.tex
│   └── Moomle_ Web Crawler and Search Engine (Project Proposal).pdf
├── proto/                      # Protobuf schemas (ExtractedPage)
├── src/
│   ├── crawler/                # Async aiohttp requester & dead-host tracking
│   ├── exceptions/             # Shared custom exceptions
│   ├── extractor/              # Lexbor HTML content & metadata extraction
│   ├── frontier/               # Hybrid URLFrontier & Mercator politeness queues
│   ├── indexing/               # Tokenizer, IndexBuilder, SegmentMerger, TermIndex, BMW search, Reranker
│   ├── models/                 # Internal dataclasses & schemas
│   ├── monitors/               # Resource, worker, Kafka, SeaweedFS & raw-pages monitors
│   ├── pagerank/               # authorityKey mapping & DuckDB AuthorityRank scorer
│   ├── parser/                 # zstd compressor, URL parser/blacklist, link extractor
│   ├── tui/                    # Shared Textual TUI dashboards
│   ├── workers/                # Async & multiprocess pipeline workers
│   ├── config.py               # Central runtime constants (see docs/guides/configuration.md)
│   ├── context.py              # Shared runtime context
│   └── logger.py               # Buffered async file logger
├── authorityRules.json         # Multi-tenant authority folding rules
├── blacklist.txt               # Crawl URL exclusion regex rules
├── docker-compose.yml          # Kafka, PostgreSQL 17 & SeaweedFS stack
├── seed.txt                    # Initial crawl seeds
├── main.py                     # Stage 1: Crawler
├── extract.py                  # Stage 2: Extractor
├── pagerank.py                 # Stage 3: AuthorityRank / PageRank
├── index.py                    # Stage 4: Lexical indexer & shard merger
├── pyproject.toml              # Project metadata, dependencies & ruff config
└── uv.lock                     # Locked dependency graph
```

## Authors

- Ivan Raphel Jaison
- Mathew Antony
- Ananya Gopal
