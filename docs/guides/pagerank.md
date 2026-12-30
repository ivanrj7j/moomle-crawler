# PageRank / AuthorityRank Guide (`pagerank.py`)

`pagerank.py` streams extracted Protobuf documents from SeaweedFS (`moomle-parsed`), maps every URL to a multi-tenant `authorityKey` via `authorityRules.json`, writes compact Parquet edge shards, computes AuthorityRank/PageRank offline in **DuckDB** (with virtual out-degree floor damping and optional `LN(2 + inDegree)` blending), saves `ranks.parquet`, and syncs results to PostgreSQL `authority_ranks`.

## Prerequisites

- Extracted `.pb.zst` documents stored in SeaweedFS `moomle-parsed`
- PostgreSQL running (`authority_ranks` table available) unless `--no-sync` is passed
- Authority folding rules defined in `authorityRules.json`

## How to Run

```bash
# Full run: build edge shards from S3, score in DuckDB, sync to PostgreSQL
uv run python pagerank.py

# Fast re-score (~14s): reuse existing Parquet edge shards after tweaking rules or params
uv run python pagerank.py --skip-build --replace-stale

# Test on a 10,000-page slice without writing to PostgreSQL
uv run python pagerank.py --limit 10000 --no-sync

# Score pure PageRank without virtual out-floor or in-degree blend
uv run python pagerank.py --skip-build --no-sync --virtual-out-floor 0 --no-indegree-blend
```

Logs are written to `logs/pagerank.log`. Press **`Ctrl+C`** once to stop feeding and drain in-flight tasks gracefully.

## CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--limit <N>` | `None` | Scan only `N` processed pages (default: all processed pages) |
| `--fetch-conc <N>` | `PAGERANK_FETCH_CONCURRENCY` | Concurrent SeaweedFS fetch tasks |
| `--flush-edges <N>` | `500000` | Unique edges buffered per Parquet shard before flushing |
| `--edges-dir <PATH>` | `PAGERANK_EDGES_DIR` | Directory for intermediate Parquet edge shards |
| `--ranks-path <PATH>` | `PAGERANK_RANKS_PATH` | Output Parquet path for computed authority ranks |
| `--damping <F>` | `0.85` | PageRank damping factor |
| `--max-iter <N>` | `50` | Maximum power iterations |
| `--tolerance <F>` | `1e-6` | L1 convergence tolerance |
| `--nofollow-weight <F>` | `0.0` | Weight multiplier applied to `nofollow` links |
| `--virtual-out-floor <F>` | `50.0` | Virtual out-degree floor damping partially crawled funnel hubs (`0` disables) |
| `--no-indegree-blend` | `False` | Disable post-convergence `LN(2 + inDegree)` blending |
| `--skip-build` | `False` | Skip S3 edge building and re-score existing Parquet shards in `--edges-dir` |
| `--no-sync` | `False` | Write `ranks.parquet` without syncing to PostgreSQL `authority_ranks` |
| `--replace-stale` | `False` | Truncate `authority_ranks` inside the sync transaction before upserting |

## Related `src/config.py` Sections

See [configuration.md](configuration.md) for:
- **PageRank:** `PAGERANK_FETCH_CONCURRENCY`, `PAGERANK_BUFFER_SIZE`, `PAGERANK_EDGES_DIR`, `PAGERANK_RANKS_PATH`
- **PostgreSQL & SeaweedFS:** `DATABASE_URL`, `S3_ENDPOINT`, `S3_PARSED_BUCKET`

## Operational Notes

- **`authorityRules.json`:** scopes multi-tenant platforms (YouTube channels, GitHub repos, language-subdomain wikis, `@handle` sites, reserved system paths) so unrelated creators do not share a single domain score.
- **Fast iteration:** once Parquet edge shards are built, re-running with `--skip-build --replace-stale` re-folds prefix rules, re-converges DuckDB, and refreshes PostgreSQL in seconds without re-reading SeaweedFS.
- **Why `virtualOutFloor=50.0`:** prevents partially crawled mega-hubs (high inbound, very few crawled outbound edges) from funneling disproportionate rank into a handful of linked pages.
