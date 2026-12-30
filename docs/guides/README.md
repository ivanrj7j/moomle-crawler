# Moomle Guides

Operational guides for every runnable script, the search modules, and all configuration variables.

## Pipeline Order

```text
main.py  ──►  extract.py  ──►  pagerank.py  ──►  index.py  ──►  ShardSearcher + Reranker
(crawl)       (Protobuf)       (AuthorityRank)   (4 shards)     (Block-Max WAND + Config C)
```

## Available Guides

| Guide | Covers |
| --- | --- |
| [crawler.md](crawler.md) | `main.py` — live crawling, politeness, circuit breaker, CLI flags, and tuning |
| [extractor.md](extractor.md) | `extract.py` — raw HTML → Protobuf/`.pb.zst` extraction, S3 cleanup, and stale requeue |
| [pagerank.md](pagerank.md) | `pagerank.py` — `authorityKey` link graph, DuckDB scoring, and fast re-scoring |
| [indexing.md](indexing.md) | `index.py` & `src/indexing/` — segment build, shard merge, `terms.idx`, and search API usage |
| [configuration.md](configuration.md) | Complete reference for all `src/config.py` constants and `.env` overrides |

For dated benchmarks and engineering investigations, see [`../logs/`](../logs/) and [`../findings/`](../findings/).
