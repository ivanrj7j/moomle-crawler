# Indexing & Search Guide (`index.py` & `src/indexing/`)

`index.py` streams `.pb.zst` documents from SeaweedFS (`moomle-parsed`), looks up `authorityScore` values from PostgreSQL `authority_ranks`, tokenizes documents in parallel (`ProcessPoolExecutor` with `"spawn"`), deduplicates by `contentHash`, flushes immutable LSM segments (`5,000` docs each), and runs `SegmentMerger` to produce horizontal **authority-sorted serving shards** (`shard_0..shard_{N-1}`) plus sparse **`terms.idx`** lookup indices.

## Prerequisites

- Extracted `.pb.zst` documents in SeaweedFS `moomle-parsed`
- Computed `authority_ranks` rows in PostgreSQL (produced by `pagerank.py`)

## How to Run `index.py`

```bash
# Full pipeline: build LSM segments from S3 and merge into 4 serving shards + terms.idx
uv run python index.py

# Small smoke test (1,000 docs, 500/segment, 2 shards)
uv run python index.py --limit 1000 --segment-docs 500 --shards 2

# Only build intermediate segments (defer merge)
uv run python index.py --skip-merge

# Only merge existing segments under --segments-dir into shards + terms.idx
uv run python index.py --skip-build --shards 4

# Omit positions.bin for a smaller disk footprint (disables body phrase scoring)
uv run python index.py --no-positions
```

Logs are written to `logs/index.log`. Press **`Ctrl+C`** once to stop feeding cleanly and drain active workers; press twice to force-exit.

## CLI Flags (`index.py`)

| Flag | Default | Description |
| --- | --- | --- |
| `--limit <N>` | `None` | Index only `N` processed pages (default: all processed pages) |
| `--fetch-conc <N>` | `INDEX_FETCH_CONCURRENCY` | Concurrent SeaweedFS fetch tasks |
| `--processes <N>` | `INDEX_PROCESSES` | Tokenizer worker processes |
| `--segment-docs <N>` | `INDEX_SEGMENT_DOCS` | Documents buffered per immutable LSM segment before flushing |
| `--shards <N>` | `INDEX_SHARD_COUNT` | Number of output horizontal shards (`shard_0..shard_{N-1}`) |
| `--segments-dir <PATH>` | `INDEX_SEGMENTS_DIR` | Directory for intermediate flushed LSM segments |
| `--output-dir <PATH>` | `INDEX_SHARDS_DIR` | Root directory for merged serving shards |
| `--no-positions` | `False` | Omit `positions.bin` to reduce index size |
| `--skip-build` | `False` | Skip S3 segment building and only run `SegmentMerger` |
| `--skip-merge` | `False` | Build intermediate segments without merging |

## Shard File Layout

Each merged directory (`data/index/shard_0..shard_{N-1}/`) contains:

| File | Purpose |
| --- | --- |
| `manifest.json` | Doc/term counts, average field/doc lengths, BM25F `k1`/`b`, `blockSize`, `docStoreBlockSize` |
| `terms.idx` | Sparse sorted-block index (`MTIX` format, 1-in-`TERM_INDEX_STRIDE` anchors) for sub-ms lookup |
| `terms.bin` | Sorted term dictionary with global `idf`, `maxScore`, and byte offsets into postings/positions |
| `postings.bin` | 128-doc blocks with `maxScore` headers, delta-varint `docId`s, `float16` `weightedTf`, and `fieldMask`s |
| `positions.bin` | Delta-varint body word positions for exact phrase and proximity scoring |
| `docmeta.bin` | Compact per-doc `authorityScore`, field/total lengths, `urlHash`, and language |
| `docstore.bin` / `docstore.idx` | `zstd`-compressed display-card blocks (`DOCSTORE_BLOCK_SIZE = 32` for new builds; older `128`-doc shards remain compatible via `manifest.json`) |

## Using the Search & Reranking Modules in Python

```python
from src.indexing import Reranker, ShardSearcher, Tokenizer, isDomainQuery

tokenizer = Tokenizer()
reranker = Reranker(tokenizer=tokenizer)

with ShardSearcher("data/index") as searcher:
    query = "how to lower blood pressure"
    tokens = tokenizer.tokenize(query, lang="en")
    hitsByShard, globalDf = searcher.lookupTerms(tokens)
    globalIdf = searcher.computeGlobalIdf(globalDf)

    candidates, stats = searcher.searchCandidates(
        tokens, termHitsByShard=hitsByShard, globalIdf=globalIdf
    )
    docs = searcher.hydrate(candidates)
    posData = {}
    if not isDomainQuery(query) and len(tokens) >= 2:
        posData, _ms, _bytes = searcher.fetchPositionsForCandidates(
            candidates, tokens, termHitsByShard=hitsByShard
        )
    results, rerankStats = reranker.rerank(query, tokens, candidates, docs, posData=posData)
    for r in results:
        print(f"{r.rank:2d}. [{r.finalScore:.2f}] {r.title} -> {r.url}")
```

To generate or rebuild `terms.idx` on existing merged shards without re-merging:

```python
from src.indexing import buildShardTermIndex

buildShardTermIndex("data/index/shard_0")
```

## Related `src/config.py` Sections

See [configuration.md](configuration.md) for:
- **Indexing:** `INDEX_FETCH_CONCURRENCY`, `INDEX_BUFFER_SIZE`, `INDEX_PROCESSES`, `INDEX_SEGMENT_DOCS`, `INDEX_SHARD_COUNT`, `INDEX_SEGMENTS_DIR`, `INDEX_SHARDS_DIR`
- **Search & Ranking:** `SEARCH_TOP_K`, `SEARCH_RESULTS_LIMIT`, `SEARCH_PR_ALPHA`, `SEARCH_HOST_CAP`, `TERM_INDEX_STRIDE`
