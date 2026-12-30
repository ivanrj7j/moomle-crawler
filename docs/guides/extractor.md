# Extractor Guide (`extract.py`)

`extract.py` reads raw compressed HTML blobs from SeaweedFS (`moomle-pages`) via Kafka claim-check pointers (`raw-pages`), extracts clean text, metadata, SimHash, snippets, JSON-LD, and outbound links using `selectolax`, writes `zstd`-compressed Protocol Buffers (`ExtractedPage`, `.pb.zst`) to `moomle-parsed`, deletes processed raw HTML blobs, and marks both `raw_pages` and `urls` as processed.

## Prerequisites

- Docker services running (PostgreSQL, Kafka, SeaweedFS) with crawled pages stored in `moomle-pages` / `raw_pages`
- Generated Protobuf bindings (compiled automatically by `uv` setup or `grpcio-tools` from `proto/extracted_page.proto`)

## How to Run

```bash
# Default: fused multiprocessing with interactive Textual TUI
uv run python extract.py

# Requeue rows stuck in 'queued' > 1 hour, then extract up to 50,000 pages
uv run python extract.py --requeue-stale --limit 50000

# Plain stdout logs, keeping raw HTML blobs in moomle-pages
uv run python extract.py --no-tui --keep-raw

# Thread mode instead of ProcessPoolExecutor (debugging / low-RAM hosts)
uv run python extract.py --processes 0 --extract-conc 8 --no-tui
```

## CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--limit <N>` | `None` | Stop after extracting `N` pages (default runs until `Ctrl+C`) |
| `--requeue-stale` | `False` | Reset `raw_pages` rows stuck in `'queued'` longer than `staleQueuedSec` (1 h) back to `'stored'` before starting |
| `--extract-conc <N>` | `max(4, processes * 2)` | Concurrent `PageContentExtractor` tasks in flight |
| `--decompress-conc <N>` | `RAW_PAGE_DECOMPRESS_CONCURRENCY` | Concurrent SeaweedFS fetch + decompress tasks |
| `--upload-conc <N>` | `S3_PARSED_UPLOAD_CONCURRENCY` | Concurrent Protobuf compress + S3 upload tasks |
| `--delete-conc <N>` | `S3_DELETE_CONCURRENCY` | Concurrent raw-page S3 delete tasks in `ObjectDeleterWorker` |
| `--keep-raw` | `False` | Skip deleting raw HTML blobs from `moomle-pages` after extraction |
| `--processes <N>` | `cpu_count // 2` | `ProcessPoolExecutor` worker count (`0` switches to `ThreadPoolExecutor`) |
| `--tui` / `--no-tui` | `--tui` | Toggle the interactive Textual TUI |

## Script-Level Defaults (`extract.py`)

| Variable | Default | Description |
| --- | --- | --- |
| `reportInterval` | `2.0` | Seconds between plain-stdout progress lines |
| `tuiReportInterval` | `0.7` | Seconds between TUI metric refreshes |
| `storagePollInterval` | `6.0` | Seconds between SeaweedFS/PostgreSQL summary polls |
| `staleQueuedSec` | `3600.0` | Age threshold (seconds) used by `--requeue-stale` |
| `slowExtractWarnMs` | `10_000.0` | Log warning threshold (ms) for unusually slow pages |
| `binarySniffBytes` | `4096` | Leading bytes checked for NUL (`\x00`) to reject binary payloads |

## Related `src/config.py` Sections

See [configuration.md](configuration.md) for:
- **Parser & Compression:** `COMPRESSION_LEVEL`
- **SeaweedFS:** `S3_BUCKET`, `S3_PARSED_BUCKET`, `S3_PARSED_UPLOAD_CONCURRENCY`, `S3_DELETE_CONCURRENCY`
- **Kafka:** `KAFKA_RAW_PAGES_TOPIC`, `KAFKA_RAW_PAGES_GROUP_ID`, `KAFKA_RAW_PAGES_TARGET_ACTIVE`, `KAFKA_RAW_PAGES_REFILL_BATCH_SIZE`, `KAFKA_RAW_PAGES_REFILL_INTERVAL`, `RAW_PAGE_DECOMPRESS_CONCURRENCY`, `RAW_PAGE_DECOMPRESS_BUFFER_SIZE`

## Operational Notes

- **Fused process mode (`--processes > 0`):** decompression, Lexbor extraction, Protobuf serialization, and `zstd` compression all run inside child processes to keep the main `asyncio` event loop non-blocking for S3 I/O.
- **Safety guards:** leading 4 KB NUL-byte sniffing skips mislabeled binary files (e.g., `.grib2`), and root-node decomposition errors inside `selectolax` are caught cleanly without crashing workers.
- **Self-cleaning storage:** omit `--keep-raw` for normal production runs so `moomle-pages` stays small while `moomle-parsed` remains the canonical document store.
