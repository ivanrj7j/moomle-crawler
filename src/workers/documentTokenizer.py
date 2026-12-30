from __future__ import annotations

import asyncio
import multiprocessing as mp
import re
import signal
from collections.abc import Awaitable, Callable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING

import src.config as config

from ..indexing import Tokenizer
from ..pagerank import AuthorityRules, authorityKey, loadAuthorityRules
from ..storage import decompressExtractedPage
from .worker import Worker

if TYPE_CHECKING:
    from ..context import Context

# Low-value share/dialog shell URLs that inherit mega-hub authority without real content.
_SKIP_SHELL_URL_RE = re.compile(
    r"^https?://(?:[a-z0-9-]+\.)?facebook\.com/(?:dialog/|share\.php|sharer\.php|login\.php)",
    re.IGNORECASE,
)


@dataclass(slots=True)
class TokenizedDocument:
    """Compact output passed from DocumentTokenizerWorker to SegmentWriterWorker."""

    urlHash: bytes
    contentHash: bytes
    url: str
    title: str
    snippet: str
    lang: str
    authorityScore: float
    fields: dict[str, list[str]]


# Per-process state initialized once per worker process (avoids pickling dicts per page).
_WORKER_TOKENIZER: Tokenizer | None = None
_WORKER_RULES: AuthorityRules | None = None
_WORKER_RANKS: dict[str, float] = {}
_WORKER_MIN_WORDS = 10


def _initTokenizerProcess(
    authorityRanks: dict[str, float],
    enableStemming: bool,
    dropStopwords: bool,
    minWordCount: int,
) -> None:
    """Initialize tokenizer, authority rules, and rank map once per child process."""
    global _WORKER_TOKENIZER, _WORKER_RULES, _WORKER_RANKS, _WORKER_MIN_WORDS
    # Let the parent process coordinate Ctrl+C shutdown instead of crashing pool workers.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _WORKER_TOKENIZER = Tokenizer(
        enableStemming=enableStemming,
        dropStopwords=dropStopwords,
    )
    _WORKER_RULES = loadAuthorityRules()
    _WORKER_RANKS = authorityRanks
    _WORKER_MIN_WORDS = minWordCount


def _decodeFilterTokenize(
    compressed: bytes,
) -> tuple[str, TokenizedDocument | None]:
    """Decompress, decode Protobuf, filter noise, attach authorityScore, and tokenize."""
    assert _WORKER_TOKENIZER is not None and _WORKER_RULES is not None
    page = decompressExtractedPage(compressed)

    meta = page.metadata
    if meta.noindex:
        return "noindex", None
    if _SKIP_SHELL_URL_RE.match(page.url):
        return "shell", None

    title = (meta.title or meta.ogTitle or "").strip()
    if page.wordCount < _WORKER_MIN_WORDS and not title:
        return "thin", None

    desc = meta.description or meta.ogDescription or ""
    headings = {k: list(v.values) for k, v in page.headings.items()}
    fields = _WORKER_TOKENIZER.tokenizeFields(
        title=title,
        url=page.url,
        headings=headings,
        description=desc,
        body=page.body or "",
        lang=meta.lang,
    )
    if not any(fields.values()):
        return "empty", None

    authKey = authorityKey(page.url, rules=_WORKER_RULES)
    authScore = _WORKER_RANKS.get(authKey, 0.0) if authKey else 0.0
    snippet = (page.snippet or desc)[:280].strip()

    return (
        "ok",
        TokenizedDocument(
            urlHash=bytes(page.urlHash),
            contentHash=bytes(page.contentHash),
            url=page.url,
            title=title[:240],
            snippet=snippet,
            lang=(meta.lang or "").strip().lower()[:16],
            authorityScore=authScore,
            fields=fields,
        ),
    )


def _decodeFilterTokenizeBatch(
    items: list[tuple[str, bytes]],
) -> list[tuple[str, str, TokenizedDocument | None, str | None]]:
    """Decode and tokenize a batch of (blobKey, compressed) items, isolating per-doc errors."""
    results: list[tuple[str, str, TokenizedDocument | None, str | None]] = []
    for key, compressed in items:
        try:
            status, doc = _decodeFilterTokenize(compressed)
            results.append((key, status, doc, None))
        except Exception as error:
            results.append((key, "error", None, f"{type(error).__name__}: {error}"))
    return results


def urlHashFromBlobKey(blobKey: str) -> bytes | None:
    """Extract the 16-byte url_hash digest from a parsed-doc object key ('docs/<hex>.pb.zst')."""
    if not blobKey.startswith("docs/") or not blobKey.endswith(".pb.zst"):
        return None
    hexPart = blobKey[5:-7]
    try:
        digest = bytes.fromhex(hexPart)
    except ValueError:
        return None
    return digest if len(digest) == 16 else None


class DocumentTokenizerWorker(Worker):
    """Decodes, filters, and tokenizes raw .pb.zst pages in a ProcessPoolExecutor."""

    def __init__(
        self,
        authorityRanks: dict[str, float] | None = None,
        processes: int = config.INDEX_PROCESSES,
        concurrency: int | None = None,
        bufferSize: int = config.INDEX_BUFFER_SIZE,
        enableStemming: bool = True,
        dropStopwords: bool = False,
        minWordCount: int = 10,
        batchSize: int = config.INDEX_TOKENIZE_BATCH_SIZE,
        onSkipped: Callable[[bytes], Awaitable[None]] | None = None,
    ):
        """Initialize multiprocessing tokenizer pool with optional preloaded authority_ranks."""
        activeConc = concurrency if concurrency is not None else max(2, processes * 2)
        super().__init__(concurrency=activeConc)
        self._authorityRanks = authorityRanks if authorityRanks is not None else {}
        self._processes = max(1, processes)
        self._bufferSize = bufferSize
        self._enableStemming = enableStemming
        self._dropStopwords = dropStopwords
        self._minWordCount = minWordCount
        self._batchSize = max(1, batchSize)
        self._onSkipped = onSkipped

        self.inQueue: asyncio.Queue[tuple[str, bytes]] = asyncio.Queue(
            maxsize=bufferSize
        )
        self.outQueue: asyncio.Queue[TokenizedDocument] = asyncio.Queue(
            maxsize=bufferSize
        )

        self.processed = 0
        self.tokenized = 0
        self.skippedNoindex = 0
        self.skippedThin = 0
        self.skippedShell = 0
        self.skippedEmpty = 0
        self.errors = 0

        self._executor: ProcessPoolExecutor | None = None

    async def start(self, context: Context | None = None):
        """Spawn the tokenizer ProcessPoolExecutor and start async dispatch tasks."""
        ctx = mp.get_context("spawn")
        self._executor = ProcessPoolExecutor(
            max_workers=self._processes,
            mp_context=ctx,
            initializer=_initTokenizerProcess,
            initargs=(
                self._authorityRanks,
                self._enableStemming,
                self._dropStopwords,
                self._minWordCount,
            ),
        )
        await super().start(context)
        await self._log(
            f"Document tokenizer started (procs={self._processes}, "
            f"conc={self._concurrency}, batch={self._batchSize}, "
            f"ranks={len(self._authorityRanks):,})",
            source="doc-tokenizer",
        )

    async def stop(self, force: bool = False):
        """Drain tasks, shut down worker processes, and log summary counters."""
        try:
            if force:
                for task in self._tasks:
                    task.cancel()
                if self._tasks:
                    await asyncio.gather(*self._tasks, return_exceptions=True)
                self._tasks.clear()
            else:
                await super().stop()
        finally:
            if self._executor is not None:
                executor = self._executor
                self._executor = None
                if force:
                    executor.shutdown(wait=False, cancel_futures=True)
                else:
                    await asyncio.to_thread(
                        executor.shutdown, wait=True, cancel_futures=True
                    )
            await self._log(
                f"Document tokenizer stopped (processed={self.processed:,}, "
                f"ok={self.tokenized:,}, noindex={self.skippedNoindex:,}, "
                f"thin={self.skippedThin:,}, shell={self.skippedShell:,}, "
                f"empty={self.skippedEmpty:,}, err={self.errors:,})",
                source="doc-tokenizer",
            )

    async def enqueueRaw(self, key: str, compressed: bytes) -> None:
        """Enqueue a raw (objectKey, zstdBytes) pair from ParsedPageReaderWorker."""
        await self.inQueue.put((key, compressed))

    async def flushPending(self) -> None:
        """Wait until all queued raw pages have been decoded and tokenized."""
        await self.inQueue.join()

    def stats(self) -> dict[str, int]:
        """Return live cumulative tokenization counters."""
        return {
            "processed": self.processed,
            "tokenized": self.tokenized,
            "skippedNoindex": self.skippedNoindex,
            "skippedThin": self.skippedThin,
            "skippedShell": self.skippedShell,
            "skippedEmpty": self.skippedEmpty,
            "errors": self.errors,
        }

    async def _process(self, workerID: int):
        """Pull batches of raw .pb.zst payloads, tokenize in worker processes, and forward docs."""
        loop = asyncio.get_running_loop()
        while True:
            firstItem = await self.inQueue.get()
            batch: list[tuple[str, bytes]] = [firstItem]
            while len(batch) < self._batchSize:
                try:
                    batch.append(self.inQueue.get_nowait())
                except asyncio.QueueEmpty:
                    break

            startedAt = self._markBusy(workerID, batch[0][0])
            hadError = False
            try:
                assert self._executor is not None
                results = await loop.run_in_executor(
                    self._executor, _decodeFilterTokenizeBatch, batch
                )
                for key, status, doc, errMsg in results:
                    if status == "error":
                        hadError = True
                        self.errors += 1
                        await self._log(
                            f"Failed to tokenize {key}: {errMsg}",
                            level="ERROR",
                            source="doc-tokenizer",
                        )
                        continue
                    self.processed += 1
                    if status == "ok" and doc is not None:
                        self.tokenized += 1
                        await self.outQueue.put(doc)
                    else:
                        if status == "noindex":
                            self.skippedNoindex += 1
                        elif status == "thin":
                            self.skippedThin += 1
                        elif status == "shell":
                            self.skippedShell += 1
                        else:
                            self.skippedEmpty += 1
                        if self._onSkipped is not None:
                            digest = urlHashFromBlobKey(key)
                            if digest is not None:
                                await self._onSkipped(digest)
            except Exception as error:
                hadError = True
                self.errors += len(batch)
                await self._log(
                    f"Failed to tokenize batch of {len(batch)} starting at {batch[0][0]}: "
                    f"{type(error).__name__}: {error}",
                    level="ERROR",
                    source="doc-tokenizer",
                )
            finally:
                self._markIdle(workerID, startedAt, error=hadError)
                for _ in batch:
                    self._taskDone()
