from __future__ import annotations

import heapq

from .indexBuilder import _F16_STRUCT
from .postingCursor import BOUND_EPS, INF_DOC, PostingCursor

_F16_UNPACK = _F16_STRUCT.unpack_from


def _considerHeap(
    globalHeap: list[tuple],
    topK: int,
    final: float,
    auth: float,
    sIdx: int,
    docId: int,
    bm25: float,
    prLog: float,
    hits: int,
    mask: int,
    heapFull: bool,
    theta: float,
    minKey: tuple | None,
) -> tuple[bool, float, tuple | None]:
    """Insert or replace into the bounded top-K min-heap, returning updated threshold state."""
    if not heapFull:
        heapq.heappush(
            globalHeap,
            (final, auth, -docId, sIdx, docId, bm25, prLog, hits, mask),
        )
        if len(globalHeap) == topK:
            newKey = globalHeap[0][:3]
            return True, newKey[0], newKey
        return False, theta, minKey

    if final > theta or (
        final == theta
        and minKey is not None
        and (auth > minKey[1] or (auth == minKey[1] and -docId > minKey[2]))
    ):
        heapq.heapreplace(
            globalHeap,
            (final, auth, -docId, sIdx, docId, bm25, prLog, hits, mask),
        )
        newKey = globalHeap[0][:3]
        return True, newKey[0], newKey
    return True, theta, minKey


def _pickHighestMax(
    active: list[PostingCursor], endExclusive: int, beforeDoc: int | None = None
) -> int:
    """Return index of cursor with highest termMax in [0..endExclusive-1]."""
    advIdx = 0
    bestMax = active[0].termMax
    for i in range(1, endExclusive):
        if beforeDoc is not None and active[i].curDoc >= beforeDoc:
            continue
        if active[i].termMax > bestMax:
            bestMax = active[i].termMax
            advIdx = i
    return advIdx


def _bubbleRight(active: list[PostingCursor], idx: int) -> None:
    """Restore ascending curDoc order in-place after active[idx] increased."""
    n = len(active)
    cur = active[idx]
    cd = cur.curDoc
    j = idx + 1
    while j < n and active[j].curDoc < cd:
        active[j - 1] = active[j]
        j += 1
    active[j - 1] = cur


def _advanceAndResort(active: list[PostingCursor], advIdx: int, target: int) -> None:
    """Advance active[advIdx] to target, removing it if exhausted, otherwise bubble right."""
    if active[advIdx].advanceTo(target) >= INF_DOC:
        active.pop(advIdx)
    else:
        _bubbleRight(active, advIdx)


def _tryShallowSkip(
    active: list[PostingCursor],
    endIdx: int,
    pivotDoc: int,
    prAtPivot: float,
    theta: float,
) -> bool:
    """Skip past pivotDoc if summed block-max upper bounds + PR cannot reach theta."""
    bmUpper = 0.0
    minBlockEnd = INF_DOC
    for i in range(endIdx + 1):
        bMax, bLast = active[i].peekBlockMax(pivotDoc)
        bmUpper += bMax
        if bLast < minBlockEnd:
            minBlockEnd = bLast
    if bmUpper + prAtPivot >= theta:
        return False

    nextDoc = minBlockEnd + 1
    if endIdx + 1 < len(active) and active[endIdx + 1].curDoc < nextDoc:
        nextDoc = active[endIdx + 1].curDoc
    advIdx = _pickHighestMax(active, endIdx + 1)
    _advanceAndResort(active, advIdx, nextDoc)
    return True


def _evalSingleTerm(
    c: PostingCursor,
    sIdx: int,
    auths: list[float],
    lens: list[int],
    prLogs: list[float],
    baseNorm: float,
    slopeNorm: float,
    k1Plus1: float,
    prAlpha: float,
    globalHeap: list[tuple],
    topK: int,
) -> tuple[int, int]:
    """Fast single-term path skipping whole blocks via descending authority order."""
    heapFull = len(globalHeap) == topK
    minKey = globalHeap[0][:3] if heapFull else None
    theta = minKey[0] if minKey is not None else -1.0
    evaluatedDocs = 0
    shallowSkips = 0
    prevLast = -1
    idf = c.idf
    data = c.data

    for bi in range(c.blockCount):
        firstDoc = prevLast + 1
        if (
            heapFull
            and c.maxScores[bi] + BOUND_EPS + prAlpha * prLogs[firstDoc] < theta
        ):
            prevLast = c.lastIds[bi]
            shallowSkips += 1
            continue

        c.decodeBlock(bi)
        docIds, tfOff = c.docIds, c.tfOff
        masks = None
        for p in range(c.blkLen):
            docId = docIds[p]
            wtf = _F16_UNPACK(data, tfOff + (p << 1))[0]
            bm25 = idf * (wtf * k1Plus1) / (wtf + baseNorm + slopeNorm * lens[docId])
            prLog = prLogs[docId]
            final = bm25 + prAlpha * prLog
            evaluatedDocs += 1
            if not heapFull or final >= theta:
                if masks is None:
                    c.pos = p
                    m = c.currentMask()
                    masks = c.masks
                else:
                    m = masks[p]
                heapFull, theta, minKey = _considerHeap(
                    globalHeap,
                    topK,
                    final,
                    auths[docId],
                    sIdx,
                    docId,
                    bm25,
                    prLog,
                    1,
                    m,
                    heapFull,
                    theta,
                    minKey,
                )
        c.docsScored += c.blkLen
        prevLast = c.lastIds[bi]

    return evaluatedDocs, shallowSkips


def evalShardBmw(
    cursors: list[PostingCursor],
    sIdx: int,
    auths: list[float],
    lens: list[int],
    prLogs: list[float],
    avgLen: float,
    k1: float,
    b: float,
    prAlpha: float,
    globalHeap: list[tuple],
    topK: int,
) -> tuple[int, int]:
    """Run exact Block-Max WAND over one shard with monotonic PageRank upper bounds."""
    baseNorm = k1 * (1.0 - b)
    slopeNorm = k1 * b / avgLen
    k1Plus1 = k1 + 1.0

    active = [c for c in cursors if c.blockCount > 0]
    if not active:
        return 0, 0
    if len(active) == 1:
        return _evalSingleTerm(
            active[0],
            sIdx,
            auths,
            lens,
            prLogs,
            baseNorm,
            slopeNorm,
            k1Plus1,
            prAlpha,
            globalHeap,
            topK,
        )

    for c in active:
        if c.decodedBlk == -1:
            c.decodeBlock(0)
    active = [c for c in active if c.curDoc < INF_DOC]
    active.sort(key=lambda c: c.curDoc)

    heapFull = len(globalHeap) == topK
    minKey = globalHeap[0][:3] if heapFull else None
    theta = minKey[0] if minKey is not None else -1.0
    evaluatedDocs = 0
    shallowSkips = 0

    while active:
        if not heapFull:
            pivotIdx, pivotDoc = 0, active[0].curDoc
        else:
            prCeil = prAlpha * prLogs[active[0].curDoc]
            upper = 0.0
            pivotIdx = -1
            for i, c in enumerate(active):
                upper += c.termMax
                if upper + prCeil >= theta:
                    pivotIdx = i
                    break
            if pivotIdx == -1:
                break
            pivotDoc = active[pivotIdx].curDoc

        # Extend across ties at pivotDoc so block-max sums are sound and skips move strictly forward.
        nActive = len(active)
        endIdx = pivotIdx
        while endIdx + 1 < nActive and active[endIdx + 1].curDoc == pivotDoc:
            endIdx += 1

        # Only run block-max skip check on aligned candidates (avoids 90%+ wasted peeks
        # during non-aligned WAND advances while keeping exact top-K parity).
        if active[0].curDoc < pivotDoc:
            advIdx = _pickHighestMax(active, pivotIdx, beforeDoc=pivotDoc)
            _advanceAndResort(active, advIdx, pivotDoc)
            continue

        if heapFull and _tryShallowSkip(
            active, endIdx, pivotDoc, prAlpha * prLogs[pivotDoc], theta
        ):
            shallowSkips += 1
            continue

        hits = endIdx + 1
        bm25 = 0.0
        mask = 0
        for i in range(hits):
            bm25 += active[i].currentScore(lens, baseNorm, slopeNorm, k1Plus1)
            mask |= active[i].currentMask()
        prLog = prLogs[pivotDoc]
        final = bm25 + prAlpha * prLog
        evaluatedDocs += 1

        if not heapFull or final >= theta:
            heapFull, theta, minKey = _considerHeap(
                globalHeap,
                topK,
                final,
                auths[pivotDoc],
                sIdx,
                pivotDoc,
                bm25,
                prLog,
                hits,
                mask,
                heapFull,
                theta,
                minKey,
            )

        # Advance aligned cursors and bubble them right (zero sort/lambda overhead).
        for i in range(hits - 1, -1, -1):
            if active[i].nextDoc() >= INF_DOC:
                active.pop(i)
            else:
                _bubbleRight(active, i)

    return evaluatedDocs, shallowSkips
