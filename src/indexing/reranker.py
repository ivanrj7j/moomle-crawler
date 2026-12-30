from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field

import src.config as config

from .segmentIO import DisplayDoc
from .shardSearcher import SearchCandidate, formatFieldMask
from .tokenizer import Tokenizer
from .urlRules import (
    STOPWORDS,
    canonicalUrl,
    isDomainQuery,
    scoreNavAndPenalties,
    siteKey,
)

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


@dataclass(slots=True)
class SearchResult:
    """Final ranked display result after Phase 3 reranking, dedup, and diversity capping."""

    rank: int
    shardName: str
    docId: int
    title: str
    url: str
    snippet: str
    lang: str
    finalScore: float
    bm25: float
    prBoost: float
    navBoost: float
    nsPenalty: float
    phraseBoost: float
    phraseFlags: list[str] = field(default_factory=list)
    fieldHits: int = 0
    fieldMask: str = ""
    site: str = ""


def _hasExactPhrase(tokenSeq: list[str], phrase: list[str]) -> bool:
    m = len(phrase)
    if m == 0 or len(tokenSeq) < m:
        return False
    first = phrase[0]
    return any(
        tokenSeq[i] == first and tokenSeq[i : i + m] == phrase
        for i in range(len(tokenSeq) - m + 1)
    )


def _bigramHitRatio(tokenSeq: list[str], queryTokens: list[str]) -> float:
    if len(queryTokens) < 2 or len(tokenSeq) < 2:
        return 0.0
    qBigrams = {
        (queryTokens[i], queryTokens[i + 1]) for i in range(len(queryTokens) - 1)
    }
    docBigrams = {(tokenSeq[i], tokenSeq[i + 1]) for i in range(len(tokenSeq) - 1)}
    return len(qBigrams & docBigrams) / len(qBigrams)


def _hasTightSpan(docPosByTerm: dict[str, list[int]], contentTokens: list[str]) -> bool:
    """Return True when all unique content tokens appear within a tight body window."""
    uniq = list(dict.fromkeys(contentTokens))
    if len(uniq) < 2 or not all(t in docPosByTerm for t in uniq):
        return False
    events = sorted((p, ti) for ti, t in enumerate(uniq) for p in docPosByTerm[t])
    need, maxSpan = len(uniq), len(uniq) * 2 + 2
    counts: dict[int, int] = {}
    left = have = 0
    for rp, rt in events:
        if counts.get(rt, 0) == 0:
            have += 1
        counts[rt] = counts.get(rt, 0) + 1
        while have == need:
            lp, lt = events[left]
            if rp - lp <= maxSpan:
                return True
            counts[lt] -= 1
            if counts[lt] == 0:
                have -= 1
            left += 1
    return False


def _scorePhrase(
    titleToks: list[str],
    docPos: dict[str, list[int]],
    queryTokens: list[str],
    contentTokens: list[str],
) -> tuple[float, list[str]]:
    """Compute bounded title + body phrase/proximity boost and diagnostic flags."""
    boost = 0.0
    flags: list[str] = []
    if _hasExactPhrase(titleToks, queryTokens):
        boost += 2.5
        flags.append("TP")
    elif (tb := _bigramHitRatio(titleToks, queryTokens)) > 0:
        boost += 1.5 * tb
        flags.append(f"TB:{tb:.1f}")
    titleSet = set(titleToks)
    if all(t in titleSet for t in contentTokens):
        boost += 0.9
        flags.append("TC")

    n = len(queryTokens)
    querySet = set(queryTokens)
    posSets = {t: set(docPos[t]) for t in querySet if t in docPos}
    exactBody = all(t in posSets for t in querySet) and any(
        all((p0 + off) in posSets[queryTokens[off]] for off in range(1, n))
        for p0 in docPos[queryTokens[0]]
    )
    if exactBody:
        boost += 1.5
        flags.append("BP")
    else:
        hits = sum(
            1
            for i in range(n - 1)
            if (pa := docPos.get(queryTokens[i]))
            and (sb := posSets.get(queryTokens[i + 1]))
            and any((p + 1) in sb for p in pa)
        )
        if hits > 0:
            ratio = hits / (n - 1)
            boost += 1.0 * ratio
            flags.append(f"BB:{ratio:.1f}")

    if _hasTightSpan(docPos, contentTokens):
        boost += 0.6
        flags.append("SP")
    return boost, flags


class Reranker:
    """Phase 3 reranker implementing Config C (zero disk I/O)."""

    def __init__(
        self,
        tokenizer: Tokenizer | None = None,
        prAlpha: float = config.SEARCH_PR_ALPHA,
        hostCap: int | None = config.SEARCH_HOST_CAP,
        useDedup: bool = True,
        useNavAndNs: bool = True,
        usePhrase: bool = True,
    ):
        self._tokenizer = tokenizer if tokenizer is not None else Tokenizer()
        self._prAlpha = float(prAlpha)
        self._hostCap = hostCap
        self._useDedup = useDedup
        self._useNavAndNs = useNavAndNs
        self._usePhrase = usePhrase

    def rerank(
        self,
        query: str,
        queryTokens: list[str],
        candidates: list[SearchCandidate],
        displayDocs: list[DisplayDoc],
        posData: dict[tuple[str, int], dict[str, list[int]]] | None = None,
        topK: int = config.SEARCH_RESULTS_LIMIT,
    ) -> tuple[list[SearchResult], dict]:
        """Score, deduplicate, and diversity-cap candidates into final Top-K SearchResults."""
        qLower = query.strip().lower()
        domainQ = isDomainQuery(qLower)
        targetDomain = qLower[4:] if domainQ and qLower.startswith("www.") else qLower
        isSingleWord = not domainQ and len(queryTokens) == 1
        contentTokens = [t for t in queryTokens if t not in STOPWORDS] or queryTokens
        posLookup = posData or {}

        scored: list[dict] = []
        for cand, disp in zip(candidates, displayDocs, strict=True):
            title = disp.title or ""
            site = siteKey(disp.url)
            navBoost, nsPenalty = (
                scoreNavAndPenalties(
                    disp.url, site, qLower, domainQ, targetDomain, isSingleWord
                )
                if self._useNavAndNs
                else (0.0, 0.0)
            )
            phraseBoost, phraseFlags = (
                _scorePhrase(
                    self._tokenizer.tokenize(title, lang="en"),
                    posLookup.get((cand.shardName, cand.docId), {}),
                    queryTokens,
                    contentTokens,
                )
                if self._usePhrase and not domainQ and len(queryTokens) >= 2
                else (0.0, [])
            )
            prBoost = self._prAlpha * cand.prLog
            scored.append(
                {
                    "cand": cand,
                    "disp": disp,
                    "site": site,
                    "canonUrl": canonicalUrl(disp.url),
                    "normTitleKey": f"{site}||{_NON_ALNUM_RE.sub(' ', title.lower()).strip()}",
                    "finalScore": cand.bm25
                    + prBoost
                    + navBoost
                    + nsPenalty
                    + phraseBoost,
                    "prBoost": prBoost,
                    "navBoost": navBoost,
                    "nsPenalty": nsPenalty,
                    "phraseBoost": phraseBoost,
                    "phraseFlags": phraseFlags,
                }
            )

        scored.sort(
            key=lambda r: (
                -r["finalScore"],
                -r["cand"].authorityScore,
                r["cand"].docId,
            )
        )

        dupesRemoved = 0
        seenUrls: set[str] = set()
        seenHostTitles: set[str] = set()
        hostCounts: Counter[str] = Counter()
        picked: list[dict] = []
        overflow: list[dict] = []

        for r in scored:
            if self._useDedup:
                if r["canonUrl"] in seenUrls or (
                    len(r["disp"].title.strip()) >= 8
                    and r["normTitleKey"] in seenHostTitles
                ):
                    dupesRemoved += 1
                    continue
                seenUrls.add(r["canonUrl"])
                seenHostTitles.add(r["normTitleKey"])

            if self._hostCap is not None:
                cap = (
                    (self._hostCap + 1)
                    if (domainQ and r["site"] == targetDomain)
                    else self._hostCap
                )
                if hostCounts[r["site"]] >= cap:
                    overflow.append(r)
                    continue
                hostCounts[r["site"]] += 1

            picked.append(r)
            if len(picked) == topK:
                break

        for r in overflow:
            if len(picked) == topK:
                break
            picked.append(r)

        results = [
            SearchResult(
                rank=rank,
                shardName=r["cand"].shardName,
                docId=r["cand"].docId,
                title=r["disp"].title,
                url=r["disp"].url,
                snippet=r["disp"].snippet,
                lang=r["disp"].lang,
                finalScore=r["finalScore"],
                bm25=r["cand"].bm25,
                prBoost=r["prBoost"],
                navBoost=r["navBoost"],
                nsPenalty=r["nsPenalty"],
                phraseBoost=r["phraseBoost"],
                phraseFlags=r["phraseFlags"],
                fieldHits=r["cand"].fieldHits,
                fieldMask=formatFieldMask(r["cand"].fieldMask),
                site=r["site"],
            )
            for rank, r in enumerate(picked, 1)
        ]
        return results, {
            "dupesRemoved": dupesRemoved,
            "uniqueHosts": len({r.site for r in results}),
        }
