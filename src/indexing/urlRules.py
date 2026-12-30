from __future__ import annotations

import re
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from ..urlUtils import extractRawHost, stripHostPort

STOPWORDS: frozenset[str] = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "do",
        "doe",
        "does",
        "for",
        "from",
        "has",
        "have",
        "how",
        "i",
        "in",
        "is",
        "it",
        "of",
        "on",
        "or",
        "that",
        "the",
        "this",
        "to",
        "was",
        "what",
        "when",
        "where",
        "which",
        "who",
        "why",
        "with",
        "you",
        "your",
    }
)

_STRIP_PARAMS: frozenset[str] = frozenset(
    {
        "utm_source",
        "utm_medium",
        "utm_campaign",
        "utm_term",
        "utm_content",
        "ref",
        "ref_",
        "si",
        "tag",
        "ascsubtag",
        "asc_source",
        "asc_campaign",
        "t",
        "useparsoid",
        "source",
        "playredirect",
        "ld",
        "referrer",
        "locale",
        "topic",
        "feature",
        "hl",
        "gbpv",
        "printsec",
        "lpg",
        "pg",
        "tab",
    }
)

_WIKI_BAD_NS: tuple[str, ...] = (
    "/wiki/category:",
    "/wiki/talk:",
    "/wiki/template:",
    "/wiki/portal:",
    "/wiki/wikipedia:",
    "/wiki/shelf:",
    "/wiki/help:",
    "/w/index.php",
)

_UTILITY_BAD_PATHS: tuple[str, ...] = (
    "/privacy",
    "/privacy-policy",
    "/privacystatement",
    "/cookies",
    "/cookie-policy",
    "/cookies-policy",
    "/legal/",
    "/terms",
    "/login",
    "/signin",
    "/signup",
    "/sitemap",
    "/permissions/",
    "/share",
    "/redirect",
)

_SOCIAL_HOSTS: frozenset[str] = frozenset(
    {"facebook.com", "bsky.app", "x.com", "twitter.com", "instagram.com"}
)

_DOMAIN_QUERY_RE = re.compile(r"^[a-z0-9-]+(\.[a-z0-9-]+)+$")
_ASIN_RE = re.compile(r"/dp/([A-Z0-9]{10})")


def isDomainQuery(query: str) -> bool:
    """Return True when the raw query looks like a hostname (e.g. 'youtube.com')."""
    return bool(_DOMAIN_QUERY_RE.match(query.strip().lower()))


def siteKey(url: str) -> str:
    """Normalize host aliases (www., m., youtu.be, *.youtube.com) into one diversity key."""
    host = extractRawHost(url)
    if host.startswith("www."):
        host = host[4:]
    if host.startswith("m."):
        host = host[2:]
    if host == "youtu.be" or host.endswith(".youtube.com"):
        return "youtube.com"
    return host


def canonicalUrl(url: str) -> str:
    """Canonicalize URLs to collapse tracking params, short aliases, and duplicate variants."""
    from urllib.parse import urlparse

    p = urlparse(url)
    host = stripHostPort(p.netloc)
    if host.startswith("www."):
        host = host[4:]
    if host.startswith("m."):
        host = host[2:]
    path = p.path.rstrip("/") or "/"
    qs = dict(parse_qsl(p.query, keep_blank_values=False))

    if host == "youtu.be" and len(path) > 1:
        return f"youtube.com/watch?v={path.lstrip('/').split('/')[0]}"
    if host.endswith("youtube.com") and path == "/watch" and "v" in qs:
        return f"youtube.com/watch?v={qs['v']}"
    if host == "facebook.com":
        path = path.lower()
    if host == "amazon.com" and "/dp/" in path and (m := _ASIN_RE.search(path)):
        return f"amazon.com/dp/{m.group(1)}"
    if host.endswith("wikipedia.org") and path == "/w/index.php" and "title" in qs:
        return f"{host}/wiki/{qs['title']}"

    cleanQs = sorted((k, v) for k, v in qs.items() if k.lower() not in _STRIP_PARAMS)
    return urlunparse(("", host, path, "", urlencode(cleanQs), "")).lstrip("/")


def scoreNavAndPenalties(
    url: str,
    site: str,
    qLower: str,
    domainQ: bool,
    targetDomain: str,
    isSingleWord: bool,
) -> tuple[float, float]:
    """Return (navBoost, nsPenalty) for domain/brand intent, wiki namespaces, and utility paths."""
    p = urlparse(url)
    host = p.netloc.lower()
    pathLower = p.path.lower()
    navBoost = 0.0
    nsPenalty = 0.0

    isWiki = (
        "wikipedia.org" in host or "wikibooks.org" in host or "wikiversity.org" in host
    )
    if isWiki:
        pathAndQuery = pathLower + ("?" + p.query.lower() if p.query else "")
        if any(ns in pathAndQuery for ns in _WIKI_BAD_NS):
            nsPenalty -= 1.8

    isUtility = any(bad in pathLower for bad in _UTILITY_BAD_PATHS)
    if isUtility:
        nsPenalty -= 1.2

    if domainQ:
        if not isUtility:
            if host == targetDomain or host == f"www.{targetDomain}":
                navBoost += 6.0 if pathLower in ("", "/") else 4.5
            elif host.endswith(f".{targetDomain}"):
                navBoost += 2.8
        if site in _SOCIAL_HOSTS:
            navBoost -= 1.2
    elif isSingleWord:
        if site.split(".")[0] == qLower and not isUtility:
            navBoost += 2.6 if pathLower in ("", "/") else 1.6
        elif site in _SOCIAL_HOSTS:
            nsPenalty -= 0.4

    return navBoost, nsPenalty
