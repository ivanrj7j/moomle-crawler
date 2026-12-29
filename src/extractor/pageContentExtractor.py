from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from typing import Any
from urllib.parse import urljoin, urlparse

from selectolax.lexbor import LexborHTMLParser, SelectolaxError

from ..frontier.hostUtils import groupHost
from ..models import ExtractedPage, OutboundLink, PageMetadata, StringList
from ..parser.urlParser import URLParser

_WHITESPACE_RE = re.compile(r"\s+")
_TOKEN_RE = re.compile(r"[a-z0-9]+", re.IGNORECASE)
_PRE_HEADING_NOISE_SELECTOR = (
    "script, style, noscript, svg, iframe, template, nav, footer, aside, form, "
    '[hidden], [aria-hidden="true"], [style*="display:none"], [style*="display: none"], '
    '[role="navigation"], [role="contentinfo"], '
    ".mw-jump-link, .skip-link, .skip-to-content, .sr-only, .visually-hidden, "
    ".material-icons, .material-symbols-outlined, .material-symbols-rounded, "
    ".material-symbols-sharp"
)
_BODY_ONLY_NOISE_SELECTOR = 'header, [role="banner"]'
_SKIP_LINK_PREFIX_RE = re.compile(
    r"^(?:(?:jump|skip)\s+to\s+(?:the\s+)?(?:main\s+)?content|skip\s+(?:to\s+)?navigation)"
    r"(?:\s*[|·•>»—–-]\s*|\s+)",
    re.IGNORECASE,
)
_HEADING_TAGS = ("h1", "h2", "h3", "h4", "h5", "h6")


def _isSiteHeaderHeading(node: Any) -> bool:
    """Return True if node sits inside a site <header> outside <main>/<article>."""
    parent = node.parent
    while parent is not None:
        tag = parent.tag
        if tag in ("main", "article"):
            return False
        if tag == "header":
            return True
        parent = parent.parent
    return False


def _cleanText(value: str | None) -> str:
    """Collapse runs of whitespace and trim ends."""
    if not value:
        return ""
    return _WHITESPACE_RE.sub(" ", value).strip()


def _hashUrlBytes(url: str) -> bytes:
    """Compute a 16-byte BLAKE2b digest for url_hash."""
    return hashlib.blake2b(url.strip().encode("utf-8"), digest_size=16).digest()


def _hashContentBytes(text: str) -> bytes:
    """Compute a 16-byte BLAKE2b digest of normalized body text for exact deduplication."""
    return hashlib.blake2b(text.encode("utf-8"), digest_size=16).digest()


def _computeSimhash(text: str) -> int:
    """Compute a 64-bit token SimHash fingerprint via token frequency and byte histograms."""
    tokens = _TOKEN_RE.findall(text.lower())
    if not tokens:
        return 0
    counts = Counter(tokens)
    b0 = [0] * 256
    b1 = [0] * 256
    b2 = [0] * 256
    b3 = [0] * 256
    b4 = [0] * 256
    b5 = [0] * 256
    b6 = [0] * 256
    b7 = [0] * 256
    total = 0
    blake2b = hashlib.blake2b
    for token, count in counts.items():
        total += count
        digest = blake2b(token.encode("utf-8"), digest_size=8).digest()
        b0[digest[0]] += count
        b1[digest[1]] += count
        b2[digest[2]] += count
        b3[digest[3]] += count
        b4[digest[4]] += count
        b5[digest[5]] += count
        b6[digest[6]] += count
        b7[digest[7]] += count

    half = total / 2.0
    fingerprint = 0
    # Big-endian byte digest[7] holds bits 0..7, ..., digest[0] holds bits 56..63.
    for byteIdx, hist in enumerate((b7, b6, b5, b4, b3, b2, b1, b0)):
        baseBit = byteIdx * 8
        for subBit in range(8):
            mask = 1 << subBit
            ones = 0
            for val in range(256):
                if val & mask:
                    ones += hist[val]
            if ones > half:
                fingerprint |= 1 << (baseBit + subBit)
    return fingerprint


def _makeSnippet(text: str, maxLen: int = 280) -> str:
    """Return a clean word-boundary preview snippet capped at maxLen characters."""
    if len(text) <= maxLen:
        return text
    cutoff = text.rfind(" ", 0, maxLen)
    if cutoff <= 0:
        cutoff = maxLen
    return text[:cutoff].rstrip(" ,;:-") + "..."


def _extractJsonLdField(items: list[dict[str, Any]], key: str) -> str:
    """Return the first string-like value for key across top-level JSON-LD objects."""
    for item in items:
        value = item.get(key)
        if isinstance(value, str) and value.strip():
            return _cleanText(value)
        if key == "author":
            if isinstance(value, dict) and isinstance(value.get("name"), str):
                return _cleanText(value["name"])
            if isinstance(value, list):
                for entry in value:
                    if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                        return _cleanText(entry["name"])
                    if isinstance(entry, str) and entry.strip():
                        return _cleanText(entry)
    return ""


class PageContentExtractor:
    """Single-pass Lexbor extractor producing Protobuf ExtractedPage messages without ML/NLP overhead."""

    def __init__(self, urlParser: URLParser | None = None, snippetMaxLen: int = 280):
        """Initialize the extractor with a reusable URLParser and snippet character cap."""
        self._urlParser = urlParser if urlParser is not None else URLParser()
        self._snippetMaxLen = snippetMaxLen

    def _extractJsonLd(
        self, tree: LexborHTMLParser
    ) -> tuple[list[dict[str, Any]], list[str]]:
        """Parse JSON-LD blocks, returning both decoded dicts (for fallback metadata) and raw JSON."""
        items: list[dict[str, Any]] = []
        rawBlocks: list[str] = []
        for node in tree.css('script[type="application/ld+json"]'):
            raw = node.text(strip=True)
            if not raw:
                continue
            try:
                parsed = json.loads(raw)
            except (json.JSONDecodeError, ValueError):
                continue
            if isinstance(parsed, dict):
                items.append(parsed)
                rawBlocks.append(json.dumps(parsed, separators=(",", ":")))
            elif isinstance(parsed, list):
                dicts = [entry for entry in parsed if isinstance(entry, dict)]
                items.extend(dicts)
                for entry in dicts:
                    rawBlocks.append(json.dumps(entry, separators=(",", ":")))
        return items, rawBlocks

    def _extractMetadata(
        self,
        tree: LexborHTMLParser,
        jsonLd: list[dict[str, Any]],
        pageUrl: str,
    ) -> PageMetadata:
        """Extract title, meta tags, robots flags, canonical URL, language, and OpenGraph fields."""
        titleNode = tree.css_first("title")
        title = _cleanText(titleNode.text()) if titleNode is not None else ""

        htmlNode = tree.css_first("html")
        lang = (
            _cleanText(htmlNode.attributes.get("lang")) if htmlNode is not None else ""
        )

        canonicalNode = tree.css_first('link[rel="canonical"]')
        canonicalRaw = (
            canonicalNode.attributes.get("href") if canonicalNode is not None else None
        )
        canonicalUrl = ""
        if canonicalRaw:
            try:
                canonicalUrl = urljoin(pageUrl, canonicalRaw.strip()).split("#", 1)[0]
            except ValueError:
                canonicalUrl = ""

        metaByName: dict[str, str] = {}
        metaByProp: dict[str, str] = {}
        for node in tree.css("meta"):
            content = _cleanText(node.attributes.get("content"))
            if not content:
                continue
            name = (node.attributes.get("name") or "").strip().lower()
            prop = (node.attributes.get("property") or "").strip().lower()
            if name and name not in metaByName:
                metaByName[name] = content
            if prop and prop not in metaByProp:
                metaByProp[prop] = content

        robots = metaByName.get("robots") or metaByName.get("googlebot") or ""
        robotTokens = (
            {tok.strip().lower() for tok in robots.split(",")} if robots else set()
        )
        noindex = "noindex" in robotTokens or "none" in robotTokens
        nofollow = "nofollow" in robotTokens or "none" in robotTokens

        rawKeywords = metaByName.get("keywords", "")
        metaKeywords = [
            kw for part in rawKeywords.split(",") if (kw := _cleanText(part))
        ]

        author = metaByName.get("author") or _extractJsonLdField(jsonLd, "author")
        publishedAt = (
            metaByProp.get("article:published_time")
            or metaByName.get("date")
            or metaByName.get("publish-date")
            or _extractJsonLdField(jsonLd, "datePublished")
        )
        modifiedAt = (
            metaByProp.get("article:modified_time")
            or metaByName.get("last-modified")
            or _extractJsonLdField(jsonLd, "dateModified")
        )

        return PageMetadata(
            title=title or metaByProp.get("og:title", ""),
            description=metaByName.get("description")
            or metaByProp.get("og:description", ""),
            metaKeywords=metaKeywords,
            canonicalUrl=canonicalUrl,
            robots=robots,
            noindex=noindex,
            nofollow=nofollow,
            lang=lang,
            author=author,
            publishedAt=publishedAt,
            modifiedAt=modifiedAt,
            ogTitle=metaByProp.get("og:title", ""),
            ogDescription=metaByProp.get("og:description", ""),
            ogType=metaByProp.get("og:type", ""),
            ogSiteName=metaByProp.get("og:site_name", ""),
            ogImage=metaByProp.get("og:image", ""),
        )

    def _extractHeadings(self, tree: LexborHTMLParser) -> dict[str, StringList]:
        """Collect deduplicated non-empty h1-h6 heading strings grouped by tag level."""
        headings: dict[str, StringList] = {}
        for tag in _HEADING_TAGS:
            seen: set[str] = set()
            values: list[str] = []
            for node in tree.css(tag):
                if tag != "h1" and _isSiteHeaderHeading(node):
                    continue
                text = _cleanText(node.text())
                if text and text not in seen:
                    seen.add(text)
                    values.append(text)
            if values:
                headings[tag] = StringList(values=values)
        return headings

    def _extractOutboundLinks(
        self,
        tree: LexborHTMLParser,
        pageUrl: str,
        pageHost: str,
        pageNofollow: bool,
    ) -> list[OutboundLink]:
        """Extract deduplicated normalized outbound links with anchor text, rel tokens, and graph flags."""
        links: list[OutboundLink] = []
        seenByUrl: dict[str, OutboundLink] = {}
        internalCache: dict[str, bool] = {}
        parseUrl = self._urlParser.parse
        for anchor in tree.css("a"):
            href = anchor.attributes.get("href")
            try:
                resolved = parseUrl(pageUrl, href)
            except ValueError:
                continue
            if resolved is None:
                continue

            rawRel = (anchor.attributes.get("rel") or "").lower()
            relTokens = [tok for tok in rawRel.split() if tok]
            nofollow = pageNofollow or "nofollow" in relTokens
            anchorText = _cleanText(anchor.text())

            existing = seenByUrl.get(resolved)
            if existing is not None:
                if not existing.anchorText and anchorText:
                    existing.anchorText = anchorText
                if nofollow and not existing.nofollow:
                    existing.nofollow = True
                if relTokens:
                    existingRels = set(existing.rel)
                    for tok in relTokens:
                        if tok not in existingRels:
                            existing.rel.append(tok)
                            existingRels.add(tok)
                continue

            _, sep, rest = resolved.partition("://")
            if sep:
                netlocPart = rest.split("/", 1)[0].split("?", 1)[0]
                targetNetloc = netlocPart.lower().split(":", 1)[0]
            else:
                targetNetloc = ""
            isInternal = internalCache.get(targetNetloc)
            if isInternal is None:
                targetHost = groupHost(targetNetloc) if targetNetloc else ""
                isInternal = bool(pageHost and targetHost == pageHost)
                internalCache[targetNetloc] = isInternal
            link = OutboundLink(
                url=resolved,
                anchorText=anchorText,
                rel=relTokens,
                isInternal=isInternal,
                nofollow=nofollow,
            )
            seenByUrl[resolved] = link
            links.append(link)
        return links

    def _countStructure(self, tree: LexborHTMLParser) -> tuple[int, int, int, int]:
        """Count structural elements before noise nodes are decomposed."""
        listCount = len(tree.css("ul, ol"))
        tableCount = len(tree.css("table"))
        codeBlockCount = len(tree.css("pre, code"))
        imageCount = len(tree.css("img"))
        return listCount, tableCount, codeBlockCount, imageCount

    def _stripNoise(self, tree: LexborHTMLParser, selector: str) -> None:
        """Remove all nodes matching selector from the Lexbor tree, skipping root nodes."""
        root = tree.root
        for node in tree.css(selector):
            if node is root or node.parent is None:
                continue
            try:
                node.decompose()
            except SelectolaxError:
                continue

    def _extractBodyText(self, tree: LexborHTMLParser) -> str:
        """Extract clean body text after noise removal and strip leading skip-link boilerplate."""
        root = tree.body if tree.body is not None else tree.root
        rawText = root.text(separator=" ", strip=True) if root is not None else ""
        bodyText = _cleanText(rawText)
        return _SKIP_LINK_PREFIX_RE.sub("", bodyText).strip()

    def extract(self, html: str, url: str, urlHash: bytes = b"") -> ExtractedPage:
        """Parse html in a single Lexbor pass and return a Protobuf ExtractedPage message."""
        tree = LexborHTMLParser(html)
        pageNetloc = urlparse(url).netloc.lower().split(":", 1)[0]
        pageHost = groupHost(pageNetloc) if pageNetloc else ""

        # Extract head, structured data, and deduplicated links BEFORE decomposing noise nodes.
        jsonLd, jsonLdRaw = self._extractJsonLd(tree)
        metadata = self._extractMetadata(tree, jsonLd, url)
        outboundLinks = self._extractOutboundLinks(
            tree, url, pageHost, metadata.nofollow
        )
        listCount, tableCount, codeBlockCount, imageCount = self._countStructure(tree)

        # Strip non-content/hidden/icon boilerplate before extracting headings so nav/icon
        # clutter does not pollute them, while keeping <header> until after headings so
        # pages with <header><h1> keep their primary heading.
        self._stripNoise(tree, _PRE_HEADING_NOISE_SELECTOR)
        headings = self._extractHeadings(tree)
        self._stripNoise(tree, _BODY_ONLY_NOISE_SELECTOR)
        body = self._extractBodyText(tree)

        charCount = len(body)
        wordCount = len(body.split()) if body else 0
        htmlLen = max(1, len(html))
        textToHtmlRatio = round(charCount / htmlLen, 4)
        snippet = _makeSnippet(body, maxLen=self._snippetMaxLen)
        contentHash = _hashContentBytes(body) if body else b""
        simhash = _computeSimhash(body)

        return ExtractedPage(
            urlHash=urlHash or _hashUrlBytes(url),
            url=url,
            metadata=metadata,
            headings=headings,
            body=body,
            snippet=snippet,
            wordCount=wordCount,
            charCount=charCount,
            contentHash=contentHash,
            simhash=simhash,
            textToHtmlRatio=textToHtmlRatio,
            listCount=listCount,
            tableCount=tableCount,
            codeBlockCount=codeBlockCount,
            imageCount=imageCount,
            jsonLd=jsonLdRaw,
            outboundLinks=outboundLinks,
        )
