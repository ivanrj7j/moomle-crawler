from __future__ import annotations

import re
import sys
import unicodedata
from collections.abc import Callable
from functools import lru_cache
from urllib.parse import unquote


def _buildCombiningMarkRanges() -> str:
    """Build a compact regex character-class body for all Unicode Mn/Mc combining marks."""
    ranges: list[str] = []
    start: int | None = None
    prev = -1
    for cp in range(sys.maxunicode + 1):
        if unicodedata.category(chr(cp)) in ("Mn", "Mc"):
            if start is None:
                start = cp
            elif cp != prev + 1:
                ranges.append(
                    f"{re.escape(chr(start))}-{re.escape(chr(prev))}"
                    if prev > start
                    else re.escape(chr(start))
                )
                start = cp
            prev = cp
    if start is not None:
        ranges.append(
            f"{re.escape(chr(start))}-{re.escape(chr(prev))}"
            if prev > start
            else re.escape(chr(start))
        )
    return "".join(ranges)


_MARK_RANGES = _buildCombiningMarkRanges()
_WORD_CHAR = rf"(?:[^\W_]|[{_MARK_RANGES}])"
_KNOWN_DOTTED_TECH = (
    r"(?:node|next|vue|nuxt|react|express|three|d3|angular|chart|p5|alpine|solid)\.js"
    r"|(?:asp|vb)\.net"
    r"|socket\.io"
)

# Compiled single-pass token pattern (ordered from most specific to general).
# Preserves:
#   - C++ / C# / F#
#   - Explicit dotted runtime/framework names (node.js, next.js, asp.net, socket.io)
#   - Short alphanumeric hyphenated tech codes (utf-8, gpt-4o, sha-256, http-2)
#     while splitting month-year dates (sep-2026 -> sep, 2026)
#   - Version numbers (3.14, v2.0.1)
#   - Full Unicode words including Indic/Arabic Mn/Mc combining marks (matras, virama)
_TOKEN_RE = re.compile(
    rf"""
    (?:(?<![^\W_])[a-z][+#]{{1,2}}(?![^\W_]))              # c++, c#, f#
    | (?:(?<![^\W_])(?:{_KNOWN_DOTTED_TECH})(?![^\W_]))    # node.js, asp.net, socket.io
    | (?:(?<![^\W_])[a-z]+-\d{{1,3}}[a-z]?(?![^\W_]))      # utf-8, gpt-4o, sha-256
    | (?:(?<![^\W_])v?\d+(?:\.\d+)+(?![^\W_]))             # v3.14, 3.14, 2.0.1
    | (?:[^\W_]{_WORD_CHAR}*)                              # Unicode word + combining marks
    """,
    re.VERBOSE,
)

# Normalize curly/smart apostrophes and strip possessives / contractions before splitting.
_APOSTROPHE_RE = re.compile(r"['\u2019\u02bc]")
_POSSESSIVE_RE = re.compile(r"([^\W_]+)'s\b")
_CONTRACTION_RE = re.compile(r"([^\W_]+)'([a-z]{1,2})\b")

_URL_TOKEN_RE = re.compile(rf"[^\W_]{_WORD_CHAR}*")
_UNDERSCORE_RE = re.compile(r"_+")
_HEX_NOISE_RE = re.compile(r"^[0-9a-f]{12,}$")
_BODY_HEX_HASH_RE = re.compile(r"^[0-9a-f]{32,}$")

_DEFAULT_STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "has",
        "he",
        "in",
        "is",
        "it",
        "its",
        "of",
        "on",
        "or",
        "that",
        "the",
        "to",
        "was",
        "were",
        "will",
        "with",
    }
)

_SKIP_URL_EXTENSIONS = frozenset(
    {"html", "htm", "php", "asp", "aspx", "jsp", "cfm", "xhtml"}
)

_VOWELS = frozenset("aeiouy")


def _hasVowel(word: str) -> bool:
    """Return True if word contains at least one ASCII vowel."""
    return any(ch in _VOWELS for ch in word)


@lru_cache(maxsize=50_000)
def _stemEnglish(word: str) -> str:
    """Apply a fast, zero-dependency light English stemmer (Porter/Snowball-lite)."""
    if len(word) <= 3 or not word.isascii() or not word.isalpha():
        return word

    w = word

    # Step 1: plurals and common verb endings.
    if w.endswith("sses"):
        w = w[:-2]
    elif w.endswith("ies") and len(w) > 4:
        w = w[:-3] + "y"
    elif w.endswith("ss"):
        pass
    elif w.endswith("s") and len(w) > 3 and w[-2] not in ("u", "i", "a", "o"):
        w = w[:-1]

    if w.endswith("ing") and len(w) > 5 and _hasVowel(w[:-3]):
        base = w[:-3]
        if len(base) >= 2 and base[-1] == base[-2] and base[-1] not in ("l", "s", "z"):
            base = base[:-1]
        elif base.endswith(("at", "bl", "iz")):
            base += "e"
        w = base
    elif w.endswith("ed") and len(w) > 4 and _hasVowel(w[:-2]):
        base = w[:-2]
        if len(base) >= 2 and base[-1] == base[-2] and base[-1] not in ("l", "s", "z"):
            base = base[:-1]
        elif base.endswith(("at", "bl", "iz")):
            base += "e"
        w = base

    # Step 2: high-confidence derivational suffixes (guarded to keep stems meaningful).
    for suffix, repl, minBase in (
        ("ization", "iz", 3),
        ("ational", "at", 3),
        ("ation", "at", 3),
        ("ition", "it", 3),
        ("iveness", "iv", 3),
        ("fulness", "ful", 3),
        ("ousness", "ous", 3),
        ("ement", "", 4),
        ("ment", "", 4),
        ("ness", "", 3),
        ("tion", "t", 3),
        ("ally", "al", 3),
        ("ity", "", 4),
        ("ly", "", 4),
    ):
        if w.endswith(suffix):
            base = w[: -len(suffix)]
            if len(base) >= minBase and _hasVowel(base):
                w = base + repl
                break

    # Step 3: normalize trailing silent 'e' on longer stems? Keep conservative so
    # brand names / nouns like "google" or "apple" stay readable and collide less.
    return w


def _foldLatinDiacritics(text: str) -> str:
    """Fold combining marks on Latin characters only (leave CJK/Arabic/Cyrillic intact)."""
    if text.isascii():
        return text

    out: list[str] = []
    decomposed = unicodedata.normalize("NFD", text)
    keepMarks = True

    for ch in decomposed:
        if unicodedata.category(ch) == "Mn":
            if keepMarks:
                out.append(ch)
        else:
            name = unicodedata.name(ch, "")
            keepMarks = "LATIN" not in name
            out.append(ch)

    return unicodedata.normalize("NFC", "".join(out))


def _isEnglishLang(lang: str | None) -> bool:
    """Treat missing/empty language as English default; skip stemming for other languages."""
    if not lang:
        return True
    lower = lang.strip().lower()
    return lower == "en" or lower.startswith(("en-", "en_"))


class Tokenizer:
    """Word-level Unicode tokenizer for BM25F inverted indexing and query parsing.

    Shares identical normalization across index time and query time.
    Stops are kept by default so phrase queries and short names remain searchable.
    """

    def __init__(
        self,
        enableStemming: bool = True,
        dropStopwords: bool = False,
        stopwords: frozenset[str] = _DEFAULT_STOPWORDS,
        maxTokenLength: int = 64,
        stemFn: Callable[[str], str] | None = None,
    ):
        """Configure tokenization behavior (optionally accepting a custom stemmer hook)."""
        if maxTokenLength <= 0:
            raise ValueError("maxTokenLength must be positive")
        self._enableStemming = enableStemming
        self._dropStopwords = dropStopwords
        self._stopwords = stopwords
        self._maxTokenLength = maxTokenLength
        self._stemFn = stemFn if stemFn is not None else _stemEnglish

    def _normalize(self, text: str) -> str:
        """Apply NFKC normalization, lowercase, Latin diacritic folding, and apostrophe cleanup."""
        if not text:
            return ""
        if text.isascii():
            norm = text.lower()
        else:
            norm = unicodedata.normalize("NFKC", text).lower()
            norm = _foldLatinDiacritics(norm)
        if "'" in norm or "\u2019" in norm or "\u02bc" in norm:
            norm = _APOSTROPHE_RE.sub("'", norm)
            norm = _POSSESSIVE_RE.sub(r"\1", norm)
            norm = _CONTRACTION_RE.sub(r"\1\2", norm)
        return norm

    def tokenize(self, text: str, lang: str | None = None) -> list[str]:
        """Return normalized tokens for a text field or user query."""
        if not text:
            return []

        norm = self._normalize(text)
        if not norm:
            return []

        useStem = self._enableStemming and _isEnglishLang(lang)
        tokens: list[str] = []
        maxLen = self._maxTokenLength
        dropStop = self._dropStopwords
        stops = self._stopwords
        stemFn = self._stemFn

        for match in _TOKEN_RE.finditer(norm):
            tok = match.group(0)
            tokLen = len(tok)
            if tokLen > maxLen:
                continue
            if tokLen >= 32 and _BODY_HEX_HASH_RE.match(tok):
                continue
            if dropStop and tok in stops:
                continue
            if useStem:
                tok = stemFn(tok)
            tokens.append(tok)

        return tokens

    def tokenizeWithPositions(
        self, text: str, lang: str | None = None
    ) -> list[tuple[str, int]]:
        """Return (token, position) pairs preserving true word offsets for phrase queries."""
        if not text:
            return []

        norm = self._normalize(text)
        if not norm:
            return []

        useStem = self._enableStemming and _isEnglishLang(lang)
        out: list[tuple[str, int]] = []
        maxLen = self._maxTokenLength
        dropStop = self._dropStopwords
        stops = self._stopwords
        stemFn = self._stemFn

        for pos, match in enumerate(_TOKEN_RE.finditer(norm)):
            tok = match.group(0)
            tokLen = len(tok)
            if tokLen > maxLen:
                continue
            if tokLen >= 32 and _BODY_HEX_HASH_RE.match(tok):
                continue
            if dropStop and tok in stops:
                continue
            if useStem:
                tok = stemFn(tok)
            out.append((tok, pos))

        return out

    def tokenizeUrl(self, url: str) -> list[str]:
        """Extract exact (unstemmed) tokens from a URL host and path."""
        if not url:
            return []

        cleaned = url.strip().lower()
        if not cleaned:
            return []

        _, sep, rest = cleaned.partition("://")
        target = rest if sep else cleaned
        # Drop query string and fragment noise, then decode percent-encoded UTF-8 words.
        target = target.split("?", 1)[0].split("#", 1)[0]
        if "%" in target:
            target = unquote(target).lower()
        if target.startswith("www."):
            target = target[4:]

        target = _UNDERSCORE_RE.sub(" ", target)
        if not target.isascii():
            target = _foldLatinDiacritics(unicodedata.normalize("NFKC", target))

        tokens: list[str] = []
        maxLen = self._maxTokenLength

        for match in _URL_TOKEN_RE.finditer(target):
            part = match.group(0)
            if len(part) > maxLen:
                continue
            if part in _SKIP_URL_EXTENSIONS:
                continue
            if _HEX_NOISE_RE.match(part):
                continue
            tokens.append(part)

        return tokens

    def tokenizeFields(
        self,
        title: str = "",
        url: str = "",
        headings: dict[str, list[str]] | None = None,
        description: str = "",
        body: str = "",
        lang: str | None = None,
    ) -> dict[str, list[str]]:
        """Tokenize all BM25F fields of a document into a dict keyed by field name."""
        h1Parts: list[str] = []
        h2h3Parts: list[str] = []
        if headings:
            for level, values in headings.items():
                lvl = level.lower()
                if lvl == "h1":
                    h1Parts.extend(values)
                elif lvl in ("h2", "h3"):
                    h2h3Parts.extend(values)

        return {
            "title": self.tokenize(title, lang=lang),
            "h1": self.tokenize(" ".join(h1Parts), lang=lang),
            "url": self.tokenizeUrl(url),
            "h2h3": self.tokenize(" ".join(h2h3Parts), lang=lang),
            "description": self.tokenize(description, lang=lang),
            "body": self.tokenize(body, lang=lang),
        }
