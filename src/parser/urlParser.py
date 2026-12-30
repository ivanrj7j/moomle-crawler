import re
from pathlib import Path
from urllib.parse import urljoin, urlparse

_CHUNK_SIZE = 50
_UNSAFE_TO_MERGE = re.compile(r"\\[1-9]|\(\?P[<=]")
_BINARY_EXTENSIONS = frozenset(
    {
        ".pdf",
        ".djvu",
        ".doc",
        ".docx",
        ".xls",
        ".xlsx",
        ".ppt",
        ".pptx",
        ".zip",
        ".tar",
        ".gz",
        ".bz2",
        ".7z",
        ".rar",
        ".jpg",
        ".jpeg",
        ".png",
        ".gif",
        ".webp",
        ".svg",
        ".ico",
        ".bmp",
        ".tif",
        ".tiff",
        ".avif",
        ".mp3",
        ".mp4",
        ".wav",
        ".ogg",
        ".flac",
        ".avi",
        ".mov",
        ".mkv",
        ".webm",
        ".woff",
        ".woff2",
        ".ttf",
        ".otf",
        ".eot",
        ".css",
        ".js",
        ".json",
        ".xml",
        ".rss",
        ".atom",
        ".csv",
        ".epub",
        ".mobi",
        ".exe",
        ".dmg",
        ".iso",
        ".bin",
        ".apk",
        ".grib",
        ".grib2",
        ".nc",
        ".hdf",
        ".hdf5",
        ".fits",
        ".dat",
        ".parquet",
        ".feather",
        ".orc",
        ".sqlite",
        ".db",
        ".wasm",
        ".whl",
        ".deb",
        ".rpm",
        ".msi",
        ".pkg",
        ".shp",
        ".kmz",
        ".gpx",
        ".las",
        ".laz",
        ".dcm",
    }
)
_BLACKLIST_CACHE: dict[
    tuple[Path, int], tuple[list[re.Pattern[str]], list[re.Pattern[str]]]
] = {}


def _hasBinaryExtension(url: str) -> bool:
    """Return True if the URL path ends with a known non-HTML binary/media extension."""
    _, sep, rest = url.partition("://")
    if not sep:
        return False
    _, slash, pathAndQuery = rest.partition("/")
    if not slash:
        return False
    path = pathAndQuery.partition("?")[0]
    lastSegment = path.rsplit("/", 1)[-1]
    dot = lastSegment.rfind(".")
    if dot <= 0:
        return False
    return lastSegment[dot:].lower() in _BINARY_EXTENSIONS


_DEFAULT_BLACKLIST_PATH = (
    Path(__file__).resolve().parent.parent.parent / "blacklist.txt"
)
_NON_HTTP_SCHEMES = ("mailto:", "javascript:", "tel:", "data:", "vbscript:", "about:")


class URLParser:
    def __init__(self, blacklistPath: str | Path = _DEFAULT_BLACKLIST_PATH):
        """Load and compile URL blocker regex patterns from blacklistPath."""
        self.specialBlockers, self._fastBlockers = self._loadBlockers(
            Path(blacklistPath)
        )
        self._cachedBase: tuple[str, bool] | None = None

    def _loadBlockers(
        self, path: Path
    ) -> tuple[list[re.Pattern[str]], list[re.Pattern[str]]]:
        """Read patterns verbatim, validate each one, and group safe ones into fast chunks."""
        resolved = path.resolve()
        mtimeNs = resolved.stat().st_mtime_ns
        cacheKey = (resolved, mtimeNs)
        cached = _BLACKLIST_CACHE.get(cacheKey)
        if cached is not None:
            return cached

        compiled: list[re.Pattern[str]] = []
        standalone: list[re.Pattern[str]] = []
        mergeable: list[str] = []

        for lineNo, line in enumerate(
            resolved.read_text(encoding="utf-8").splitlines(), start=1
        ):
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            try:
                pattern = re.compile(stripped, re.IGNORECASE)
            except re.error as error:
                raise re.error(f"{resolved}:{lineNo}: {error}") from error
            compiled.append(pattern)
            if _UNSAFE_TO_MERGE.search(stripped):
                standalone.append(pattern)
            else:
                mergeable.append(stripped)

        fastBlockers: list[re.Pattern[str]] = [
            re.compile(
                "|".join(f"(?:{p})" for p in mergeable[i : i + _CHUNK_SIZE]),
                re.IGNORECASE,
            )
            for i in range(0, len(mergeable), _CHUNK_SIZE)
        ]
        fastBlockers.extend(standalone)

        result = (compiled, fastBlockers)
        _BLACKLIST_CACHE[cacheKey] = result
        return result

    def _getBaseURL(self, url: str) -> str:
        """Return the scheme + netloc (e.g., 'https://en.wikipedia.org')."""
        parsed = urlparse(url)
        if not parsed.scheme or not parsed.netloc:
            return ""
        return f"{parsed.scheme}://{parsed.netloc}"

    def _isAbsolute(self, url: str) -> bool:
        """Return True if the URL has both a scheme and a netloc."""
        if url.startswith("https://"):
            return len(url) > 8
        if url.startswith("http://"):
            return len(url) > 7
        parsed = urlparse(url)
        return bool(parsed.scheme and parsed.netloc)

    def _isRelative(self, url: str) -> bool:
        """Return True if the URL is missing a scheme or netloc."""
        return not self._isAbsolute(url)

    def _hasValidBase(self, url: str) -> bool:
        """Cache base-URL validity for the active page URL to avoid repeated urlparse() calls."""
        if self._cachedBase is not None and self._cachedBase[0] == url:
            return self._cachedBase[1]
        isValid = bool(self._getBaseURL(url))
        self._cachedBase = (url, isValid)
        return isValid

    def _combine(self, url: str, relURL: str) -> str:
        """Resolve `relURL` relative to `url`, preserving the current directory path."""
        if not self._hasValidBase(url):
            raise ValueError(f"Could not extract a base URL from: {url!r}")
        return urljoin(url, relURL)

    def parse(self, currentURL: str, targetURL: str | None):
        """Resolve targetURL against currentURL, keep only http(s), and apply blacklist patterns."""
        if not targetURL:
            return None

        cleaned = targetURL.strip()
        if not cleaned or cleaned.startswith("#"):
            return None
        lowerCleaned = cleaned.lower()
        if lowerCleaned.startswith(_NON_HTTP_SCHEMES):
            return None

        if cleaned.startswith("/") or not self._isAbsolute(cleaned):
            resolved = self._combine(currentURL, cleaned)
        else:
            resolved = cleaned

        if not resolved.lower().startswith(("http://", "https://")):
            return None

        resolved = resolved.split("#", 1)[0]

        if _hasBinaryExtension(resolved):
            return None

        # Check blockers AFTER resolving so relative links (e.g. /wiki/Special:...) match ^https?:// rules.
        for blocker in self._fastBlockers:
            if blocker.match(resolved):
                return None

        return resolved
