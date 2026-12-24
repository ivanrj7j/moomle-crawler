import re
from urllib.parse import urljoin, urlparse


class URLParser:
    def __init__(self):
        """Compile URL blocker patterns (currently allows only English Wikipedia subdomains)."""
        self.specialBlockers = [
            re.compile(
                r"^(?=https?://(?:[a-z0-9-]+\.)?wikipedia\.org/)(?!https?://en(?:\.m)?\.wikipedia\.org/).*$"
            )
        ]

    def _getBaseURL(self, url: str) -> str:
        """Return the scheme + netloc (e.g., 'https://en.wikipedia.org')."""
        parsed = urlparse(url)
        if not parsed.scheme or not parsed.netloc:
            return ""
        return f"{parsed.scheme}://{parsed.netloc}"

    def _isAbsolute(self, url: str) -> bool:
        """Return True if the URL has both a scheme and a netloc."""
        parsed = urlparse(url)
        return bool(parsed.scheme and parsed.netloc)

    def _isRelative(self, url: str) -> bool:
        """Return True if the URL is missing a scheme or netloc."""
        return not self._isAbsolute(url)

    def _combine(self, url: str, relURL: str) -> str:
        """Extract the base URL from `url` and join `relURL` onto it."""
        baseURL = self._getBaseURL(url)
        if not baseURL:
            raise ValueError(f"Could not extract a base URL from: {url!r}")
        return urljoin(baseURL, relURL)

    def parse(self, currentURL: str, targetURL: str | None):
        """Normalize and validate targetURL against currentURL, returning None if blocked or missing."""
        if targetURL is None:
            return None

        for blocker in self.specialBlockers:
            if re.match(blocker, targetURL):
                return None

        if self._isAbsolute(targetURL):
            return targetURL

        if self._isRelative(targetURL):
            return self._combine(currentURL, targetURL)

        return None
