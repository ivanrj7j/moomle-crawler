from __future__ import annotations

import hashlib
import ipaddress

_MULTI_PART_TLDS = frozenset(
    {
        "ac.uk",
        "co.in",
        "co.jp",
        "co.nz",
        "co.uk",
        "co.za",
        "com.au",
        "com.br",
        "com.cn",
        "com.mx",
        "edu.au",
        "gov.au",
        "gov.uk",
        "net.au",
        "org.au",
        "org.uk",
    }
)

# Crawl-time tracking query params stripped when computing frontier canonical keys.
CRAWL_TRACKING_PARAMS = frozenset(
    {
        "fbclid",
        "gclid",
        "msclkid",
        "mc_cid",
        "mc_eid",
        "ref_src",
        "ref_url",
        "igshid",
    }
)


def stripHostPort(netloc: str) -> str:
    """Lowercase a host/netloc and strip :port while preserving IPv4 and IPv6 literals."""
    clean = netloc.lower().strip().rstrip(".")
    if not clean:
        return ""
    if clean.startswith("["):
        endBracket = clean.find("]")
        if endBracket != -1:
            clean = clean[1:endBracket]
    elif clean.count(":") == 1:
        clean = clean.split(":", 1)[0]
    return clean.rstrip(".")


def extractRawHost(url: str) -> str:
    """Fast IPv6-safe extraction of lowercased host (no port) without calling urlparse()."""
    _, sep, rest = url.partition("://")
    if not sep:
        return ""
    rest, _, _ = rest.partition("#")
    slashIdx = rest.find("/")
    qIdx = rest.find("?")
    if qIdx != -1 and (slashIdx == -1 or qIdx < slashIdx):
        authority = rest[:qIdx]
    elif slashIdx != -1:
        authority = rest[:slashIdx]
    else:
        authority = rest
    atIdx = authority.rfind("@")
    if atIdx != -1:
        authority = authority[atIdx + 1 :]
    return stripHostPort(authority)


def stripFragment(url: str) -> str:
    """Strip any #fragment portion from a URL string."""
    hashIdx = url.find("#")
    return url[:hashIdx] if hashIdx != -1 else url


def hashKey16(key: str) -> bytes:
    """Compute a 16-byte BLAKE2b digest for compact URL/content primary keys."""
    return hashlib.blake2b(key.encode("utf-8"), digest_size=16).digest()


def groupHost(host: str) -> str:
    """Reduce a hostname to its base domain so subdomains share one rate-limit key."""
    cleanHost = stripHostPort(host)
    if not cleanHost:
        return ""

    # Leave IP addresses untouched instead of slicing octets.
    try:
        ipaddress.ip_address(cleanHost)
        return cleanHost
    except ValueError:
        pass

    parts = cleanHost.split(".")
    if len(parts) <= 2:
        return cleanHost

    suffix = f"{parts[-2]}.{parts[-1]}"
    if suffix in _MULTI_PART_TLDS and len(parts) >= 3:
        return ".".join(parts[-3:])

    return ".".join(parts[-2:])
