from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from ..frontier.hostUtils import groupHost

DEFAULT_RULES_PATH = (
    Path(__file__).resolve().parent.parent.parent / "authorityRules.json"
)


@dataclass(frozen=True, slots=True)
class AuthorityRules:
    """Loaded authority-key rules from authorityRules.json."""

    aliases: dict[str, str]
    subdomainTenantDomains: frozenset[str]
    languageSubdomainDomains: frozenset[str]
    atHandleDomains: frozenset[str]
    reservedPaths: dict[str, frozenset[str]]


_RULES_CACHE: dict[tuple[Path, int], AuthorityRules] = {}


def loadAuthorityRules(path: str | Path = DEFAULT_RULES_PATH) -> AuthorityRules:
    """Load and mtime-cache authority-key rules from a JSON file."""
    resolved = Path(path).resolve()
    mtimeNs = resolved.stat().st_mtime_ns
    cacheKey = (resolved, mtimeNs)
    cached = _RULES_CACHE.get(cacheKey)
    if cached is not None:
        return cached

    raw = json.loads(resolved.read_text(encoding="utf-8"))
    aliases = {
        str(k).strip().lower(): str(v).strip().lower()
        for k, v in (raw.get("aliases") or {}).items()
    }
    subdomainTenants = frozenset(
        str(d).strip().lower() for d in (raw.get("subdomainTenantDomains") or [])
    )
    languageSubdomains = frozenset(
        str(d).strip().lower() for d in (raw.get("languageSubdomainDomains") or [])
    )
    atHandleDomains = frozenset(
        str(d).strip().lower() for d in (raw.get("atHandleDomains") or [])
    )
    reservedPaths = {
        str(domain).strip().lower(): frozenset(str(p).strip().lower() for p in paths)
        for domain, paths in (raw.get("reservedPaths") or {}).items()
    }

    rules = AuthorityRules(
        aliases=aliases,
        subdomainTenantDomains=subdomainTenants,
        languageSubdomainDomains=languageSubdomains,
        atHandleDomains=atHandleDomains,
        reservedPaths=reservedPaths,
    )
    _RULES_CACHE[cacheKey] = rules
    return rules


def _splitHostAndPath(url: str) -> tuple[str, str]:
    """Extract lowercase hostname (no port/trailing dot) and raw path using fast string ops."""
    if not url:
        return "", ""
    cleaned = url.strip()
    if not cleaned:
        return "", ""
    _, sep, rest = cleaned.partition("://")
    if not sep:
        return "", ""
    hostPart, slash, pathAndQuery = rest.partition("/")
    host = hostPart.split(":", 1)[0].split("?", 1)[0].split("#", 1)[0]
    host = host.lower().rstrip(".")
    if not host:
        return "", ""
    if not slash:
        return host, ""
    path = pathAndQuery.split("?", 1)[0].split("#", 1)[0]
    return host, path


def _pathSegments(path: str, limit: int = 3) -> list[str]:
    """Return up to limit non-empty path segments without leading/trailing slashes."""
    if not path:
        return []
    out: list[str] = []
    for part in path.split("/"):
        if part:
            out.append(part)
            if len(out) >= limit:
                break
    return out


def _normalizeWikiHost(host: str, origBase: str, targetBase: str) -> str:
    """Keep language subdomain for wikis and fold mobile '.m.' variants into desktop host."""
    h = host.removeprefix("www.")
    if h == origBase:
        return targetBase
    prefix = h[: -(len(origBase) + 1)]
    if not prefix or prefix == "m":
        return targetBase
    if prefix.endswith(".m"):
        prefix = prefix[:-2]
    return f"{prefix}.{targetBase}" if prefix else targetBase


def _tenantSubdomainKey(host: str, origBase: str, targetBase: str) -> str:
    """Keep the immediate tenant subdomain for multi-tenant hosting platforms."""
    h = host.removeprefix("www.")
    if h == origBase:
        return targetBase
    prefix = h[: -(len(origBase) + 1)]
    if not prefix:
        return targetBase
    tenant = prefix.rsplit(".", 1)[-1]
    return f"{tenant}.{targetBase}" if tenant else targetBase


def _pathTenantKey(base: str, path: str, rules: AuthorityRules) -> str:
    """Extract a path-scoped authority key for known UGC/multi-tenant platforms."""
    segs = _pathSegments(path, limit=3)
    if not segs:
        return base

    first = segs[0]
    firstLower = first.lower()

    if base == "youtube.com":
        if first.startswith("@"):
            return f"youtube.com/{firstLower}"
        if firstLower in ("channel", "c", "user") and len(segs) >= 2:
            second = segs[1] if firstLower == "channel" else segs[1].lower()
            return f"youtube.com/{firstLower}/{second}"
        return base

    if base in ("github.com", "huggingface.co"):
        reserved = rules.reservedPaths.get(base, frozenset())
        if firstLower in reserved:
            return base
        if len(segs) >= 2:
            return f"{base}/{firstLower}/{segs[1].lower()}"
        return f"{base}/{firstLower}"

    if base == "reddit.com":
        if firstLower == "r" and len(segs) >= 2:
            return f"reddit.com/r/{segs[1].lower()}"
        if firstLower in ("user", "u") and len(segs) >= 2:
            return f"reddit.com/u/{segs[1].lower()}"
        return base

    if base in rules.atHandleDomains:
        if first.startswith("@"):
            return f"{base}/{firstLower}"
        return base

    if base == "goodreads.com":
        if firstLower in ("author", "user", "group") and len(segs) >= 2:
            if segs[1].lower() == "show" and len(segs) >= 3:
                return f"goodreads.com/{firstLower}/{segs[2].lower()}"
            return f"goodreads.com/{firstLower}/{segs[1].lower()}"
        return base

    if base == "flickr.com":
        if firstLower in ("groups", "photos") and len(segs) >= 2:
            return f"flickr.com/{firstLower}/{segs[1].lower()}"
        return base

    if base == "whatsapp.com":
        if firstLower == "channel" and len(segs) >= 2:
            return f"whatsapp.com/channel/{segs[1]}"
        return base

    if base == "facebook.com":
        if firstLower == "groups" and len(segs) >= 2:
            return f"facebook.com/groups/{segs[1].lower()}"
        return base

    if base == "openstreetmap.org":
        if firstLower == "user" and len(segs) >= 2:
            return f"openstreetmap.org/user/{segs[1].lower()}"
        return base

    if base == "librarything.com":
        if firstLower == "profile" and len(segs) >= 2:
            return f"librarything.com/profile/{segs[1].lower()}"
        return base

    if base == "linkedin.com":
        if firstLower in ("in", "company", "school") and len(segs) >= 2:
            return f"linkedin.com/{firstLower}/{segs[1].lower()}"
        return base

    if base in ("x.com", "twitch.tv", "instagram.com", "vimeo.com", "dev.to"):
        reserved = rules.reservedPaths.get(base, frozenset())
        return base if firstLower in reserved else f"{base}/{firstLower}"

    return base


def authorityKey(
    url: str,
    rules: AuthorityRules | None = None,
    rulesPath: str | Path = DEFAULT_RULES_PATH,
) -> str:
    """Map a URL to its compact ranking authority key (domain, tenant subdomain, or channel/repo)."""
    host, path = _splitHostAndPath(url)
    if not host:
        return ""

    origBase = groupHost(host)
    if not origBase:
        return ""

    activeRules = rules if rules is not None else loadAuthorityRules(rulesPath)
    base = activeRules.aliases.get(origBase, origBase)

    if base in activeRules.languageSubdomainDomains:
        return _normalizeWikiHost(host, origBase, base)

    if base in activeRules.subdomainTenantDomains:
        # Subdomain takes precedence (e.g. alice.github.io, blog.substack.com, gta.wikia.com -> gta.fandom.com).
        subKey = _tenantSubdomainKey(host, origBase, base)
        if subKey != base:
            return subKey

    return _pathTenantKey(base, path, activeRules)
