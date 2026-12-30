import ipaddress

_MULTI_PART_TLDS = {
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


def groupHost(host: str) -> str:
    """Reduce a hostname to its base domain so subdomains share one rate-limit key."""
    cleanHost = host.lower().strip().rstrip(".")
    if not cleanHost:
        return ""

    if cleanHost.startswith("["):
        endBracket = cleanHost.find("]")
        if endBracket != -1:
            cleanHost = cleanHost[1:endBracket]
    elif cleanHost.count(":") == 1:
        cleanHost = cleanHost.split(":", 1)[0]

    cleanHost = cleanHost.rstrip(".")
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
