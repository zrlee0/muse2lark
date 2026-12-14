"""Secret redaction, API-key checks and SSRF guards (stdlib only)."""
from __future__ import annotations

import hmac
import ipaddress
import re
import socket
from urllib.parse import urlparse

_SECRET_PATTERNS = [
    re.compile(r"(?i)(authorization\s*:\s*bearer\s+)[^\s\"']+"),
    re.compile(r"(?i)(x-api-key\s*:\s*)[^\s\"']+"),
    re.compile(r"(?i)((?:api[_-]?key|app[_-]?secret|password|passwd|cookie|session|token)\s*[=:]\s*)[^\s\"'&;,]+"),
    re.compile(r"\bm2l_[A-Za-z0-9_\-]{8,}"),
    re.compile(r"(?i)(https?://)[^/@\s\"']+:[^/@\s\"']+@"),
]


def redact_secrets(text: str) -> str:
    if not text:
        return text
    out = text
    for pat in _SECRET_PATTERNS:
        out = pat.sub(lambda m: (m.group(1) + "***") if m.lastindex else "***", out)
    return out


def mask_secret(secret: str) -> str:
    if not secret:
        return ""
    return "***" + secret[-4:] if len(secret) >= 4 else "***"


def check_api_key(provided: str | None, expected: str) -> bool:
    if not provided or not expected:
        return False
    return hmac.compare_digest(provided.strip(), expected.strip())


def _ip_is_blocked(ip_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return True
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return bool(
        ip.is_loopback or ip.is_private or ip.is_link_local
        or ip.is_multicast or ip.is_reserved or ip.is_unspecified
    )


def validate_public_url(url: str, *, allow_private: bool = False,
                        resolver=None) -> tuple[bool, str]:
    """Return (ok, reason). Blocks private/loopback targets by default.

    Redirects are NOT followed here; callers must re-validate each hop
    (max 5) and pin the validated IP at connect time.
    """
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        return False, f"scheme not allowed: {parsed.scheme or '(none)'}"
    host = parsed.hostname
    if not host:
        return False, "missing host"
    if allow_private:
        return True, "private fetch explicitly enabled"
    # Literal IP?
    try:
        ipaddress.ip_address(host)
        return (not _ip_is_blocked(host)), ("blocked IP" if _ip_is_blocked(host) else "ok")
    except ValueError:
        pass
    resolve = resolver or (lambda h: [ai[4][0] for ai in socket.getaddrinfo(h, None)])
    try:
        ips = resolve(host)
    except Exception as exc:  # DNS failure must fail closed
        return False, f"dns resolution failed: {exc}"
    if not ips:
        return False, "dns returned no addresses"
    for ip in ips:
        if _ip_is_blocked(str(ip)):
            return False, f"host resolves to blocked address {ip}"
    return True, "ok"


def safe_media_name(name: str) -> bool:
    """Media filenames must be plain basenames: no separators, no .., no NUL."""
    if not name or "\x00" in name:
        return False
    if "/" in name or "\\" in name or name in (".", "..") or ".." in name.split("."):
        # '..' as a path component; plain dots in extensions are fine
        if name in (".", "..") or "/" in name or "\\" in name:
            return False
    return ".." not in name
