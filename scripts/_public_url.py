"""Refuse a probe URL that does not point at the public internet.

diagnose_feed, diagnose_snippet and measure_source fetch whatever URL a
workflow_dispatch input names, and print what came back, on a self-hosted runner
(the Oracle A1, 2026-12). A URL naming the host itself (loopback), the cloud
metadata service (169.254.169.254: instance credentials), the VCN or any other
private range would turn a diagnostic into a read of the host's network. So
before anything is fetched, every URL must:

  * be http:// or https:// (curl_cffi is libcurl: file://, gopher://, dict://...
    would otherwise read local files or speak raw protocols);
  * name a host, and every address that host resolves to must be global
    (ipaddress `is_global`: no loopback, private, CGNAT, link-local, reserved,
    multicast or unspecified address; an IPv4-mapped IPv6 address is judged as
    the IPv4 address it carries).

A host that does not resolve is let through (nothing can be reached; the probe
then reports the DNS failure it is there to diagnose). This is the app-level
layer: a name that resolves differently a moment later, or a public page that
redirects inward, is stopped by the host-level egress fence of the runner user
(SectorData scripts/infra/provision_scanner_runner.sh), not here.
"""
from __future__ import annotations

import ipaddress
import socket
from urllib.parse import urlsplit

ALLOWED_SCHEMES = ("http", "https")


def _blocked(addr: str) -> bool:
    ip = ipaddress.ip_address(addr.split("%", 1)[0])
    if ip.version == 6 and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return not ip.is_global or ip.is_multicast


def refusal(url: str, resolve=None) -> str | None:
    """Why `url` must not be fetched, or None when it may be."""
    resolve = resolve or socket.getaddrinfo
    try:
        parts = urlsplit(url.strip())
        host, port = parts.hostname, parts.port
    except ValueError as exc:
        return f"unparseable URL ({exc})"
    if parts.scheme.lower() not in ALLOWED_SCHEMES:
        return f"scheme {parts.scheme or '(none)'!r} is not http/https"
    if not host:
        return "no host"
    try:
        return f"{host} is a non-public address" if _blocked(host) else None
    except ValueError:
        pass                                   # a name, not a literal address
    try:
        infos = resolve(host, port or (443 if parts.scheme.lower() == "https" else 80),
                        type=socket.SOCK_STREAM)
    except (socket.gaierror, UnicodeError, OSError):
        return None                            # unresolvable: nothing to reach
    bad = sorted({info[4][0] for info in infos if _blocked(info[4][0])})
    return f"{host} resolves to non-public address(es) {', '.join(bad)}" if bad else None


def refuse_non_public(urls) -> str | None:
    """The first refusal among `urls` as one printable line, or None."""
    for url in urls:
        why = refusal(url)
        if why:
            return f"REFUSING {url!r}: {why}. These probes only fetch public http(s) URLs."
    return None
