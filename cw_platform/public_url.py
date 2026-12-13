# cw_platform/public_url.py
# CrossWatch - Public destination checks for outbound requests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import ipaddress
import socket
from typing import Any, Iterable
from urllib.parse import urlsplit

BLOCKED_HOSTNAMES = {"localhost", "localhost.localdomain"}
EMBEDDED_IPV4_NETWORKS = (
    ipaddress.ip_network("64:ff9b::/96"),
    ipaddress.ip_network("::ffff:0:0:0/96"),
    ipaddress.ip_network("::/96"),
)


def public_url_allowed(value: Any, schemes: Iterable[str] = ("http", "https")) -> bool:
    url = str(value or "").strip()
    if not url:
        return False
    try:
        parts = urlsplit(url)
        port = parts.port
    except Exception:
        return False

    scheme = parts.scheme.lower()
    if scheme not in {str(s).lower() for s in schemes} or not parts.netloc:
        return False
    if parts.username or parts.password:
        return False

    host = str(parts.hostname or "").strip()
    if not host:
        return False
    if blocked_hostname(host):
        return False

    port = int(port or (443 if scheme == "https" else 80))
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except Exception:
        return False

    addresses: set[ipaddress.IPv4Address | ipaddress.IPv6Address] = set()
    for info in infos:
        try:
            sockaddr = info[4]
            ip = ipaddress.ip_address(str(sockaddr[0]))
        except Exception:
            return False
        if not public_ip_allowed(ip):
            return False
        addresses.add(ip)

    return bool(addresses)


def blocked_hostname(host: str) -> bool:
    clean = host.strip().rstrip(".").lower()
    if clean in BLOCKED_HOSTNAMES:
        return True
    try:
        return not public_ip_allowed(ipaddress.ip_address(clean))
    except ValueError:
        return False


def public_ip_allowed(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        return public_ip_allowed(mapped)
    if isinstance(ip, ipaddress.IPv6Address) and any(ip in network for network in EMBEDDED_IPV4_NETWORKS):
        return public_ip_allowed(ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF))
    return bool(ip.is_global)
