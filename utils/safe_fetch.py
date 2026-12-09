"""HTTP GET for URLs taken from Reddit content.

Post links are controlled by strangers, so a plain ``requests.get`` can be pointed at the
runner's own network (cloud metadata, localhost, LAN) directly or through a redirect.
``safe_get`` checks the URL, resolves its host and rejects non-public addresses, and follows
redirects itself so every hop is checked. DNS rebinding between the check and the connect is
not prevented; this closes the straightforward cases.
"""
from __future__ import annotations

import ipaddress
import socket
from typing import Any
from urllib.parse import urljoin, urlparse

import requests

from utils.url_security import is_safe_url

MAX_REDIRECTS = 5
_REDIRECT_CODES = {301, 302, 303, 307, 308}


class UnsafeURLError(requests.RequestException):
    """The URL, or a redirect target, points somewhere we refuse to fetch."""


def _resolves_to_public_address(host: str) -> bool:
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror:
        return True  # let the request itself fail with its normal error
    for info in infos:
        try:
            if not ipaddress.ip_address(info[4][0]).is_global:
                return False
        except ValueError:
            return False
    return True


def check_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise UnsafeURLError(f"Refusing non-http(s) URL: {url}")
    if not is_safe_url(url) or not _resolves_to_public_address(parsed.hostname):
        raise UnsafeURLError(f"Refusing unsafe URL: {url}")


def safe_get(url: str, **kwargs: Any) -> requests.Response:
    """requests.get with per-hop URL checks. Redirects are followed here, not by requests."""
    kwargs.pop("allow_redirects", None)
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        check_url(current)
        response = requests.get(current, allow_redirects=False, **kwargs)
        if response.status_code in _REDIRECT_CODES and response.headers.get("Location"):
            target = urljoin(current, response.headers["Location"])
            response.close()
            current = target
            continue
        return response
    raise UnsafeURLError(f"Too many redirects for {url}")
