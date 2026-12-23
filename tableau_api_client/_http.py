"""HTTP for the REST, Metadata (GraphQL) and VizPortal clients: connection pool, redirects, retries."""

from __future__ import annotations

import logging
import secrets
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from http.cookiejar import DefaultCookiePolicy
from urllib.parse import urljoin, urlsplit

import requests
from requests.adapters import HTTPAdapter

from ._version import __version__
from .exceptions import TableauRequestException

MAX_REDIRECTS = 5
_CREDENTIAL_HEADERS = {"x-tableau-auth", "authorization", "cookie"}
_TEMPORARY_STATUSES = {429, 502, 503, 504}


def retry_after_seconds(response: requests.Response) -> float | None:
    """The wait a Retry-After header asks for, given as seconds or as a date, or None without one."""
    value = response.headers.get("Retry-After", "").strip()
    if not value:
        return None
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - datetime.now(UTC)).total_seconds())


def multipart_mixed(parts: list[tuple[str, str | None, str, bytes]]) -> tuple[bytes, str]:
    """Encode (name, filename, content type, data) parts as the multipart/mixed body Tableau's uploads take."""
    boundary = secrets.token_hex(16)
    chunks: list[bytes] = []
    for name, filename, content_type, data in parts:
        disposition = f'name="{name}"' + (f'; filename="{filename}"' if filename else "")
        chunks.append(
            f"--{boundary}\r\nContent-Disposition: {disposition}\r\nContent-Type: {content_type}\r\n\r\n".encode()
        )
        chunks.extend((data, b"\r\n"))
    chunks.append(f"--{boundary}--\r\n".encode())
    return b"".join(chunks), f"multipart/mixed; boundary={boundary}"


class HttpTransport:
    """Sends requests over one shared connection pool. Safe to use from several threads.

    Redirects are followed only on the same host and never from https to http, re-sending the same method and body,
    so a token or password cannot reach another host. A request without credentials and body may change host.

    HTTP 429 is retried for every request, as Tableau did not process it. Reads are also retried on 502, 503, 504
    and on a lost connection. Writes are not, because the server may already have carried them out.
    """

    def __init__(
        self,
        *,
        verify: bool | str,
        timeout: float,
        max_retries: int,
        max_retry_wait: float,
        logger: logging.Logger,
    ) -> None:
        self.verify = verify
        self.timeout = timeout
        self.max_retries = max_retries
        self.max_retry_wait = max_retry_wait
        self._log = logger
        self._session = requests.Session()
        self._session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=[]))
        self._session.headers.clear()
        self._session.headers.update(
            {"User-Agent": f"tableau-api-client/{__version__}", "Accept-Encoding": "gzip, deflate"}
        )
        adapter = HTTPAdapter(pool_connections=4, pool_maxsize=32)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

    def close(self) -> None:
        """Close the pooled connections."""
        self._session.close()

    def send(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes | None = None,
        stream: bool = False,
        is_read: bool | None = None,
    ) -> requests.Response:
        """Send a request and return the response, whatever its status."""
        if is_read is None:
            is_read = method == "GET"
        attempt = 0
        while True:
            wait = min(2.0**attempt, self.max_retry_wait)
            try:
                response = self._follow_redirects(method, url, headers, body, stream)
            except requests.ConnectionError as error:
                permanent = isinstance(error, (requests.Timeout, requests.exceptions.SSLError))
                if permanent or not is_read or attempt >= self.max_retries:
                    raise
                self._log.warning("Connection lost (%s); retrying in %.0f s", type(error).__name__, wait)
            else:
                temporary = response.status_code == 429 or (is_read and response.status_code in _TEMPORARY_STATUSES)
                if not temporary or attempt >= self.max_retries:
                    return response
                asked = retry_after_seconds(response)
                if asked is not None:
                    if asked > self.max_retry_wait:
                        return response
                    wait = asked
                response.close()
                self._log.warning("Tableau answered HTTP %d; retrying in %.0f s", response.status_code, wait)
            time.sleep(wait)
            attempt += 1

    def _follow_redirects(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None, stream: bool
    ) -> requests.Response:
        anonymous = body is None and not any(name.lower() in _CREDENTIAL_HEADERS for name in headers)
        for hop in range(MAX_REDIRECTS + 1):
            response = self._session.request(
                method,
                url,
                headers=dict(headers),
                data=body,
                stream=stream,
                timeout=self.timeout,
                verify=self.verify,
                allow_redirects=False,
            )
            if not 300 <= response.status_code < 400:
                return response
            location = response.headers.get("Location")
            target = urljoin(url, location) if location else None
            response.close()
            if target is None or hop == MAX_REDIRECTS or not _may_follow(url, target, anonymous):
                break
            url = target
        raise TableauRequestException(url, response.status_code, redirect_target=_origin(target))


def _may_follow(source: str, target: str, anonymous: bool) -> bool:
    old, new = urlsplit(source), urlsplit(target)
    if new.scheme not in ("http", "https") or (old.scheme == "https" and new.scheme == "http"):
        return False
    return anonymous or old.hostname == new.hostname


def _origin(url: str | None) -> str:
    """Scheme, host and port of a URL, without its user info, path or query."""
    if url is None:
        return "an address the response does not name"
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc.rpartition('@')[2]}"
