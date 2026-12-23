"""The entry point of the package."""

from __future__ import annotations

import contextlib
import logging
import re
import threading
from collections.abc import Callable, Iterable, Iterator
from datetime import timedelta
from email.message import Message
from pathlib import Path
from types import TracebackType
from typing import Any, ClassVar, TypeVar
from urllib.parse import ParseResult, urlparse

import requests
from xsdata.exceptions import ParserError

from ._http import HttpTransport, retry_after_seconds
from ._urls import path_of, query_of
from ._xml import build_request, find, parse_response
from .clients import (
    TableauAuthenticationClient,
    TableauCustomViewsClient,
    TableauDataAlertsClient,
    TableauDatasourcesClient,
    TableauFavoritesClient,
    TableauFlowsClient,
    TableauGroupSetsClient,
    TableauJobsTasksSchedulesClient,
    TableauMetadataClient,
    TableauPermissionsClient,
    TableauProjectsClient,
    TableauPublishingClient,
    TableauRevisionsClient,
    TableauServerInfoClient,
    TableauSitesClient,
    TableauSubscriptionsClient,
    TableauUsersGroupsClient,
    TableauWebhooksClient,
    TableauWorkbooksViewsClient,
)
from .exceptions import (
    TableauApiVersionException,
    TableauOnlineNotSupportedException,
    TableauRequestException,
    TableauResponseException,
)
from .models.tableau_session import TableauSession
from .models.ts_api import ErrorType, PaginationType, ServerInfo, TsResponse
from .vizportal import VizPortalClient

T = TypeVar("T")
Version = tuple[int, int]


class TableauApiClient:
    """Client for the Tableau REST API, the Metadata API and VizPortal.

    The endpoints are grouped in attributes, for example ``client.projects`` or ``client.vizportal``. A client holds
    no signed-in state: every call takes the :class:`TableauSession` returned by a sign-in, so one client can serve
    several users and sites, also from several threads.
    """

    MIN_VERSION: ClassVar[Version] = (2, 0)
    MAX_VERSION: ClassVar[Version] = (3, 30)
    _CLOUD_HOST: ClassVar[re.Pattern[str]] = re.compile(r"\.tableau\.com$", re.IGNORECASE)

    def __init__(
        self,
        tableau_base_uri: str,
        logger: logging.Logger | None = None,
        api_version: str | None = None,
        timeout: timedelta | float | None = None,
        ignore_ssl_errors: bool = False,
        *,
        ca_bundle: str | Path | None = None,
        is_tableau_cloud: bool | None = None,
        strict_api_version_check: bool = True,
        max_retries: int = 3,
        max_retry_wait: float = 60,
    ) -> None:
        """Create a client. Nothing is sent until the first call.

        Args:
            tableau_base_uri: Root of the server, such as ``https://tableau.example.com``. A path is ignored.
            logger: Receives requests at INFO and problems at WARNING. Tokens and passwords are never logged.
            api_version: REST API version to speak, such as ``"3.24"``. By default the client asks the server and
                uses the newest version that both support.
            timeout: Seconds, or a timedelta, to wait for the server on each request. Default: 5 minutes.
            ignore_ssl_errors: Accept any server certificate. Only for test servers; prefer ``ca_bundle``.
            ca_bundle: File or folder with the certificate authorities to trust, for a company-internal CA.
            is_tableau_cloud: Whether the target is Tableau Cloud. By default it is told from the host name.
            strict_api_version_check: Raise TableauApiVersionException for an endpoint that is newer than the API
                version. If False, log a warning and let the server decide.
            max_retries: How often to retry after HTTP 429 and, for reads, after 502-504 or a lost connection.
            max_retry_wait: Longest wait before a retry, in seconds. If the server asks for more, the error is raised.
        """
        if not isinstance(tableau_base_uri, str) or not tableau_base_uri.strip():
            raise ValueError("tableau_base_uri is required, for example https://tableau.example.com")
        uri = tableau_base_uri.strip()
        self.base_url: ParseResult = urlparse(uri if "://" in uri else f"https://{uri}")
        if self.base_url.scheme not in ("http", "https") or not self.base_url.hostname:
            raise ValueError(f"'{tableau_base_uri}' is not an http or https address")
        self._root = f"{self.base_url.scheme}://{self.base_url.netloc.rpartition('@')[2]}"
        self.log = logger or logging.getLogger("tableau_api_client")
        self.strict_api_version_check = strict_api_version_check
        self.is_tableau_cloud = (
            bool(self._CLOUD_HOST.search(self.base_url.hostname)) if is_tableau_cloud is None else is_tableau_cloud
        )
        self._api_version = self._parse_version(api_version) if api_version else None
        self._version_lock = threading.Lock()
        self._http = HttpTransport(
            verify=False if ignore_ssl_errors else str(ca_bundle) if ca_bundle else True,
            timeout=self._seconds(timeout),
            max_retries=max_retries,
            max_retry_wait=max_retry_wait,
            logger=self.log,
        )

        self.authentication = TableauAuthenticationClient(self)
        self.custom_views = TableauCustomViewsClient(self)
        self.data_alerts = TableauDataAlertsClient(self)
        self.datasources = TableauDatasourcesClient(self)
        self.favorites = TableauFavoritesClient(self)
        self.flows = TableauFlowsClient(self)
        self.group_sets = TableauGroupSetsClient(self)
        self.jobs_tasks_schedules = TableauJobsTasksSchedulesClient(self)
        self.metadata = TableauMetadataClient(self)
        self.permissions = TableauPermissionsClient(self)
        self.projects = TableauProjectsClient(self)
        self.publishing = TableauPublishingClient(self)
        self.revisions = TableauRevisionsClient(self)
        self.server = TableauServerInfoClient(self)
        self.sites = TableauSitesClient(self)
        self.subscriptions = TableauSubscriptionsClient(self)
        self.users_groups = TableauUsersGroupsClient(self)
        self.vizportal = VizPortalClient(self)
        self.webhooks = TableauWebhooksClient(self)
        self.workbooks_views = TableauWorkbooksViewsClient(self)

    def __repr__(self) -> str:
        version = ".".join(map(str, self._api_version)) if self._api_version else "auto"
        return f"TableauApiClient({self._root!r}, api_version={version!r})"

    def __enter__(self) -> TableauApiClient:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the pooled connections. This does not sign sessions out."""
        self._http.close()

    @property
    def timeout(self) -> timedelta:
        """How long to wait for the server on each request."""
        return timedelta(seconds=self._http.timeout)

    @timeout.setter
    def timeout(self, value: timedelta | float) -> None:
        self._http.timeout = self._seconds(value)

    @property
    def api_version(self) -> Version:
        """The REST API version in use, as (major, minor). Asks the server first if none was given."""
        if self._api_version is None:
            with self._version_lock:
                if self._api_version is None:
                    self._api_version = self._negotiate_version()
        return self._api_version

    def paginate(
        self,
        method: Callable[..., tuple[PaginationType, list[T]]],
        *args: Any,
        page_size: int = 100,
        **kwargs: Any,
    ) -> Iterator[T]:
        """Iterate over all items of a list endpoint, fetching page after page as needed.

        Args:
            method: Any method that takes ``page_size`` and ``page_number``.
            *args: Its other arguments, starting with the session.
            page_size: Items to fetch per request, at most 1000.
            **kwargs: Its other keyword arguments, such as ``filter_expression``.

        Example::

            for workbook in client.paginate(client.workbooks_views.query_workbooks_for_site, session):
                print(workbook.name)
        """
        seen = 0
        page_number = 1
        while True:
            pagination, items = method(*args, page_size=page_size, page_number=page_number, **kwargs)
            yield from items
            seen += len(items)
            if not items or seen >= (pagination.total_available or 0):
                return
            page_number += 1

    def request(
        self,
        method: str,
        session: TableauSession | None,
        *path: Any,
        params: Iterable[tuple[str, Any]] = (),
        body: Any = None,
    ) -> TsResponse:
        """Call any REST endpoint, also one that has no method of its own here.

        Args:
            method: The HTTP method.
            session: The session, or None for the few calls that need none.
            *path: The path below ``/api/<version>/``, one argument per segment. Each is escaped.
            params: Query parameters as (name, value) pairs.
            body: A model from ``tableau_api_client.models``; it is wrapped in a tsRequest.

        Returns:
            The whole answer. Its fields are named after the schema's elements.

        Example::

            answer = client.request("GET", session, "sites", session.site_id, "collections")
        """
        return self.parse(self.send_request(method, session, path, params=params, body=body))

    # The rest is used by the endpoint groups.

    def send_request(
        self,
        method: str,
        session: TableauSession | None,
        path: Iterable[Any],
        *,
        params: Iterable[tuple[str, Any]] = (),
        body: Any = None,
        stream: bool = False,
        version: Version | None = None,
    ) -> requests.Response:
        """Send a REST request and raise TableauRequestException unless it succeeds.

        ``body`` is a model, or a (bytes, content type) tuple that is sent as it is.
        """
        relative = path_of(path) + query_of(params)
        major, minor = version or self.api_version
        headers = {"Accept": "*/*" if stream else "application/xml, */*;q=0.8"}
        content: bytes | None = None
        if isinstance(body, tuple):
            content, headers["Content-Type"] = body
        elif body is not None:
            content, headers["Content-Type"] = build_request(body), "application/xml"
        if session is not None and session.token:
            headers["X-Tableau-Auth"] = session.token
        url = f"{self._root}/api/{major}.{minor}/{relative}"
        self.log.info("%s %s", method, url)
        response = self._http.send(method, url, headers=headers, body=content, stream=stream)
        if not response.ok:
            raise self._error_of(response)
        return response

    def send_json(
        self, session: TableauSession, path: str, content: bytes, headers: dict[str, str], *, is_read: bool
    ) -> requests.Response:
        """POST JSON to an address outside the REST API. The caller checks the status."""
        self.log.info("POST %s/%s", self._root, path)
        headers = {"Accept": "application/json", "Content-Type": "application/json", **headers}
        return self._http.send("POST", f"{self._root}/{path}", headers=headers, body=content, is_read=is_read)

    @staticmethod
    def parse(response: requests.Response) -> TsResponse:
        """Parse the body of a REST answer. An empty body gives an empty tsResponse."""
        if not response.content.strip():
            return TsResponse()
        try:
            return parse_response(response.content)
        except (ParserError, ValueError) as error:
            raise TableauResponseException(
                f"The answer of {response.url} is not a tsResponse document: {error}"
            ) from error

    def find(self, response: requests.Response, cls: type[T]) -> T | None:
        """Parse the body and return its element of the given class, if any."""
        return find(self.parse(response), cls)

    @staticmethod
    def save_response(response: requests.Response, destination: Path, fallback_name: str) -> Path:
        """Write a streamed answer to a file. In a folder, the file gets the name the server gives."""
        if destination.is_dir():
            header = Message()
            header["Content-Disposition"] = response.headers.get("Content-Disposition", "")
            # Only the last part of the name, without characters Windows refuses: it comes from the server.
            name = re.split(r"[\\/]", header.get_filename() or "")[-1]
            name = re.sub(r'[<>:"|?*\x00-\x1f]', "_", name).strip(" .")
            destination = destination / (name or fallback_name)
        partial = destination.with_name(destination.name + ".part")
        try:
            with partial.open("wb") as file:
                for chunk in response.iter_content(1024 * 1024):
                    file.write(chunk)
            partial.replace(destination)
        finally:
            partial.unlink(missing_ok=True)
        return destination

    def check_endpoint(self, name: str, required: Version | None, on_premise_only: bool) -> None:
        """Check that the target has an endpoint before calling it."""
        if on_premise_only and self.is_tableau_cloud:
            raise TableauOnlineNotSupportedException(name)
        if required is None or required <= self.MIN_VERSION or required <= self.api_version:
            return
        if self.strict_api_version_check:
            raise TableauApiVersionException(name, required, self.api_version)
        self.log.warning("%s", TableauApiVersionException(name, required, self.api_version))

    @staticmethod
    def _error_of(response: requests.Response) -> TableauRequestException:
        details = None
        # A proxy or load balancer answers with HTML, for example.
        with contextlib.suppress(ParserError, ValueError):
            details = find(parse_response(response.content), ErrorType)
        return TableauRequestException(
            response.url, response.status_code, details, retry_after=retry_after_seconds(response)
        )

    def _negotiate_version(self) -> Version:
        """Ask the server for its REST API version; that call exists since 2.4."""
        try:
            response = self.send_request("GET", None, ["serverinfo"], version=(2, 4))
        except TableauRequestException as error:
            if error.status_code != 404:
                raise
            return (2, 3)
        info = self.find(response, ServerInfo)
        if info is None or not info.rest_api_version:
            raise TableauResponseException("The server did not name its REST API version; pass api_version")
        version = self._parse_version(info.rest_api_version, warn=False)
        self.log.info("Using REST API %d.%d", *version)
        return version

    def _parse_version(self, text: str, warn: bool = True) -> Version:
        match = re.fullmatch(r"(\d+)(?:\.(\d+))?", str(text).strip())
        if match is None:
            raise ValueError(f"'{text}' is not an API version; use a form such as '3.24'")
        version = (int(match[1]), int(match[2] or 0))
        if version < self.MIN_VERSION:
            raise ValueError("The API version must be 2.0 or newer")
        if version > self.MAX_VERSION:
            if warn:
                self.log.warning("API version %s is newer than this package; using %d.%d", text, *self.MAX_VERSION)
            return self.MAX_VERSION
        return version

    @staticmethod
    def _seconds(timeout: timedelta | float | None) -> float:
        if timeout is None:
            return 300.0
        if isinstance(timeout, timedelta):
            timeout = timeout.total_seconds()
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise TypeError("timeout must be a number of seconds or a timedelta")
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        return float(timeout)
