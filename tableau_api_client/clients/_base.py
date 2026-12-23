"""What all endpoint groups share: argument checks, requests and reading the answer."""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable, Iterable
from io import BytesIO
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, ClassVar, TypeVar

import requests

from ..exceptions import TableauResponseException
from ..models.tableau_session import TableauSession
from ..models.ts_api import PaginationType, TagListType, TagType, TsResponse

if TYPE_CHECKING:
    from ..tableau_api_client import TableauApiClient

T = TypeVar("T")
Item = TypeVar("Item")
Params = Iterable[tuple[str, Any]]

MAX_PAGE_SIZE = 1000


def _checked(func: Callable[..., Any], may_be_blank: frozenset[str]) -> Callable[..., Any]:
    """Wrap an endpoint method so its version, availability and arguments are checked when it is called."""
    signature = inspect.signature(func)
    required = [
        name
        for name, parameter in signature.parameters.items()
        if name != "self" and parameter.default is parameter.empty and parameter.kind is not parameter.VAR_KEYWORD
    ]

    @functools.wraps(func)
    def wrapper(self: BaseClient, *args: Any, **kwargs: Any) -> Any:
        arguments = signature.bind(self, *args, **kwargs).arguments
        for name in required:
            value = arguments[name]
            if value is None or (isinstance(value, str) and not value.strip() and name not in may_be_blank):
                raise ValueError(f"Argument '{name}' cannot be empty")
        if not 1 <= arguments.get("page_size", 1) <= MAX_PAGE_SIZE:
            raise ValueError(f"Argument 'page_size' must be between 1 and {MAX_PAGE_SIZE}")
        if arguments.get("page_number", 1) < 1:
            raise ValueError("Argument 'page_number' must be 1 or more")
        self._api_client.check_endpoint(
            f"{self.namespace}.{func.__name__}",
            getattr(func, "min_api_version", None),
            getattr(func, "on_premise_only", False),
        )
        return func(self, *args, **kwargs)

    return wrapper


class BaseClient:
    """Base of the endpoint groups. Every public method of a subclass gets the checks of :func:`_checked`."""

    namespace: ClassVar[str] = ""
    # Required text arguments where an empty string means something, such as the Default site.
    _may_be_blank: ClassVar[frozenset[str]] = frozenset()

    def __init__(self, api_client: TableauApiClient) -> None:
        self._api_client = api_client

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        for name, attribute in list(vars(cls).items()):
            if not name.startswith("_") and inspect.isfunction(attribute):
                setattr(cls, name, _checked(attribute, cls._may_be_blank))

    def _send(
        self,
        method: str,
        session: TableauSession | None,
        *path: Any,
        site: bool = True,
        params: Params = (),
        body: Any = None,
        stream: bool = False,
    ) -> requests.Response:
        """Send a request. The path is below the session's site unless ``site`` is False."""
        if site:
            if session is None or not session.site_id:
                raise ValueError("The session has no site_id")
            path = ("sites", session.site_id, *path)
        return self._api_client.send_request(method, session, path, params=params, body=body, stream=stream)

    def _find(self, cls: type[T], method: str, session: TableauSession | None, *path: Any, **options: Any) -> T | None:
        """Send a request and return the element of the given class, or None when the answer has none."""
        return self._api_client.find(self._send(method, session, *path, **options), cls)

    def _one(self, cls: type[T], method: str, session: TableauSession | None, *path: Any, **options: Any) -> T:
        """Send a request whose answer must contain an element of the given class."""
        found = self._find(cls, method, session, *path, **options)
        if found is None:
            raise TableauResponseException(f"Tableau's answer to {method} {path[-1]} contains no {cls.__name__}")
        return found

    def _page(
        self,
        cls: type[T],
        items: Callable[[T], list[Item]],
        session: TableauSession,
        *path: Any,
        page_size: int,
        page_number: int,
        params: Params = (),
        site: bool = True,
    ) -> tuple[PaginationType, list[Item]]:
        """Read one page of a list endpoint."""
        response = self._api_client.parse(
            self._send(
                "GET",
                session,
                *path,
                site=site,
                params=[("pageSize", page_size), ("pageNumber", page_number), *params],
            )
        )
        found = self._pick(response, cls)
        result = items(found) if found is not None else []
        pagination = response.pagination or PaginationType(
            page_number=page_number, page_size=page_size, total_available=len(result)
        )
        return pagination, result

    @staticmethod
    def _pick(response: TsResponse, cls: type[T]) -> T | None:
        from .._xml import find

        return find(response, cls)

    def _bytes(self, session: TableauSession, *path: Any, params: Params = ()) -> IO[bytes]:
        """Read a binary answer into memory."""
        return BytesIO(self._send("GET", session, *path, params=params).content)

    def _save(
        self, session: TableauSession, destination: str | Path, fallback_name: str, *path: Any, params: Params = ()
    ) -> Path:
        """Stream a binary answer to a file, without holding it in memory."""
        with self._send("GET", session, *path, params=params, stream=True) as response:
            return self._api_client.save_response(response, Path(destination), fallback_name)


def tag_list(tags: Iterable[str]) -> TagListType:
    """The body that adds tags. Tableau splits a label at spaces and commas unless it is in quotes."""
    return TagListType(tag=[TagType(label=f'"{tag}"' if _splits(tag) else tag) for tag in tags])


def _splits(tag: str) -> bool:
    quoted = len(tag) > 1 and tag.startswith('"') and tag.endswith('"')
    return not quoted and any(character.isspace() or character == "," for character in tag)


def view_filters(filters: Iterable[tuple[str, Any]] | None) -> list[tuple[str, Any]]:
    """Turn (field, value) pairs into Tableau's ``vf_<field>`` parameters."""
    return [(name if name.lower().startswith("vf_") else f"vf_{name}", value) for name, value in filters or ()]
