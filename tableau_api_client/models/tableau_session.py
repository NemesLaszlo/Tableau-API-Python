"""The signed-in session that every call takes."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from types import TracebackType

from .ts_api import TableauCredentialsType


@dataclass(init=False)
class TableauSession:
    """A signed-in user on one site.

    The sign-in methods return it. Used in a ``with`` statement it signs out at the end::

        with client.authentication.sign_in_with_pat("name", "secret", "MySite") as session:
            ...

    A token obtained elsewhere can be wrapped with ``TableauSession(token=..., site_id=..., user_id=...)``.

    Attributes:
        user_id: LUID of the signed-in (or impersonated) user.
        user_name: The name used to sign in: the user name, or the name of the personal access token.
        token: The credentials token. Left out of ``repr()`` so it does not end up in logs.
        site_id: LUID of the site.
    """

    user_id: str | None
    user_name: str | None
    token: str | None = field(repr=False)
    site_id: str | None
    _sign_out: Callable[[TableauSession], None] | None = field(repr=False, compare=False)

    def __init__(
        self,
        credentials: TableauCredentialsType | None = None,
        *,
        user_id: str | None = None,
        user_name: str | None = None,
        token: str | None = None,
        site_id: str | None = None,
    ) -> None:
        if credentials is not None:
            if credentials.user is not None:
                user_id = user_id or credentials.user.id
                user_name = user_name or credentials.user.name
            if credentials.site is not None:
                site_id = site_id or credentials.site.id
            token = token or credentials.token
        self.user_id = user_id
        self.user_name = user_name
        self.token = token
        self.site_id = site_id
        self._sign_out = None

    def __enter__(self) -> TableauSession:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        if self._sign_out is None:
            return
        try:
            self._sign_out(self)
        except Exception:
            # An error inside the with block matters more than a failed sign-out.
            if exc is None:
                raise
