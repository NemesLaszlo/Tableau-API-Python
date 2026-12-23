"""Raised when Tableau answers with an error."""

from __future__ import annotations

from http import HTTPStatus
from typing import TYPE_CHECKING

from .tableau_exception import TableauException

if TYPE_CHECKING:
    from ..models.ts_api import ErrorType


class TableauRequestException(TableauException):
    """Tableau answered with an error status, or with a redirect the client does not follow.

    Attributes:
        request_url: The URL that was requested.
        status_code: The HTTP status. An :class:`~http.HTTPStatus` for the standard ones, otherwise an int.
        details: Tableau's own error with ``code``, ``summary`` and ``detail``, or None if it sent none.
        retry_after: Seconds the server asks to wait (HTTP 429 and 503), or None.
        redirect_target: Where a refused redirect pointed (scheme, host and port), or None.
    """

    def __init__(
        self,
        request_url: str,
        status_code: int,
        details: ErrorType | None = None,
        *,
        retry_after: float | None = None,
        redirect_target: str | None = None,
    ) -> None:
        self.request_url = request_url
        self.status_code: int = HTTPStatus(status_code) if status_code in list(HTTPStatus) else status_code
        self.details = details
        self.retry_after = retry_after
        self.redirect_target = redirect_target
        super().__init__(request_url, status_code)

    @property
    def has_details(self) -> bool:
        """Whether Tableau sent error details."""
        return self.details is not None

    def __str__(self) -> str:
        text = f"Tableau answered HTTP {int(self.status_code)}"
        if self.redirect_target is not None:
            text += f", a redirect to {self.redirect_target} that is not followed"
        if self.details is not None:
            text += f": {self.details.summary} (code {self.details.code}): {self.details.detail}"
        if self.retry_after is not None:
            text += f" (retry after {self.retry_after:.0f} s)"
        return text
