"""Marks the REST API version that introduced an endpoint."""

from collections.abc import Callable
from typing import Any, TypeVar

F = TypeVar("F", bound=Callable[..., Any])


class ApiVersionAttribute:
    """Sets the minimum REST API version of an endpoint method. The client checks it before each call."""

    def __init__(self, major: int, minor: int = 0) -> None:
        self.min_version = (major, minor)

    def __call__(self, func: F) -> F:
        """Mark the method."""
        func.min_api_version = self.min_version  # type: ignore[attr-defined]
        return func
