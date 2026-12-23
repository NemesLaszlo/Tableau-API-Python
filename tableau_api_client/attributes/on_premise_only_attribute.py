"""Marks endpoints that Tableau Cloud does not have."""

from collections.abc import Callable
from typing import Any, TypeVar

F = TypeVar("F", bound=Callable[..., Any])


class OnPremiseOnlyAttribute:
    """Marks an endpoint method as available on Tableau Server only. The client checks it before each call."""

    def __call__(self, func: F) -> F:
        """Mark the method."""
        func.on_premise_only = True  # type: ignore[attr-defined]
        return func
