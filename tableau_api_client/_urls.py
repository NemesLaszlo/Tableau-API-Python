"""Builds request URLs. Every value that comes from a caller is escaped here."""

from __future__ import annotations

from collections.abc import Iterable
from enum import Enum
from typing import Any
from urllib.parse import quote

# Filter, sort and fields expressions keep their separators; the parts between them are escaped.
_EXPRESSIONS = {"filter", "sort", "fields"}


def _text(value: Any) -> str:
    if isinstance(value, Enum):
        value = value.value
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def path_of(segments: Iterable[Any]) -> str:
    """Join path segments, each escaped so that it stays one segment.

    Raises:
        ValueError: A segment is empty or only dots. Such a request would reach a different resource.
    """
    parts = []
    for segment in segments:
        text = "" if segment is None else _text(segment)
        if not text.strip("."):
            raise ValueError(f"'{text}' cannot be part of a request path: it is empty or only dots")
        parts.append(quote(text, safe=":@!'()*,"))
    return "/".join(parts)


def query_of(params: Iterable[tuple[str, Any]]) -> str:
    """Build the query string, leading '?' included. Parameters that are None are left out."""
    pairs = [
        f"{quote(name, safe='')}={quote(_text(value), safe=':,' if name in _EXPRESSIONS else '')}"
        for name, value in params
        if value is not None
    ]
    return "?" + "&".join(pairs) if pairs else ""
