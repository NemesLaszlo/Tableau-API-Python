"""Kinds of data quality warning."""

from enum import Enum


class DataQualityWarningKind(Enum):
    """Kinds of data quality warning."""

    DEPRECATED = "DEPRECATED"
    WARNING = "WARNING"
    STALE = "STALE"
    SENSITIVE_DATA = "SENSITIVE_DATA"
    MAINTENANCE = "MAINTENANCE"
