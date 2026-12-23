"""Raised for a successful answer with unexpected content."""

from .tableau_exception import TableauException


class TableauResponseException(TableauException):
    """Tableau reported success, but the answer cannot be read or lacks the expected element."""
