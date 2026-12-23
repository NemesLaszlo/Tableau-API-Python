"""Raised for server-only endpoints on Tableau Cloud."""

from .tableau_exception import TableauException


class TableauOnlineNotSupportedException(TableauException):
    """The endpoint exists only on Tableau Server, and the client points at Tableau Cloud. Nothing was sent.

    Attributes:
        endpoint_name: The endpoint, for example ``sites.create_site``.
    """

    def __init__(self, endpoint_name: str) -> None:
        self.endpoint_name = endpoint_name
        super().__init__(endpoint_name)

    def __str__(self) -> str:
        return f"'{self.endpoint_name}' is not available on Tableau Cloud (formerly Tableau Online)"
