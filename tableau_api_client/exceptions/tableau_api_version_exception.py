"""Raised for an endpoint newer than the REST API version in use."""

from .tableau_exception import TableauException


class TableauApiVersionException(TableauException):
    """The endpoint needs a newer REST API version than the client speaks. Nothing was sent.

    Attributes:
        endpoint_name: The endpoint, for example ``flows.run_flow``.
        version_required: The endpoint's minimum version as (major, minor).
        current_version: The client's version as (major, minor).
    """

    def __init__(self, endpoint_name: str, version_required: tuple[int, int], current_version: tuple[int, int]) -> None:
        self.endpoint_name = endpoint_name
        self.version_required = version_required
        self.current_version = current_version
        super().__init__(endpoint_name, version_required, current_version)

    def __str__(self) -> str:
        required = ".".join(map(str, self.version_required))
        current = ".".join(map(str, self.current_version))
        return f"'{self.endpoint_name}' needs Tableau REST API {required}, but this client speaks {current}"
