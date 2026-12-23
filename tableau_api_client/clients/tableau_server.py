"""Information about the server."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute
from ..models.ts_api import ServerInfo
from ._base import BaseClient


class TableauServerInfoClient(BaseClient):
    """Information about the server."""

    namespace = "server"

    @ApiVersionAttribute(2, 4)
    def server_info(self) -> ServerInfo:
        """Get the product version and the newest REST API version of the server. Needs no session."""
        return self._one(ServerInfo, "GET", None, "serverinfo", site=False)
