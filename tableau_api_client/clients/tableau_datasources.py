"""Published data sources."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
from typing import IO

from ..attributes import ApiVersionAttribute
from ..enums import DatasourceFileType
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    ConnectionListType,
    ConnectionType,
    DataSourceListType,
    DataSourceType,
    JobType,
    PaginationType,
    ProjectType,
    TagListType,
    TagType,
    TsRequest,
    UserType,
)
from ._base import BaseClient, tag_list


class TableauDatasourcesClient(BaseClient):
    """Published data sources. To publish one, see ``client.publishing``."""

    namespace = "datasources"

    @ApiVersionAttribute(1, 0)
    def add_tags_to_data_source(
        self, session: TableauSession, datasource_id: str, tags_to_add: list[str]
    ) -> list[TagType]:
        """Add tags, and return all tags of the data source."""
        if not tags_to_add:
            raise ValueError("Argument 'tags_to_add' cannot be empty")
        body = tag_list(tags_to_add)
        return self._one(TagListType, "PUT", session, "datasources", datasource_id, "tags", body=body).tag

    @ApiVersionAttribute(1, 0)
    def delete_tag_from_data_source(self, session: TableauSession, datasource_id: str, tag: str) -> None:
        """Remove a tag. One with a slash is refused; use ``client.vizportal`` for it."""
        self._send("DELETE", session, "datasources", datasource_id, "tags", tag)

    @ApiVersionAttribute(1, 0)
    def query_data_source(self, session: TableauSession, datasource_id: str) -> DataSourceType:
        """Get a data source."""
        return self._one(DataSourceType, "GET", session, "datasources", datasource_id)

    @ApiVersionAttribute(1, 0)
    def query_data_sources(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        fields_expression: str | None = None,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[DataSourceType]]:
        """List the data sources of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Data sources per page, at most 1000.
            page_number: The page, starting at 1.
            fields_expression: The fields to return, for example ``_default_,owner.email``.
            filter_expression: For example ``type:eq:sqlserver``.
            sort_expression: For example ``name:asc``.
        """
        return self._page(
            DataSourceListType,
            lambda found: found.datasource,
            session,
            "datasources",
            page_size=page_size,
            page_number=page_number,
            params=[("fields", fields_expression), ("filter", filter_expression), ("sort", sort_expression)],
        )

    @ApiVersionAttribute(2, 3)
    def query_data_source_connections(self, session: TableauSession, datasource_id: str) -> list[ConnectionType]:
        """List the connections of a data source."""
        found = self._find(ConnectionListType, "GET", session, "datasources", datasource_id, "connections")
        return found.connection if found else []

    @ApiVersionAttribute(2, 0)
    def download_data_source(
        self, session: TableauSession, datasource_id: str, include_extract: bool = True
    ) -> tuple[IO[bytes], DatasourceFileType]:
        """Download a data source into memory. For large ones, use :meth:`save_data_source`."""
        params = [("includeExtract", include_extract)]
        response = self._send("GET", session, "datasources", datasource_id, "content", params=params)
        is_xml = response.headers.get("Content-Type", "").lower().startswith("application/xml")
        return BytesIO(response.content), DatasourceFileType.tds if is_xml else DatasourceFileType.tdsx

    @ApiVersionAttribute(2, 0)
    def save_data_source(
        self, session: TableauSession, datasource_id: str, destination: str | Path, include_extract: bool = True
    ) -> Path:
        """Download a data source to a file without holding it in memory.

        Args:
            session: The session to use.
            datasource_id: LUID of the data source.
            destination: A file, or an existing folder to keep the name the server gives.
            include_extract: Whether to include the extract.

        Returns:
            The path of the file.
        """
        path = ("datasources", datasource_id, "content")
        params = [("includeExtract", include_extract)]
        return self._save(session, destination, f"{datasource_id}.tdsx", *path, params=params)

    @ApiVersionAttribute(2, 0)
    def update_data_source(
        self,
        session: TableauSession,
        datasource_id: str,
        new_project_id: str | None = None,
        new_owner_id: str | None = None,
        new_certification_status: bool | None = None,
        new_certification_note: str | None = None,
        new_name: str | None = None,
    ) -> DataSourceType:
        """Move, rename or certify a data source, or give it a new owner. What is left None stays as it is."""
        datasource = DataSourceType(
            name=new_name,
            is_certified=new_certification_status,
            certification_note=new_certification_note,
            project=ProjectType(id=new_project_id) if new_project_id else None,
            owner=UserType(id=new_owner_id) if new_owner_id else None,
        )
        return self._one(DataSourceType, "PUT", session, "datasources", datasource_id, body=datasource)

    @ApiVersionAttribute(2, 3)
    def update_data_source_connection(
        self,
        session: TableauSession,
        datasource_id: str,
        connection_id: str,
        server_address: str | None = None,
        server_port: int | str | None = None,
        user_name: str | None = None,
        password: str | None = None,
        embed_password: bool | None = None,
    ) -> ConnectionType:
        """Change a connection of a data source. What is left None stays as it is."""
        connection = ConnectionType(
            server_address=server_address,
            server_port=None if server_port is None else int(server_port),
            user_name=user_name,
            password=password,
            embed_password=embed_password,
        )
        path = ("datasources", datasource_id, "connections", connection_id)
        return self._one(ConnectionType, "PUT", session, *path, body=connection)

    @ApiVersionAttribute(2, 8)
    def update_data_source_now(self, session: TableauSession, datasource_id: str) -> JobType:
        """Start an extract refresh of a data source. See ``wait_for_job``."""
        return self._one(JobType, "POST", session, "datasources", datasource_id, "refresh", body=TsRequest())

    @ApiVersionAttribute(2, 0)
    def delete_data_source(self, session: TableauSession, datasource_id: str) -> None:
        """Delete a data source."""
        self._send("DELETE", session, "datasources", datasource_id)
