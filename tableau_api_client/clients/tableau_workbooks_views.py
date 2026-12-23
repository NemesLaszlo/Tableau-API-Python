"""Workbooks and views."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
from typing import IO, Any

from ..attributes import ApiVersionAttribute
from ..enums import Orientation, PageOrientation, PageType, TableauImageWidth, WorkbookFileType
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    ConnectionListType,
    ConnectionType,
    JobType,
    PaginationType,
    ProjectType,
    TagListType,
    TagType,
    TsRequest,
    UserType,
    ViewListType,
    ViewType,
    WorkbookListType,
    WorkbookType,
)
from ._base import BaseClient, tag_list, view_filters

Filters = list[tuple[str, str]]


class TableauWorkbooksViewsClient(BaseClient):
    """Workbooks and views. To publish a workbook, see ``client.publishing``.

    The exports take ``filters`` as (field name, value) pairs, such as ``[("Region", "EMEA")]``, and ``max_age``, the
    number of minutes the server may keep the result cached.
    """

    namespace = "workbooks_views"

    # Tags

    @ApiVersionAttribute(1, 0)
    def add_tags_to_view(self, session: TableauSession, view_id: str, tags_to_add: list[str]) -> list[TagType]:
        """Add tags to a view, and return all its tags."""
        return self._add_tags(session, tags_to_add, "views", view_id)

    @ApiVersionAttribute(1, 0)
    def add_tags_to_workbook(self, session: TableauSession, workbook_id: str, tags_to_add: list[str]) -> list[TagType]:
        """Add tags to a workbook, and return all its tags."""
        return self._add_tags(session, tags_to_add, "workbooks", workbook_id)

    @ApiVersionAttribute(1, 0)
    def delete_tag_from_view(self, session: TableauSession, view_id: str, tag_name: str) -> None:
        """Remove a tag from a view."""
        self._send("DELETE", session, "views", view_id, "tags", tag_name)

    @ApiVersionAttribute(1, 0)
    def delete_tag_from_workbook(self, session: TableauSession, workbook_id: str, tag_name: str) -> None:
        """Remove a tag from a workbook. One with a slash is refused; use ``client.vizportal`` for it."""
        self._send("DELETE", session, "workbooks", workbook_id, "tags", tag_name)

    # Views

    @ApiVersionAttribute(1, 0)
    def query_views_for_workbook(
        self, session: TableauSession, workbook_id: str, include_usage_statistics: bool = False
    ) -> list[ViewType]:
        """List the views of a workbook. For those of the whole site, see ``client.sites.query_views_for_site``."""
        params = [("includeUsageStatistics", include_usage_statistics)]
        found = self._find(ViewListType, "GET", session, "workbooks", workbook_id, "views", params=params)
        return found.view if found else []

    @ApiVersionAttribute(3, 0)
    def query_view(self, session: TableauSession, view_id: str, include_usage_statistics: bool = False) -> ViewType:
        """Get a view."""
        params = [("includeUsageStatistics", include_usage_statistics)]
        return self._one(ViewType, "GET", session, "views", view_id, params=params)

    @ApiVersionAttribute(2, 8)
    def query_view_data(
        self, session: TableauSession, view_id: str, filters: Filters | None = None, max_age: int | None = None
    ) -> IO[bytes]:
        """Export the data of a view as CSV."""
        params = [("maxAge", max_age), *view_filters(filters)]
        return self._bytes(session, "views", view_id, "data", params=params)

    @ApiVersionAttribute(2, 5)
    def query_view_image(
        self,
        session: TableauSession,
        view_id: str,
        image_width: TableauImageWidth = TableauImageWidth.Default_784px,
        filters: Filters | None = None,
        max_age: int | None = None,
    ) -> IO[bytes]:
        """Export a view as PNG."""
        resolution = "high" if image_width is TableauImageWidth.High_1568 else None
        params: list[tuple[str, Any]] = [("resolution", resolution), ("maxAge", max_age), *view_filters(filters)]
        return self._bytes(session, "views", view_id, "image", params=params)

    @ApiVersionAttribute(2, 8)
    def query_view_pdf(
        self,
        session: TableauSession,
        view_id: str,
        page_type: PageType = PageType.Legal,
        orientation: Orientation = Orientation.Portrait,
        filters: Filters | None = None,
        max_age: int | None = None,
    ) -> IO[bytes]:
        """Export a view as PDF."""
        params = [("type", page_type), ("orientation", orientation), ("maxAge", max_age), *view_filters(filters)]
        return self._bytes(session, "views", view_id, "pdf", params=params)

    @ApiVersionAttribute(3, 9)
    def query_view_crosstab_excel(
        self, session: TableauSession, view_id: str, filters: Filters | None = None, max_age: int | None = None
    ) -> IO[bytes]:
        """Export the crosstab of a view as an Excel file."""
        params = [("maxAge", max_age), *view_filters(filters)]
        return self._bytes(session, "views", view_id, "crosstab", "excel", params=params)

    @ApiVersionAttribute(1, 0)
    def query_view_preview_image(self, session: TableauSession, workbook_id: str, view_id: str) -> IO[bytes]:
        """Get the thumbnail of a view."""
        return self._bytes(session, "workbooks", workbook_id, "views", view_id, "previewImage")

    # Workbooks

    @ApiVersionAttribute(1, 0)
    def query_workbook(self, session: TableauSession, workbook_id: str) -> WorkbookType:
        """Get a workbook with its views."""
        return self._one(WorkbookType, "GET", session, "workbooks", workbook_id)

    @ApiVersionAttribute(2, 0)
    def query_workbook_connections(self, session: TableauSession, workbook_id: str) -> list[ConnectionType]:
        """List the connections of a workbook."""
        found = self._find(ConnectionListType, "GET", session, "workbooks", workbook_id, "connections")
        return found.connection if found else []

    @ApiVersionAttribute(1, 0)
    def query_workbook_preview_image(self, session: TableauSession, workbook_id: str) -> IO[bytes]:
        """Get the thumbnail of a workbook."""
        return self._bytes(session, "workbooks", workbook_id, "previewImage")

    @ApiVersionAttribute(3, 4)
    def query_workbook_pdf(
        self,
        session: TableauSession,
        workbook_id: str,
        orientation: PageOrientation = PageOrientation.Portrait,
        page_type: PageType = PageType.Legal,
        max_age: int | None = None,
    ) -> IO[bytes]:
        """Export all views of a workbook as one PDF."""
        params = [("type", page_type), ("orientation", orientation), ("maxAge", max_age)]
        return self._bytes(session, "workbooks", workbook_id, "pdf", params=params)

    @ApiVersionAttribute(3, 8)
    def query_workbook_powerpoint(
        self, session: TableauSession, workbook_id: str, max_age: int | None = None
    ) -> IO[bytes]:
        """Export a workbook as a PowerPoint file."""
        return self._bytes(session, "workbooks", workbook_id, "powerpoint", params=[("maxAge", max_age)])

    @ApiVersionAttribute(2, 3)
    def query_workbooks_for_site(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        fields_expression: str | None = None,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[WorkbookType]]:
        """List the workbooks of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Workbooks per page, at most 1000.
            page_number: The page, starting at 1.
            fields_expression: The fields to return, for example ``_default_,owner.email``.
            filter_expression: For example ``projectName:eq:Finance,updatedAt:gt:2026-01-01T00:00:00Z``.
            sort_expression: For example ``updatedAt:desc``.
        """
        return self._page(
            WorkbookListType,
            lambda found: found.workbook,
            session,
            "workbooks",
            page_size=page_size,
            page_number=page_number,
            params=[("fields", fields_expression), ("filter", filter_expression), ("sort", sort_expression)],
        )

    @ApiVersionAttribute(1, 0)
    def query_workbooks_for_user(
        self,
        session: TableauSession,
        user_id: str,
        is_owner: bool = False,
        page_size: int = 100,
        page_number: int = 1,
    ) -> tuple[PaginationType, list[WorkbookType]]:
        """List the workbooks a user can see, or with ``is_owner`` those the user owns, one page at a time."""
        return self._page(
            WorkbookListType,
            lambda found: found.workbook,
            session,
            "users",
            user_id,
            "workbooks",
            page_size=page_size,
            page_number=page_number,
            params=[("ownedBy", is_owner)],
        )

    @ApiVersionAttribute(2, 0)
    def download_workbook(
        self, session: TableauSession, workbook_id: str, include_extract: bool = True
    ) -> tuple[IO[bytes], WorkbookFileType]:
        """Download a workbook into memory. For large ones, use :meth:`save_workbook`."""
        params = [("includeExtract", include_extract)]
        response = self._send("GET", session, "workbooks", workbook_id, "content", params=params)
        is_xml = response.headers.get("Content-Type", "").lower().startswith("application/xml")
        return BytesIO(response.content), WorkbookFileType.twb if is_xml else WorkbookFileType.twbx

    @ApiVersionAttribute(2, 0)
    def save_workbook(
        self, session: TableauSession, workbook_id: str, destination: str | Path, include_extract: bool = True
    ) -> Path:
        """Download a workbook to a file without holding it in memory.

        Args:
            session: The session to use.
            workbook_id: LUID of the workbook.
            destination: A file, or an existing folder to keep the name the server gives.
            include_extract: Whether to include the extracts.

        Returns:
            The path of the file.
        """
        path = ("workbooks", workbook_id, "content")
        params = [("includeExtract", include_extract)]
        return self._save(session, destination, f"{workbook_id}.twbx", *path, params=params)

    @ApiVersionAttribute(2, 0)
    def update_workbook(
        self,
        session: TableauSession,
        workbook_id: str,
        new_name: str | None = None,
        new_show_tabs: bool | None = None,
        new_project_id: str | None = None,
        new_owner_id: str | None = None,
        new_description: str | None = None,
    ) -> WorkbookType:
        """Move or rename a workbook, or give it a new owner. What is left None stays as it is."""
        workbook = WorkbookType(
            name=new_name,
            description=new_description,
            show_tabs=None if new_show_tabs is None else str(new_show_tabs).lower(),
            project=ProjectType(id=new_project_id) if new_project_id else None,
            owner=UserType(id=new_owner_id) if new_owner_id else None,
        )
        return self._one(WorkbookType, "PUT", session, "workbooks", workbook_id, body=workbook)

    @ApiVersionAttribute(2, 3)
    def update_workbook_connection(
        self,
        session: TableauSession,
        workbook_id: str,
        connection_id: str,
        server_address: str | None = None,
        server_port: int | str | None = None,
        user_name: str | None = None,
        password: str | None = None,
        embed_password: bool | None = None,
    ) -> ConnectionType:
        """Change a connection of a workbook. What is left None stays as it is."""
        connection = ConnectionType(
            server_address=server_address,
            server_port=None if server_port is None else int(server_port),
            user_name=user_name,
            password=password,
            embed_password=embed_password,
        )
        path = ("workbooks", workbook_id, "connections", connection_id)
        return self._one(ConnectionType, "PUT", session, *path, body=connection)

    @ApiVersionAttribute(2, 8)
    def update_workbook_now(self, session: TableauSession, workbook_id: str) -> JobType:
        """Start an extract refresh of a workbook. See ``wait_for_job``."""
        return self._one(JobType, "POST", session, "workbooks", workbook_id, "refresh", body=TsRequest())

    @ApiVersionAttribute(2, 0)
    def delete_workbook(self, session: TableauSession, workbook_id: str) -> None:
        """Delete a workbook."""
        self._send("DELETE", session, "workbooks", workbook_id)

    def _add_tags(self, session: TableauSession, tags: list[str], kind: str, content_id: str) -> list[TagType]:
        if not tags:
            raise ValueError("Argument 'tags_to_add' cannot be empty")
        body = tag_list(tags)
        return self._one(TagListType, "PUT", session, kind, content_id, "tags", body=body).tag
