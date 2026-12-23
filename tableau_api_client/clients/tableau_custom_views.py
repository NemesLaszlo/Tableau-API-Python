"""Custom views."""

from __future__ import annotations

from typing import IO, Any

from ..attributes import ApiVersionAttribute
from ..enums import Orientation, PageType, TableauImageWidth
from ..models.tableau_session import TableauSession
from ..models.ts_api import CustomViewListType, CustomViewType, PaginationType, UserType
from ._base import BaseClient, view_filters

Filters = list[tuple[str, str]]


class TableauCustomViewsClient(BaseClient):
    """Custom views: views with the filters and selections a user saved.

    ``filters`` and ``max_age`` work as in ``client.workbooks_views``.
    """

    namespace = "custom_views"

    @ApiVersionAttribute(3, 18)
    def query_custom_views(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[CustomViewType]]:
        """List the custom views of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Custom views per page, at most 1000.
            page_number: The page, starting at 1.
            filter_expression: Filters on ``viewId``, ``workbookId`` or ``ownerId``: ``ownerId:eq:<LUID>``.
            sort_expression: For example ``name:asc``.
        """
        return self._page(
            CustomViewListType,
            lambda found: found.custom_view,
            session,
            "customviews",
            page_size=page_size,
            page_number=page_number,
            params=[("filter", filter_expression), ("sort", sort_expression)],
        )

    @ApiVersionAttribute(3, 18)
    def query_custom_view(self, session: TableauSession, custom_view_id: str) -> CustomViewType:
        """Get a custom view."""
        return self._one(CustomViewType, "GET", session, "customviews", custom_view_id)

    @ApiVersionAttribute(3, 18)
    def query_custom_view_image(
        self,
        session: TableauSession,
        custom_view_id: str,
        image_width: TableauImageWidth = TableauImageWidth.Default_784px,
        filters: Filters | None = None,
        max_age: int | None = None,
    ) -> IO[bytes]:
        """Export a custom view as PNG."""
        resolution = "high" if image_width is TableauImageWidth.High_1568 else None
        params: list[tuple[str, Any]] = [("resolution", resolution), ("maxAge", max_age), *view_filters(filters)]
        return self._bytes(session, "customviews", custom_view_id, "image", params=params)

    @ApiVersionAttribute(3, 23)
    def query_custom_view_pdf(
        self,
        session: TableauSession,
        custom_view_id: str,
        page_type: PageType = PageType.Legal,
        orientation: Orientation = Orientation.Portrait,
        filters: Filters | None = None,
        max_age: int | None = None,
    ) -> IO[bytes]:
        """Export a custom view as PDF."""
        params = [("type", page_type), ("orientation", orientation), ("maxAge", max_age), *view_filters(filters)]
        return self._bytes(session, "customviews", custom_view_id, "pdf", params=params)

    @ApiVersionAttribute(3, 23)
    def query_custom_view_data(
        self, session: TableauSession, custom_view_id: str, filters: Filters | None = None, max_age: int | None = None
    ) -> IO[bytes]:
        """Export the data of a custom view as CSV."""
        params = [("maxAge", max_age), *view_filters(filters)]
        return self._bytes(session, "customviews", custom_view_id, "data", params=params)

    @ApiVersionAttribute(3, 18)
    def update_custom_view(
        self,
        session: TableauSession,
        custom_view_id: str,
        new_name: str | None = None,
        new_owner_id: str | None = None,
    ) -> CustomViewType:
        """Rename a custom view, or give it a new owner. What is left None stays as it is."""
        custom_view = CustomViewType(name=new_name, owner=UserType(id=new_owner_id) if new_owner_id else None)
        return self._one(CustomViewType, "PUT", session, "customviews", custom_view_id, body=custom_view)

    @ApiVersionAttribute(3, 18)
    def delete_custom_view(self, session: TableauSession, custom_view_id: str) -> None:
        """Delete a custom view."""
        self._send("DELETE", session, "customviews", custom_view_id)
