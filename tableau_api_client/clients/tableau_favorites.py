"""Favorites."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    DataSourceType,
    FavoriteListType,
    FavoriteType,
    FlowType,
    ProjectType,
    ViewType,
    WorkbookType,
)
from ._base import BaseClient


class TableauFavoritesClient(BaseClient):
    """Favorites of a user."""

    namespace = "favorites"

    @ApiVersionAttribute(2, 3)
    def add_data_source_to_favorites(
        self, session: TableauSession, user_id: str, datasource_id: str, favorite_label: str
    ) -> FavoriteType:
        """Add a data source to a user's favorites."""
        return self._add(session, user_id, FavoriteType(datasource=DataSourceType(id=datasource_id)), favorite_label)

    @ApiVersionAttribute(3, 3)
    def add_flow_to_favorites(
        self, session: TableauSession, user_id: str, flow_id: str, favorite_label: str
    ) -> FavoriteType:
        """Add a flow to a user's favorites."""
        return self._add(session, user_id, FavoriteType(flow=FlowType(id=flow_id)), favorite_label)

    @ApiVersionAttribute(3, 1)
    def add_project_to_favorites(
        self, session: TableauSession, user_id: str, project_id: str, favorite_label: str
    ) -> FavoriteType:
        """Add a project to a user's favorites."""
        return self._add(session, user_id, FavoriteType(project=ProjectType(id=project_id)), favorite_label)

    @ApiVersionAttribute(2, 0)
    def add_view_to_favorites(
        self, session: TableauSession, user_id: str, view_id: str, favorite_label: str
    ) -> FavoriteType:
        """Add a view to a user's favorites."""
        return self._add(session, user_id, FavoriteType(view=ViewType(id=view_id)), favorite_label)

    @ApiVersionAttribute(2, 0)
    def add_workbook_to_favorites(
        self, session: TableauSession, user_id: str, workbook_id: str, favorite_label: str
    ) -> FavoriteType:
        """Add a workbook to a user's favorites."""
        return self._add(session, user_id, FavoriteType(workbook=WorkbookType(id=workbook_id)), favorite_label)

    @ApiVersionAttribute(2, 3)
    def delete_data_source_from_favorites(self, session: TableauSession, user_id: str, datasource_id: str) -> None:
        """Remove a data source from a user's favorites."""
        self._send("DELETE", session, "favorites", user_id, "datasources", datasource_id)

    @ApiVersionAttribute(3, 3)
    def delete_flow_from_favorites(self, session: TableauSession, user_id: str, flow_id: str) -> None:
        """Remove a flow from a user's favorites."""
        self._send("DELETE", session, "favorites", user_id, "flows", flow_id)

    @ApiVersionAttribute(3, 1)
    def delete_project_from_favorites(self, session: TableauSession, user_id: str, project_id: str) -> None:
        """Remove a project from a user's favorites."""
        self._send("DELETE", session, "favorites", user_id, "projects", project_id)

    @ApiVersionAttribute(2, 0)
    def delete_view_from_favorites(self, session: TableauSession, user_id: str, view_id: str) -> None:
        """Remove a view from a user's favorites."""
        self._send("DELETE", session, "favorites", user_id, "views", view_id)

    @ApiVersionAttribute(2, 0)
    def delete_workbook_from_favorites(self, session: TableauSession, user_id: str, workbook_id: str) -> None:
        """Remove a workbook from a user's favorites."""
        self._send("DELETE", session, "favorites", user_id, "workbooks", workbook_id)

    @ApiVersionAttribute(2, 5)
    def get_favorites_for_user(self, session: TableauSession, user_id: str) -> list[FavoriteType]:
        """List a user's favorites."""
        found = self._find(FavoriteListType, "GET", session, "favorites", user_id)
        return found.favorite if found else []

    def _add(self, session: TableauSession, user_id: str, favorite: FavoriteType, label: str) -> FavoriteType:
        favorite.label = label
        found = self._find(FavoriteListType, "PUT", session, "favorites", user_id, body=favorite)
        # Tableau answers with all favorites of the user; pick the one just added.
        for entry in found.favorite if found else []:
            if _target_of(entry) == _target_of(favorite):
                return entry
        return favorite


def _target_of(favorite: FavoriteType) -> tuple[str, str | None] | None:
    for kind in ("datasource", "flow", "project", "view", "workbook"):
        content = getattr(favorite, kind)
        if content is not None:
            return kind, content.id
    return None
