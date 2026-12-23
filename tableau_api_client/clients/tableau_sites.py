"""Sites."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute, OnPremiseOnlyAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    PaginationType,
    ServerInfo,
    SiteListType,
    SiteType,
    SiteTypeAdminMode,
    ViewListType,
    ViewType,
)
from ._base import BaseClient


class TableauSitesClient(BaseClient):
    """Sites, and the views of a site."""

    namespace = "sites"
    _may_be_blank = frozenset({"site_content_url"})

    @ApiVersionAttribute(2, 4)
    def server_info(self) -> ServerInfo:
        """Same as ``client.server.server_info()``."""
        return self._api_client.server.server_info()

    @ApiVersionAttribute(1, 0)
    @OnPremiseOnlyAttribute()
    def create_site(
        self,
        session: TableauSession,
        name: str,
        content_url: str,
        admin_mode: SiteTypeAdminMode | None = None,
        tier_creator_capacity: int | None = None,
        tier_explorer_capacity: int | None = None,
        tier_viewer_capacity: int | None = None,
        storage_quota_mb: int | None = None,
        disable_subscriptions: bool | None = None,
    ) -> SiteType:
        """Create a site. Server administrators only.

        Args:
            session: The session to use.
            name: Its name.
            content_url: Its name in URLs.
            admin_mode: Whether site administrators can add and remove users. The server's default if None.
            tier_creator_capacity: Highest number of Creator users.
            tier_explorer_capacity: Highest number of Explorer users.
            tier_viewer_capacity: Highest number of Viewer users.
            storage_quota_mb: Storage limit in megabytes.
            disable_subscriptions: Whether to turn subscriptions off.
        """
        site = SiteType(
            name=name,
            content_url=content_url,
            admin_mode=admin_mode,
            tier_creator_capacity=tier_creator_capacity,
            tier_explorer_capacity=tier_explorer_capacity,
            tier_viewer_capacity=tier_viewer_capacity,
            storage_quota=None if storage_quota_mb is None else str(storage_quota_mb),
            disable_subscriptions=disable_subscriptions,
        )
        return self._one(SiteType, "POST", session, "sites", site=False, body=site)

    @ApiVersionAttribute(1, 0)
    def query_site_by_id(self, session: TableauSession, site_id: str) -> SiteType:
        """Get a site by its LUID."""
        return self._one(SiteType, "GET", session, "sites", site_id, site=False)

    @ApiVersionAttribute(1, 0)
    def query_site_by_name(self, session: TableauSession, site_name: str) -> SiteType:
        """Get a site by its name."""
        return self._one(SiteType, "GET", session, "sites", site_name, site=False, params=[("key", "name")])

    @ApiVersionAttribute(1, 0)
    def query_site_by_content_url(self, session: TableauSession, site_content_url: str) -> SiteType:
        """Get a site by its name in URLs. The Default site has none; use its ID or name."""
        params = [("key", "contentUrl")]
        return self._one(SiteType, "GET", session, "sites", site_content_url, site=False, params=params)

    @ApiVersionAttribute(1, 0)
    @OnPremiseOnlyAttribute()
    def query_sites(
        self, session: TableauSession, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[SiteType]]:
        """List the sites of the server, one page at a time."""
        return self._page(
            SiteListType,
            lambda found: found.site,
            session,
            "sites",
            site=False,
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(2, 2)
    def query_views_for_site(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        include_usage_statistics: bool | None = None,
        fields_expression: str | None = None,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[ViewType]]:
        """List the views of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Views per page, at most 1000.
            page_number: The page, starting at 1.
            include_usage_statistics: Whether to include the number of times each view was seen.
            fields_expression: The fields to return, for example ``_default_,owner.email``.
            filter_expression: For example ``name:eq:Overview``.
            sort_expression: For example ``name:asc``.
        """
        return self._page(
            ViewListType,
            lambda found: found.view,
            session,
            "views",
            page_size=page_size,
            page_number=page_number,
            params=[
                ("includeUsageStatistics", include_usage_statistics),
                ("fields", fields_expression),
                ("filter", filter_expression),
                ("sort", sort_expression),
            ],
        )

    @ApiVersionAttribute(1, 0)
    @OnPremiseOnlyAttribute()
    def update_site(
        self,
        session: TableauSession,
        site_id: str,
        new_name: str | None = None,
        new_content_url: str | None = None,
        new_admin_mode: SiteTypeAdminMode | None = None,
        new_tier_creator_capacity: int | None = None,
        new_tier_explorer_capacity: int | None = None,
        new_tier_viewer_capacity: int | None = None,
        new_storage_quota: int | None = None,
        new_disable_subscriptions: bool | None = None,
        new_revision_history_enabled: bool | None = None,
        new_revision_limit: int | None = None,
        new_state: str | None = None,
    ) -> SiteType:
        """Change a site. What is left None stays as it is.

        Args:
            session: The session to use.
            site_id: LUID of the site.
            new_name: Its new name.
            new_content_url: Its new name in URLs.
            new_admin_mode: Whether site administrators can add and remove users.
            new_tier_creator_capacity: Highest number of Creator users.
            new_tier_explorer_capacity: Highest number of Explorer users.
            new_tier_viewer_capacity: Highest number of Viewer users.
            new_storage_quota: Storage limit in megabytes.
            new_disable_subscriptions: Whether to turn subscriptions off.
            new_revision_history_enabled: Whether to keep revisions.
            new_revision_limit: How many revisions to keep, 2 to 10000.
            new_state: ``Active`` or ``Suspended``.
        """
        site = SiteType(
            name=new_name,
            content_url=new_content_url,
            admin_mode=new_admin_mode,
            tier_creator_capacity=new_tier_creator_capacity,
            tier_explorer_capacity=new_tier_explorer_capacity,
            tier_viewer_capacity=new_tier_viewer_capacity,
            storage_quota=None if new_storage_quota is None else str(new_storage_quota),
            disable_subscriptions=new_disable_subscriptions,
            revision_history_enabled=new_revision_history_enabled,
            revision_limit=new_revision_limit,
            state=new_state,
        )
        return self._one(SiteType, "PUT", session, "sites", site_id, site=False, body=site)

    @ApiVersionAttribute(1, 0)
    @OnPremiseOnlyAttribute()
    def delete_site_by_id(self, session: TableauSession, site_id: str) -> None:
        """Delete a site, by its LUID."""
        self._send("DELETE", session, "sites", site_id, site=False)

    @ApiVersionAttribute(1, 0)
    @OnPremiseOnlyAttribute()
    def delete_site_by_name(self, session: TableauSession, site_name: str) -> None:
        """Delete a site, by its name."""
        self._send("DELETE", session, "sites", site_name, site=False, params=[("key", "name")])

    @ApiVersionAttribute(1, 0)
    @OnPremiseOnlyAttribute()
    def delete_site_by_content_url(self, session: TableauSession, site_content_url: str) -> None:
        """Delete a site, by its name in URLs."""
        self._send("DELETE", session, "sites", site_content_url, site=False, params=[("key", "contentUrl")])
