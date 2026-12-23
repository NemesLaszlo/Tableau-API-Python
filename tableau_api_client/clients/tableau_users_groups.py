"""Users and groups."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute, OnPremiseOnlyAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    GroupListType,
    GroupType,
    ImportDirectiveType,
    ImportSourceType,
    JobType,
    PaginationType,
    SiteRoleType,
    SiteUserAuthSettingType,
    UserListType,
    UserType,
)
from ._base import BaseClient


class TableauUsersGroupsClient(BaseClient):
    """Users and groups of a site."""

    namespace = "users_groups"

    # Groups

    @ApiVersionAttribute(2, 0)
    def create_group(
        self, session: TableauSession, group_name: str, minimum_site_role: SiteRoleType | None = None
    ) -> GroupType:
        """Create a local group.

        Args:
            session: The session to use.
            group_name: Its name.
            minimum_site_role: Site role its members get at least when they sign in (grant role on sign in).
        """
        group = GroupType(name=group_name, minimum_site_role=minimum_site_role)
        return self._one(GroupType, "POST", session, "groups", body=group)

    @ApiVersionAttribute(2, 0)
    @OnPremiseOnlyAttribute()
    def create_group_from_active_directory(
        self, session: TableauSession, ad_group_name: str, domain_name: str, site_role: SiteRoleType
    ) -> GroupType:
        """Import a group from Active Directory and wait for it.

        Args:
            session: The session to use.
            ad_group_name: Name of the Active Directory group.
            domain_name: Its domain.
            site_role: Site role for users who are imported with it.
        """
        body = _imported_group(ad_group_name, domain_name, site_role)
        return self._one(GroupType, "POST", session, "groups", body=body)

    @ApiVersionAttribute(2, 0)
    @OnPremiseOnlyAttribute()
    def create_group_from_active_directory_as_job(
        self, session: TableauSession, ad_group_name: str, domain_name: str, site_role: SiteRoleType
    ) -> JobType:
        """Import a group from Active Directory in a background job. See ``wait_for_job``."""
        body = _imported_group(ad_group_name, domain_name, site_role)
        return self._one(JobType, "POST", session, "groups", params=[("asJob", True)], body=body)

    @ApiVersionAttribute(2, 0)
    def update_group(
        self,
        session: TableauSession,
        group_id: str,
        new_group_name: str,
        new_minimum_site_role: SiteRoleType | None = None,
    ) -> GroupType:
        """Rename a local group, or change the site role its members get at least."""
        group = GroupType(name=new_group_name, minimum_site_role=new_minimum_site_role)
        return self._one(GroupType, "PUT", session, "groups", group_id, body=group)

    @ApiVersionAttribute(2, 0)
    @OnPremiseOnlyAttribute()
    def update_group_from_active_directory(
        self, session: TableauSession, group_id: str, ad_group_name: str, domain_name: str, site_role: SiteRoleType
    ) -> GroupType:
        """Synchronize an imported group with Active Directory and wait for it."""
        body = _imported_group(ad_group_name, domain_name, site_role)
        return self._one(GroupType, "PUT", session, "groups", group_id, body=body)

    @ApiVersionAttribute(2, 0)
    @OnPremiseOnlyAttribute()
    def update_group_from_active_directory_as_job(
        self, session: TableauSession, group_id: str, ad_group_name: str, domain_name: str, site_role: SiteRoleType
    ) -> JobType:
        """Synchronize an imported group with Active Directory in a background job. See ``wait_for_job``."""
        body = _imported_group(ad_group_name, domain_name, site_role)
        return self._one(JobType, "PUT", session, "groups", group_id, params=[("asJob", True)], body=body)

    @ApiVersionAttribute(2, 0)
    def query_groups(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[GroupType]]:
        """List the groups of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Groups per page, at most 1000.
            page_number: The page, starting at 1.
            filter_expression: For example ``name:eq:Finance``.
            sort_expression: For example ``name:asc``.
        """
        return self._page(
            GroupListType,
            lambda found: found.group,
            session,
            "groups",
            page_size=page_size,
            page_number=page_number,
            params=[("filter", filter_expression), ("sort", sort_expression)],
        )

    @ApiVersionAttribute(2, 0)
    def delete_group(self, session: TableauSession, group_id: str) -> None:
        """Delete a group. Its members stay on the site."""
        self._send("DELETE", session, "groups", group_id)

    # Members

    @ApiVersionAttribute(2, 0)
    def add_user_to_group(self, session: TableauSession, group_id: str, user_id: str) -> UserType:
        """Add a user to a group."""
        return self._one(UserType, "POST", session, "groups", group_id, "users", body=UserType(id=user_id))

    @ApiVersionAttribute(2, 0)
    def remove_user_from_group(self, session: TableauSession, group_id: str, user_id: str) -> None:
        """Remove a user from a group."""
        self._send("DELETE", session, "groups", group_id, "users", user_id)

    @ApiVersionAttribute(2, 0)
    def get_users_in_group(
        self, session: TableauSession, group_id: str, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[UserType]]:
        """List the members of a group, one page at a time."""
        return self._page(
            UserListType,
            lambda found: found.user,
            session,
            "groups",
            group_id,
            "users",
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(3, 7)
    def get_groups_of_user(
        self, session: TableauSession, user_id: str, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[GroupType]]:
        """List the groups a user belongs to, one page at a time."""
        return self._page(
            GroupListType,
            lambda found: found.group,
            session,
            "users",
            user_id,
            "groups",
            page_size=page_size,
            page_number=page_number,
        )

    # Users

    @ApiVersionAttribute(2, 0)
    def add_user_to_site(
        self,
        session: TableauSession,
        user_name: str,
        site_role: SiteRoleType,
        auth_setting: SiteUserAuthSettingType | None = None,
    ) -> UserType:
        """Add a user to the site.

        Args:
            session: The session to use.
            user_name: The user name; on Tableau Cloud the email address.
            site_role: The site role.
            auth_setting: How the user signs in. The site's default if None.
        """
        user = UserType(name=user_name, site_role=site_role, auth_setting=auth_setting)
        return self._one(UserType, "POST", session, "users", body=user)

    @ApiVersionAttribute(2, 0)
    def get_users_on_site(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        fields_expression: str | None = None,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[UserType]]:
        """List the users of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Users per page, at most 1000.
            page_number: The page, starting at 1.
            fields_expression: The fields to return, for example ``_all_``.
            filter_expression: For example ``siteRole:eq:Unlicensed``.
            sort_expression: For example ``lastLogin:desc``.
        """
        return self._page(
            UserListType,
            lambda found: found.user,
            session,
            "users",
            page_size=page_size,
            page_number=page_number,
            params=[("fields", fields_expression), ("filter", filter_expression), ("sort", sort_expression)],
        )

    @ApiVersionAttribute(2, 0)
    def query_user(self, session: TableauSession, user_id: str) -> UserType:
        """Get a user of the site."""
        return self._one(UserType, "GET", session, "users", user_id)

    @ApiVersionAttribute(2, 0)
    def update_user(
        self,
        session: TableauSession,
        user_id: str,
        new_full_name: str | None = None,
        new_email: str | None = None,
        new_password: str | None = None,
        new_site_role: SiteRoleType | None = None,
        new_auth_setting: SiteUserAuthSettingType | None = None,
        new_display_name: str | None = None,
    ) -> UserType:
        """Change a user. What is left None stays as it is. Tableau Cloud allows only role and auth setting.

        Args:
            session: The session to use.
            user_id: LUID of the user.
            new_full_name: The new full name.
            new_email: The new email address.
            new_password: The new password.
            new_site_role: The new site role.
            new_auth_setting: How the user signs in.
            new_display_name: The new name.
        """
        user = UserType(
            name=new_display_name,
            full_name=new_full_name,
            email=new_email,
            password=new_password,
            site_role=new_site_role,
            auth_setting=new_auth_setting,
        )
        return self._one(UserType, "PUT", session, "users", user_id, body=user)

    @ApiVersionAttribute(2, 0)
    def remove_user_from_site(self, session: TableauSession, user_id: str, map_assets_to: str | None = None) -> None:
        """Remove a user from the site.

        Args:
            session: The session to use.
            user_id: LUID of the user.
            map_assets_to: LUID of the user who takes over the content. Without it, Tableau only unlicenses a user
                who owns content.
        """
        self._send("DELETE", session, "users", user_id, params=[("mapAssetsTo", map_assets_to)])


def _imported_group(name: str, domain_name: str, site_role: SiteRoleType) -> GroupType:
    directive = ImportDirectiveType(
        source=ImportSourceType.ACTIVE_DIRECTORY, domain_name=domain_name, site_role=site_role
    )
    return GroupType(name=name, import_value=directive)
