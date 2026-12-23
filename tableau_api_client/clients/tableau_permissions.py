"""Permissions on content, and the default permissions of projects."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from ..attributes import ApiVersionAttribute, OnPremiseOnlyAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    CapabilityType,
    CapabilityTypeMode,
    CapabilityTypeName,
    DataSourceType,
    FlowType,
    GranteeCapabilitiesType,
    GroupType,
    PermissionsType,
    ProjectType,
    TaskExtractRefreshType,
    TaskType,
    UserType,
    ViewType,
    WorkbookType,
)
from ._base import BaseClient

Grants = list[GranteeCapabilitiesType]


def grantee_capabilities(
    *,
    user_id: str | None = None,
    group_id: str | None = None,
    allow: Iterable[CapabilityTypeName] = (),
    deny: Iterable[CapabilityTypeName] = (),
) -> GranteeCapabilitiesType:
    """Build the capabilities of one user or group, for the ``add_*_permissions`` methods.

    Example::

        grantee_capabilities(group_id=group.id, allow=[CapabilityTypeName.READ], deny=[CapabilityTypeName.EXPORT_DATA])
    """
    if bool(user_id) == bool(group_id):
        raise ValueError("Pass either user_id or group_id")
    capabilities = [CapabilityType(name=name, mode=CapabilityTypeMode.ALLOW) for name in allow]
    capabilities += [CapabilityType(name=name, mode=CapabilityTypeMode.DENY) for name in deny]
    if not capabilities:
        raise ValueError("Pass at least one capability to allow or deny")
    return GranteeCapabilitiesType(
        user=UserType(id=user_id) if user_id else None,
        group=GroupType(id=group_id) if group_id else None,
        capabilities=GranteeCapabilitiesType.Capabilities(capability=capabilities),
    )


class TableauPermissionsClient(BaseClient):
    """Permissions. An ``add`` method adds capabilities; to change one from Allow to Deny, delete it first."""

    namespace = "permissions"

    # Adding

    @ApiVersionAttribute(2, 0)
    def add_data_source_permissions(
        self, session: TableauSession, datasource_id: str, grantee_capabilities: Grants
    ) -> PermissionsType:
        """Add permissions to a data source."""
        body = PermissionsType(datasource=DataSourceType(id=datasource_id), grantee_capabilities=grantee_capabilities)
        return self._add(session, body, "datasources", datasource_id, "permissions")

    @ApiVersionAttribute(3, 3)
    def add_flow_permissions(
        self, session: TableauSession, flow_id: str, grantee_capabilities: Grants
    ) -> PermissionsType:
        """Add permissions to a flow."""
        body = PermissionsType(flow=FlowType(id=flow_id), grantee_capabilities=grantee_capabilities)
        return self._add(session, body, "flows", flow_id, "permissions")

    @ApiVersionAttribute(2, 0)
    def add_project_permissions(
        self, session: TableauSession, project_id: str, grantee_capabilities: Grants
    ) -> PermissionsType:
        """Add permissions to a project itself, not to the content in it."""
        body = PermissionsType(project=ProjectType(id=project_id), grantee_capabilities=grantee_capabilities)
        return self._add(session, body, "projects", project_id, "permissions")

    @ApiVersionAttribute(3, 2)
    def add_view_permissions(
        self, session: TableauSession, view_id: str, grantee_capabilities: Grants
    ) -> PermissionsType:
        """Add permissions to a view. They count only if the workbook does not show its sheets as tabs."""
        body = PermissionsType(view=ViewType(id=view_id), grantee_capabilities=grantee_capabilities)
        return self._add(session, body, "views", view_id, "permissions")

    @ApiVersionAttribute(2, 0)
    def add_workbook_permissions(
        self, session: TableauSession, workbook_id: str, grantee_capabilities: Grants
    ) -> PermissionsType:
        """Add permissions to a workbook."""
        body = PermissionsType(workbook=WorkbookType(id=workbook_id), grantee_capabilities=grantee_capabilities)
        return self._add(session, body, "workbooks", workbook_id, "permissions")

    @ApiVersionAttribute(2, 0)
    def add_default_permissions_for_workbooks(
        self, session: TableauSession, project_id: str, grantee_capabilities: Grants
    ) -> PermissionsType:
        """Add default permissions for the workbooks of a project."""
        body = PermissionsType(grantee_capabilities=grantee_capabilities)
        return self._add(session, body, "projects", project_id, "default-permissions", "workbooks")

    @ApiVersionAttribute(2, 0)
    def add_default_permissions_for_data_sources(
        self, session: TableauSession, project_id: str, grantee_capabilities: Grants
    ) -> PermissionsType:
        """Add default permissions for the data sources of a project."""
        body = PermissionsType(grantee_capabilities=grantee_capabilities)
        return self._add(session, body, "projects", project_id, "default-permissions", "datasources")

    @ApiVersionAttribute(2, 8)
    @OnPremiseOnlyAttribute()
    def add_workbook_to_schedule(
        self,
        session: TableauSession,
        workbook_id: str,
        schedule_id: str,
        grantee_capabilities: Grants | None = None,
    ) -> TaskType:
        """Add the extract refresh of a workbook to a schedule.

        Args:
            session: The session to use.
            workbook_id: LUID of the workbook.
            schedule_id: LUID of the schedule.
            grantee_capabilities: Not used; accepted for compatibility with version 1.
        """
        body = TaskType(extract_refresh=TaskExtractRefreshType(workbook=WorkbookType(id=workbook_id)))
        return self._one(TaskType, "PUT", session, "schedules", schedule_id, "workbooks", body=body)

    # Querying

    @ApiVersionAttribute(2, 0)
    def query_data_source_permissions(self, session: TableauSession, datasource_id: str) -> PermissionsType:
        """Get the permissions of a data source."""
        return self._query(session, "datasources", datasource_id, "permissions")

    @ApiVersionAttribute(3, 3)
    def query_flow_permissions(self, session: TableauSession, flow_id: str) -> PermissionsType:
        """Get the permissions of a flow."""
        return self._query(session, "flows", flow_id, "permissions")

    @ApiVersionAttribute(2, 0)
    def query_project_permissions(self, session: TableauSession, project_id: str) -> PermissionsType:
        """Get the permissions of a project itself, not of the content in it."""
        return self._query(session, "projects", project_id, "permissions")

    @ApiVersionAttribute(3, 2)
    def query_view_permissions(self, session: TableauSession, view_id: str) -> PermissionsType:
        """Get the permissions of a view."""
        return self._query(session, "views", view_id, "permissions")

    @ApiVersionAttribute(2, 0)
    def query_workbook_permissions(self, session: TableauSession, workbook_id: str) -> PermissionsType:
        """Get the permissions of a workbook."""
        return self._query(session, "workbooks", workbook_id, "permissions")

    @ApiVersionAttribute(2, 0)
    def query_default_permissions_for_workbooks(self, session: TableauSession, project_id: str) -> PermissionsType:
        """Get the default permissions for the workbooks of a project."""
        return self._query(session, "projects", project_id, "default-permissions", "workbooks")

    @ApiVersionAttribute(2, 0)
    def query_default_permissions_for_data_sources(self, session: TableauSession, project_id: str) -> PermissionsType:
        """Get the default permissions for the data sources of a project."""
        return self._query(session, "projects", project_id, "default-permissions", "datasources")

    # Deleting

    @ApiVersionAttribute(2, 0)
    def delete_data_source_permission_for_user(
        self,
        session: TableauSession,
        datasource_id: str,
        user_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a user from a data source."""
        path = ("datasources", datasource_id, "permissions")
        self._send("DELETE", session, *path, "users", user_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_data_source_permission_for_group(
        self,
        session: TableauSession,
        datasource_id: str,
        group_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a group from a data source."""
        path = ("datasources", datasource_id, "permissions")
        self._send("DELETE", session, *path, "groups", group_id, capability_name, capability_mode)

    @ApiVersionAttribute(3, 3)
    def delete_flow_permission_for_user(
        self,
        session: TableauSession,
        flow_id: str,
        user_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a user from a flow."""
        path = ("flows", flow_id, "permissions")
        self._send("DELETE", session, *path, "users", user_id, capability_name, capability_mode)

    @ApiVersionAttribute(3, 3)
    def delete_flow_permission_for_group(
        self,
        session: TableauSession,
        flow_id: str,
        group_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a group from a flow."""
        path = ("flows", flow_id, "permissions")
        self._send("DELETE", session, *path, "groups", group_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_project_permission_for_user(
        self,
        session: TableauSession,
        project_id: str,
        user_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a user from a project."""
        path = ("projects", project_id, "permissions")
        self._send("DELETE", session, *path, "users", user_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_project_permission_for_group(
        self,
        session: TableauSession,
        project_id: str,
        group_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a group from a project."""
        path = ("projects", project_id, "permissions")
        self._send("DELETE", session, *path, "groups", group_id, capability_name, capability_mode)

    @ApiVersionAttribute(3, 2)
    def delete_view_permission_for_user(
        self,
        session: TableauSession,
        view_id: str,
        user_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a user from a view."""
        path = ("views", view_id, "permissions")
        self._send("DELETE", session, *path, "users", user_id, capability_name, capability_mode)

    @ApiVersionAttribute(3, 2)
    def delete_view_permission_for_group(
        self,
        session: TableauSession,
        view_id: str,
        group_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a group from a view."""
        path = ("views", view_id, "permissions")
        self._send("DELETE", session, *path, "groups", group_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_workbook_permission_for_user(
        self,
        session: TableauSession,
        workbook_id: str,
        user_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a user from a workbook."""
        path = ("workbooks", workbook_id, "permissions")
        self._send("DELETE", session, *path, "users", user_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_workbook_permission_for_group(
        self,
        session: TableauSession,
        workbook_id: str,
        group_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a group from a workbook."""
        path = ("workbooks", workbook_id, "permissions")
        self._send("DELETE", session, *path, "groups", group_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_default_data_source_permission_for_user(
        self,
        session: TableauSession,
        project_id: str,
        user_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a user from the default data source permissions of a project."""
        path = ("projects", project_id, "default-permissions", "datasources")
        self._send("DELETE", session, *path, "users", user_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_default_data_source_permission_for_group(
        self,
        session: TableauSession,
        project_id: str,
        group_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a group from the default data source permissions of a project."""
        path = ("projects", project_id, "default-permissions", "datasources")
        self._send("DELETE", session, *path, "groups", group_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_default_workbook_permission_for_user(
        self,
        session: TableauSession,
        project_id: str,
        user_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a user from the default workbook permissions of a project."""
        path = ("projects", project_id, "default-permissions", "workbooks")
        self._send("DELETE", session, *path, "users", user_id, capability_name, capability_mode)

    @ApiVersionAttribute(2, 0)
    def delete_default_workbook_permission_for_group(
        self,
        session: TableauSession,
        project_id: str,
        group_id: str,
        capability_name: CapabilityTypeName,
        capability_mode: CapabilityTypeMode,
    ) -> None:
        """Remove one capability of a group from the default workbook permissions of a project."""
        path = ("projects", project_id, "default-permissions", "workbooks")
        self._send("DELETE", session, *path, "groups", group_id, capability_name, capability_mode)

    def _add(self, session: TableauSession, body: PermissionsType, *path: Any) -> PermissionsType:
        if not body.grantee_capabilities:
            raise ValueError("Argument 'grantee_capabilities' cannot be empty")
        return self._one(PermissionsType, "PUT", session, *path, body=body)

    def _query(self, session: TableauSession, *path: Any) -> PermissionsType:
        return self._one(PermissionsType, "GET", session, *path)
