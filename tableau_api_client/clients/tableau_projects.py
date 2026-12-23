"""Projects."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import PaginationType, ProjectListType, ProjectType, ProjectTypeContentPermissions
from ._base import BaseClient


class TableauProjectsClient(BaseClient):
    """Projects."""

    namespace = "projects"

    @ApiVersionAttribute(1, 0)
    def create_project(
        self,
        session: TableauSession,
        project_name: str,
        description: str | None = None,
        content_permissions: ProjectTypeContentPermissions = ProjectTypeContentPermissions.MANAGED_BY_OWNER,
        parent_project_id: str | None = None,
        publish_samples: bool = False,
    ) -> ProjectType:
        """Create a project.

        Args:
            session: The session to use.
            project_name: Its name.
            description: Its description.
            content_permissions: Whether owners manage the permissions of their content or the project locks them.
            parent_project_id: LUID of the project to create it in; top level by default.
            publish_samples: Whether to publish Tableau's sample workbooks to it.
        """
        project = ProjectType(
            name=project_name,
            description=description,
            content_permissions=content_permissions,
            parent_project_id=parent_project_id,
        )
        params = [("publishSamples", publish_samples)]
        return self._one(ProjectType, "POST", session, "projects", params=params, body=project)

    @ApiVersionAttribute(2, 0)
    def query_projects(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[ProjectType]]:
        """List the projects of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Projects per page, at most 1000.
            page_number: The page, starting at 1.
            filter_expression: For example ``name:eq:Finance``.
            sort_expression: For example ``name:asc``.
        """
        return self._page(
            ProjectListType,
            lambda found: found.project,
            session,
            "projects",
            page_size=page_size,
            page_number=page_number,
            params=[("filter", filter_expression), ("sort", sort_expression)],
        )

    @ApiVersionAttribute(1, 0)
    def update_project(
        self,
        session: TableauSession,
        project_id: str,
        new_project_name: str | None = None,
        new_description: str | None = None,
        new_content_permissions: ProjectTypeContentPermissions | None = None,
        new_parent_project_id: str | None = None,
        publish_samples: bool = False,
    ) -> ProjectType:
        """Change a project. What is left None stays as it is.

        Args:
            session: The session to use.
            project_id: LUID of the project.
            new_project_name: Its new name.
            new_description: Its new description.
            new_content_permissions: Who manages the permissions of its content.
            new_parent_project_id: LUID of the project to move it to.
            publish_samples: Whether to publish Tableau's sample workbooks to it.
        """
        project = ProjectType(
            name=new_project_name,
            description=new_description,
            content_permissions=new_content_permissions,
            parent_project_id=new_parent_project_id,
        )
        params = [("publishSamples", publish_samples)]
        return self._one(ProjectType, "PUT", session, "projects", project_id, params=params, body=project)

    @ApiVersionAttribute(1, 0)
    def delete_project(self, session: TableauSession, project_id: str) -> None:
        """Delete a project with everything in it."""
        self._send("DELETE", session, "projects", project_id)
