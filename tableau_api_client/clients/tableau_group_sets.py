"""Group sets."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import GroupSetListType, GroupSetType, PaginationType
from ._base import BaseClient


class TableauGroupSetsClient(BaseClient):
    """Group sets, whose permissions apply to users who are in all groups of the set."""

    namespace = "group_sets"

    @ApiVersionAttribute(3, 22)
    def create_group_set(self, session: TableauSession, name: str) -> GroupSetType:
        """Create an empty group set."""
        return self._one(GroupSetType, "POST", session, "groupsets", body=GroupSetType(name=name))

    @ApiVersionAttribute(3, 22)
    def query_group_sets(
        self, session: TableauSession, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[GroupSetType]]:
        """List the group sets of the site, one page at a time."""
        return self._page(
            GroupSetListType,
            lambda found: found.group_set,
            session,
            "groupsets",
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(3, 22)
    def query_group_set(self, session: TableauSession, group_set_id: str) -> GroupSetType:
        """Get a group set with its groups."""
        return self._one(GroupSetType, "GET", session, "groupsets", group_set_id)

    @ApiVersionAttribute(3, 22)
    def update_group_set(self, session: TableauSession, group_set_id: str, new_name: str) -> GroupSetType:
        """Rename a group set."""
        return self._one(GroupSetType, "PUT", session, "groupsets", group_set_id, body=GroupSetType(name=new_name))

    @ApiVersionAttribute(3, 22)
    def add_group_to_group_set(self, session: TableauSession, group_set_id: str, group_id: str) -> None:
        """Add a group to a group set."""
        self._send("PUT", session, "groupsets", group_set_id, "groups", group_id)

    @ApiVersionAttribute(3, 22)
    def remove_group_from_group_set(self, session: TableauSession, group_set_id: str, group_id: str) -> None:
        """Remove a group from a group set."""
        self._send("DELETE", session, "groupsets", group_set_id, "groups", group_id)

    @ApiVersionAttribute(3, 22)
    def delete_group_set(self, session: TableauSession, group_set_id: str) -> None:
        """Delete a group set. Its groups stay."""
        self._send("DELETE", session, "groupsets", group_set_id)
