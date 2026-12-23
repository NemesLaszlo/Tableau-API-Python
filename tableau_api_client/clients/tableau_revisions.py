"""Revisions of workbooks and data sources."""

from __future__ import annotations

from pathlib import Path
from typing import IO

from ..attributes import ApiVersionAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import PaginationType, RevisionListType, RevisionType
from ._base import BaseClient


class TableauRevisionsClient(BaseClient):
    """Earlier versions of workbooks and data sources."""

    namespace = "revisions"

    @ApiVersionAttribute(2, 3)
    def get_data_source_revisions(
        self, session: TableauSession, datasource_id: str, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[RevisionType]]:
        """List the revisions of a data source, one page at a time."""
        return self._revisions(session, "datasources", datasource_id, page_size, page_number)

    @ApiVersionAttribute(2, 3)
    def get_workbook_revisions(
        self, session: TableauSession, workbook_id: str, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[RevisionType]]:
        """List the revisions of a workbook, one page at a time."""
        return self._revisions(session, "workbooks", workbook_id, page_size, page_number)

    @ApiVersionAttribute(2, 3)
    def download_data_source_revision(
        self, session: TableauSession, datasource_id: str, revision_number: int, include_extract: bool = True
    ) -> IO[bytes]:
        """Download a revision of a data source into memory."""
        path = ("datasources", datasource_id, "revisions", revision_number, "content")
        return self._bytes(session, *path, params=[("includeExtract", include_extract)])

    @ApiVersionAttribute(2, 3)
    def download_workbook_revision(
        self, session: TableauSession, workbook_id: str, revision_number: int, include_extract: bool = True
    ) -> IO[bytes]:
        """Download a revision of a workbook into memory."""
        path = ("workbooks", workbook_id, "revisions", revision_number, "content")
        return self._bytes(session, *path, params=[("includeExtract", include_extract)])

    @ApiVersionAttribute(2, 3)
    def save_workbook_revision(
        self,
        session: TableauSession,
        workbook_id: str,
        revision_number: int,
        destination: str | Path,
        include_extract: bool = True,
    ) -> Path:
        """Download a revision of a workbook to a file or folder, and return the file's path."""
        path = ("workbooks", workbook_id, "revisions", revision_number, "content")
        params = [("includeExtract", include_extract)]
        return self._save(session, destination, f"{workbook_id}-{revision_number}.twbx", *path, params=params)

    @ApiVersionAttribute(2, 3)
    def remove_data_source_revision(self, session: TableauSession, datasource_id: str, revision_number: int) -> None:
        """Delete a revision of a data source."""
        self._send("DELETE", session, "datasources", datasource_id, "revisions", revision_number)

    @ApiVersionAttribute(2, 3)
    def remove_workbook_revision(self, session: TableauSession, workbook_id: str, revision_number: int) -> None:
        """Delete a revision of a workbook."""
        self._send("DELETE", session, "workbooks", workbook_id, "revisions", revision_number)

    def _revisions(
        self, session: TableauSession, kind: str, content_id: str, page_size: int, page_number: int
    ) -> tuple[PaginationType, list[RevisionType]]:
        return self._page(
            RevisionListType,
            lambda found: found.revision,
            session,
            kind,
            content_id,
            "revisions",
            page_size=page_size,
            page_number=page_number,
        )
