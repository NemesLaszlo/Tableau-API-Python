"""The Metadata API: databases, tables, columns, data quality warnings and GraphQL queries."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from typing import Any

from ..attributes import ApiVersionAttribute
from ..enums import DataQualityWarningKind, MetadataContentType
from ..exceptions import TableauRequestException, TableauResponseException
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    ColumnListType,
    ColumnType,
    DatabaseListType,
    DatabaseType,
    DataQualityWarningListType,
    DataQualityWarningType,
    PaginationType,
    TableListType,
    TableType,
    UserType,
)
from ._base import BaseClient


class TableauMetadataClient(BaseClient):
    """External assets, data quality warnings and lineage. Needs the Metadata API to be enabled on the server.

    Everything but :meth:`graphql` also needs a Data Management license (Tableau Catalog).
    """

    namespace = "metadata"

    # GraphQL

    @ApiVersionAttribute(3, 5)
    def graphql(
        self, session: TableauSession, query: str, variables: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        """Run a GraphQL query against the Metadata API.

        Args:
            session: The session to use.
            query: The query.
            variables: Values for its variables.

        Returns:
            The answer: ``data``, and ``errors`` if Tableau reports problems next to a partial result.

        Raises:
            TableauResponseException: The query failed, so there is no data.
        """
        content = json.dumps({"query": query, "variables": dict(variables or {})}).encode()
        headers = {"X-Tableau-Auth": session.token or ""}
        response = self._api_client.send_json(session, "api/metadata/graphql", content, headers, is_read=True)
        if not response.ok:
            raise TableauRequestException(response.url, response.status_code)
        try:
            answer = response.json()
        except ValueError as error:
            raise TableauResponseException("The answer of the Metadata API is not JSON") from error
        if not isinstance(answer, dict) or answer.get("data") is None:
            problems = answer.get("errors") if isinstance(answer, dict) else None
            text = "; ".join(str(item.get("message", item)) for item in problems or [] if isinstance(item, dict))
            raise TableauResponseException(f"The GraphQL query failed: {text or 'no data returned'}")
        for problem in answer.get("errors") or []:
            self._api_client.log.warning("The Metadata API reports: %s", problem)
        return answer

    @ApiVersionAttribute(3, 5)
    def graphql_nodes(
        self,
        session: TableauSession,
        query: str,
        variables: Mapping[str, Any] | None = None,
        page_size: int = 100,
    ) -> Iterator[dict[str, Any]]:
        """Iterate over the nodes of a GraphQL connection, fetching page after page as needed.

        Args:
            session: The session to use.
            query: A query for one connection field, such as ``workbooksConnection``. It must take the variables
                ``$first`` and ``$after``, and select ``nodes`` and ``pageInfo { hasNextPage endCursor }``.
            variables: Values for its other variables.
            page_size: Nodes per request.

        Example::

            query = \"\"\"
            query ($first: Int, $after: String) {
              workbooksConnection(first: $first, after: $after) {
                nodes { name upstreamTables { name } }
                pageInfo { hasNextPage endCursor }
              }
            }\"\"\"
            for workbook in client.metadata.graphql_nodes(session, query):
                print(workbook["name"], workbook["upstreamTables"])
        """
        return self._nodes(session, query, dict(variables or {}), page_size)

    def _nodes(
        self, session: TableauSession, query: str, variables: dict[str, Any], page_size: int
    ) -> Iterator[dict[str, Any]]:
        cursor = None
        while True:
            answer = self.graphql(session, query, {**variables, "first": page_size, "after": cursor})
            connections = list(answer["data"].values())
            connection = connections[0] if len(connections) == 1 else None
            if not isinstance(connection, dict) or "nodes" not in connection or "pageInfo" not in connection:
                raise ValueError("The query must select nodes and pageInfo of exactly one connection field")
            yield from connection["nodes"]
            page_info = connection["pageInfo"]
            if not page_info.get("hasNextPage"):
                return
            next_cursor = page_info.get("endCursor")
            if not next_cursor or next_cursor == cursor:
                raise TableauResponseException("The Metadata API announced another page but gave no new cursor")
            cursor = next_cursor

    # Databases, tables, columns

    @ApiVersionAttribute(3, 5)
    def query_databases(
        self, session: TableauSession, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[DatabaseType]]:
        """List the databases and files that the content of the site uses, one page at a time."""
        return self._page(
            DatabaseListType,
            lambda found: found.database,
            session,
            "databases",
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(3, 5)
    def update_database(
        self,
        session: TableauSession,
        database_id: str,
        new_description: str | None = None,
        new_contact_id: str | None = None,
        new_certification_status: bool | None = None,
        new_certification_note: str | None = None,
    ) -> DatabaseType:
        """Change the description, contact or certification of a database. What is left None stays as it is."""
        database = DatabaseType(
            description=new_description,
            contact=UserType(id=new_contact_id) if new_contact_id else None,
            is_certified=new_certification_status,
            certification_note=new_certification_note,
        )
        return self._one(DatabaseType, "PUT", session, "databases", database_id, body=database)

    @ApiVersionAttribute(3, 5)
    def query_tables(
        self, session: TableauSession, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[TableType]]:
        """List the tables that the content of the site uses, one page at a time."""
        return self._page(
            TableListType,
            lambda found: found.table,
            session,
            "tables",
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(3, 5)
    def update_table(
        self,
        session: TableauSession,
        table_id: str,
        new_description: str | None = None,
        new_contact_id: str | None = None,
        new_certification_status: bool | None = None,
        new_certification_note: str | None = None,
    ) -> TableType:
        """Change the description, contact or certification of a table. What is left None stays as it is."""
        table = TableType(
            description=new_description,
            contact=UserType(id=new_contact_id) if new_contact_id else None,
            is_certified=new_certification_status,
            certification_note=new_certification_note,
        )
        return self._one(TableType, "PUT", session, "tables", table_id, body=table)

    @ApiVersionAttribute(3, 5)
    def query_columns_in_table(
        self, session: TableauSession, table_id: str, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[ColumnType]]:
        """List the columns of a table, one page at a time."""
        return self._page(
            ColumnListType,
            lambda found: found.column,
            session,
            "tables",
            table_id,
            "columns",
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(3, 5)
    def update_column(self, session: TableauSession, table_id: str, column_id: str, new_description: str) -> ColumnType:
        """Change the description of a column."""
        path = ("tables", table_id, "columns", column_id)
        return self._one(ColumnType, "PUT", session, *path, body=ColumnType(description=new_description))

    # Data quality warnings

    @ApiVersionAttribute(3, 5)
    def add_data_quality_warning(
        self,
        session: TableauSession,
        content_type: MetadataContentType,
        content_id: str,
        kind: DataQualityWarningKind,
        message: str | None = None,
        is_severe: bool | None = None,
        is_active: bool | None = None,
    ) -> DataQualityWarningType:
        """Put a data quality warning on an asset.

        Args:
            session: The session to use.
            content_type: The type of the asset.
            content_id: LUID of the asset.
            kind: The kind of warning.
            message: Text for the users.
            is_severe: Whether to show it more prominently.
            is_active: Whether to show it at all.
        """
        warning = DataQualityWarningType(
            type_value=kind.value, message=message, is_severe=is_severe, is_active=is_active
        )
        path = ("dataQualityWarnings", content_type, content_id)
        return self._one(DataQualityWarningType, "POST", session, *path, body=warning)

    @ApiVersionAttribute(3, 5)
    def query_data_quality_warnings(
        self, session: TableauSession, content_type: MetadataContentType, content_id: str
    ) -> list[DataQualityWarningType]:
        """List the data quality warnings on an asset."""
        path = ("dataQualityWarnings", content_type, content_id)
        found = self._find(DataQualityWarningListType, "GET", session, *path)
        return found.data_quality_warning if found else []

    @ApiVersionAttribute(3, 5)
    def update_data_quality_warning(
        self,
        session: TableauSession,
        warning_id: str,
        kind: DataQualityWarningKind,
        message: str | None = None,
        is_severe: bool | None = None,
        is_active: bool | None = None,
    ) -> DataQualityWarningType:
        """Change a data quality warning. See :meth:`add_data_quality_warning`."""
        warning = DataQualityWarningType(
            type_value=kind.value, message=message, is_severe=is_severe, is_active=is_active
        )
        return self._one(DataQualityWarningType, "PUT", session, "dataQualityWarnings", warning_id, body=warning)

    @ApiVersionAttribute(3, 5)
    def delete_data_quality_warning(self, session: TableauSession, warning_id: str) -> None:
        """Delete a data quality warning."""
        self._send("DELETE", session, "dataQualityWarnings", warning_id)
