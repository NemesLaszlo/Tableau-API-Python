"""Publishing of workbooks, data sources and flows."""

from __future__ import annotations

from collections.abc import Iterable
from enum import Enum
from pathlib import Path
from typing import IO, Any, TypeVar

from .._http import multipart_mixed
from .._xml import build_request
from ..attributes import ApiVersionAttribute
from ..enums import DatasourceFileType, FlowFileType, WorkbookFileType
from ..exceptions import TableauResponseException
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    ConnectionCredentialsType,
    ConnectionListType,
    ConnectionType,
    DataSourceType,
    FileUploadType,
    FlowType,
    JobType,
    ProjectType,
    WorkbookType,
)
from ._base import BaseClient

E = TypeVar("E", bound=Enum)
T = TypeVar("T")

MAX_CHUNK_SIZE = 64 * 1024 * 1024
FILE_CHUNK_SIZE = 32 * 1024 * 1024


class TableauPublishingClient(BaseClient):
    """Publishing.

    The ``*_file`` methods publish a file in one call. The others are the single steps: start an upload, append the
    file in parts, publish the upload.
    """

    namespace = "publishing"

    # One call

    @ApiVersionAttribute(2, 0)
    def publish_workbook_file(
        self,
        session: TableauSession,
        path: str | Path,
        project_id: str,
        workbook_name: str | None = None,
        show_tabs: bool = False,
        connections: Iterable[ConnectionType] | None = None,
        overwrite: bool = False,
    ) -> WorkbookType:
        """Upload a ``.twb`` or ``.twbx`` file of any size and publish it.

        Args:
            session: The session to use.
            path: The file.
            project_id: LUID of the project.
            workbook_name: Name on the server; the file's name by default.
            show_tabs: Whether to show the sheets as tabs.
            connections: Address and credentials of the data connections.
            overwrite: Whether to replace a workbook of that name in the project.
        """
        file, kind = _file_of(path, WorkbookFileType)
        upload_id = self.upload_file(session, file)
        name = workbook_name or file.stem
        return self.publish_workbook(session, upload_id, name, kind, project_id, show_tabs, connections, overwrite)

    @ApiVersionAttribute(3, 0)
    def publish_workbook_file_as_job(
        self,
        session: TableauSession,
        path: str | Path,
        project_id: str,
        workbook_name: str | None = None,
        show_tabs: bool = False,
        connections: Iterable[ConnectionType] | None = None,
        overwrite: bool = False,
    ) -> JobType:
        """Like :meth:`publish_workbook_file`, but publish in a background job. See ``wait_for_job``."""
        file, kind = _file_of(path, WorkbookFileType)
        upload_id = self.upload_file(session, file)
        body = _workbook(workbook_name or file.stem, project_id, show_tabs, connections)
        params = [("workbookType", kind), ("overwrite", overwrite), ("asJob", True)]
        return self._publish(JobType, session, "workbooks", upload_id, params, body)

    @ApiVersionAttribute(2, 0)
    def publish_datasource_file(
        self,
        session: TableauSession,
        path: str | Path,
        project_id: str,
        datasource_name: str | None = None,
        connection_credentials: ConnectionCredentialsType | None = None,
        overwrite: bool = False,
        append: bool = False,
    ) -> DataSourceType:
        """Upload a ``.tds``, ``.tdsx`` or ``.hyper`` file of any size and publish it.

        Args:
            session: The session to use.
            path: The file.
            project_id: LUID of the project.
            datasource_name: Name on the server; the file's name by default.
            connection_credentials: Credentials of the data connection.
            overwrite: Whether to replace a data source of that name in the project.
            append: Whether to add the rows to the extract of that name instead.
        """
        file, kind = _file_of(path, DatasourceFileType)
        upload_id = self.upload_file(session, file)
        name = datasource_name or file.stem
        return self.publish_datasource(
            session, upload_id, name, kind, project_id, connection_credentials, overwrite, append
        )

    @ApiVersionAttribute(3, 0)
    def publish_datasource_file_as_job(
        self,
        session: TableauSession,
        path: str | Path,
        project_id: str,
        datasource_name: str | None = None,
        connection_credentials: ConnectionCredentialsType | None = None,
        overwrite: bool = False,
        append: bool = False,
    ) -> JobType:
        """Like :meth:`publish_datasource_file`, but publish in a background job. See ``wait_for_job``."""
        file, kind = _file_of(path, DatasourceFileType)
        upload_id = self.upload_file(session, file)
        body = _datasource(datasource_name or file.stem, project_id, connection_credentials)
        params = [("datasourceType", kind), ("overwrite", overwrite), ("append", append), ("asJob", True)]
        return self._publish(JobType, session, "datasources", upload_id, params, body)

    @ApiVersionAttribute(3, 3)
    def publish_flow_file(
        self,
        session: TableauSession,
        path: str | Path,
        project_id: str,
        flow_name: str | None = None,
        overwrite: bool = False,
    ) -> FlowType:
        """Upload a ``.tfl`` or ``.tflx`` file of any size and publish it.

        Args:
            session: The session to use.
            path: The file.
            project_id: LUID of the project.
            flow_name: Name on the server; the file's name by default.
            overwrite: Whether to replace a flow of that name in the project.
        """
        file, kind = _file_of(path, FlowFileType)
        upload_id = self.upload_file(session, file)
        return self.publish_flow(session, upload_id, flow_name or file.stem, kind, project_id, overwrite)

    # Single steps

    @ApiVersionAttribute(2, 0)
    def upload_file(self, session: TableauSession, path: str | Path) -> str:
        """Upload a file in parts and return the upload's ID, for one of the publish methods."""
        with Path(path).open("rb") as file:
            chunk = file.read(FILE_CHUNK_SIZE)
            if not chunk:
                raise ValueError(f"'{path}' is empty")
            upload_id = self.initiate_file_upload(session).upload_session_id
            if not upload_id:
                raise TableauResponseException("Tableau's answer contains no upload session ID")
            while chunk:
                self._append(session, upload_id, chunk)
                chunk = file.read(FILE_CHUNK_SIZE)
        return upload_id

    @ApiVersionAttribute(2, 0)
    def initiate_file_upload(self, session: TableauSession) -> FileUploadType:
        """Start an upload. Its ``upload_session_id`` is the ``file_upload_id`` of the other methods."""
        return self._one(FileUploadType, "POST", session, "fileUploads")

    @ApiVersionAttribute(2, 0)
    def append_to_file_upload(
        self,
        session: TableauSession,
        file_upload_id: str,
        source_stream: IO[bytes],
        max_bytes_to_read: int = MAX_CHUNK_SIZE,
    ) -> FileUploadType:
        """Append the next part of a file to an upload.

        Args:
            session: The session to use.
            file_upload_id: The upload.
            source_stream: The file, opened in binary mode. It is read from its current position.
            max_bytes_to_read: Size of the part, at most 64 MB.
        """
        if not 1 <= max_bytes_to_read <= MAX_CHUNK_SIZE:
            raise ValueError(f"Argument 'max_bytes_to_read' must be between 1 and {MAX_CHUNK_SIZE}")
        return self._append(session, file_upload_id, source_stream.read(max_bytes_to_read))

    @ApiVersionAttribute(2, 0)
    def publish_datasource(
        self,
        session: TableauSession,
        file_upload_id: str,
        datasource_name: str,
        datasource_type: DatasourceFileType,
        project_id: str,
        connection_credentials: ConnectionCredentialsType | None = None,
        overwrite: bool = False,
        append: bool = False,
    ) -> DataSourceType:
        """Publish an uploaded data source. For the arguments, see :meth:`publish_datasource_file`."""
        body = _datasource(datasource_name, project_id, connection_credentials)
        params = [("datasourceType", datasource_type), ("overwrite", overwrite), ("append", append)]
        return self._publish(DataSourceType, session, "datasources", file_upload_id, params, body)

    @ApiVersionAttribute(2, 0)
    def publish_workbook(
        self,
        session: TableauSession,
        file_upload_id: str,
        workbook_name: str,
        workbook_type: WorkbookFileType,
        project_id: str,
        show_tabs: bool = False,
        connections: Iterable[ConnectionType] | None = None,
        overwrite: bool = False,
    ) -> WorkbookType:
        """Publish an uploaded workbook. For the arguments, see :meth:`publish_workbook_file`."""
        body = _workbook(workbook_name, project_id, show_tabs, connections)
        params = [("workbookType", workbook_type), ("overwrite", overwrite)]
        return self._publish(WorkbookType, session, "workbooks", file_upload_id, params, body)

    @ApiVersionAttribute(3, 3)
    def publish_flow(
        self,
        session: TableauSession,
        file_upload_id: str,
        flow_name: str,
        flow_type: FlowFileType,
        project_id: str,
        overwrite: bool = False,
    ) -> FlowType:
        """Publish an uploaded flow. For the arguments, see :meth:`publish_flow_file`."""
        body = FlowType(name=flow_name, project=ProjectType(id=project_id))
        params = [("flowType", flow_type), ("overwrite", overwrite)]
        return self._publish(FlowType, session, "flows", file_upload_id, params, body)

    def _append(self, session: TableauSession, upload_id: str, data: bytes) -> FileUploadType:
        content = multipart_mixed(
            [
                ("request_payload", None, "text/xml", b""),
                ("tableau_file", "file", "application/octet-stream", data),
            ]
        )
        return self._one(FileUploadType, "PUT", session, "fileUploads", upload_id, body=content)

    def _publish(
        self,
        cls: type[T],
        session: TableauSession,
        kind: str,
        upload_id: str,
        params: list[tuple[str, Any]],
        body: Any,
    ) -> T:
        content = multipart_mixed([("request_payload", None, "text/xml", build_request(body))])
        return self._one(cls, "POST", session, kind, params=[("uploadSessionId", upload_id), *params], body=content)


def _file_of(path: str | Path, kinds: type[E]) -> tuple[Path, E]:
    """The path, and the file type its extension stands for."""
    file = Path(path)
    try:
        return file, kinds(file.suffix.lower().removeprefix("."))
    except ValueError:
        allowed = ", ".join(f".{kind.value}" for kind in kinds)
        raise ValueError(f"'{file.name}' has an unexpected extension; expected {allowed}") from None


def _workbook(
    name: str, project_id: str, show_tabs: bool, connections: Iterable[ConnectionType] | None
) -> WorkbookType:
    connections = list(connections or ())
    return WorkbookType(
        name=name,
        show_tabs=str(show_tabs).lower(),
        project=ProjectType(id=project_id),
        connections=ConnectionListType(connection=connections) if connections else None,
    )


def _datasource(name: str, project_id: str, credentials: ConnectionCredentialsType | None) -> DataSourceType:
    return DataSourceType(name=name, project=ProjectType(id=project_id), connection_credentials=credentials)
