"""Tableau Prep flows."""

from __future__ import annotations

from pathlib import Path
from typing import IO

from ..attributes import ApiVersionAttribute
from ..exceptions import TableauResponseException
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    ConnectionListType,
    ConnectionType,
    FlowListType,
    FlowOutputStepListType,
    FlowOutputStepType,
    FlowRunListType,
    FlowRunSpecType,
    FlowRunType,
    FlowType,
    JobType,
    LinkedTaskJobType,
    LinkedTaskListType,
    LinkedTaskType,
    PaginationType,
    ProjectType,
    TaskListType,
    TaskRunFlowType,
    TaskType,
    TsRequest,
    UserType,
)
from ._base import BaseClient


class TableauFlowsClient(BaseClient):
    """Tableau Prep flows, their runs and their tasks. To publish one, see ``client.publishing``."""

    namespace = "flows"

    @ApiVersionAttribute(3, 3)
    def query_flow(self, session: TableauSession, flow_id: str) -> tuple[list[FlowOutputStepType], FlowType]:
        """Get a flow and its output steps."""
        answer = self._api_client.parse(self._send("GET", session, "flows", flow_id))
        flow = self._pick(answer, FlowType)
        if flow is None:
            raise TableauResponseException("Tableau's answer contains no flow")
        steps = self._pick(answer, FlowOutputStepListType)
        return steps.flow_output_step if steps else [], flow

    @ApiVersionAttribute(3, 3)
    def query_flows_for_site(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        filter_expression: str | None = None,
        sort_expression: str | None = None,
    ) -> tuple[PaginationType, list[FlowType]]:
        """List the flows of the site, one page at a time.

        Args:
            session: The session to use.
            page_size: Flows per page, at most 1000.
            page_number: The page, starting at 1.
            filter_expression: For example ``projectName:eq:Finance``.
            sort_expression: For example ``name:asc``.
        """
        return self._page(
            FlowListType,
            lambda found: found.flow,
            session,
            "flows",
            page_size=page_size,
            page_number=page_number,
            params=[("filter", filter_expression), ("sort", sort_expression)],
        )

    @ApiVersionAttribute(3, 3)
    def query_flows_for_user(
        self,
        session: TableauSession,
        user_id: str,
        is_owner: bool = False,
        page_size: int = 100,
        page_number: int = 1,
    ) -> tuple[PaginationType, list[FlowType]]:
        """List the flows a user can see, or with ``is_owner`` those the user owns, one page at a time."""
        return self._page(
            FlowListType,
            lambda found: found.flow,
            session,
            "users",
            user_id,
            "flows",
            page_size=page_size,
            page_number=page_number,
            params=[("ownedBy", is_owner)],
        )

    @ApiVersionAttribute(3, 3)
    def query_flow_connections(self, session: TableauSession, flow_id: str) -> list[ConnectionType]:
        """List the connections of a flow."""
        found = self._find(ConnectionListType, "GET", session, "flows", flow_id, "connections")
        return found.connection if found else []

    @ApiVersionAttribute(3, 3)
    def download_flow(self, session: TableauSession, flow_id: str) -> IO[bytes]:
        """Download a flow into memory. For large ones, use :meth:`save_flow`."""
        return self._bytes(session, "flows", flow_id, "content")

    @ApiVersionAttribute(3, 3)
    def save_flow(self, session: TableauSession, flow_id: str, destination: str | Path) -> Path:
        """Download a flow to a file, or to a folder under the name the server gives. Returns the file's path."""
        return self._save(session, destination, f"{flow_id}.tflx", "flows", flow_id, "content")

    @ApiVersionAttribute(3, 3)
    def update_flow(
        self,
        session: TableauSession,
        flow_id: str,
        new_project_id: str | None = None,
        new_owner_id: str | None = None,
    ) -> FlowType:
        """Move a flow to another project, or give it a new owner. What is left None stays as it is."""
        flow = FlowType(
            project=ProjectType(id=new_project_id) if new_project_id else None,
            owner=UserType(id=new_owner_id) if new_owner_id else None,
        )
        return self._one(FlowType, "PUT", session, "flows", flow_id, body=flow)

    @ApiVersionAttribute(3, 3)
    def update_flow_connection(
        self,
        session: TableauSession,
        flow_id: str,
        connection_id: str,
        server_address: str | None = None,
        server_port: int | None = None,
        user_name: str | None = None,
        password: str | None = None,
        embed_password: bool | None = None,
    ) -> ConnectionType:
        """Change a connection of a flow. What is left None stays as it is."""
        connection = ConnectionType(
            server_address=server_address,
            server_port=None if server_port is None else int(server_port),
            user_name=user_name,
            password=password,
            embed_password=embed_password,
        )
        path = ("flows", flow_id, "connections", connection_id)
        return self._one(ConnectionType, "PUT", session, *path, body=connection)

    @ApiVersionAttribute(3, 3)
    def delete_flow(self, session: TableauSession, flow_id: str) -> None:
        """Delete a flow."""
        self._send("DELETE", session, "flows", flow_id)

    # Runs

    @ApiVersionAttribute(3, 3)
    def run_flow(
        self,
        session: TableauSession,
        flow_id: str,
        flow_output_step_ids: str | None = None,
        flow_run_mode: str | None = None,
        flow_run_spec: FlowRunSpecType | None = None,
    ) -> JobType:
        """Run a flow now. See ``wait_for_job``.

        Args:
            session: The session to use.
            flow_id: LUID of the flow.
            flow_output_step_ids: LUIDs of the output steps to run, separated by commas. All by default.
            flow_run_mode: ``full`` or ``incremental``.
            flow_run_spec: The whole specification of the run, for example with parameter values.
        """
        params = [("flowOutputStepIds", flow_output_step_ids), ("flowRunMode", flow_run_mode)]
        body = flow_run_spec or TsRequest()
        return self._one(JobType, "POST", session, "flows", flow_id, "run", params=params, body=body)

    @ApiVersionAttribute(3, 10)
    def get_flow_run(self, session: TableauSession, flow_run_id: str) -> FlowRunType:
        """Get a run of a flow."""
        return self._one(FlowRunType, "GET", session, "flows", "runs", flow_run_id)

    @ApiVersionAttribute(3, 10)
    def get_flow_runs(self, session: TableauSession, filter_expression: str | None = None) -> list[FlowRunType]:
        """List flow runs, for example with the filter ``flowId:eq:<LUID>``."""
        params = [("filter", filter_expression)]
        found = self._find(FlowRunListType, "GET", session, "flows", "runs", params=params)
        return found.flow_runs if found else []

    @ApiVersionAttribute(3, 10)
    def cancel_flow_run(self, session: TableauSession, flow_run_id: str) -> None:
        """Cancel a run that is waiting or in progress."""
        self._send("PUT", session, "flows", "runs", flow_run_id)

    # Tasks

    @ApiVersionAttribute(3, 3)
    def get_flow_run_task(self, session: TableauSession, task_id: str) -> TaskRunFlowType | None:
        """Get a scheduled flow run."""
        return self._one(TaskType, "GET", session, "tasks", "runFlow", task_id).flow_run

    @ApiVersionAttribute(3, 3)
    def get_flow_run_tasks(self, session: TableauSession) -> list[TaskRunFlowType]:
        """List the scheduled flow runs of the site."""
        found = self._find(TaskListType, "GET", session, "tasks", "runFlow")
        return [task.flow_run for task in found.task if task.flow_run] if found else []

    @ApiVersionAttribute(3, 3)
    def run_flow_task(self, session: TableauSession, task_id: str) -> JobType:
        """Run a scheduled flow run now. See ``wait_for_job``."""
        return self._one(JobType, "POST", session, "tasks", "runFlow", task_id, "runNow", body=TsRequest())

    @ApiVersionAttribute(3, 15)
    def get_linked_task(self, session: TableauSession, linked_task_id: str) -> LinkedTaskType:
        """Get a linked task, which runs several flows one after another."""
        return self._one(LinkedTaskType, "GET", session, "tasks", "linked", linked_task_id)

    @ApiVersionAttribute(3, 15)
    def get_linked_tasks(self, session: TableauSession) -> list[LinkedTaskType]:
        """List the linked tasks of the site."""
        found = self._find(LinkedTaskListType, "GET", session, "tasks", "linked")
        return found.linked_tasks if found else []

    @ApiVersionAttribute(3, 15)
    def run_linked_task(self, session: TableauSession, task_id: str) -> LinkedTaskJobType:
        """Run a linked task now."""
        return self._one(LinkedTaskJobType, "POST", session, "tasks", "linked", task_id, "runNow", body=TsRequest())
