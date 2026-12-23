"""Endpoint methods that do more than send one request."""

from __future__ import annotations

import io
import json
from datetime import time
from pathlib import Path

import pytest
from conftest import Answer, FakeTableau, xml

from tableau_api_client import (
    CapabilityTypeMode,
    CapabilityTypeName,
    DatasourceFileType,
    IntervalTypeValue,
    IntervalTypeWeekDay,
    ScheduleTypeExecutionOrder,
    ScheduleTypeType,
    SiteRoleType,
    TableauApiClient,
    TableauJobException,
    TableauRequestException,
    TableauResponseException,
    TableauSession,
    WebhookEvent,
    WorkbookFileType,
    grantee_capabilities,
)
from tableau_api_client.clients import tableau_publishing


@pytest.mark.parametrize(
    ("content_type", "kind"),
    [("application/xml", WorkbookFileType.twb), ("application/octet-stream", WorkbookFileType.twbx)],
)
def test_download(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, content_type: str, kind: WorkbookFileType
) -> None:
    tableau.answers = [Answer(b"\x00\xffBYTES", 200, {"Content-Type": content_type})]
    stream, found = client.workbooks_views.download_workbook(session, "w1")
    assert (stream.read(), found) == (b"\x00\xffBYTES", kind)


@pytest.mark.parametrize(
    ("header", "name"),
    [
        ('attachment; filename="Sales 2026.twbx"', "Sales 2026.twbx"),
        ('attachment; filename="../../evil.twbx"', "evil.twbx"),
        ('attachment; filename="C:\\\\Windows\\\\evil.twbx"', "evil.twbx"),
        ('attachment; filename="a:b|c.twbx"', "a_b_c.twbx"),
        ("attachment; filename*=UTF-8''%C3%81rv%C3%ADz.twbx", "Árvíz.twbx"),
        ('attachment; filename=".."', "w1.twbx"),
        ("", "w1.twbx"),
    ],
)
def test_save_to_folder(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, tmp_path: Path, header: str, name: str
) -> None:
    tableau.answers = [Answer(b"DATA" * 100_000, 200, {"Content-Disposition": header} if header else {})]
    path = client.workbooks_views.save_workbook(session, "w1", tmp_path)
    assert path == tmp_path / name
    assert path.read_bytes() == b"DATA" * 100_000
    assert [entry.name for entry in tmp_path.iterdir()] == [name]


def test_failed_save_leaves_the_old_file(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, tmp_path: Path
) -> None:
    target = tmp_path / "a.twbx"
    target.write_text("old")
    tableau.answers = [Answer("", 404)]
    with pytest.raises(TableauRequestException):
        client.workbooks_views.save_workbook(session, "w1", target)
    assert target.read_text() == "old"


def test_file_is_uploaded_in_parts(
    tableau: FakeTableau,
    client: TableauApiClient,
    session: TableauSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tableau_publishing, "FILE_CHUNK_SIZE", 4)
    file = tmp_path / "Sales.HYPER"
    file.write_bytes(b"0123456789")
    upload = xml('<fileUpload uploadSessionId="up1"/>')
    tableau.answers = [upload, upload, upload, upload, xml('<datasource id="d1"/>', 201)]
    assert client.publishing.publish_datasource_file(session, file, "p1").id == "d1"
    parts = [request.body for request in tableau.requests if request.method == "PUT"]
    assert [part.split(b"\r\n\r\n")[-1].split(b"\r\n--")[0] for part in parts] == [b"0123", b"4567", b"89"]
    assert 'name="Sales"' in tableau.last.text
    assert "datasourceType=hyper" in tableau.last.path


def test_upload_part_is_not_sent_twice(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [Answer("", 503)]
    with pytest.raises(TableauRequestException):
        client.publishing.append_to_file_upload(session, "up1", io.BytesIO(b"x"))
    assert len(tableau.requests) == 1


def test_file_with_wrong_extension(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, tmp_path: Path
) -> None:
    with pytest.raises(ValueError, match=r"\.twb, \.twbx"):
        client.publishing.publish_workbook_file(session, tmp_path / "a.pdf", "p1")
    empty = tmp_path / "a.twb"
    empty.touch()
    with pytest.raises(ValueError, match="empty"):
        client.publishing.publish_workbook_file(session, empty, "p1")
    assert not tableau.requests


def test_defaults_are_not_sent(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [xml('<project id="p"/>'), xml('<connection id="c"/>'), xml('<user id="u"/>')]
    client.projects.update_project(session, "p1", new_project_name="New")
    assert tableau.last.text == '<tsRequest><project name="New"/></tsRequest>'
    client.workbooks_views.update_workbook_connection(session, "w1", "c1", server_port="5432")
    assert tableau.last.text == '<tsRequest><connection serverPort="5432"/></tsRequest>'
    client.users_groups.add_user_to_site(session, "joe", SiteRoleType.VIEWER)
    assert tableau.last.text == '<tsRequest><user name="joe" siteRole="Viewer"/></tsRequest>'


def test_wait_for_job(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    done = 'completedAt="2026-01-01T00:00:00Z"'
    tableau.answers = [xml('<job id="j1" progress="0"/>'), xml(f'<job id="j1" finishCode="0" {done}/>')]
    job = client.jobs_tasks_schedules.wait_for_job(session, "j1", poll_interval=0)
    assert job.finish_code == 0
    notes = '<statusNotes><statusNote type="CountOfUsersAddedToGroup" value="1" text="Login failed"/></statusNotes>'
    tableau.answers = [xml(f'<job id="j1" finishCode="1" {done}>{notes}</job>')]
    with pytest.raises(TableauJobException, match="Login failed") as error:
        client.jobs_tasks_schedules.wait_for_job(session, job)
    assert not error.value.cancelled
    tableau.answers = [xml(f'<job id="j1" finishCode="2" {done}/>')]
    with pytest.raises(TableauJobException, match="was cancelled"):
        client.jobs_tasks_schedules.wait_for_job(session, job)
    tableau.respond = lambda request: xml('<job id="j1"/>')
    with pytest.raises(TimeoutError):
        client.jobs_tasks_schedules.wait_for_job(session, job, timeout=0.05, poll_interval=0.01)


def test_schedules(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.respond = lambda request: xml('<schedule id="s1"/>', 201)
    jobs = client.jobs_tasks_schedules
    common = (50, ScheduleTypeType.EXTRACT, ScheduleTypeExecutionOrder.PARALLEL, time(2, 30))
    days = [IntervalTypeWeekDay.MONDAY, IntervalTypeWeekDay.FRIDAY]
    assert jobs.create_weekly_schedule(session, "w", *common, day_to_run=days).id == "s1"
    assert '<interval weekDay="Monday"/><interval weekDay="Friday"/>' in tableau.last.text
    jobs.create_monthly_schedule(session, "m", *common, day_to_run=IntervalTypeValue.LAST_DAY)
    assert '<interval monthDay="LastDay"/>' in tableau.last.text
    count = len(tableau.requests)
    with pytest.raises(ValueError):
        jobs.create_monthly_schedule(session, "m", *common, day_to_run=32)
    with pytest.raises(ValueError):
        jobs.create_hourly_schedule(session, "h", *common)
    with pytest.raises(ValueError):
        jobs.create_daily_schedule(session, "d", 101, *common[1:])
    assert len(tableau.requests) == count


def test_month_day_is_read(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    def schedule(day: str) -> Answer:
        interval = f'<intervals><interval monthDay="{day}"/></intervals>'
        return xml(f'<schedule id="s"><frequencyDetails start="02:00:00">{interval}</frequencyDetails></schedule>')

    tableau.answers = [schedule("15"), schedule("LastDay")]
    found = [client.jobs_tasks_schedules.query_schedule(session, "s") for _ in range(2)]
    days = [item.frequency_details.intervals.interval[0].month_day for item in found]  # type: ignore[union-attr]
    assert days == [15, IntervalTypeValue.LAST_DAY]


def test_added_favorite_is_returned(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    favorites = '<favorite label="A"><workbook id="w1"/></favorite><favorite label="B"><view id="v1"/></favorite>'
    tableau.answers = [xml(f"<favorites>{favorites}</favorites>")]
    assert client.favorites.add_view_to_favorites(session, "u1", "v1", "B").label == "B"


def test_grantee_capabilities() -> None:
    entry = grantee_capabilities(user_id="u", allow=[CapabilityTypeName.READ], deny=[CapabilityTypeName.WRITE])
    assert entry.user is not None
    assert entry.capabilities is not None
    assert [item.mode for item in entry.capabilities.capability] == [CapabilityTypeMode.ALLOW, CapabilityTypeMode.DENY]
    for wrong in ({}, {"user_id": "u", "group_id": "g"}, {"user_id": "u"}):
        with pytest.raises(ValueError):
            grantee_capabilities(**wrong)


@pytest.mark.parametrize("event", WebhookEvent)
def test_webhook_events(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, event: WebhookEvent
) -> None:
    tableau.answers = [xml('<webhook id="w"/>', 201)]
    client.webhooks.create_webhook(session, "x", event, "https://example.com")
    assert f"<webhook-source-event-{event.value}/>" in tableau.last.text


def test_metadata_lists(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [xml('<columns><column id="c1" remoteType="WSTR" nullable="true"/></columns>')]
    pagination, columns = client.metadata.query_columns_in_table(session, "t1")
    assert (columns[0].id, columns[0].remote_type, columns[0].nullable) == ("c1", "WSTR", True)
    assert pagination.total_available == 1


def test_graphql_pages(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    def page(names: list[str], cursor: str | None) -> Answer:
        info = {"hasNextPage": cursor is not None, "endCursor": cursor}
        nodes = [{"name": name} for name in names]
        return Answer(json.dumps({"data": {"workbooksConnection": {"nodes": nodes, "pageInfo": info}}}))

    tableau.answers = [page(["a", "b"], "c1"), page(["c"], None)]
    nodes = client.metadata.graphql_nodes(session, "query", {"x": 1}, page_size=2)
    assert [node["name"] for node in nodes] == ["a", "b", "c"]
    assert [request.json["variables"]["after"] for request in tableau.requests] == [None, "c1"]


def test_graphql_errors(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, caplog: pytest.LogCaptureFixture
) -> None:
    tableau.answers = [
        Answer(json.dumps({"errors": [{"message": "Unknown field"}]})),
        Answer(json.dumps({"data": {"x": 1}, "errors": [{"message": "Partial"}]})),
        Answer("<html>"),
        Answer("", 404),
    ]
    with pytest.raises(TableauResponseException, match="Unknown field"):
        client.metadata.graphql(session, "q")
    assert client.metadata.graphql(session, "q")["data"] == {"x": 1}
    assert "Partial" in caplog.text
    with pytest.raises(TableauResponseException):
        client.metadata.graphql(session, "q")
    with pytest.raises(TableauRequestException):
        client.metadata.graphql(session, "q")


def test_file_types_have_the_values_of_the_api() -> None:
    assert DatasourceFileType("hyper") is DatasourceFileType.hyper
