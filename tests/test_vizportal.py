"""The VizPortal client."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from conftest import Answer, FakeTableau, result

from tableau_api_client import (
    SiteRoleType,
    TableauApiClient,
    TableauOnlineNotSupportedException,
    TableauRequestException,
    TableauSession,
)


def test_workbooks_with_owner_and_project(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    first = {
        "moreItems": True,
        "totalCount": 2,
        "workbooks": [
            {
                "id": "7",
                "luid": "AB-1",
                "name": "Sales",
                "ownerId": "3",
                "size": 1.5,
                "tags": ["x"],
                "updatedAt": "2026-05-01T10:00:00.000Z",
                "hasExtracts": True,
                "brandNew": {"a": 1},
            }
        ],
        "users": [{"id": "3", "displayName": "Ann", "username": "ann"}],
        "projects": [{"id": "5", "name": "Finance", "contents": {"WORKBOOK": [7]}}],
    }
    second = {"moreItems": False, "workbooks": [{"id": 8, "name": "Costs", "ownerId": 9}], "users": [], "projects": []}
    tableau.answers = [result(first), result(second)]
    sales, costs = client.vizportal.query_workbooks(session)
    assert (sales.id, sales.luid, sales.size, sales.tags, sales.has_extracts) == (7, "AB-1", 1.5, ("x",), True)
    assert sales.updated_at == datetime(2026, 5, 1, 10, tzinfo=UTC)
    assert sales.owner is not None
    assert (sales.owner.display_name, sales.owner.user_name) == ("Ann", "ann")
    assert sales.project is not None
    assert (sales.project.id, sales.project.name) == (5, "Finance")
    assert sales.raw["brandNew"] == {"a": 1}
    assert (costs.id, costs.owner_id, costs.owner, costs.project) == (8, 9, None, None)
    assert [request.json["params"]["page"]["startIndex"] for request in tableau.requests] == [0, 100]


@pytest.mark.parametrize(("contents", "project"), [([10, 11], "P"), ([20, 21], "P"), ([10, 99], None)])
def test_project_of_a_datasource(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, contents: list[int], project: str | None
) -> None:
    datasources = [{"id": "10", "datasourceId": "20"}, {"id": "11", "datasourceId": "21"}]
    projects = [{"id": "1", "name": "P", "contents": {"DATASOURCE": contents}}]
    tableau.answers = [result({"datasources": datasources, "projects": projects})]
    found = list(client.vizportal.query_datasources(session))
    assert [item.project.name if item.project else None for item in found] == [project, project]


def test_pages(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [result({"moreItems": True, "totalCount": "250", "workbooks": [{"id": "1"}]})]
    page = next(client.vizportal.query_workbook_pages(session, page_size=1))
    assert (page.total_count, page.more_items, page.items[0].id) == (250, True, 1)


def test_unexpected_values_do_not_fail(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    schedule = {
        "id": {"odd": 1},
        "name": 5,
        "runNextAt": "soon",
        "priority": None,
        "parallel": "true",
        "scheduleDetails": {"startTime": "120", "recurrenceDaysOfWeek": ["MONDAY", None], "recurrenceDayOfMonth": 3},
    }
    tableau.answers = [result({"schedules": [schedule, "nonsense"]})]
    (found,) = client.vizportal.query_schedules(session)
    assert (found.id, found.name, found.run_next_at, found.priority, found.parallel) == (None, "5", None, None, True)
    assert found.schedule_details is not None
    assert found.schedule_details.start_time == 120
    assert found.schedule_details.recurrence_days_of_week == ("MONDAY",)
    assert found.schedule_details.recurrence_day_of_month == "3"
    assert found.raw == schedule


def test_token_pages(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [
        result({"moreItems": True, "nextPageToken": "t2", "users": [{"id": "1", "luid": "L-1"}]}),
        result({"moreItems": True, "nextPageToken": "t2", "users": [{"id": "2", "luid": "L-2"}]}),
    ]
    assert [user.id for user in client.vizportal.query_users(session)] == [1, 2]
    assert [request.json["params"]["pageWithToken"]["token"] for request in tableau.requests] == [None, "t2"]


def test_more_items_without_items_ends(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [result({"moreItems": True, "groups": []})]
    assert list(client.vizportal.query_groups(session)) == []
    assert len(tableau.requests) == 1


def test_find_by_luid(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.respond = lambda request: result({"projects": [{"id": "1", "luid": "AA"}, {"id": "2", "luid": "BB"}]})
    found = client.vizportal.find_project(session, "bb")
    assert found is not None
    assert found.id == 2
    assert client.vizportal.find_project(session, "CC") is None


@pytest.mark.parametrize("wrong", ["2f1c-luid", "", True, "-1", [], ["1", "x"]])
def test_wrong_ids(tableau: FakeTableau, client: TableauApiClient, session: TableauSession, wrong: object) -> None:
    with pytest.raises(ValueError):
        client.vizportal.delete_workbooks(session, wrong)  # type: ignore[arg-type]
    assert not tableau.requests


def test_actions(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.respond = lambda request: result({})
    client.vizportal.change_users_role(session, 1, SiteRoleType.VIEWER)
    assert tableau.last.json["params"] == {"siteRole": "Viewer", "userIds": ["1"]}
    client.vizportal.add_tags_to_workbooks(session, {4}, "two words")
    assert tableau.last.json["params"] == {"ids": ["4"], "tags": ['"two words"']}
    with pytest.raises(ValueError):
        client.vizportal.change_group_membership(session, 1)
    with pytest.raises(ValueError):
        client.vizportal.add_tags_to_workbooks(session, 4, [])


def test_names_as_the_server_writes_them(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [
        result({"users": [{"id": "1", "username": "ann"}]}),
        result({"groups": [{"id": "2", "groupLuid": "AB-2", "minimumSiteRole": "Viewer"}]}),
    ]
    assert [user.user_name for user in client.vizportal.query_users(session)] == ["ann"]
    group = client.vizportal.find_group(session, "ab-2")
    assert group is not None
    assert (group.id, group.luid, group.minimum_site_role) == (2, "AB-2", "Viewer")


@pytest.mark.parametrize("method", ["query_extract_refreshes_for_schedule", "query_subscriptions_for_schedule"])
def test_schedule_is_not_looked_up_on_cloud(tableau: FakeTableau, session: TableauSession, method: str) -> None:
    client = TableauApiClient(tableau.url, api_version="3.30", is_tableau_cloud=True)
    tableau.answers = [result({"tasks": [], "subscriptions": []})]
    assert list(getattr(client.vizportal, method)(session, 1)) == []
    assert len(tableau.requests) == 1
    assert "getSchedules" not in tableau.requests[0].path
    with pytest.raises(TableauOnlineNotSupportedException):
        client.vizportal.query_schedules(session)


@pytest.mark.parametrize("method", ["query_extract_refreshes_for_schedule", "query_subscriptions_for_schedule"])
def test_missing_schedule(tableau: FakeTableau, client: TableauApiClient, session: TableauSession, method: str) -> None:
    tableau.answers = [result({"schedules": []})]
    assert list(getattr(client.vizportal, method)(session, 5)) == []
    assert len(tableau.requests) == 1


def test_datasource_without_extracts(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [result({"id": "5", "hasExtracts": False})]
    assert list(client.vizportal.query_extract_refreshes_for_datasource(session, 5)) == []
    assert len(tableau.requests) == 1


@pytest.mark.parametrize("info", [{"site": {"id": "12"}}, {"site": {"id": 12}}, {"site": {}, "siteId": "12"}])
def test_site_id(tableau: FakeTableau, client: TableauApiClient, session: TableauSession, info: dict) -> None:
    tableau.answers = [result(info)]
    assert client.vizportal.get_current_site_id(session) == 12


@pytest.mark.parametrize(
    ("answer", "code"),
    [
        (result({"errors": [{"code": 59}]}), 59),
        (result({"errors": [{"code": 59}]}, 400), 59),
        (Answer("{}"), 100),
        (Answer("<html>sign in</html>"), 100),
        (Answer("[]"), 100),
        (Answer("", 500), None),
    ],
)
def test_errors(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, answer: Answer, code: int | None
) -> None:
    tableau.answers = [answer]
    with pytest.raises(TableauRequestException) as error:
        client.vizportal.delete_workbooks(session, 1)
    assert (error.value.details.code if error.value.details else None) == code
    assert len(tableau.requests) == 1


def test_reads_are_retried_and_actions_are_not(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [Answer("", 503), result({"projects": []})]
    assert list(client.vizportal.query_projects(session)) == []
    tableau.answers = [Answer("", 503)]
    with pytest.raises(TableauRequestException):
        client.vizportal.run_schedules(session, 1)
    assert len(tableau.requests) == 3


def test_method_name_stays_below_vizportal(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [result({})]
    client.vizportal.request(session, "../../x?y")
    assert tableau.last.path == "/vizportal/api/web/v1/..%2F..%2Fx%3Fy"


def test_vizportal_needs_no_rest_version(tableau: FakeTableau, session: TableauSession) -> None:
    tableau.answers = [result({"items": [{"a": 1}, {"a": 2}]})]
    client = TableauApiClient(tableau.url)
    assert list(client.vizportal.paginate(session, "getViews", "items")) == [{"a": 1}, {"a": 2}]
    assert len(tableau.requests) == 1
    assert json.loads(tableau.last.body)["params"] == {"page": {"startIndex": 0, "maxItems": 100}}
