"""Read-only checks against a real Tableau Server or Tableau Cloud. Skipped unless these variables are set:

TABLEAU_URL, TABLEAU_TOKEN_NAME, TABLEAU_TOKEN_SECRET and, except for the Default site, TABLEAU_SITE.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any

import pytest

from tableau_api_client import TableauApiClient, TableauSession
from tableau_api_client.vizportal import VizPortalPage

URL = os.environ.get("TABLEAU_URL", "")
pytestmark = pytest.mark.skipif(not URL, reason="TABLEAU_URL is not set")


@pytest.fixture(scope="module")
def client() -> Iterator[TableauApiClient]:
    with TableauApiClient(URL) as client:
        yield client


@pytest.fixture(scope="module")
def session(client: TableauApiClient) -> Iterator[TableauSession]:
    name, secret = os.environ["TABLEAU_TOKEN_NAME"], os.environ["TABLEAU_TOKEN_SECRET"]
    with client.authentication.sign_in_with_pat(name, secret, os.environ.get("TABLEAU_SITE", "")) as session:
        yield session


def test_rest_lists(client: TableauApiClient, session: TableauSession) -> None:
    for method in (
        client.projects.query_projects,
        client.workbooks_views.query_workbooks_for_site,
        client.datasources.query_data_sources,
        client.sites.query_views_for_site,
        client.users_groups.get_users_on_site,
        client.users_groups.query_groups,
    ):
        _, items = method(session, page_size=5)
        assert all(item.id for item in items)


def test_vizportal_agrees_with_rest(client: TableauApiClient, session: TableauSession) -> None:
    assert client.vizportal.get_current_site_id(session) is not None
    rest = {project.id for project in client.paginate(client.projects.query_projects, session)}
    assert rest <= {project.luid for project in client.vizportal.query_projects(session)}


def test_vizportal_lists(client: TableauApiClient, session: TableauSession) -> None:
    pages: list[VizPortalPage[Any]] = [
        next(client.vizportal.query_workbook_pages(session, page_size=5)),
        next(client.vizportal.query_datasource_pages(session, page_size=5)),
    ]
    for page in pages:
        for item in page.items:
            assert item.id is not None
            assert item.luid
            assert item.owner is not None
            assert item.owner.user_name
            in_project = [
                int(content_id)
                for container in page.raw["containers"]
                if container["type"] == "PROJECT"
                for ids in container["contents"].values()
                for content_id in ids
            ]
            assert (item.project is not None) == bool({item.id, getattr(item, "datasource_id", None)} & {*in_project})
    assert all(user.id and user.luid and user.user_name for user in client.vizportal.query_users(session))
    assert all(group.id and group.luid for group in client.vizportal.query_groups(session))


def test_tasks_of_a_schedule(client: TableauApiClient, session: TableauSession) -> None:
    first = next(client.vizportal.paginate(session, "getExtractTasks", "tasks"), None)
    if first is None:
        pytest.skip("The site has no extract refreshes")
    found = client.vizportal.query_extract_refreshes_for_schedule(session, first["scheduleId"])
    assert int(first["id"]) in {task.id for task in found}
    assert list(client.vizportal.query_extract_refreshes_for_schedule(session, 999_999_999)) == []


def test_answers_fit_the_models(client: TableauApiClient, session: TableauSession) -> None:
    # An enum value that the models do not know is a warning, and pytest turns warnings into errors.
    client.metadata.query_databases(session)
    client.metadata.query_tables(session)
    client.data_alerts.query_data_alerts(session)
    client.jobs_tasks_schedules.get_extract_refresh_tasks(session)
    client.jobs_tasks_schedules.query_jobs(session)
