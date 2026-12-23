"""Read-only checks against a real Tableau Server or Tableau Cloud. Skipped unless these variables are set:

TABLEAU_URL, TABLEAU_TOKEN_NAME, TABLEAU_TOKEN_SECRET and, except for the Default site, TABLEAU_SITE.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest

from tableau_api_client import TableauApiClient, TableauSession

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
    for page in (client.vizportal.query_workbook_pages, client.vizportal.query_datasource_pages):
        for item in next(page(session, page_size=5)).items:
            assert item.id is not None
            assert item.luid
            assert item.owner is not None
            assert item.project is not None
    assert all(user.id for user in client.vizportal.query_users(session))
    assert all(group.id for group in client.vizportal.query_groups(session))
