"""Behavior shared by all REST calls: versions, checks, errors, redirects, retries, sessions."""

from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from xml.etree import ElementTree

import pytest
import requests
from conftest import Answer, FakeTableau, xml
from xsdata.exceptions import ConverterWarning

from tableau_api_client import (
    DataAlertTypeFrequency,
    ServerInfo,
    TableauApiClient,
    TableauApiVersionException,
    TableauException,
    TableauOnlineNotSupportedException,
    TableauRequestException,
    TableauResponseException,
    TableauSession,
)

ERROR = '<error code="404006"><summary>Not Found</summary><detail>Workbook w1 is gone.</detail></error>'


def server_info(version: str) -> Answer:
    return xml(f"<serverInfo><restApiVersion>{version}</restApiVersion></serverInfo>")


# Construction and versions


@pytest.mark.parametrize("uri", ["", "  ", "ftp://x", "https://"])
def test_invalid_address(uri: str) -> None:
    with pytest.raises(ValueError):
        TableauApiClient(uri)


@pytest.mark.parametrize("version", ["three", "3.x", "1.9", "3.1.2"])
def test_invalid_version(version: str) -> None:
    with pytest.raises(ValueError):
        TableauApiClient("https://x", api_version=version)


def test_version_numbers_are_not_compared_as_decimals() -> None:
    assert TableauApiClient("https://x", api_version="3.4").api_version == (3, 4)
    assert TableauApiClient("https://x", api_version="3.23").api_version == (3, 23)


def test_newer_version_is_clamped(caplog: pytest.LogCaptureFixture) -> None:
    assert TableauApiClient("https://x", api_version="9.9").api_version == TableauApiClient.MAX_VERSION
    assert "newer than this package" in caplog.text


@pytest.mark.parametrize(("server", "used"), [("3.19", (3, 19)), ("3.99", (3, 30)), ("2.8", (2, 8))])
def test_version_is_negotiated_once(tableau: FakeTableau, server: str, used: tuple[int, int]) -> None:
    client = TableauApiClient(tableau.url)
    assert not tableau.requests
    tableau.respond = lambda request: server_info(server)
    with ThreadPoolExecutor(8) as pool:
        assert set(pool.map(lambda _: client.api_version, range(8))) == {used}
    assert [request.path for request in tableau.requests] == ["/api/2.4/serverinfo"]


def test_server_without_serverinfo(tableau: FakeTableau) -> None:
    tableau.answers = [Answer("", 404)]
    assert TableauApiClient(tableau.url).api_version == (2, 3)


@pytest.mark.parametrize("value", [30, 30.0, timedelta(seconds=30)])
def test_timeout(value: float | timedelta) -> None:
    client = TableauApiClient("https://x", timeout=value)
    assert client.timeout == timedelta(seconds=30)
    client.timeout = 5
    assert client.timeout == timedelta(seconds=5)
    with pytest.raises(ValueError):
        client.timeout = 0


def test_address_loses_credentials_and_path(tableau: FakeTableau) -> None:
    client = TableauApiClient(f"http://user:pw@127.0.0.1:{tableau.port}/#/site/x", api_version="3.0")
    tableau.answers = [server_info("3.0")]
    client.server.server_info()
    assert tableau.last.path == "/api/3.0/serverinfo"
    assert "pw" not in repr(client)
    assert "Authorization" not in tableau.last.headers


# Checks before a request


def test_endpoint_newer_than_the_version(tableau: FakeTableau, session: TableauSession) -> None:
    client = TableauApiClient(tableau.url, api_version="3.4")
    with pytest.raises(TableauApiVersionException) as error:
        client.webhooks.query_webhooks(session)
    assert error.value.version_required == (3, 6)
    assert str(error.value) == "'webhooks.query_webhooks' needs Tableau REST API 3.6, but this client speaks 3.4"
    assert not tableau.requests


def test_version_check_can_be_a_warning(
    tableau: FakeTableau, session: TableauSession, caplog: pytest.LogCaptureFixture
) -> None:
    client = TableauApiClient(tableau.url, api_version="3.4", strict_api_version_check=False)
    client.webhooks.query_webhooks(session)
    assert "needs Tableau REST API 3.6" in caplog.text


@pytest.mark.parametrize(
    ("uri", "cloud"),
    [("https://10ax.online.tableau.com", True), ("https://tableau.com.evil.org", False), ("https://bi.org", False)],
)
def test_cloud_is_recognized(uri: str, cloud: bool) -> None:
    assert TableauApiClient(uri).is_tableau_cloud is cloud


def test_server_only_endpoint_on_cloud(tableau: FakeTableau, session: TableauSession) -> None:
    client = TableauApiClient(tableau.url, api_version="3.30", is_tableau_cloud=True)
    with pytest.raises(TableauOnlineNotSupportedException, match=r"sites\.query_sites"):
        client.sites.query_sites(session)
    assert not tableau.requests


@pytest.mark.parametrize("value", ["", "  ", None])
def test_required_argument(client: TableauApiClient, session: TableauSession, value: str) -> None:
    with pytest.raises(ValueError, match="workbook_id"):
        client.workbooks_views.query_workbook(session, value)


@pytest.mark.parametrize("value", [".", ".."])
def test_id_that_would_change_the_path(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, value: str
) -> None:
    with pytest.raises(ValueError, match="request path"):
        client.projects.delete_project(session, value)
    assert not tableau.requests


@pytest.mark.parametrize("arguments", [{"page_size": 0}, {"page_size": 1001}, {"page_number": 0}])
def test_page_range(client: TableauApiClient, session: TableauSession, arguments: dict[str, int]) -> None:
    with pytest.raises(ValueError, match="page_"):
        client.projects.query_projects(session, **arguments)


def test_session_without_site(client: TableauApiClient) -> None:
    with pytest.raises(ValueError, match="site_id"):
        client.projects.query_projects(TableauSession(token="T"))


# Requests and answers


def test_values_are_escaped(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    client.workbooks_views.delete_tag_from_workbook(session, "w1", "a/b c?#é")
    assert tableau.last.path.endswith("/workbooks/w1/tags/a%2Fb%20c%3F%23%C3%A9")
    tableau.answers = [xml("<projects/>")]
    client.projects.query_projects(session, filter_expression="name:eq:R&D+1,ownerName:eq:Ö")
    assert tableau.last.path.endswith("filter=name:eq:R%26D%2B1,ownerName:eq:%C3%96")


def test_unknown_elements_are_ignored(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [xml('<future x="1"/><workbook id="w1" futureFlag="yes"><futureChild/></workbook>')]
    assert client.workbooks_views.query_workbook(session, "w1").id == "w1"


def test_old_namespace(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [
        Answer(
            '<tsResponse xmlns="http://tableausoftware.com/api"><serverInfo>'
            "<restApiVersion>2.3</restApiVersion></serverInfo></tsResponse>"
        )
    ]
    assert client.server.server_info().rest_api_version == "2.3"


@pytest.mark.parametrize("body", ["<html>login</html>", "not xml", "<tsResponse"])
def test_answer_that_is_not_tableaus(tableau: FakeTableau, client: TableauApiClient, body: str) -> None:
    tableau.answers = [Answer(body)]
    with pytest.raises(TableauResponseException):
        client.server.server_info()


def test_error_details(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [xml(ERROR, 404)]
    with pytest.raises(TableauRequestException) as error:
        client.workbooks_views.query_workbook(session, "w1")
    assert error.value.status_code == 404
    assert error.value.has_details
    assert error.value.details is not None
    assert error.value.details.code == 404006
    assert "Workbook w1 is gone." in str(error.value)
    assert isinstance(error.value, TableauException)


def test_error_from_a_proxy(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [Answer("<html>Bad <b>request</html>", 400)]
    with pytest.raises(TableauRequestException) as error:
        client.workbooks_views.query_workbook(session, "w1")
    assert not error.value.has_details


def test_cookies_are_not_kept(tableau: FakeTableau, client: TableauApiClient) -> None:
    info = server_info("3.30")
    tableau.answers = [Answer(info.body, 200, {"Set-Cookie": "workgroup_session_id=OTHER; Path=/"}), info]
    client.server.server_info()
    client.server.server_info()
    assert "Cookie" not in tableau.last.headers


def test_secrets_are_not_logged(
    tableau: FakeTableau, client: TableauApiClient, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, "tableau_api_client")
    tableau.answers = [xml('<credentials token="SECRET-TOKEN"><site id="s"/><user id="u"/></credentials>')]
    session = client.authentication.sign_in("joe", "SECRET-PASSWORD")
    client.projects.delete_project(session, "p1")
    assert "auth/signin" in caplog.text
    assert "SECRET" not in caplog.text
    assert "SECRET" not in repr(session)


def test_generic_request(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    tableau.answers = [xml('<personalAccessTokens/><user id="u1"/>')]
    answer = client.request("GET", session, "sites", session.site_id, "a b", params=[("x", True), ("y", None)])
    assert tableau.last.path == "/api/3.30/sites/SITE/a%20b?x=true"
    assert answer.user is not None
    assert answer.user.id == "u1"


# Pages


def test_paginate(tableau: FakeTableau, client: TableauApiClient, session: TableauSession) -> None:
    def page(number: int, *names: str) -> Answer:
        projects = "".join(f'<project id="{name}" name="{name}"/>' for name in names)
        head = f'<pagination pageNumber="{number}" pageSize="2" totalAvailable="3"/>'
        return xml(f"{head}<projects>{projects}</projects>")

    tableau.answers = [page(1, "a", "b"), page(2, "c")]
    projects = client.paginate(client.projects.query_projects, session, page_size=2, sort_expression="name:asc")
    assert [project.name for project in projects] == ["a", "b", "c"]
    assert [request.path.partition("?")[2] for request in tableau.requests] == [
        "pageSize=2&pageNumber=1&sort=name:asc",
        "pageSize=2&pageNumber=2&sort=name:asc",
    ]


def test_paginate_stops_at_an_empty_page(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [xml('<pagination pageNumber="1" pageSize="100" totalAvailable="5"/><projects/>')]
    assert list(client.paginate(client.projects.query_projects, session)) == []
    assert len(tableau.requests) == 1


# Redirects


def test_redirect_on_the_same_host_keeps_method_and_body(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [Answer("", 302, {"Location": "/moved?x=1"}), xml('<project id="p1"/>')]
    client.projects.create_project(session, "New")
    first, second = tableau.requests
    assert (second.method, second.path) == ("POST", "/moved?x=1")
    assert second.body == first.body
    assert second.headers["X-Tableau-Auth"] == "TOKEN"


def test_redirect_to_another_host_does_not_get_the_token(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    other = f"http://localhost:{tableau.port}"
    tableau.answers = [Answer("", 307, {"Location": f"{other}/login?secret=1"})]
    with pytest.raises(TableauRequestException) as error:
        client.projects.query_projects(session)
    assert error.value.redirect_target == other
    assert len(tableau.requests) == 1


def test_redirect_to_another_host_does_not_get_the_password(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [Answer("", 307, {"Location": f"http://localhost:{tableau.port}/x"})]
    with pytest.raises(TableauRequestException):
        client.authentication.sign_in("joe", "pw")
    assert len(tableau.requests) == 1


def test_anonymous_request_may_change_host(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [Answer("", 301, {"Location": f"http://localhost:{tableau.port}/x"}), server_info("3.20")]
    assert client.server.server_info().rest_api_version == "3.20"


def test_endless_redirect(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.respond = lambda request: Answer("", 302, {"Location": request.path})
    with pytest.raises(TableauRequestException):
        client.server.server_info()
    assert len(tableau.requests) == 6


# Retries


def test_read_is_retried(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [Answer("", 503), Answer("", 429), server_info("3.30")]
    assert client.server.server_info().rest_api_version == "3.30"
    assert len(tableau.requests) == 3


def test_retries_end(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.respond = lambda request: xml(ERROR, 503)
    with pytest.raises(TableauRequestException) as error:
        client.server.server_info()
    assert error.value.status_code == 503
    assert error.value.has_details
    assert len(tableau.requests) == 4


def test_write_is_not_repeated_after_a_server_error(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [Answer("", 503)]
    with pytest.raises(TableauRequestException):
        client.projects.create_project(session, "New")
    assert len(tableau.requests) == 1


def test_write_is_repeated_when_throttled(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [Answer("", 429, {"Retry-After": "0"}), xml('<project id="p1"/>')]
    assert client.projects.create_project(session, "New").id == "p1"


def test_long_retry_after_is_raised(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [Answer("", 429, {"Retry-After": "3600"})]
    with pytest.raises(TableauRequestException) as error:
        client.server.server_info()
    assert error.value.retry_after == 3600
    assert "retry after 3600 s" in str(error.value)


def test_unreachable_server_raises_the_error_of_requests(tableau: FakeTableau) -> None:
    client = TableauApiClient(tableau.url, api_version="3.30", max_retries=1, max_retry_wait=0)
    tableau.close()
    with pytest.raises(requests.ConnectionError):
        client.server.server_info()


# Sessions


def test_sign_in_and_automatic_sign_out(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [xml('<credentials token="T1"><site id="s1" contentUrl="x"/><user id="u1"/></credentials>')]
    with client.authentication.sign_in_with_pat("pat", "secret", "x") as session:
        assert (session.token, session.site_id, session.user_id, session.user_name) == ("T1", "s1", "u1", "pat")
    assert tableau.last.path == "/api/3.30/auth/signout"
    assert tableau.last.headers["X-Tableau-Auth"] == "T1"


def test_failed_sign_out_does_not_hide_the_error(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [xml('<credentials token="T1"><site id="s1"/><user id="u1"/></credentials>'), Answer("", 401)]
    with pytest.raises(KeyError), client.authentication.sign_in("joe", "pw"):
        raise KeyError


def test_one_client_serves_many_threads(tableau: FakeTableau, client: TableauApiClient) -> None:
    barrier = threading.Barrier(8, timeout=10)
    tableau.respond = lambda request: xml(f'<user id="{request.headers["X-Tableau-Auth"]}"/>')

    def query(number: int) -> bool:
        barrier.wait()
        session = TableauSession(token=f"T{number}", site_id="s")
        return all(client.users_groups.query_user(session, "me").id == f"T{number}" for _ in range(10))

    with ThreadPoolExecutor(8) as pool:
        assert all(pool.map(query, range(8)))


def test_server_info_model(tableau: FakeTableau, client: TableauApiClient) -> None:
    tableau.answers = [xml('<serverInfo><productVersion build="1.2">2026.3</productVersion></serverInfo>')]
    info = client.server.server_info()
    assert isinstance(info, ServerInfo)
    assert info.product_version is not None
    assert (info.product_version.value, info.product_version.build) == ("2026.3", "1.2")


def test_unknown_enum_value_is_kept_as_text(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [xml('<user id="u1" siteRole="FutureRole"/>')]
    with pytest.warns(ConverterWarning, match="FutureRole"):
        assert client.users_groups.query_user(session, "u1").site_role == "FutureRole"


@pytest.mark.parametrize("value", ["daily", "Daily", "DAILY"])
def test_enum_values_in_another_case(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession, value: str
) -> None:
    tableau.answers = [xml(f'<dataAlert id="a1" frequency="{value}"/>')]
    assert client.data_alerts.query_data_alert(session, "a1").frequency is DataAlertTypeFrequency.DAILY


def test_tags_that_tableau_would_split_are_quoted(
    tableau: FakeTableau, client: TableauApiClient, session: TableauSession
) -> None:
    tableau.answers = [xml("<tags/>")]
    client.workbooks_views.add_tags_to_workbook(session, "w1", ["one", "two words", "a,b", '"is quoted"'])
    labels = [tag.get("label") for tag in ElementTree.fromstring(tableau.requests[0].body).iter("tag")]
    assert labels == ["one", '"two words"', '"a,b"', '"is quoted"']
