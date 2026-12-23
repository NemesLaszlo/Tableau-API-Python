"""Calls every public method once and compares the requests with ``all_requests.txt``.

The file is the reviewed list of what the package sends. After an intended change, update it and check the diff::

    UPDATE_REQUESTS=1 python -m pytest tests/test_all_requests.py
"""

from __future__ import annotations

import enum
import inspect
import io
import json
import os
import re
import types
import typing
from collections.abc import Iterator
from datetime import time
from pathlib import Path
from typing import Any

from conftest import Answer, FakeTableau, Request, result

from tableau_api_client import DatasourceFileType, TableauApiClient, TableauSession
from tableau_api_client.clients import grantee_capabilities
from tableau_api_client.clients._base import BaseClient
from tableau_api_client.models import ts_api

GOLDEN = Path(__file__).with_name("all_requests.txt")

# One of every element an endpoint reads.
RESPONSE = """<?xml version="1.0"?><tsResponse xmlns="http://tableau.com/api">
<pagination pageNumber="1" pageSize="100" totalAvailable="1"/>
<columns><column id="c"/></columns><column id="c"/><databases><database id="d"/></databases><database id="d"/>
<tables><table id="t"/></tables><table id="t"/>
<connection id="c"/><credentials token="NEW"><site id="SITE"/><user id="USER"/></credentials><customView id="c"/>
<dataAlert id="a"/><dataQualityWarning id="q"/><datasource id="d"/><fileUpload uploadSessionId="UPLOAD"/>
<flow id="f"/><flowRun id="r"/><group id="g"/><groupSet id="g"/>
<job id="j" finishCode="0" completedAt="2026-01-01T00:00:00Z"/><linkedTask id="l"/><linkedTaskJob id="l"/>
<permissions/><project id="p"/><schedule id="s"/><serverInfo><restApiVersion>3.30</restApiVersion></serverInfo>
<site id="s"/><subscription id="s"/><tags><tag label="t"/></tags><task id="t"><extractRefresh id="e"/></task>
<user id="u"/><view id="v"/><webhook id="w"/><webhookTestResult id="w" status="200"/><workbook id="w"/>
</tsResponse>"""

VALUES: dict[str, Any] = {
    "content_type": None,  # by annotation
    "filters": [("Region", "EMEA & more")],
    "filter_expression": "name:eq:A&B",
    "sort_expression": "name:asc",
    "fields_expression": "_default_,owner.email",
    "source_stream": io.BytesIO(b"DATA"),
    "query": "query { x }",
    "tags": ["one", "two words"],
    "tags_to_add": ["one", "two words"],
    "method_name": "getAnything",
    "result_key": "items",
    "new_state": "Suspended",
}


def value_for(name: str, hint: Any, tmp_path: Path) -> Any:
    """An argument of the right type that shows its name in the request."""
    if VALUES.get(name) is not None:
        return VALUES[name]
    options = typing.get_args(hint) if typing.get_origin(hint) in (types.UnionType, typing.Union) else (hint,)
    options = tuple(option for option in options if option is not type(None))
    first = options[0]
    if first is TableauSession:
        return TableauSession(token="TOKEN", site_id="SITE", user_id="USER")
    if first is ts_api.JobType:
        return ts_api.JobType(id="JOB")
    if inspect.isclass(first) and issubclass(first, enum.Enum):
        return next(iter(first))
    if first is bool:
        return True
    if first is int:
        return 15 if name != "priority" else 50
    if first is float:
        return 1.0
    if first is time:
        return time(2, 30)
    if first is str or Path in options:
        return name.upper()
    if name == "grantee_capabilities":
        names = ts_api.CapabilityTypeName
        return [grantee_capabilities(group_id="GROUP", allow=[names.READ], deny=[names.EXPORT_DATA])]
    if name == "connections":
        login = ts_api.ConnectionCredentialsType(name="db", password="secret", embed="true")
        return [ts_api.ConnectionType(server_address="db.local", connection_credentials=login)]
    if first is ts_api.ConnectionCredentialsType:
        return ts_api.ConnectionCredentialsType(name="db", password="secret", embed="true")
    if first is ts_api.FlowRunSpecType:
        return ts_api.FlowRunSpecType(flow_id="FLOW")
    if typing.get_origin(first) is not None:  # Mapping
        return {"key": "value"}
    raise AssertionError(f"No value for {name}: {hint}")


def describe(request: Request) -> str:
    text = f"  {request.method} {request.path}"
    body = request.text
    boundary = re.search(r"boundary=(\w+)", request.headers.get("Content-Type", ""))
    if boundary:
        body = body.replace(boundary[1], "BOUNDARY")
        body = body.replace("\r\n", " ").strip()
        assert request.headers["Content-Type"].startswith("multipart/mixed")
    return text + (f"\n    {body}" if body else "")


def methods(client: TableauApiClient) -> Iterator[tuple[str, Any]]:
    for group, instance in sorted(vars(client).items()):
        if isinstance(instance, BaseClient):
            for name, function in vars(type(instance)).items():
                if not name.startswith("_") and inspect.isfunction(function):
                    assert function.__doc__, f"{group}.{name} has no documentation"
                    yield f"{group}.{name}", getattr(instance, name)


def respond(request: Request) -> Answer:
    if request.path.startswith("/vizportal"):
        return result({"moreItems": False, "schedules": [{"id": "1"}], "hasExtracts": True, "site": {"id": "7"}})
    if request.path == "/api/metadata/graphql":
        connection = {"nodes": [], "pageInfo": {"hasNextPage": False}}
        return Answer(json.dumps({"data": {"x": connection}}))
    return Answer(RESPONSE)


def test_every_method_sends_the_reviewed_request(
    tableau: FakeTableau, client: TableauApiClient, tmp_path: Path
) -> None:
    tableau.respond = respond
    lines = [
        "# Generated by test_all_requests.py. What every public method sends when all its arguments are given.",
        "",
    ]
    for full_name, method in methods(client):
        hints = typing.get_type_hints(method)
        arguments = {}
        for name, parameter in inspect.signature(method).parameters.items():
            hint = hints[name]
            if full_name.startswith("vizportal.") and (name.endswith("_id") or name.endswith("_ids")):
                arguments[name] = 11 if name.endswith("_id") else [21, "22"]
            elif full_name.startswith("vizportal.") and name in ("add_to", "remove_from"):
                arguments[name] = [31]
            elif name == "path":
                kind = next(kind for kind in ("workbook", "flow", "datasource", "file") if kind in full_name)
                extension = {"workbook": "twbx", "flow": "tflx"}.get(kind, DatasourceFileType.hyper.value)
                arguments[name] = tmp_path / f"Sales.{extension}"
                arguments[name].write_bytes(b"CONTENT")
            elif full_name == "vizportal.paginate" and name == "filters":
                arguments[name] = {"siteId": "7"}
            elif name == "destination":
                arguments[name] = tmp_path / "saved"
            elif name in ("page_size", "page_number"):
                continue
            elif parameter.default is not None or name != "grantee_capabilities":
                arguments[name] = value_for(name, hint, tmp_path)
        first = len(tableau.requests)
        returned = method(**arguments)
        if hasattr(returned, "read"):
            assert returned.read()
        elif isinstance(returned, Iterator):
            list(returned)
        sent = tableau.requests[first:]
        assert sent, f"{full_name} sent nothing"
        for request in sent:
            if request.path.startswith("/vizportal"):
                assert request.headers["Cookie"].startswith("workgroup_session_id=TOKEN; XSRF-TOKEN=")
                assert request.headers["Cookie"].endswith(request.headers["X-Xsrf-Token"])
            elif not full_name.startswith("authentication.sign_in") and "serverinfo" not in request.path:
                assert request.headers["X-Tableau-Auth"] == "TOKEN"
        lines += [full_name, *map(describe, sent)]
    text = "\n".join(lines) + "\n"
    # xsdata quotes attributes that contain quotes in another way when lxml is not installed.
    text = text.replace("'\"", '"&quot;').replace("\"'", '&quot;"')
    if os.environ.get("UPDATE_REQUESTS"):
        GOLDEN.write_text(text, encoding="utf-8", newline="\n")
    assert text == GOLDEN.read_text(encoding="utf-8")
