"""A local HTTP server that plays Tableau, so the tests need neither a Tableau Server nor a network."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tableau_api_client import TableauApiClient, TableauSession


@dataclass
class Request:
    """A request the server received."""

    method: str
    path: str
    headers: dict[str, str]
    body: bytes

    @property
    def text(self) -> str:
        return self.body.decode()

    @property
    def json(self) -> dict:
        return json.loads(self.body)


@dataclass
class Answer:
    """What the server answers."""

    body: bytes | str = b""
    status: int = 200
    headers: dict[str, str] = field(default_factory=dict)


def xml(content: str, status: int = 200, **headers: str) -> Answer:
    """A tsResponse document."""
    body = f'<?xml version="1.0"?><tsResponse xmlns="http://tableau.com/api">{content}</tsResponse>'
    return Answer(body, status, {"Content-Type": "application/xml", **headers})


def result(content: dict, status: int = 200) -> Answer:
    """A VizPortal answer."""
    return Answer(json.dumps({"result": content}), status, {"Content-Type": "application/json"})


class FakeTableau:
    """Answers with ``answers`` one after another, or with ``respond`` once they are used up."""

    def __init__(self) -> None:
        self.requests: list[Request] = []
        self.answers: list[Answer] = []
        self.respond: Callable[[Request], Answer] = lambda request: xml("")
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def handle_any(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                request = Request(self.command, self.path, dict(self.headers), self.rfile.read(length))
                fake.requests.append(request)
                answer = fake.answers.pop(0) if fake.answers else fake.respond(request)
                body = answer.body.encode() if isinstance(answer.body, str) else answer.body
                self.send_response(answer.status)
                for name, value in answer.headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = do_PUT = do_DELETE = handle_any

            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()

    @property
    def last(self) -> Request:
        return self.requests[-1]

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def tableau() -> Iterator[FakeTableau]:
    fake = FakeTableau()
    yield fake
    fake.close()


@pytest.fixture
def client(tableau: FakeTableau) -> Iterator[TableauApiClient]:
    with TableauApiClient(tableau.url, api_version="3.30", max_retry_wait=0) as client:
        yield client


@pytest.fixture
def session() -> TableauSession:
    return TableauSession(token="TOKEN", site_id="SITE", user_id="USER")
