"""A local HTTP server that serves one body, with ranges, and records the requests."""

import re
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

BODY = bytes(range(256)) * 40  # 10240 bytes


class FileServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), Handler)
        self.delay = 0.0  # seconds before the answer to a GET
        self.requests: list[tuple[str, str, dict[str, str]]] = []

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.server_port}/{path}"

    def gets(self) -> int:
        return sum(method == "GET" for method, _, _ in self.requests)

    def handle_error(self, request: object, client_address: object) -> None:
        """A cancelled download closes its connections: nothing to print."""


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: FileServer

    def answer(self, status: int, body: bytes, headers: dict[str, str]) -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers.items():
            self.send_header(name, value)
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)

    def do_HEAD(self) -> None:
        headers = {name.lower(): value for name, value in self.headers.items()}
        self.server.requests.append((self.command, self.path, headers))
        if self.path.startswith("/missing"):
            self.answer(404, b"", {})
            return
        wanted = re.fullmatch(r"bytes=(\d+)-(\d+)", headers.get("range", ""))
        if wanted is None:
            self.answer(200, BODY, {"Accept-Ranges": "bytes"})
            return
        start, end = int(wanted[1]), int(wanted[2])
        self.answer(206, BODY[start : end + 1], {"Content-Range": f"bytes {start}-{end}/{len(BODY)}"})

    def do_GET(self) -> None:
        time.sleep(self.server.delay)
        self.do_HEAD()

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def server() -> Iterator[FileServer]:
    with FileServer() as http_server:
        thread = threading.Thread(target=http_server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        yield http_server
        http_server.shutdown()
        thread.join()
