"""HTTP-приёмник webhook для E2E-тестов: реальный сокет на localhost."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from typing import cast

import pytest


class _HookServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _HookHandler)
        self.requests: list[dict] = []
        self.responses: list[int] = []


class _HookHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length)
        server = cast(_HookServer, self.server)
        server.requests.append(json.loads(raw))
        status = server.responses.pop(0) if server.responses else 200

        self.send_response(status)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, format: str, *args: object) -> None:
        return None


@pytest.fixture
def webhook():
    """Поднимает приёмник и отдаёт его адрес, полученные запросы и очередь ответов."""
    server = _HookServer()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]

    holder = SimpleNamespace(
        url=lambda path="/hook": f"http://127.0.0.1:{port}{path}",
        requests=server.requests,
        responses=server.responses,
    )

    yield holder

    server.shutdown()
    server.server_close()
