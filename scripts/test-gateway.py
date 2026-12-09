#!/usr/bin/env python3
"""Exercise real nginx and Consul Template with controlled HTTP fixtures."""

from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import build_opener, ProxyHandler, Request

import gateway


HTTP = build_opener(ProxyHandler({}))


def wait_for(check, description):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except (URLError, TimeoutError, FileNotFoundError):
            pass
        time.sleep(0.2)
    raise AssertionError("Timed out waiting for " + description)


class Backend(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"path": self.path, "request_id": self.headers.get("X-Request-ID")}).encode()
        self.send_response(200)
        self.send_header("X-Request-ID", self.headers.get("X-Request-ID", ""))
        self.send_header("X-Served-By", "test/" + str(self.server.server_port))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class Catalog:
    def __init__(self):
        self.items = []
        self.index = 1
        self.condition = threading.Condition()

    def update(self, items):
        with self.condition:
            self.items = items
            self.index += 1
            self.condition.notify_all()


def agent_handler(catalog):
    class Agent(BaseHTTPRequestHandler):
        def do_GET(self):
            uri = urlsplit(self.path)
            query = parse_qs(uri.query, keep_blank_values=True)
            with catalog.condition:
                if uri.path == "/v1/agent/self":
                    data = {"Config": {"Datacenter": "dc1", "NodeName": "test"}}
                elif uri.path == "/v1/health/service/pie-worker":
                    if int(query.get("index", ["0"])[0]) >= catalog.index:
                        catalog.condition.wait(timeout=1)
                    data = [
                        item for item in catalog.items
                        if ("tag" not in query or query["tag"][0] in item["Service"]["Tags"])
                        and ("passing" not in query
                             or all(check["Status"] == "passing" for check in item["Checks"]))
                    ]
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
                current_index = catalog.index
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("X-Consul-Index", str(current_index))
            self.send_header("X-Consul-Knownleader", "true")
            self.send_header("X-Consul-Lastcontact", "0")
            self.end_headers()
            try:
                self.wfile.write(json.dumps(data).encode())
            except BrokenPipeError:
                pass

        def log_message(self, *args):
            pass
    return Agent


def service(port, design="B", tags=("search",), ready=True):
    return {
        "Node": {"Node": "test", "Address": "127.0.0.1", "Datacenter": "dc1"},
        "Service": {"ID": str(port), "Service": "pie-worker", "Tags": list(tags),
                    "Address": "127.0.0.1", "Port": port, "Meta": {"design": design}},
        "Checks": [{"CheckID": "service:" + str(port), "ServiceID": str(port),
                    "Node": "test", "Status": "passing" if ready else "critical"}],
    }


def main():
    gateway.executable("nginx")
    gateway.executable("consul-template")
    # Reserving a socket also gives the test a currently free gateway port.
    import socket
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]

    def request(path, method="GET", request_id=None):
        req = Request(f"http://127.0.0.1:{port}" + path, method=method,
                      headers={"X-Request-ID": request_id} if request_id else {})
        try:
            response = HTTP.open(req, timeout=3)
        except HTTPError as error:
            response = error
        with response:
            return response.status, response.headers, response.read().decode()

    with tempfile.TemporaryDirectory(prefix="s3-gateway-test-") as directory, ExitStack() as stack:
        def serve(handler):
            server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            stack.callback(server.server_close)
            stack.callback(server.shutdown)
            return server

        first = serve(Backend)
        second = serve(Backend)
        catalog = Catalog()
        agent = serve(agent_handler(catalog))
        catalog.update([service(first.server_port), service(second.server_port),
                        service(1, design="A"), service(2, tags=("crawl",)), service(3, ready=False)])
        runtime = Path(directory) / "runtime"
        log = stack.enter_context((Path(directory) / "supervisor.log").open("w+"))
        process = subprocess.Popen(
            [sys.executable, str(Path(__file__).with_name("gateway.py")), "--design", "B",
             "--port", str(port), "--consul", f"http://127.0.0.1:{agent.server_port}",
             "--run-dir", str(runtime)], stdout=log, stderr=subprocess.STDOUT)
        stack.callback(gateway.stop, process)
        try:
            wait_for(lambda: request("/api/search?q=sea")[0] == 200, "gateway startup")
            cases = [
                ("/api/search?q=sea&language=en&offset=2", {"q": ["sea"], "language": ["en"], "offset": ["2"]}),
                ("/documents/sea+ship", {"q": ["sea ship"]}),
                ("/documents/caf%C3%A9+mar", {"q": ["café mar"]}),
                ("/documents/a%26b+c?limit=2", {"q": ["a&b c"], "limit": ["2"]}),
            ]
            for path, expected in cases:
                status, headers, body = request(path)
                assert status == 200, (path, status, body)
                payload = json.loads(body)
                translated = urlsplit(payload["path"])
                assert translated.path == "/search"
                assert parse_qs(translated.query) == expected
                assert len(headers.get_all("X-Request-ID")) == 1
                assert payload["request_id"] == headers["X-Request-ID"]
                assert headers["X-Served-By"].startswith("test/")

            supplied_id = "benchmark-42"
            status, headers, body = request("/api/search?q=sea", request_id=supplied_id)
            assert status == 200 and headers["X-Request-ID"] == supplied_id
            assert json.loads(body)["request_id"] == supplied_id
            status, headers, body = request("/documents/sea+ship", request_id=supplied_id)
            assert status == 200 and headers["X-Request-ID"] == supplied_id
            assert json.loads(body)["request_id"] == supplied_id

            for path in ("/health/live", "/health/ready", "/status", "/admin/jobs",
                         "/internal/index/export", "/search", "/api/search/extra"):
                assert request(path)[0] == 404, path
            assert request("/documents/sea")[0] == 400
            assert request("/api/search?q=sea", "POST")[0] == 405
            assert request("/documents/sea+ship", "POST")[0] == 405
            seen = {request("/api/search?q=sea")[1]["X-Served-By"] for _ in range(8)}
            assert seen == {f"test/{first.server_port}", f"test/{second.server_port}"}, seen

            # A critical check removes the first backend while keeping its registration.
            catalog.update([service(first.server_port, ready=False), service(second.server_port)])
            wait_for(lambda: f"127.0.0.1:{first.server_port}" not in (runtime / "nginx.conf").read_text(),
                     "unready backend removal")
            time.sleep(0.4)
            assert {request("/api/search?q=sea")[1]["X-Served-By"] for _ in range(5)} == {
                f"test/{second.server_port}"}
            catalog.update([])
            wait_for(lambda: request("/api/search?q=sea")[0] == 503, "empty pool response")
            assert request("/documents/sea+ship")[0] == 503
            catalog.update([service(first.server_port)])
            wait_for(lambda: request("/api/search?q=sea")[0] == 200, "backend recovery")
            events = [json.loads(line) for line in (runtime / "logs/membership.jsonl").read_text().splitlines()]
            assert any(event["backends"] == [] for event in events)
            records = [json.loads(line) for line in (runtime / "logs/access.jsonl").read_text().splitlines()]
            assert any(record["served_by"] == f"test/{second.server_port}" for record in records)
            assert sum(record["request_id"] == supplied_id for record in records) >= 2
            print("PASS: public routes, encoding, filters, identities, private routes, methods, "
                  "role/design/health filtering, reload, empty pool and recovery")
        except Exception:
            log.flush()
            print((Path(directory) / "supervisor.log").read_text(), file=sys.stderr)
            for name in ("template.log", "nginx-process.log", "error.log"):
                path = runtime / "logs" / name
                if path.exists():
                    print(path.read_text()[-4000:], file=sys.stderr)
            raise


if __name__ == "__main__":
    main()
