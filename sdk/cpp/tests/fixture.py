"""Synthetic localhost peer for native REST binding tests.

用于原生 REST 绑定测试的模拟本地回环对端。
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
import time
from urllib.parse import urlsplit

BASE = "/v1/tenants/tenant-a/worlds/world-a/channels"


class Peer(BaseHTTPRequestHandler):
    outage_requests = 0

    def log_message(self, *args):
        pass

    def reply(self, status, value, **headers):
        raw = json.dumps(value, ensure_ascii=False).encode() if not isinstance(value, bytes) else value
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        for name, header in headers.items():
            self.send_header(name, header)
        self.end_headers()
        try:
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def route(self):
        # This peer accepts only synthetic credentials and uses no real service data.
        # 此测试对端仅接受模拟凭据，不使用真实服务数据。
        if self.headers.get_all("Authorization") != ["Bearer synthetic.native.token"]:
            self.reply(401, {"reason": "unauthenticated", "retry": "no_retry"})
            return None
        url = urlsplit(self.path)
        if not url.path.startswith(f"{BASE}/") or not url.path.endswith("/messages"):
            self.reply(404, {"reason": "not_found", "retry": "no_retry"})
            return None
        return url.path.removeprefix(f"{BASE}/").removesuffix("/messages"), url.query

    def do_POST(self):
        route = self.route()
        if route is None:
            return
        name, query = route
        if query or self.headers.get_all("Idempotency-Key") != ["send-01"] or self.headers.get("Content-Type") != "application/json":
            self.reply(400, {"reason": "invalid_request", "retry": "no_retry"})
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if name == "outage":
            type(self).outage_requests += 1
            if type(self).outage_requests == 1:
                self.reply(503, {"reason": "unavailable", "retry": "retry_with_backoff"})
            else:
                self.reply(409, {"reason": "conflict", "retry": "no_retry"})
        elif name == "duplicate":
            self.reply(202, b'{"messageId":"a","messageId":"b","milestones":["DELIVERY_MILESTONE_ACCEPTED"]}')
        elif name == "false-evidence":
            self.reply(202, {"messageId": "stable-1", "milestones": ["DELIVERY_MILESTONE_READ"]})
        elif name == "oversized":
            self.reply(202, b" " * 65537)
        elif name == "deep":
            self.reply(202, b"[" * 40 + b"0" + b"]" * 40)
        elif name == "chat" and body == {"body": "原文😀"}:
            self.reply(202, {"messageId": "stable-1", "milestones": ["DELIVERY_MILESTONE_ACCEPTED"]})
        else:
            self.reply(400, {"reason": "invalid_request", "retry": "no_retry"})

    def do_GET(self):
        route = self.route()
        if route is None:
            return
        name, query = route
        if self.headers.get("Idempotency-Key") is not None:
            self.reply(400, {"reason": "invalid_request", "retry": "no_retry"})
        elif name in ("absent", "concealed"):
            self.reply(404, {"reason": "not_found", "retry": "no_retry"})
        elif name == "redirect":
            self.reply(302, {}, Location=f"{BASE}/chat/messages?pageSize=20")
        elif name == "slow":
            time.sleep(0.4)
            self.reply(200, {"messages": []})
        elif name == "invalid-date":
            self.reply(200, {"messages": [{"messageId": "stable-1", "body": "synthetic", "acceptedAt": "2026-02-30T00:00:00Z"}]})
        elif name == "chat" and query == "pageSize=20":
            self.reply(200, {
                "messages": [{"messageId": "stable-1", "body": "原文😀", "acceptedAt": "2026-12-11T12:00:00.000000007Z"}],
                "nextPageToken": "opaque.page_2",
            })
        elif name == "chat" and query == "pageSize=20&pageToken=opaque.page_2":
            self.reply(200, {"messages": []})
        else:
            self.reply(400, {"reason": "invalid_request", "retry": "no_retry"})


def run_smoke(executable, timeout=15):
    if not executable.is_absolute() or not executable.is_file():
        raise ValueError("supply the absolute native smoke executable")
    Peer.outage_requests = 0
    with tempfile.TemporaryDirectory(prefix="nexvox-cpp-fixture-") as scratch:
        # Use only owned credentials and paths. Retain Windows host essentials, not its PATH.
        # 仅使用本地夹具的凭据和路径。保留 Windows 必需的系统信息，而非 PATH。
        env = {name: scratch for name in ("HOME", "USERPROFILE", "TMPDIR", "TEMP", "TMP")}
        if os.name == "nt" and os.environ.get("SystemRoot"):
            env["SystemRoot"] = os.environ["SystemRoot"]
        with ThreadingHTTPServer(("127.0.0.1", 0), Peer) as server:
            origin = f"http://127.0.0.1:{server.server_port}"
            worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
            worker.start()
            try:
                child = subprocess.run(
                    [str(executable), origin], cwd=scratch, env=env,
                    check=False, shell=False, timeout=timeout,
                )
                return child.returncode
            finally:
                server.shutdown()
                worker.join(timeout=1)
                if worker.is_alive():
                    raise RuntimeError("fixture worker did not shut down")


if __name__ == "__main__":
    try:
        if len(sys.argv) != 2:
            raise ValueError("supply the absolute native smoke executable")
        sys.exit(run_smoke(Path(sys.argv[1])))
    except (subprocess.TimeoutExpired, OSError, RuntimeError, ValueError):
        sys.exit("native loopback fixture did not complete")
