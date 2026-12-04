# Copyright (c) 2026 Databricks, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Retry kwargs: validation, and loopback checks that they reach the kernel.

A local HTTP server answers session creation, so no workspace is needed.
"""

from __future__ import annotations

import math
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import databricks_sql_kernel as k

SESSION_ID = "00000000-0000-0000-0000-000000000001"


@contextmanager
def session_server(reply):
    """Serve session creation; `reply(n)` gives `(status, headers)` for the n-th try."""
    attempts = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            status, headers = 200, {}
            if self.path.split("?")[0].endswith("/sessions"):
                status, headers = reply(len(attempts))
                attempts.append(self.command)
            body = (
                b'{"session_id": "%s"}' % SESSION_ID.encode() if status == 200 else b"{}"
            )
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_DELETE = do_POST

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", attempts
    finally:
        server.shutdown()
        server.server_close()


def _open(host="x.databricks.com", **kwargs):
    return k.Session(
        host=host,
        http_path="/sql/1.0/warehouses/abc",
        access_token="dapi-test",
        telemetry_enabled=False,
        request_timeout_secs=5,
        **kwargs,
    )


@pytest.mark.parametrize(
    "name", ["retry_min_wait_secs", "retry_max_wait_secs", "retry_overall_timeout_secs"]
)
@pytest.mark.parametrize("bad", [-0.5, math.nan, math.inf])
def test_negative_or_non_finite_retry_seconds_raise_value_error(name, bad):
    with pytest.raises(ValueError, match=f"{name} must be finite and >= 0"):
        _open(**{name: bad})


def test_require_retry_after_skips_a_503_without_it():
    def reply(n):
        return (503, {}) if n == 0 else (200, {})

    with session_server(reply) as (host, attempts):
        with pytest.raises(k.KernelError):
            _open(host, retry_max_attempts=3, retry_require_retry_after=True)
        assert len(attempts) == 1

    # Off, the same 503 is retried. Fractional seconds and a codes list are accepted.
    with session_server(reply) as (host, attempts):
        session = _open(
            host,
            retry_max_attempts=3,
            retry_min_wait_secs=0.05,
            retry_max_wait_secs=0.1,
            retry_dangerous_codes=[502],
        )
        session.close()
        assert len(attempts) == 2


def test_require_retry_after_retries_a_503_with_it():
    def reply(n):
        return (503, {"Retry-After": "0"}) if n == 0 else (200, {})

    with session_server(reply) as (host, attempts):
        session = _open(
            host,
            retry_max_attempts=3,
            retry_min_wait_secs=0,
            retry_require_retry_after=True,
        )
        session.close()
        assert len(attempts) == 2


@pytest.mark.parametrize("limit", [0, 2])
def test_max_redirects_bounds_redirects(limit):
    host_box = []

    def reply(n):
        return 307, {"Location": f"{host_box[0]}/api/2.0/sql/sessions"}

    with session_server(reply) as (host, attempts):
        host_box.append(host)
        with pytest.raises(k.KernelError, match="too many redirects"):
            _open(host, retry_max_attempts=3, retry_max_redirects=limit)
        assert len(attempts) == limit + 1
