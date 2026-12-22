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

"""U2M token store: a Python object backs the kernel's OAuth token cache.

A loopback OIDC server stands in for the workspace (discovery, refresh grant,
SEA session create), so a `Session` opens with no browser and no warehouse.
"""

from __future__ import annotations

import base64
import json
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

import databricks_sql_kernel as k

HTTP_PATH = "/sql/1.0/warehouses/abc"
OPEN_TIMEOUT_SECS = 30


def _jwt(exp: int) -> str:
    def part(obj) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()

    return f"{part({'alg': 'none'})}.{part({'exp': exp})}.sig"


EXPIRED_ACCESS = _jwt(int(time.time()) - 3600)
FRESH_ACCESS = _jwt(int(time.time()) + 3600)


class MemoryStore:
    """The store protocol: `load` returns the stored token JSON, `save` keeps it."""

    def __init__(self, token_json=None):
        self.token_json = token_json
        self.loads = []
        self.saves = []

    def load(self, host, client_id, scopes):
        self.loads.append((host, client_id, list(scopes)))
        return self.token_json

    def save(self, host, client_id, scopes, token_json):
        self.saves.append((host, client_id, list(scopes), token_json))
        self.token_json = token_json


class FailingSaveStore(MemoryStore):
    def save(self, host, client_id, scopes, token_json):
        self.saves.append((host, client_id, list(scopes), token_json))
        raise RuntimeError("disk full")


def _seeded(access=EXPIRED_ACCESS, refresh="old-refresh") -> str:
    return json.dumps({"access_token": access, "refresh_token": refresh})


@contextmanager
def oidc_server():
    """Discovery, a refresh-grant token endpoint, and SEA session create."""
    state = SimpleNamespace(paths=[], token_bodies=[], auth_headers=[], host="")

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status, body):
            encoded = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self):
            state.paths.append(("GET", self.path))
            if self.path == "/oidc/.well-known/oauth-authorization-server":
                self._send(
                    200,
                    {
                        "authorization_endpoint": f"{state.host}/oidc/v1/authorize",
                        "token_endpoint": f"{state.host}/oidc/v1/token",
                    },
                )
            else:
                self._send(200, {})

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length).decode()
            state.paths.append(("POST", self.path))
            if self.path == "/oidc/v1/token":
                state.token_bodies.append(body)
                if "grant_type=refresh_token" in body and "refresh_token=old-refresh" in body:
                    self._send(
                        200,
                        {
                            "access_token": FRESH_ACCESS,
                            "token_type": "Bearer",
                            "expires_in": 3600,
                            "refresh_token": "new-refresh",
                            "scope": "sql offline_access",
                        },
                    )
                else:
                    self._send(400, {"error": "invalid_grant"})
            elif self.path.endswith("/sessions"):
                state.auth_headers.append(self.headers.get("Authorization"))
                self._send(200, {"session_id": "00000000-0000-0000-0000-000000000001"})
            else:
                self._send(200, {})

        def do_DELETE(self):
            state.paths.append(("DELETE", self.path))
            self._send(200, {})

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    state.host = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()


def open_u2m(host, store):
    """Open a U2M session on a worker thread, so a store that never returns
    fails the test instead of hanging the run."""
    outcome = {}

    def run():
        try:
            outcome["session"] = k.Session(
                host=host,
                http_path=HTTP_PATH,
                auth_type="oauth-u2m",
                token_store=store,
            )
        except BaseException as error:  # reported to the test below
            outcome["error"] = error

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(OPEN_TIMEOUT_SECS)
    assert not worker.is_alive(), "Session open did not finish: the token store deadlocked"
    if "error" in outcome:
        raise outcome["error"]
    return outcome["session"]


def test_expired_stored_token_is_refreshed_and_saved_through_the_store():
    store = MemoryStore(_seeded())
    with oidc_server() as server:
        session = open_u2m(server.host, store)
        session.close()

    assert len(server.token_bodies) == 1, "exactly one refresh-grant request"
    assert server.auth_headers == [f"Bearer {FRESH_ACCESS}"]
    assert store.loads and store.loads[0][0] == server.host
    assert len(store.saves) == 1
    host, client_id, scopes, token_json = store.saves[0]
    assert host == server.host
    assert client_id == "databricks-sql-python"
    assert scopes == ["sql", "offline_access"]
    saved = json.loads(token_json)
    assert saved["access_token"] == FRESH_ACCESS
    assert saved["refresh_token"] == "new-refresh"


def test_save_failure_does_not_fail_the_session_open():
    store = FailingSaveStore(_seeded())
    with oidc_server() as server:
        session = open_u2m(server.host, store)
        session.close()

    assert server.auth_headers == [f"Bearer {FRESH_ACCESS}"]
    assert len(store.saves) == 1


def test_store_is_only_accepted_for_u2m():
    store = MemoryStore()
    with pytest.raises(ValueError, match="oauth-u2m"):
        k.Session(
            host="x.databricks.com",
            http_path=HTTP_PATH,
            access_token="dapi",
            token_store=store,
        )
    with pytest.raises(ValueError, match="oauth-u2m"):
        k.Session(
            host="x.databricks.com",
            http_path=HTTP_PATH,
            auth_type="oauth-m2m",
            client_id="id",
            client_secret="secret",
            token_store=store,
        )


class SaveOnly:
    def save(self, host, client_id, scopes, token_json):
        pass


class LoadOnly:
    def load(self, host, client_id, scopes):
        return None


class NonCallableLoad(SaveOnly):
    load = None


@pytest.mark.parametrize(
    "store, missing",
    [(SaveOnly(), "load"), (LoadOnly(), "save"), (NonCallableLoad(), "load")],
)
def test_store_object_must_have_load_and_save(store, missing):
    with pytest.raises(ValueError, match=f"{missing}\\(\\)"):
        k.Session(
            host="x.databricks.com",
            http_path=HTTP_PATH,
            auth_type="oauth-u2m",
            token_store=store,
        )
