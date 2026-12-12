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

"""`proxy_negotiate_token`: Negotiate proxy auth from a Python callable.

No network: a local stub proxy records each CONNECT's Proxy-Authorization
and answers 407, so no request reaches a warehouse.
"""

from __future__ import annotations

import base64
import socket
import threading

import pytest

import databricks_sql_kernel as k


class StubProxy:
    def __init__(self) -> None:
        self.connects: list[str | None] = []
        self._sock = socket.socket()
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self.url = "http://127.0.0.1:%d" % self._sock.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            with conn:
                head = b""
                while b"\r\n\r\n" not in head:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    head += chunk
                auth = None
                for line in head.decode("latin-1").split("\r\n")[1:]:
                    name, _, value = line.partition(":")
                    if name.lower() == "proxy-authorization":
                        auth = value.strip()
                self.connects.append(auth)
                conn.sendall(
                    b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                    b"Proxy-Authenticate: Negotiate\r\nContent-Length: 0\r\n\r\n"
                )

    def close(self) -> None:
        self._sock.close()


@pytest.fixture
def proxy():
    stub = StubProxy()
    yield stub
    stub.close()


def open_session(proxy_url, token):
    return k.Session(
        host="warehouse.invalid",
        http_path="/sql/1.0/warehouses/x",
        access_token="not-a-real-token",
        proxy_url=proxy_url,
        proxy_negotiate_token=token,
        retry_max_attempts=1,
    )


def negotiate(raw: bytes) -> str:
    return "Negotiate " + base64.b64encode(raw).decode()


def test_each_connect_gets_a_fresh_token(proxy):
    calls = []

    def token():
        calls.append(1)
        return b"token-%d" % len(calls)

    for _ in range(2):
        # Default retries: the 407 must fail without a second CONNECT.
        with pytest.raises(k.KernelError) as exc:
            k.Session(
                host="warehouse.invalid",
                http_path="/sql/1.0/warehouses/x",
                access_token="not-a-real-token",
                proxy_url=proxy.url,
                proxy_negotiate_token=token,
            )
        assert "proxy authorization required" in str(exc.value), str(exc.value)
        assert "dG9rZW4t" not in str(exc.value)
    # Each session open checks one token first, then each of the two
    # connections calls the callable again and sends its own token.
    assert len(calls) == 4
    assert proxy.connects == [negotiate(b"token-2"), negotiate(b"token-4")]


def test_raising_callable_fails_before_any_connect(proxy):
    def token():
        raise RuntimeError("no Kerberos ticket")

    with pytest.raises(k.KernelError) as exc:
        open_session(proxy.url, token)
    assert exc.value.code == "Unauthenticated"
    assert "no Kerberos ticket" in str(exc.value)
    assert proxy.connects == []


@pytest.mark.parametrize("value", [b"", "dG9r", None])
def test_invalid_token_fails_before_any_connect(proxy, value):
    with pytest.raises(k.KernelError) as exc:
        open_session(proxy.url, lambda: value)
    assert exc.value.code == "Unauthenticated"
    assert proxy.connects == []


def test_non_callable_token_is_a_type_error(proxy):
    with pytest.raises(TypeError):
        open_session(proxy.url, b"token")


@pytest.mark.parametrize("proxy_url", [None, "socks5://127.0.0.1:1080", "http://u:p@127.0.0.1:1"])
def test_negotiate_needs_a_plain_http_proxy_url(proxy_url):
    with pytest.raises(k.KernelError) as exc:
        open_session(proxy_url, lambda: b"token")
    assert exc.value.code == "InvalidArgument"


def test_bypass_hosts_without_proxy_url_is_a_value_error():
    # Rejected before any connect, so no proxy or warehouse is involved.
    with pytest.raises(ValueError, match="proxy_bypass_hosts requires proxy_url"):
        k.Session(
            host="warehouse.invalid",
            http_path="/sql/1.0/warehouses/x",
            access_token="not-a-real-token",
            proxy_bypass_hosts="localhost",
        )
