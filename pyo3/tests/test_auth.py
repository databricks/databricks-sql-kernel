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

"""Auth surface: input validation, and the external header provider over a
loopback SQL API.

Validation tests confirm the wrapper rejects unsupported kwargs at
construction time (before any network) rather than letting the kernel
error mid-flight.
"""

from __future__ import annotations

import gc
import threading
import weakref

import pytest

import databricks_sql_kernel as k
from sql_api import sql_api


def test_missing_auth_raises_value_error():
    with pytest.raises(ValueError, match="access_token"):
        k.Session(host="x.databricks.com", http_path="/sql/1.0/warehouses/abc")


def test_pat_with_empty_token_raises_value_error():
    with pytest.raises(ValueError, match="access_token"):
        k.Session(
            host="x.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_type="pat",
            access_token="",
        )


def test_external_auth_type_requires_a_callable_header_provider():
    for kwargs, message in [
        ({}, "requires header_provider"),
        ({"header_provider": "not callable"}, "must be callable"),
    ]:
        with pytest.raises(ValueError, match=message):
            k.Session(
                host="x.databricks.com",
                http_path="/sql/1.0/warehouses/abc",
                auth_type="external",
                **kwargs,
            )


@pytest.mark.parametrize(
    "name, value",
    [
        ("access_token", "token"),
        ("client_id", "client"),
        ("client_secret", "secret"),
        ("oauth_scopes", ["sql"]),
        ("token_url", "https://example.invalid/token"),
        ("redirect_ports", [8030]),
        ("oauth_callback_timeout_secs", 10),
        ("jwt_key_file", "key.pem"),
        ("jwt_kid", "kid"),
        ("jwt_passphrase", "passphrase"),
        ("jwt_algorithm", "RS256"),
        ("identity_federation_client_id", "federation"),
        ("azure_client_id", "client"),
        ("azure_client_secret", "secret"),
        ("azure_tenant_id", "tenant"),
        ("azure_workspace_resource_id", "workspace"),
        ("token_cache_enabled", False),
        ("token_cache_passphrase", "passphrase"),
        ("token_store", "store"),
    ],
)
def test_external_auth_rejects_other_auth_options(name, value):
    with pytest.raises(ValueError, match=name):
        k.Session(
            host="x.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_type="external",
            header_provider=lambda: {},
            **{name: value},
        )


def test_header_provider_requires_external_auth_type():
    with pytest.raises(ValueError, match="auth_type='external'"):
        k.Session(
            host="x.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            access_token="x",
            header_provider=lambda: {},
        )


def test_unknown_auth_type_raises_value_error():
    with pytest.raises(ValueError, match="unsupported"):
        k.Session(
            host="x.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_type="something-else",
            access_token="x",
        )


def test_identity_federation_client_id_is_accepted_kwarg():
    with pytest.raises(ValueError, match="access_token"):
        k.Session(
            host="x.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            identity_federation_client_id="federation-client",
        )


def _select(session):
    statement = session.statement()
    statement.set_sql("SELECT 1")
    statement.execute()
    statement.close()


def test_external_header_provider_runs_per_request():
    calls = []

    def provider():
        calls.append(threading.get_ident())
        return {
            "Authorization": f"Bearer tok-{len(calls)}",
            "X-Ddf-Probe": "py",
            "User-Agent": "provider-override",
        }

    with sql_api(k.Session, auth_type="external", header_provider=provider) as api:
        _select(api.session)
        _select(api.session)
        sent = list(api.headers)
    assert len(sent) >= 3
    tokens = [h.get("authorization") for h in sent]
    assert all(t and t.startswith("Bearer tok-") for t in tokens), tokens
    assert len(set(tokens)) == len(tokens), "a fresh provider call per request"
    assert all(h.get("x-ddf-probe") == "py" for h in sent)
    assert all(h.get("user-agent") != "provider-override" for h in sent)
    assert len(calls) >= len(sent)


def test_external_header_provider_without_authorization():
    with sql_api(
        k.Session,
        auth_type="external",
        header_provider=lambda: [("X-Only", "1")],
    ) as api:
        _select(api.session)
        sent = list(api.headers)
    assert sent and all("authorization" not in h and h["x-only"] == "1" for h in sent)


def test_external_header_provider_exception_fails_without_fallback():
    state = {"fail": False}

    def provider():
        if state["fail"]:
            raise RuntimeError("probe provider is down")
        return {"Authorization": "Bearer ok"}

    with sql_api(k.Session, auth_type="external", header_provider=provider) as api:
        before = len(api.requests)
        state["fail"] = True
        with pytest.raises(k.KernelError) as err:
            _select(api.session)
        assert err.value.code == "Unauthenticated"
        assert "probe provider is down" in str(err.value)
        assert len(api.requests) == before, "nothing sent without a credential"
        state["fail"] = False
        _select(api.session)


@pytest.mark.parametrize(
    "result, message",
    [
        ({"Authorization": "Bearer a\r\nX-Injected: 1"}, "invalid value"),
        ({"Authorization": 1}, "must return a dict"),
        ("not headers", "must return a dict"),
    ],
)
def test_external_header_provider_bad_result_fails_open(result, message):
    with pytest.raises(k.KernelError, match=message) as err:
        with sql_api(k.Session, auth_type="external", header_provider=lambda: result):
            pass
    assert "X-Injected" not in str(err.value)


def test_external_header_provider_parallel_statements():
    lock = threading.Lock()
    calls = []

    def provider():
        with lock:
            calls.append(1)
            return {"Authorization": f"Bearer tok-{len(calls)}"}

    with sql_api(k.Session, auth_type="external", header_provider=provider) as api:
        errors = []

        def run():
            try:
                _select(api.session)
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=run) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        assert not any(t.is_alive() for t in threads), "no deadlock"
        assert not errors, errors
        posts = [r for r in api.requests if r == ("POST", "/api/2.0/sql/statements")]
        assert len(posts) == 4


def test_external_header_provider_session_cycle_is_collected():
    class Provider:
        def __call__(self):
            return {"Authorization": "Bearer ok"}

    provider = Provider()
    with sql_api(k.Session, auth_type="external", header_provider=provider) as api:
        _select(api.session)
        # provider -> Session -> native callback -> provider
        provider.session = api.session
        del api.session
    alive = weakref.ref(provider)
    del provider
    gc.collect()
    assert alive() is None, "the provider and its Session are collected"


def test_external_header_provider_cycle_through_child_handles_is_collected():
    class Provider:
        def __call__(self):
            return {"Authorization": "Bearer ok"}

    provider = Provider()
    with sql_api(k.Session, auth_type="external", header_provider=provider) as api:
        _select(api.session)
        # provider -> Session, Statement, Metadata, StatementCanceller; each
        # handle -> native session -> callback -> provider
        provider.session = api.session
        provider.statement = api.session.statement()
        provider.canceller = provider.statement.canceller()
        provider.metadata = api.session.metadata()
        provider.statement.set_sql("SELECT 1")
        provider.executed = provider.statement.execute()
        provider.session.close()
        del api.session
    alive = weakref.ref(provider)
    del provider
    gc.collect()
    assert alive() is None, "the provider and every handle it retains are collected"


def test_external_header_provider_survives_gc_while_a_child_handle_is_reachable():
    calls = []

    class Provider:
        def __call__(self):
            calls.append(1)
            return {"Authorization": "Bearer ok"}

    provider = Provider()
    with sql_api(k.Session, auth_type="external", header_provider=provider) as api:
        # The Session is reachable only through the provider cycle, but the
        # Statement is still reachable from this frame.
        provider.session = api.session
        statement = api.session.statement()
        del api.session
        alive = weakref.ref(provider)
        del provider
        gc.collect()
        assert alive() is not None, "a reachable Statement keeps the provider"
        before = len(calls)
        statement.set_sql("SELECT 1")
        statement.execute()
        statement.close()
        assert len(calls) > before, "the provider still serves the Statement"
        alive().session.close()
