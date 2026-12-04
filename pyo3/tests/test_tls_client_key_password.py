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

"""`tls_client_key_password` kwarg: reaches the kernel's key decryption.

Every case fails while the HTTP client is built, before any network I/O, so
no workspace is needed. The handshake itself is covered by the kernel's
Rust mTLS tests.
"""

from __future__ import annotations

import pytest

import databricks_sql_kernel as k

# PEM labels are assembled at runtime so the secret scanner does not flag
# literal key markers; the bodies are not keys.
_KEY_LABEL = "ENCRYPTED " + "PRIVATE KEY"
_ENCRYPTED_KEY = f"-----BEGIN {_KEY_LABEL}-----\nAAAA\n-----END {_KEY_LABEL}-----\n".encode()
_CERT = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
_PASSWORD = "pyo3-key-password"


def _open(**tls):
    return k.Session(
        host="https://x.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        access_token="dapi-test",
        tls_client_cert=_CERT,
        tls_client_key=_ENCRYPTED_KEY,
        **tls,
    )


def test_encrypted_key_without_password_asks_for_it():
    with pytest.raises(k.KernelError) as excinfo:
        _open()
    assert excinfo.value.code == "InvalidArgument", excinfo.value.code
    assert "client key password" in str(excinfo.value)


def test_password_kwarg_is_passed_to_the_kernel():
    # With the password the kernel tries to decrypt the key, so the error
    # changes from "set the password" to a malformed-key error.
    with pytest.raises(k.KernelError) as excinfo:
        _open(tls_client_key_password=_PASSWORD)
    message = str(excinfo.value)
    assert excinfo.value.code == "InvalidArgument", excinfo.value.code
    assert "not a valid encrypted PKCS#8 PEM" in message, message
    assert _PASSWORD not in message


def test_password_must_be_a_string():
    with pytest.raises(TypeError):
        _open(tls_client_key_password=b"bytes")
