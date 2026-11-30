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

"""Volume transfers through the native binding and a loopback storage server."""

import errno

import pytest

import databricks_sql_kernel as k
from sql_api import sql_api as local_sql_api


@pytest.fixture
def sql_api():
    with local_sql_api(k.Session) as state:
        yield state


def test_volume_get_round_trip(sql_api, tmp_path):
    destination = tmp_path / "download"
    sql_api.volume = {"operation": "GET", "path": str(destination)}
    sql_api.storage_bytes = b"downloaded\x00\xff"
    statement = sql_api.session.statement()
    statement.set_sql("GET volume")
    owner = statement.submit()
    result = owner.await_result()
    try:
        assert result.is_volume_operation
        assert (
            result.complete_volume_operation([str(tmp_path)], False)
            == k.VolumeCompletion.Completed
        )
        assert destination.read_bytes() == sql_api.storage_bytes
        assert sql_api.requests.count(("GET", "/volume-bytes")) == 1
        assert result.fetch_next_batch().column(0).to_pylist() == ["GET"]
    finally:
        result.close()
        owner.close()
        statement.close()


def test_volume_put_with_input_bytes(sql_api):
    sql_api.volume = {"operation": "PUT", "path": "__input_stream__"}
    statement = sql_api.session.statement()
    statement.set_sql("PUT volume")
    result = statement.execute()
    try:
        assert result.is_volume_operation
        assert (
            result.complete_volume_operation([], False)
            == k.VolumeCompletion.NeedsInputStream
        )
        assert ("PUT", "/volume-bytes") not in sql_api.requests
        payload = b"uploaded\x00\xff"
        assert (
            result.complete_volume_operation([], False, input_bytes=payload)
            == k.VolumeCompletion.Completed
        )
        assert sql_api.storage_bytes == payload
        assert sql_api.requests.count(("PUT", "/volume-bytes")) == 1
    finally:
        result.close()
        statement.close()


def test_volume_local_file_error_details(sql_api, tmp_path):
    source = tmp_path / "missing"
    sql_api.volume = {"operation": "PUT", "path": str(source)}
    statement = sql_api.session.statement()
    statement.set_sql("PUT volume")
    result = statement.execute()
    try:
        with pytest.raises(k.KernelError) as raised:
            result.complete_volume_operation([str(tmp_path)], False)
        assert raised.value.error_code == "VOLUME_LOCAL_FILE_ERROR"
        assert raised.value.local_os_error == errno.ENOENT
        assert raised.value.local_path == str(source)
        assert ("PUT", "/volume-bytes") not in sql_api.requests
    finally:
        result.close()
        statement.close()
