"""Volume transfers over the loopback SQL API."""

import base64
import errno

import pyarrow as pa
import pytest

import databricks_sql_kernel as k
from sql_api import sql_api


def instruction(operation, local_file):
    """A server answer carrying one Volume instruction for `local_file`."""

    def response(host):
        names = ["operation", "presignedUrl", "headers", "localFile"]
        values = [operation, f"{host}/storage/volume", "{}", local_file]
        batch = pa.record_batch([pa.array([value]) for value in values], names=names)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        columns = [
            {"name": name, "type_name": "STRING", "type_text": "STRING", "position": i}
            for i, name in enumerate(names)
        ]
        return {
            "statement_id": "00000001-0000-0000-0000-000000000001",
            "status": {"state": "SUCCEEDED"},
            "manifest": {
                "is_volume_operation": True,
                "format": "ARROW_STREAM",
                "schema": {"column_count": len(names), "columns": columns},
                "total_chunk_count": 1,
                "total_row_count": 1,
            },
            "result": {
                "chunk_index": 0,
                "row_offset": 0,
                "row_count": 1,
                "attachment": base64.b64encode(sink.getvalue().to_pybytes()).decode(),
            },
        }

    return response


def test_session_paths_and_input_bytes_reach_the_transfer():
    with sql_api(
        k.Session,
        statement_response=instruction("PUT", "__input_stream__"),
        access_token="test-token",
        volume_allowed_paths=[],
    ) as api:
        statement = api.session.statement()
        statement.set_sql("PUT '__input_stream__' INTO '/Volumes/main/default/files/file'")
        statement.set_volume_input(b"\x00\xffdata")
        executed = statement.execute()
        assert executed.is_volume_operation
        assert api.uploaded == b"\x00\xffdata"


def test_external_provider_and_volume_upload():
    with sql_api(
        k.Session,
        statement_response=instruction("PUT", "__input_stream__"),
        auth_type="external",
        header_provider=lambda: {"Authorization": "Bearer external"},
        volume_allowed_paths=[],
    ) as api:
        statement = api.session.statement()
        statement.set_sql("PUT '__input_stream__' INTO '/Volumes/main/default/files/file'")
        statement.set_volume_input(b"external-data")
        assert statement.execute().is_volume_operation
        assert api.uploaded == b"external-data"
        for (method, path), headers in zip(api.requests, api.headers):
            if path.startswith("/api/2.0/sql/"):
                assert headers.get("authorization") == "Bearer external"
            elif method == "PUT" and path == "/storage/volume":
                assert "authorization" not in headers


def test_local_file_errors_carry_the_os_error_and_path(tmp_path):
    missing = tmp_path / "missing"
    with sql_api(
        k.Session,
        statement_response=instruction("PUT", str(missing)),
        access_token="test-token",
        volume_allowed_paths=[tmp_path],
    ) as api:
        statement = api.session.statement()
        statement.set_sql("PUT 'missing' INTO '/Volumes/main/default/files/file'")
        with pytest.raises(k.KernelError) as raised:
            statement.execute()
        assert raised.value.error_code == "VOLUME_LOCAL_FILE_ERROR"
        assert raised.value.local_os_error == errno.ENOENT
        assert raised.value.local_path == str(missing)
        statement.close()
        with pytest.raises(k.KernelError) as closed:
            statement.execute()
        assert closed.value.local_os_error is None
        assert closed.value.local_path is None
