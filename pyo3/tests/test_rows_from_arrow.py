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

"""``rows_from_arrow``: Arrow data to row tuples, checked against ``Scalar.as_py()``."""

from __future__ import annotations

import ctypes
import datetime
import gc
import math
import signal
import struct
import types
from decimal import Decimal

import pyarrow as pa
import pytest

import databricks_sql_kernel as k


class Row(tuple):
    """A read-only row type shaped like the connector's ``Row``.

    ``__new__`` records its calls, and ``__setattr__`` and ``__call__`` raise,
    so a row built through any of them fails the tests.
    """

    new_calls: list = []

    def __new__(cls, *names):
        cls.new_calls.append(names)
        return tuple.__new__(cls, names)

    def __setattr__(self, key, value):
        raise RuntimeError("Row is read-only")

    def __call__(self, *values):
        raise AssertionError("rows must not be built through Row.__call__")


def fields_for(data):
    return Row(*data.schema.names)


def as_py_rows(data, nan_as_none):
    """The oracle: one tuple of ``Scalar.as_py()`` values per row."""

    def value(scalar):
        v = scalar.as_py()
        if nan_as_none and isinstance(v, float) and math.isnan(v):
            return None
        return v

    columns = [data.column(i) for i in range(data.num_columns)]
    return [tuple(value(column[i]) for column in columns) for i in range(data.num_rows)]


def assert_cells_match(rows, expected):
    assert len(rows) == len(expected)
    for row, want in zip(rows, expected):
        assert len(row) == len(want)
        for got, exp in zip(row, want):
            if isinstance(exp, float) and math.isnan(exp):
                assert type(got) is float and math.isnan(got), (got, exp)
            else:
                # repr also tells -0.0 from 0.0 and Decimal scales that == equates.
                assert type(got) is type(exp), (got, exp)
                assert got == exp and repr(got) == repr(exp), (got, exp)


SCALARS = {
    "i8": (pa.int8(), [-128, 127, 0, None, 1, -1, 7]),
    "i16": (pa.int16(), [-(2**15), 2**15 - 1, 0, 1, None, -1, 7]),
    "i32": (pa.int32(), [-(2**31), 2**31 - 1, 0, 1, -1, None, 7]),
    "i64": (pa.int64(), [-(2**63), 2**63 - 1, 2**53 + 1, -(2**53) - 1, 0, 1, None]),
    "u8": (pa.uint8(), [None, 0, 255, 1, 2, 3, 4]),
    "u16": (pa.uint16(), [0, None, 2**16 - 1, 1, 2, 3, 4]),
    "u32": (pa.uint32(), [0, 2**32 - 1, None, 1, 2, 3, 4]),
    "u64": (pa.uint64(), [0, 2**64 - 1, 2**53 + 1, None, 2**63, 1, 2]),
    "bool": (pa.bool_(), [True, False, None, True, False, True, False]),
    "f32": (pa.float32(), [1.5, -0.0, math.inf, -math.inf, math.nan, None, 0.1]),
    "f64": (pa.float64(), [1.5, -0.0, math.inf, -math.inf, math.nan, 0.1, None]),
    "utf8": (pa.string(), ["", "héllo", "日本語", None, "🎉", "a", "plain"]),
    "large_utf8": (pa.large_string(), ["日本語", "", None, "héllo", "🎉", "b", "x"]),
    "binary": (pa.binary(), [b"", b"\x00\xff", None, b"abc", b"\x80", b"z", b"y"]),
    "large_binary": (pa.large_binary(), [b"\x00", None, b"", b"abc", b"\xff", b"q", b"r"]),
    "decimal128": (
        pa.decimal128(38, 10),
        [
            Decimal("1234567890123456789012345678.0123456789"),
            Decimal("-9999999999999999999999999999.9999999999"),
            Decimal("0"),
            Decimal("0.0000000001"),
            Decimal("-0.0000000123"),
            None,
            Decimal("1.5"),
        ],
    ),
    # A negative scale makes the exponent positive: unscaled 123 is 1.23E+4.
    "decimal128_negative_scale": (
        pa.decimal128(5, -2),
        [
            Decimal("1.23E+4"),
            Decimal("-9.9999E+6"),
            Decimal("0"),
            None,
            Decimal("1E+2"),
            Decimal("-100"),
            Decimal("9999900"),
        ],
    ),
    "decimal256": (
        pa.decimal256(76, 20),
        [
            Decimal("9" * 56 + "." + "9" * 20),
            Decimal("-" + "9" * 56 + "." + "9" * 20),
            Decimal("0"),
            Decimal("1E-20"),
            None,
            Decimal("-12.5"),
            Decimal("1" + "0" * 55),
        ],
    ),
    "date32": (
        pa.date32(),
        [
            datetime.date(1, 1, 1),
            datetime.date(9999, 12, 31),
            datetime.date(1970, 1, 1),
            datetime.date(1969, 12, 31),
            None,
            datetime.date(2000, 2, 29),
            datetime.date(2024, 6, 1),
        ],
    ),
}


@pytest.mark.parametrize("as_batch", [False, True], ids=["table", "batch"])
@pytest.mark.parametrize("nan_as_none", [False, True])
def test_rows_from_arrow_scalar_types_match_as_py(nan_as_none, as_batch):
    """Each eligible type converts to the value and Python type ``as_py()`` gives.

    Catches integer precision loss, numpy or float scalars leaking out,
    Decimal scale drift and date mistakes in the native walk.
    """
    table = pa.table({name: pa.array(values, t) for name, (t, values) in SCALARS.items()})
    data = table.to_batches()[0] if as_batch else table
    rows = k.rows_from_arrow(data, fields_for(data), nan_as_none)
    assert_cells_match(rows, as_py_rows(data, nan_as_none))


def test_rows_from_arrow_value_errors_match_as_py():
    """Values ``as_py()`` rejects raise the same exception type, never a value or None."""
    invalid_utf8 = pa.Array.from_buffers(
        pa.string(), 1, [None, pa.py_buffer(struct.pack("<2i", 0, 1)), pa.py_buffer(b"\xff")]
    )
    cases = [
        (pa.array([2**31 - 1], pa.date32()), OverflowError),
        (pa.array([-(2**31)], pa.date32()), OverflowError),
        (invalid_utf8, UnicodeDecodeError),
    ]
    for array, error in cases:
        with pytest.raises(error):
            array[0].as_py()
        with pytest.raises(error):
            k.rows_from_arrow(pa.table({"v": array}), Row("v"), False)


@pytest.mark.skipif(not hasattr(signal, "SIGUSR1"), reason="needs POSIX signals")
def test_rows_from_arrow_checks_signals_within_a_batch(monkeypatch):
    """A signal raised mid-batch stops the conversion within 65,536 rows.

    Catches signal checks made only between batches, which leave Ctrl-C
    waiting for the whole of one large batch. C ``raise()`` stands in for
    ``date.fromordinal``, so the signal arrives inside the native loop with no
    bytecode to run its handler. The date just past the first 65,536 rows is
    out of range, so the call raises OverflowError if the loop gets that far.
    """

    class Interrupted(Exception):
        pass

    def on_signal(signum, frame):
        raise Interrupted

    epoch_ordinal = datetime.date(1970, 1, 1).toordinal()
    days = [signal.SIGUSR1 - epoch_ordinal] + [None] * (65_536 - 1) + [2**31 - 1]
    batch = pa.RecordBatch.from_arrays([pa.array(days, pa.date32())], names=["d"])
    c_raise = getattr(ctypes.CDLL(None), "raise")
    c_raise.argtypes = [ctypes.c_int]
    monkeypatch.setattr(datetime, "date", types.SimpleNamespace(fromordinal=c_raise))
    previous = signal.signal(signal.SIGUSR1, on_signal)
    try:
        with pytest.raises(Interrupted):
            k.rows_from_arrow(batch, Row("d"), False)
    finally:
        signal.signal(signal.SIGUSR1, previous)


def multi_batch_table(memory_pool=None):
    """Batches of 9, 7 and 16 rows, so batch edges fall mid-byte in the
    validity bitmap. Nulls sit on the first and last row of every batch and
    follow a different pattern in each column. ``id`` has no nulls. Buffers
    come from ``memory_pool``, or the default pool when it is None."""
    batches = []
    start = 0
    for size in (9, 7, 16):
        ids = list(range(start, start + size))

        def column(make, is_null, data_type):
            values = [
                None if i in (ids[0], ids[-1]) or is_null(i) else make(i) for i in ids
            ]
            return pa.array(values, data_type, memory_pool=memory_pool)

        batches.append(
            pa.RecordBatch.from_arrays(
                [
                    pa.array(ids, pa.int64(), memory_pool=memory_pool),
                    column(lambda i: i * 3, lambda i: i % 4 == 1, pa.int32()),
                    column(lambda i: f"s{i}", lambda i: i % 3 == 0, pa.string()),
                    column(lambda i: i % 2 == 0, lambda i: False, pa.bool_()),
                    column(lambda i: i / 4, lambda i: i % 5 == 2, pa.float64()),
                    column(lambda i: Decimal(i).scaleb(-2), lambda i: i % 7 == 6, pa.decimal128(10, 2)),
                    column(lambda i: datetime.date(2020, 1, 1) + datetime.timedelta(days=i), lambda i: i % 6 == 3, pa.date32()),
                ],
                names=["id", "i32", "s", "flag", "f", "d", "day"],
            )
        )
        start += size
    return pa.Table.from_batches(batches)


def test_rows_from_arrow_nulls_across_batches_and_offsets():
    """Every None lands on its own row across batches and sliced inputs.

    Catches validity-bitmap offset bugs, batch-local versus global row index
    bugs and batch ordering bugs. Table and RecordBatch inputs must agree.
    """
    table = multi_batch_table()
    assert table.column(0).num_chunks == 3
    fields = fields_for(table)
    expected = as_py_rows(table, nan_as_none=False)
    batch = table.combine_chunks().to_batches()[0]
    assert batch.num_rows == table.num_rows

    assert_cells_match(k.rows_from_arrow(table, fields, False), expected)
    assert_cells_match(k.rows_from_arrow(batch, fields, False), expected)
    for offset, length in [(1, 7), (3, 13), (8, 9), (9, 7), (5, 20), (15, 17), (31, 1)]:
        want = expected[offset : offset + length]
        assert_cells_match(k.rows_from_arrow(table.slice(offset, length), fields, False), want)
        assert_cells_match(k.rows_from_arrow(batch.slice(offset, length), fields, False), want)
    # One-row slices, as row-at-a-time fetches take them.
    for i, want in enumerate(expected):
        assert_cells_match(k.rows_from_arrow(table.slice(i, 1), fields, False), [want])
        assert_cells_match(k.rows_from_arrow(batch.slice(i, 1), fields, False), [want])


def test_rows_from_arrow_row_construction():
    """Rows are the objects the connector's ``_create_rows`` builds.

    Catches rows that equal the right plain tuples but have the wrong type
    or field binding, or that go through the row type's ``__new__`` or
    ``__setattr__``. Value-only checks miss all of these.
    """
    table = pa.Table.from_arrays(
        [pa.array([1, 2]), pa.array(["a", None]), pa.array([3, 4])], names=["x", "y", "x"]
    )
    fields = Row("x", "y", "x")
    Row.new_calls.clear()

    rows = k.rows_from_arrow(table, fields, False)

    assert Row.new_calls == []
    assert [tuple(row) for row in rows] == [(1, "a", 3), (2, None, 4)]
    for row in rows:
        assert type(row) is Row
        assert len(row) == 3
        assert row.__dict__ == {"__fields__": fields}
        assert row.__dict__["__fields__"] is fields
        assert hash(row) == hash(tuple(row))
    legacy = tuple.__new__(Row, (1, "a", 3))
    legacy.__dict__["__fields__"] = fields
    assert rows[0] == legacy and rows[0].__dict__ == legacy.__dict__

    class Slotted(tuple):
        __slots__ = ()

    for not_a_row in (("x", "y", "x"), Slotted(("x", "y", "x")), ["x", "y", "x"]):
        with pytest.raises(TypeError):
            k.rows_from_arrow(table, not_a_row, False)


class Int64Extension(pa.ExtensionType):
    """A user-defined extension type stored as int64."""

    def __init__(self):
        super().__init__(pa.int64(), "test.rows_from_arrow.int64")

    def __arrow_ext_serialize__(self):
        return b""

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type, serialized):
        return cls()


def ineligible_types():
    types = [
        pa.timestamp("us"),
        pa.timestamp("us", tz="UTC"),
        pa.date64(),
        pa.time32("s"),
        pa.time64("us"),
        pa.duration("us"),
        pa.month_day_nano_interval(),
        pa.list_(pa.int64()),
        pa.large_list(pa.int64()),
        pa.struct([("a", pa.int64())]),
        pa.map_(pa.string(), pa.int64()),
        pa.null(),
        pa.dictionary(pa.int32(), pa.string()),
        pa.binary(4),
        pa.float16(),
    ]
    types += [getattr(pa, name)() for name in ("string_view", "binary_view") if hasattr(pa, name)]
    return types


def every_shape(table):
    """The Table and one RecordBatch, each with rows and with 0 rows, plus a 0-batch Table."""
    batch = table.to_batches()[0]
    empty = pa.Table.from_batches([], schema=table.schema)
    return [table, batch, table.slice(0, 0), batch.slice(0, 0), empty]


def test_rows_from_arrow_ineligible_and_edge_shapes():
    """Eligibility depends on the schema alone, whatever the row or batch count.

    Catches a native crash or a silent change of meaning on types the
    converter does not own, including extension types whatever their storage,
    and keeps the empty-table probe callers rely on correct. Other field
    metadata must not make a column ineligible.
    """
    for data_type in ineligible_types():
        table = pa.Table.from_arrays(
            [pa.array([1, None], pa.int64()), pa.nulls(2, data_type)], names=["n", "other"]
        )
        for data in every_shape(table):
            assert k.rows_from_arrow(data, Row("n", "other"), True) is None, (data_type, data)

    extension = pa.Table.from_arrays(
        [
            pa.array([1, None], pa.int64()),
            pa.ExtensionArray.from_storage(Int64Extension(), pa.array([2, None], pa.int64())),
        ],
        names=["n", "other"],
    )
    for data in every_shape(extension):
        assert k.rows_from_arrow(data, Row("n", "other"), True) is None, data

    commented = pa.Table.from_arrays(
        [pa.array([1, None, 3], pa.int64())],
        schema=pa.schema([pa.field("n", pa.int64(), metadata={"comment": "x"})]),
    )
    for data in every_shape(commented):
        assert_cells_match(k.rows_from_arrow(data, Row("n"), True), as_py_rows(data, True))

    eligible = pa.Table.from_arrays(
        [pa.array([1, 2], pa.int64()), pa.array(["a", None])], names=["n", "s"]
    )
    shapes = every_shape(eligible)
    for data in shapes:
        assert k.rows_from_arrow(data, Row("n"), True) is None
        assert k.rows_from_arrow(data, Row("n", "s", "t"), True) is None
    for data in shapes[2:]:
        assert k.rows_from_arrow(data, Row("n", "s"), True) == []

    for data in (pa.table({}), pa.RecordBatch.from_arrays([], names=[])):
        assert data.num_columns == 0
        assert k.rows_from_arrow(data, Row(), True) is None
        assert k.rows_from_arrow(data, Row("n"), True) is None

    for not_arrow_data in ([(1, "a")], pa.array([1]), eligible.to_reader()):
        with pytest.raises(TypeError):
            k.rows_from_arrow(not_arrow_data, Row("n", "s"), True)


def test_rows_from_arrow_releases_input():
    """No Arrow memory stays alive once the input is gone, while the rows live on.

    Catches a cache, a retained FFI import, other buffering on the kernel
    side or rows that keep the input buffers alive, which value checks cannot
    see. The input has its own memory pool, so Arrow memory that other code in
    the process allocates or frees does not change the count.
    """
    pool = pa.proxy_memory_pool(pa.default_memory_pool())
    table = multi_batch_table(pool)
    batch = table.to_batches()[1]
    assert pool.bytes_allocated() > 0
    snapshot = table.to_pydict()

    rows = k.rows_from_arrow(table, fields_for(table), False)
    batch_rows = k.rows_from_arrow(batch, fields_for(batch), False)

    assert len(rows) == table.num_rows and len(batch_rows) == batch.num_rows
    assert table.to_pydict() == snapshot
    # Drop only the inputs: `rows` and `batch_rows` stay alive for the check.
    del table, batch
    gc.collect()
    assert pool.bytes_allocated() == 0
