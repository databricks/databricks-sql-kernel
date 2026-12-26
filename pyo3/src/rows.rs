// Copyright (c) 2026 Databricks, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `rows_from_arrow`: build the connector's row tuples straight from Arrow data.
//!
//! The connector builds each result row as `tuple.__new__(Row, values)` and
//! stores the shared field-name row in `row.__dict__["__fields__"]`. This
//! module builds the same objects from a `pyarrow.Table` or
//! `pyarrow.RecordBatch`, with every cell equal to `pyarrow.Scalar.as_py()`.
//!
//! The conversion is stateless and buffers nothing. The input is imported
//! zero-copy through the Arrow C data / C stream interface and read one batch
//! at a time. Each converted cell goes straight into its row, and each row is
//! appended to the returned list. A batch is dropped before the next one is
//! read, and no reference to the input outlives the call.
//!
//! Whether data can be converted depends only on its schema. A schema with a
//! column [`eligible`] rejects, including any extension-typed column, returns
//! `None` before any data is imported, so a caller can probe once with an
//! empty table and keep its own conversion for every other result.

use std::fmt::Display;

use arrow_array::cast::AsArray;
use arrow_array::ffi_stream::ArrowArrayStreamReader;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type,
    Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{Array, ArrayRef, BooleanArray, OffsetSizeTrait, RecordBatch};
use arrow_pyarrow::{FromPyArrow, PyArrowException};
use arrow_schema::{DataType, Field, Schema};
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyList, PyString, PyTuple, PyType};
use pyo3::{intern, IntoPyObjectExt};

/// `datetime.date(1970, 1, 1).toordinal()`.
const UNIX_EPOCH_ORDINAL: i64 = 719_163;
/// `datetime.date.max.toordinal()`.
const MAX_DATE_ORDINAL: i64 = 3_652_059;
/// Rows converted between checks for Python signals within one batch.
const ROWS_PER_SIGNAL_CHECK: usize = 65_536;

type I256 = <Decimal256Type as ArrowPrimitiveType>::Native;

/// Convert a `pyarrow.Table` or `pyarrow.RecordBatch` into a list of rows.
///
/// Each row is an instance of `type(fields)` holding one value per column, in
/// column order, with `fields` itself stored as the row's `__fields__`. Cell
/// values equal `pyarrow.Scalar.as_py()`, except that float NaN becomes
/// `None` when `nan_as_none` is true.
///
/// Returns `None` for any row count when the schema has no columns, has a
/// column count other than `len(fields)`, or has a column type this function
/// does not convert. The converted types are the signed and unsigned
/// integers, bool, float32, float64, string, large_string, binary,
/// large_binary, decimal128, decimal256 and date32. An extension-typed column
/// returns `None` whatever its storage type. Other field metadata is ignored.
#[pyfunction]
pub(crate) fn rows_from_arrow<'py>(
    data: &Bound<'py, PyAny>,
    fields: &Bound<'py, PyAny>,
    nan_as_none: bool,
) -> PyResult<Option<Bound<'py, PyList>>> {
    let py = data.py();
    let rows = Rows::new(fields)?;
    let pyarrow = py.import(intern!(py, "pyarrow"))?;
    let is_table = data.is_instance(&pyarrow.getattr(intern!(py, "Table"))?)?;
    if !is_table && !data.is_instance(&pyarrow.getattr(intern!(py, "RecordBatch"))?)? {
        return Err(PyTypeError::new_err(format!(
            "data must be a pyarrow.Table or pyarrow.RecordBatch, not {}",
            data.get_type().name()?
        )));
    }

    // Decide from the schema alone, before importing any data. A column type
    // the Arrow C interface cannot describe is also one this does not convert.
    let schema = match Schema::from_pyarrow_bound(&data.getattr(intern!(py, "schema"))?) {
        Ok(schema) => schema,
        Err(err) if err.is_instance_of::<PyArrowException>(py) => return Ok(None),
        Err(err) => return Err(err),
    };
    let columns = schema.fields();
    if columns.is_empty()
        || columns.len() != rows.width
        || !columns.iter().all(|field| eligible(field))
    {
        return Ok(None);
    }

    let constructors = Constructors::for_schema(py, &schema)?;
    let out = PyList::empty(py);
    if is_table {
        for batch in ArrowArrayStreamReader::from_pyarrow_bound(data)? {
            let batch = batch.map_err(|err| PyArrowException::new_err(err.to_string()))?;
            rows.extend(&out, &batch, &constructors, nan_as_none)?;
        }
    } else {
        let batch = RecordBatch::from_pyarrow_bound(data)?;
        rows.extend(&out, &batch, &constructors, nan_as_none)?;
    }
    Ok(Some(out))
}

/// The columns [`rows_from_arrow`] converts. Must match [`Column::new`].
///
/// An extension type arrives as its storage type with its name in the field
/// metadata, and its `as_py()` values need not be the storage values, so any
/// extension-typed column is rejected. Other field metadata is ignored.
fn eligible(field: &Field) -> bool {
    field.extension_type_name().is_none()
        && matches!(
            field.data_type(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Boolean
                | DataType::Float32
                | DataType::Float64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
                | DataType::Date32
        )
}

/// Builds rows the way the connector's `_create_rows` does:
/// `tuple.__new__(type(fields), values)`, then `fields` stored in the row's
/// instance `__dict__`. Rows never go through the row type's own `__new__`,
/// `__setattr__` or `__call__`.
struct Rows<'a, 'py> {
    fields: &'a Bound<'py, PyAny>,
    row_type: Bound<'py, PyType>,
    tuple_new: Bound<'py, PyAny>,
    width: usize,
}

impl<'a, 'py> Rows<'a, 'py> {
    fn new(fields: &'a Bound<'py, PyAny>) -> PyResult<Self> {
        let py = fields.py();
        let row_type = fields.get_type();
        // `__dictoffset__` is zero exactly when instances have no `__dict__`.
        if !row_type.is_subclass_of::<PyTuple>()?
            || row_type
                .getattr(intern!(py, "__dictoffset__"))?
                .extract::<isize>()?
                == 0
        {
            return Err(PyTypeError::new_err(format!(
                "fields must be an instance of a tuple subclass with an instance __dict__, not {}",
                row_type.name()?
            )));
        }
        Ok(Self {
            width: fields.cast::<PyTuple>()?.len(),
            fields,
            row_type,
            tuple_new: py.get_type::<PyTuple>().getattr(intern!(py, "__new__"))?,
        })
    }

    /// Append one row to `out` for each row of `batch`.
    fn extend(
        &self,
        out: &Bound<'py, PyList>,
        batch: &RecordBatch,
        constructors: &Constructors<'py>,
        nan_as_none: bool,
    ) -> PyResult<()> {
        let py = out.py();
        // The conversion holds the GIL and runs no bytecode, so Python signal
        // handlers would otherwise wait for the whole call. Run them before
        // each batch and every `ROWS_PER_SIGNAL_CHECK` rows within it, so that
        // Ctrl-C raises KeyboardInterrupt even inside one large batch.
        py.check_signals()?;
        let columns = batch
            .columns()
            .iter()
            .map(|array| Column::new(array, constructors, nan_as_none))
            .collect::<Option<Vec<_>>>()
            .filter(|columns| columns.len() == self.width)
            .ok_or_else(|| PyValueError::new_err("Arrow batch does not match its schema"))?;
        let num_rows = batch.num_rows();
        for start in (0..num_rows).step_by(ROWS_PER_SIGNAL_CHECK) {
            if start > 0 {
                py.check_signals()?;
            }
            for row in start..num_rows.min(start + ROWS_PER_SIGNAL_CHECK) {
                let values = PyTuple::new(py, columns.iter().map(|column| Cell { column, row }))?;
                let new_row = self.tuple_new.call1((&self.row_type, values))?;
                new_row
                    .getattr(intern!(py, "__dict__"))?
                    .cast_into::<PyDict>()?
                    .set_item(intern!(py, "__fields__"), self.fields)?;
                out.append(new_row)?;
            }
        }
        Ok(())
    }
}

/// Python constructors for the column types that need one, looked up once
/// per call and only when the schema has such a column.
struct Constructors<'py> {
    decimal: Option<Bound<'py, PyAny>>,
    date_from_ordinal: Option<Bound<'py, PyAny>>,
}

impl<'py> Constructors<'py> {
    fn for_schema(py: Python<'py>, schema: &Schema) -> PyResult<Self> {
        let has = |wanted: fn(&DataType) -> bool| {
            schema
                .fields()
                .iter()
                .any(|field| wanted(field.data_type()))
        };
        let decimal = if has(|t| matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..))) {
            Some(
                py.import(intern!(py, "decimal"))?
                    .getattr(intern!(py, "Decimal"))?,
            )
        } else {
            None
        };
        let date_from_ordinal = if has(|t| matches!(t, DataType::Date32)) {
            Some(
                py.import(intern!(py, "datetime"))?
                    .getattr(intern!(py, "date"))?
                    .getattr(intern!(py, "fromordinal"))?,
            )
        } else {
            None
        };
        Ok(Self {
            decimal,
            date_from_ordinal,
        })
    }
}

/// One column of the current batch.
struct Column<'a, 'py> {
    /// The column, kept for validity lookups only when it has nulls, so a
    /// null-free column never reads its validity bitmap.
    nulls: Option<&'a dyn Array>,
    values: Values<'a, 'py>,
}

/// A column's values, with any array offset already applied.
enum Values<'a, 'py> {
    Int8(&'a [i8]),
    Int16(&'a [i16]),
    Int32(&'a [i32]),
    Int64(&'a [i64]),
    UInt8(&'a [u8]),
    UInt16(&'a [u16]),
    UInt32(&'a [u32]),
    UInt64(&'a [u64]),
    Boolean(&'a BooleanArray),
    /// Values and `nan_as_none`.
    Float32(&'a [f32], bool),
    Float64(&'a [f64], bool),
    /// Offsets and value bytes.
    Utf8(&'a [i32], &'a [u8]),
    LargeUtf8(&'a [i64], &'a [u8]),
    Binary(&'a [i32], &'a [u8]),
    LargeBinary(&'a [i64], &'a [u8]),
    /// Unscaled values, scale and `decimal.Decimal`.
    Decimal128(&'a [i128], i8, &'a Bound<'py, PyAny>),
    Decimal256(&'a [I256], i8, &'a Bound<'py, PyAny>),
    /// Days since the Unix epoch and `datetime.date.fromordinal`.
    Date32(&'a [i32], &'a Bound<'py, PyAny>),
}

impl<'a, 'py> Column<'a, 'py> {
    /// View `array` for per-row reads, or `None` if [`eligible`] rejects its type.
    fn new(
        array: &'a ArrayRef,
        constructors: &'a Constructors<'py>,
        nan_as_none: bool,
    ) -> Option<Self> {
        let values = match array.data_type() {
            DataType::Int8 => Values::Int8(array.as_primitive_opt::<Int8Type>()?.values()),
            DataType::Int16 => Values::Int16(array.as_primitive_opt::<Int16Type>()?.values()),
            DataType::Int32 => Values::Int32(array.as_primitive_opt::<Int32Type>()?.values()),
            DataType::Int64 => Values::Int64(array.as_primitive_opt::<Int64Type>()?.values()),
            DataType::UInt8 => Values::UInt8(array.as_primitive_opt::<UInt8Type>()?.values()),
            DataType::UInt16 => Values::UInt16(array.as_primitive_opt::<UInt16Type>()?.values()),
            DataType::UInt32 => Values::UInt32(array.as_primitive_opt::<UInt32Type>()?.values()),
            DataType::UInt64 => Values::UInt64(array.as_primitive_opt::<UInt64Type>()?.values()),
            DataType::Boolean => Values::Boolean(array.as_boolean_opt()?),
            DataType::Float32 => Values::Float32(
                array.as_primitive_opt::<Float32Type>()?.values(),
                nan_as_none,
            ),
            DataType::Float64 => Values::Float64(
                array.as_primitive_opt::<Float64Type>()?.values(),
                nan_as_none,
            ),
            DataType::Utf8 => {
                let array = array.as_string_opt::<i32>()?;
                Values::Utf8(array.value_offsets(), array.value_data())
            }
            DataType::LargeUtf8 => {
                let array = array.as_string_opt::<i64>()?;
                Values::LargeUtf8(array.value_offsets(), array.value_data())
            }
            DataType::Binary => {
                let array = array.as_binary_opt::<i32>()?;
                Values::Binary(array.value_offsets(), array.value_data())
            }
            DataType::LargeBinary => {
                let array = array.as_binary_opt::<i64>()?;
                Values::LargeBinary(array.value_offsets(), array.value_data())
            }
            DataType::Decimal128(_, scale) => Values::Decimal128(
                array.as_primitive_opt::<Decimal128Type>()?.values(),
                *scale,
                constructors.decimal.as_ref()?,
            ),
            DataType::Decimal256(_, scale) => Values::Decimal256(
                array.as_primitive_opt::<Decimal256Type>()?.values(),
                *scale,
                constructors.decimal.as_ref()?,
            ),
            DataType::Date32 => Values::Date32(
                array.as_primitive_opt::<Date32Type>()?.values(),
                constructors.date_from_ordinal.as_ref()?,
            ),
            _ => return None,
        };
        let nulls = (array.null_count() > 0).then_some(array.as_ref());
        Some(Self { nulls, values })
    }

    /// The Python value of this column at `row`.
    ///
    /// `row` is below the batch's row count, which every column of a
    /// `RecordBatch` has as its length.
    fn cell(&self, py: Python<'py>, row: usize) -> PyResult<Bound<'py, PyAny>> {
        if self.nulls.is_some_and(|array| array.is_null(row)) {
            return Ok(py.None().into_bound(py));
        }
        match self.values {
            Values::Int8(values) => at(values, row)?.into_bound_py_any(py),
            Values::Int16(values) => at(values, row)?.into_bound_py_any(py),
            Values::Int32(values) => at(values, row)?.into_bound_py_any(py),
            Values::Int64(values) => at(values, row)?.into_bound_py_any(py),
            Values::UInt8(values) => at(values, row)?.into_bound_py_any(py),
            Values::UInt16(values) => at(values, row)?.into_bound_py_any(py),
            Values::UInt32(values) => at(values, row)?.into_bound_py_any(py),
            Values::UInt64(values) => at(values, row)?.into_bound_py_any(py),
            Values::Boolean(values) => {
                if row >= values.len() {
                    return Err(malformed());
                }
                Ok(PyBool::new(py, values.value(row)).to_owned().into_any())
            }
            Values::Float32(values, nan_as_none) => {
                Ok(float(py, f64::from(at(values, row)?), nan_as_none))
            }
            Values::Float64(values, nan_as_none) => Ok(float(py, at(values, row)?, nan_as_none)),
            // `Scalar.as_py()` raises UnicodeDecodeError for invalid UTF-8, as this does.
            Values::Utf8(offsets, data) => {
                Ok(PyString::from_bytes(py, bytes_at(offsets, data, row)?)?.into_any())
            }
            Values::LargeUtf8(offsets, data) => {
                Ok(PyString::from_bytes(py, bytes_at(offsets, data, row)?)?.into_any())
            }
            Values::Binary(offsets, data) => {
                Ok(PyBytes::new(py, bytes_at(offsets, data, row)?).into_any())
            }
            Values::LargeBinary(offsets, data) => {
                Ok(PyBytes::new(py, bytes_at(offsets, data, row)?).into_any())
            }
            Values::Decimal128(values, scale, decimal) => {
                decimal_value(decimal, at(values, row)?, scale)
            }
            Values::Decimal256(values, scale, decimal) => {
                decimal_value(decimal, at(values, row)?, scale)
            }
            Values::Date32(values, from_ordinal) => date_value(from_ordinal, at(values, row)?),
        }
    }
}

/// One cell, converted when [`PyTuple::new`] places it in its row.
struct Cell<'c, 'a, 'py> {
    column: &'c Column<'a, 'py>,
    row: usize,
}

impl<'py> IntoPyObject<'py> for Cell<'_, '_, 'py> {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        self.column.cell(py, self.row)
    }
}

fn malformed() -> PyErr {
    PyValueError::new_err("Arrow column buffers are shorter than the column")
}

fn at<T: Copy>(values: &[T], row: usize) -> PyResult<T> {
    values.get(row).copied().ok_or_else(malformed)
}

fn bytes_at<'d, O: OffsetSizeTrait>(
    offsets: &[O],
    data: &'d [u8],
    row: usize,
) -> PyResult<&'d [u8]> {
    let (Some(start), Some(end)) = (offsets.get(row), offsets.get(row + 1)) else {
        return Err(malformed());
    };
    data.get(start.as_usize()..end.as_usize())
        .ok_or_else(malformed)
}

fn float<'py>(py: Python<'py>, value: f64, nan_as_none: bool) -> Bound<'py, PyAny> {
    if nan_as_none && value.is_nan() {
        py.None().into_bound(py)
    } else {
        PyFloat::new(py, value).into_any()
    }
}

/// `Decimal("<unscaled>E<-scale>")` has the unscaled value as its coefficient
/// and `-scale` as its exponent, the same value and scale `Scalar.as_py()`
/// gives.
fn decimal_value<'py>(
    decimal: &Bound<'py, PyAny>,
    unscaled: impl Display,
    scale: i8,
) -> PyResult<Bound<'py, PyAny>> {
    decimal.call1((format!("{unscaled}E{}", -i32::from(scale)),))
}

fn date_value<'py>(from_ordinal: &Bound<'py, PyAny>, days: i32) -> PyResult<Bound<'py, PyAny>> {
    let ordinal = UNIX_EPOCH_ORDINAL + i64::from(days);
    if !(1..=MAX_DATE_ORDINAL).contains(&ordinal) {
        // `Scalar.as_py()` raises OverflowError outside `datetime.date`'s range.
        return Err(PyOverflowError::new_err("date value out of range"));
    }
    from_ordinal.call1((ordinal,))
}
