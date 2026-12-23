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

use super::ResultReaderFactory;
use crate::kernel_error::{Error, Result};
use crate::types::sea::ResultManifest;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, RecordBatch, RecordBatchOptions, StringArray,
};
use arrow_schema::{DataType, Schema, SchemaRef};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ColumnarData {
    #[serde(default)]
    columns: Vec<ColumnVector>,
}

#[derive(Debug, Clone, Deserialize)]
struct ColumnVector {
    #[serde(default)]
    null_mask: Option<String>,
    #[serde(flatten)]
    vectors: HashMap<String, VectorValues>,
}

#[derive(Debug, Clone, Deserialize)]
struct VectorValues {
    #[serde(default)]
    values: Vec<Value>,
}

fn malformed(message: &str) -> Error {
    Error::data_loss().message(message).with_sql_state("HY000")
}

pub(super) fn schema(manifest: &ResultManifest) -> Result<SchemaRef> {
    let logical = ResultReaderFactory::extract_logical_schema_from_manifest(Some(manifest))?;
    let fields = logical
        .fields()
        .iter()
        .zip(&manifest.schema.columns)
        .map(|(field, column)| {
            // Hive vectors already carry textual complex/interval representations.
            let data_type = match field.data_type() {
                DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Struct(_)
                | DataType::Map(_, _)
                | DataType::Union(_, _)
                | DataType::Interval(_)
                | DataType::Duration(_)
                | DataType::Null => DataType::Utf8,
                DataType::Decimal128(precision, scale) => DataType::Decimal128(
                    column
                        .type_precision
                        .map_or(Ok(*precision), u8::try_from)
                        .map_err(|_| malformed("invalid APC decimal precision"))?,
                    column
                        .type_scale
                        .map_or(Ok(*scale), i8::try_from)
                        .map_err(|_| malformed("invalid APC decimal scale"))?,
                ),
                data_type => data_type.clone(),
            };
            Ok(field.as_ref().clone().with_data_type(data_type))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn integer(value: &Value) -> Result<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
        .ok_or_else(|| malformed("invalid APC columnar integer"))
}

impl ColumnVector {
    fn decode(&self) -> Result<ArrayRef> {
        if self.vectors.len() != 1 {
            return Err(malformed(
                "APC column vector must contain exactly one values arm",
            ));
        }
        let (kind, vector) = self.vectors.iter().next().expect("one values arm");
        let mask = self
            .null_mask
            .as_deref()
            .map(|mask| STANDARD.decode(mask))
            .transpose()
            .map_err(|_| malformed("invalid APC columnar null mask"))?;
        let values = vector
            .values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let is_null = mask
                    .as_ref()
                    .and_then(|mask| mask.get(index / 8))
                    .is_some_and(|byte| byte & (1 << (index % 8)) != 0);
                if is_null {
                    None
                } else {
                    Some(value)
                }
            })
            .collect::<Vec<_>>();
        macro_rules! primitive {
            ($array:ty, $convert:expr) => {{
                let values = values
                    .into_iter()
                    .map(|value| value.map($convert).transpose())
                    .collect::<Result<Vec<_>>>()?;
                Arc::new(<$array>::from(values)) as ArrayRef
            }};
        }
        Ok(match kind.as_str() {
            "bool_values" => primitive!(BooleanArray, |value: &Value| value
                .as_bool()
                .ok_or_else(|| malformed("invalid APC columnar boolean"))),
            "byte_values" => primitive!(Int8Array, |value: &Value| i8::try_from(integer(value)?)
                .map_err(|_| malformed("invalid APC columnar byte"))),
            "i16_values" => primitive!(Int16Array, |value: &Value| i16::try_from(integer(value)?)
                .map_err(|_| malformed("invalid APC columnar i16"))),
            "i32_values" => primitive!(Int32Array, |value: &Value| i32::try_from(integer(value)?)
                .map_err(|_| malformed("invalid APC columnar i32"))),
            "i64_values" => primitive!(Int64Array, integer),
            "double_values" => primitive!(Float64Array, |value: &Value| value
                .as_f64()
                .or_else(|| match value.as_str()? {
                    "NaN" => Some(f64::NAN),
                    "Infinity" => Some(f64::INFINITY),
                    "-Infinity" => Some(f64::NEG_INFINITY),
                    _ => None,
                })
                .ok_or_else(|| malformed("invalid APC columnar double"))),
            "string_values" => {
                let strings = values
                    .into_iter()
                    .map(|value| {
                        value
                            .map(|value| {
                                value
                                    .as_str()
                                    .ok_or_else(|| malformed("invalid APC columnar string"))
                            })
                            .transpose()
                    })
                    .collect::<Result<Vec<_>>>()?;
                Arc::new(StringArray::from(strings))
            }
            "binary_values" => {
                let bytes = values
                    .into_iter()
                    .map(|value| {
                        value
                            .map(|value| {
                                let value = value
                                    .as_str()
                                    .ok_or_else(|| malformed("invalid APC columnar binary"))?;
                                STANDARD
                                    .decode(value)
                                    .map_err(|_| malformed("invalid APC columnar binary base64"))
                            })
                            .transpose()
                    })
                    .collect::<Result<Vec<_>>>()?;
                Arc::new(BinaryArray::from_iter(
                    bytes.iter().map(|value| value.as_deref()),
                ))
            }
            _ => return Err(malformed("unknown APC column vector values arm")),
        })
    }
}

pub(super) fn decode(data: &ColumnarData, schema: SchemaRef) -> Result<RecordBatch> {
    if data.columns.len() != schema.fields().len() {
        return Err(malformed(
            "APC columnar column count disagrees with logical schema",
        ));
    }
    let arrays =
        data.columns
            .iter()
            .zip(schema.fields())
            .map(|(vector, field)| {
                let array = vector.decode()?;
                if array.data_type() == field.data_type() {
                    return Ok(array);
                }
                // Only Hive representations that differ from their logical Arrow type need casts.
                if !matches!(
                    (array.data_type(), field.data_type()),
                    (DataType::Float64, DataType::Float32)
                        | (DataType::Utf8, DataType::Date32)
                        | (DataType::Utf8, DataType::Timestamp(_, _))
                        | (DataType::Utf8, DataType::Decimal128(_, _))
                ) {
                    return Err(malformed("APC column vector disagrees with logical type"));
                }
                // Hive TIMESTAMP is session-local wall time; without the session zone
                // interpreting a non-NULL value as UTC would silently change its instant.
                if matches!(field.data_type(), DataType::Timestamp(_, Some(_))) {
                    if array.null_count() == array.len() {
                        return Ok(arrow_array::new_null_array(field.data_type(), array.len()));
                    }
                    return Err(Error::not_implemented()
                .message("APC columnar TIMESTAMP requires the session time zone; use Arrow results")
                .with_sql_state("HYC00"));
                }
                arrow_cast::cast_with_options(
                    array.as_ref(),
                    field.data_type(),
                    &arrow_cast::CastOptions {
                        safe: false,
                        ..Default::default()
                    },
                )
                .map_err(|_| malformed("APC column vector disagrees with logical type"))
            })
            .collect::<Result<Vec<_>>>()?;
    let rows = arrays.first().map_or(0, |array| array.len());
    RecordBatch::try_new_with_options(
        schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|_| malformed("inconsistent APC columnar vector lengths"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, Date32Array, Decimal128Array, Float32Array, TimestampMicrosecondArray,
    };
    use arrow_schema::TimeUnit;
    use serde_json::json;

    fn manifest(kind: &str) -> ResultManifest {
        serde_json::from_value(json!({
            "format":"COLUMN_BASED_SET", "schema":{"column_count":1,"columns":[{
                "name":"value", "type_name":kind, "type_text":kind, "position":0
            }]}
        }))
        .unwrap()
    }

    fn decode_one(kind: &str, vector: Value) -> Result<RecordBatch> {
        let data = serde_json::from_value(json!({"columns":[vector]})).unwrap();
        decode(&data, schema(&manifest(kind))?)
    }

    #[test]
    fn all_vectors_preserve_values_and_lsb_first_short_missing_or_excess_masks() {
        let cases: Vec<(&str, &str, Value, ArrayRef)> = vec![
            (
                "BOOLEAN",
                "bool_values",
                json!(true),
                Arc::new(BooleanArray::from(vec![true])),
            ),
            (
                "TINYINT",
                "byte_values",
                json!(-128),
                Arc::new(Int8Array::from(vec![-128])),
            ),
            (
                "SMALLINT",
                "i16_values",
                json!(-32768),
                Arc::new(Int16Array::from(vec![-32768])),
            ),
            (
                "INT",
                "i32_values",
                json!(2147483647),
                Arc::new(Int32Array::from(vec![i32::MAX])),
            ),
            (
                "BIGINT",
                "i64_values",
                json!(i64::MIN),
                Arc::new(Int64Array::from(vec![i64::MIN])),
            ),
            (
                "DOUBLE",
                "double_values",
                json!(1.25),
                Arc::new(Float64Array::from(vec![1.25])),
            ),
            (
                "STRING",
                "string_values",
                json!("hello"),
                Arc::new(StringArray::from(vec!["hello"])),
            ),
            (
                "BINARY",
                "binary_values",
                json!("AP8="),
                Arc::new(BinaryArray::from_vec(vec![&[0, 255]])),
            ),
        ];
        for (kind, arm, value, expected) in cases {
            // The final byte in the short-mask case is missing. Bits beyond row 11
            // in the excess-mask case must not affect values or the batch length.
            for mask in [None, Some(vec![2]), Some(vec![2, 0xf0, 0xff])] {
                let mut values = vec![value.clone(); 12];
                let mut vector = json!({arm:{"values":values}});
                if let Some(mask) = &mask {
                    values[1] = json!({"ignored":"NULL placeholder"});
                    vector[arm]["values"] = json!(values);
                    vector["null_mask"] = json!(STANDARD.encode(mask));
                }
                let batch = decode_one(kind, vector).unwrap();
                let array = batch.column(0);
                assert_eq!(batch.num_rows(), 12, "{kind}: {mask:?}");
                for row in 0..12 {
                    let is_null = mask.is_some() && row == 1;
                    assert_eq!(array.is_null(row), is_null, "{kind}: {mask:?}, row={row}");
                    if !is_null {
                        assert_eq!(array.slice(row, 1).to_data(), expected.to_data());
                    }
                }
            }
        }
    }

    #[test]
    fn integer_strings_and_nonfinite_doubles() {
        let batch = decode_one(
            "BIGINT",
            json!({"i64_values":{"values":[
                "9223372036854775807", "-9223372036854775808", 42
            ]}}),
        )
        .unwrap();
        assert_eq!(
            batch.column(0).to_data(),
            Int64Array::from(vec![i64::MAX, i64::MIN, 42]).to_data()
        );
        let batch = decode_one(
            "DOUBLE",
            json!({"double_values":{"values":[
            "NaN", "Infinity", "-Infinity", null
        ]}, "null_mask":"CA=="}),
        )
        .unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(values.value(0).is_nan());
        assert_eq!(values.value(1), f64::INFINITY);
        assert_eq!(values.value(2), f64::NEG_INFINITY);
        assert!(values.is_null(3));
    }

    #[test]
    fn bad_values_are_ignored_only_at_null_positions() {
        for (kind, arm, value) in [
            ("BOOLEAN", "bool_values", json!("true")),
            ("TINYINT", "byte_values", json!(128)),
            ("SMALLINT", "i16_values", json!(32768)),
            ("INT", "i32_values", json!(2147483648_i64)),
            ("BIGINT", "i64_values", json!("9223372036854775808")),
            ("DOUBLE", "double_values", json!("bad double")),
            ("STRING", "string_values", json!(0)),
            ("BINARY", "binary_values", json!("not base64!")),
            ("DECIMAL(10,2)", "string_values", json!("bad decimal")),
            ("DATE", "string_values", json!("bad date")),
            ("TIMESTAMP_NTZ", "string_values", json!("bad timestamp")),
        ] {
            let vector = json!({arm:{"values":[value]}, "null_mask":"AA=="});
            let error = decode_one(kind, vector.clone()).unwrap_err();
            assert_eq!(error.code, crate::ErrorCode::DataLoss, "{kind}: {error}");
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
            let mut masked = vector;
            masked["null_mask"] = json!("AQ==");
            let batch = decode_one(kind, masked).unwrap();
            assert!(batch.column(0).is_null(0));
        }
    }

    #[test]
    fn string_backed_logical_types_are_cast_without_changing_textual_types() {
        let cases: Vec<(&str, &str, ArrayRef)> = vec![
            (
                "DECIMAL(10,2)",
                "12.34",
                Arc::new(
                    Decimal128Array::from(vec![1234])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
            ),
            ("DATE", "1970-01-02", Arc::new(Date32Array::from(vec![1]))),
            (
                "TIMESTAMP_NTZ",
                "1970-01-02 00:00:00.123456",
                Arc::new(TimestampMicrosecondArray::from(vec![86_400_123_456])),
            ),
            (
                "ARRAY<INT>",
                "[1,2]",
                Arc::new(StringArray::from(vec!["[1,2]"])),
            ),
            (
                "MAP<STRING,INT>",
                "{a:1}",
                Arc::new(StringArray::from(vec!["{a:1}"])),
            ),
            (
                "STRUCT<a:INT>",
                "{a:1}",
                Arc::new(StringArray::from(vec!["{a:1}"])),
            ),
            (
                "INTERVAL YEAR TO MONTH",
                "1-2",
                Arc::new(StringArray::from(vec!["1-2"])),
            ),
        ];
        for (kind, value, expected) in cases {
            let batch = decode_one(kind, json!({"string_values":{"values":[value]}})).unwrap();
            assert_eq!(batch.column(0).to_data(), expected.to_data(), "{kind}");
        }
        let batch = decode_one("FLOAT", json!({"double_values":{"values":[1.25]}})).unwrap();
        assert_eq!(
            batch.column(0).to_data(),
            Float32Array::from(vec![1.25]).to_data()
        );

        // SEA may supply precision and scale separately from a bare DECIMAL name.
        let mut logical = manifest("DECIMAL");
        logical.schema.columns[0].type_precision = Some(12);
        logical.schema.columns[0].type_scale = Some(3);
        let data =
            serde_json::from_value(json!({"columns":[{"string_values":{"values":["12.345"]}}]}))
                .unwrap();
        let batch = decode(&data, schema(&logical).unwrap()).unwrap();
        assert_eq!(
            batch.column(0).to_data(),
            Decimal128Array::from(vec![12345])
                .with_precision_and_scale(12, 3)
                .unwrap()
                .to_data()
        );
    }

    #[test]
    fn zoned_timestamp_requires_session_zone_only_for_nonnull_values() {
        for kind in ["TIMESTAMP", "TIMESTAMP_LTZ"] {
            let error = decode_one(
                kind,
                json!({"string_values":{"values":["1970-01-01 00:00:00"]}}),
            )
            .unwrap_err();
            assert_eq!(error.code, crate::ErrorCode::InvalidArgument);
            assert_eq!(error.sql_state.as_deref(), Some("HYC00"));
            for (values, mask) in [(json!([{"placeholder":true}]), "AQ=="), (json!([]), "")] {
                let batch = decode_one(
                    kind,
                    json!({"string_values":{"values":values},"null_mask":mask}),
                )
                .unwrap();
                assert_eq!(batch.column(0).null_count(), batch.num_rows());
                assert_eq!(
                    batch.column(0).data_type(),
                    &DataType::Timestamp(TimeUnit::Microsecond, Some("Etc/UTC".into()))
                );
            }
        }
    }

    #[test]
    fn unknown_vectors_and_incompatible_shapes_are_data_loss() {
        for data in [
            json!({"columns":[]}),
            json!({"columns":[{"future_values":{"values":[1]}}]}),
            json!({"columns":[{"string_values":{"values":["1"]}}]}),
            json!({"columns":[{"i32_values":{"values":[1]}},{"i32_values":{"values":[1]}}]}),
        ] {
            let data = serde_json::from_value(data).unwrap();
            let error = decode(&data, schema(&manifest("INT")).unwrap()).unwrap_err();
            assert_eq!(error.code, crate::ErrorCode::DataLoss);
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
        }
    }
}
