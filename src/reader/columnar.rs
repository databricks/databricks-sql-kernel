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
use std::sync::Arc;

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ColumnarData {
    #[serde(default)]
    columns: Vec<ColumnVector>,
}

#[derive(Debug, Clone, Deserialize)]
struct ColumnVector {
    #[serde(
        default,
        deserialize_with = "crate::types::sea::deserialize_base64_schema"
    )]
    null_mask: Option<Vec<u8>>,
    #[serde(flatten)]
    vectors: VectorArms,
}

/// Decode known value arms without interpreting unrelated server extensions as
/// vectors. Only the arm carrying this column's values is needed by the client.
#[derive(Debug, Clone, Deserialize)]
struct VectorArms {
    bool_values: Option<VectorValues>,
    byte_values: Option<VectorValues>,
    i16_values: Option<VectorValues>,
    i32_values: Option<VectorValues>,
    i64_values: Option<VectorValues>,
    double_values: Option<VectorValues>,
    string_values: Option<VectorValues>,
    binary_values: Option<VectorValues>,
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
                DataType::Decimal128(precision, scale) => {
                    let precision = column.type_precision.unwrap_or(i64::from(*precision));
                    let scale = column.type_scale.unwrap_or(i64::from(*scale));
                    if !(1..=38).contains(&precision)
                        || scale > precision
                        || i8::try_from(scale).is_err()
                    {
                        return Err(malformed("invalid APC decimal precision or scale"));
                    }
                    DataType::Decimal128(precision as u8, scale as i8)
                }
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
        let mut arms = [
            ("bool_values", &self.vectors.bool_values),
            ("byte_values", &self.vectors.byte_values),
            ("i16_values", &self.vectors.i16_values),
            ("i32_values", &self.vectors.i32_values),
            ("i64_values", &self.vectors.i64_values),
            ("double_values", &self.vectors.double_values),
            ("string_values", &self.vectors.string_values),
            ("binary_values", &self.vectors.binary_values),
        ]
        .into_iter()
        .filter_map(|(name, values)| values.as_ref().map(|values| (name, values)));
        let (kind, vector) = arms
            .next()
            .ok_or_else(|| malformed("APC column vector is missing a supported values arm"))?;
        if arms.next().is_some() {
            return Err(malformed("APC column vector has ambiguous values arms"));
        }
        let values = vector
            .values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let is_null = self
                    .null_mask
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
        Ok(match kind {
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

pub(super) fn decode(
    data: &ColumnarData,
    schema: SchemaRef,
    session_time_zone: Option<&str>,
) -> Result<RecordBatch> {
    if data.columns.len() != schema.fields().len() {
        return Err(malformed(
            "APC columnar column count disagrees with logical schema",
        ));
    }
    let arrays = data
        .columns
        .iter()
        .zip(schema.fields())
        .map(|(vector, field)| {
            let array = vector.decode()?;
            if array.data_type() == field.data_type() {
                return Ok(array);
            }
            // Only the Hive wire representations that differ from their
            // logical Arrow type need casts. Do not coerce an unrelated arm.
            if !matches!(
                (array.data_type(), field.data_type()),
                (DataType::Float64, DataType::Float32)
                    | (DataType::Utf8, DataType::Date32)
                    | (DataType::Utf8, DataType::Timestamp(_, _))
                    | (DataType::Utf8, DataType::Decimal128(_, _))
            ) {
                return Err(malformed("APC column vector disagrees with logical type"));
            }
            // Hive spells TIMESTAMP in the session's wall clock. Parse there,
            // then restore the canonical UTC label without shifting the instant.
            // TIMESTAMP_NTZ has no zone and must keep its wall-clock value.
            let parse_type = match field.data_type() {
                DataType::Timestamp(unit, Some(_)) if array.null_count() < array.len() => {
                    let session_time_zone = session_time_zone.ok_or_else(|| {
                        Error::not_implemented()
                            .message("APC columnar TIMESTAMP has an unknown session time zone after session-changing SQL; use Arrow results or reopen the session")
                            .with_sql_state("HYC00")
                    })?;
                    // Spark accepts UTC/GMT-prefixed offsets, while Arrow's
                    // timezone parser expects just the signed offset.
                    let zone = session_time_zone
                        .strip_prefix("UTC")
                        .or_else(|| session_time_zone.strip_prefix("GMT"))
                        .filter(|offset| offset.starts_with(['+', '-']))
                        .unwrap_or(session_time_zone);
                    DataType::Timestamp(*unit, Some(zone.into()))
                }
                data_type => data_type.clone(),
            };
            let parsed = arrow_cast::cast_with_options(
                array.as_ref(),
                &parse_type,
                &arrow_cast::CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )
            .map_err(|_| malformed("APC column vector disagrees with logical type"))?;
            if &parse_type == field.data_type() {
                Ok(parsed)
            } else {
                arrow_cast::cast(parsed.as_ref(), field.data_type())
                    .map_err(|_| malformed("invalid APC columnar timestamp"))
            }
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
    use arrow_array::Array;
    use arrow_schema::Field;
    use serde_json::json;

    #[test]
    fn all_eight_vector_arms_preserve_values_and_lsb_null_masks() {
        let cases: Vec<(&str, Value, ArrayRef)> = vec![
            (
                "bool_values",
                json!(true),
                Arc::new(BooleanArray::from(vec![true])),
            ),
            (
                "byte_values",
                json!(-128),
                Arc::new(Int8Array::from(vec![-128])),
            ),
            (
                "i16_values",
                json!(-32768),
                Arc::new(Int16Array::from(vec![-32768])),
            ),
            (
                "i32_values",
                json!(2147483647),
                Arc::new(Int32Array::from(vec![i32::MAX])),
            ),
            (
                "i64_values",
                json!("9007199254740993"),
                Arc::new(Int64Array::from(vec![9007199254740993])),
            ),
            (
                "double_values",
                json!(1.25),
                Arc::new(Float64Array::from(vec![1.25])),
            ),
            (
                "string_values",
                json!("exact 🦀"),
                Arc::new(StringArray::from(vec!["exact 🦀"])),
            ),
            (
                "binary_values",
                json!(STANDARD.encode([0, 255, 127])),
                Arc::new(BinaryArray::from_vec(vec![&[0, 255, 127]])),
            ),
        ];
        for (arm, value, expected) in cases {
            for mask in [
                None,
                Some(vec![]),
                Some(vec![0x82]),
                Some(vec![0x82, 0, 255]),
            ] {
                let mut values = vec![value.clone(); 10];
                let has_nulls = mask.as_ref().is_some_and(|mask| !mask.is_empty());
                if has_nulls {
                    values[1] = json!({"ignored":"placeholder"});
                    values[7] = Value::Null;
                }
                let mut vector = json!({arm:{"values":values},
                    "future_extension":true,"future_values":{"encoding":"unknown"}});
                if let Some(mask) = mask {
                    vector["null_mask"] = json!(STANDARD.encode(mask));
                }
                let decoded = serde_json::from_value::<ColumnVector>(vector)
                    .unwrap()
                    .decode()
                    .unwrap();
                assert_eq!(decoded.data_type(), expected.data_type(), "{arm}");
                assert_eq!(decoded.len(), 10);
                for row in 0..10 {
                    if has_nulls && matches!(row, 1 | 7) {
                        assert!(decoded.is_null(row), "{arm}: {row}");
                    } else {
                        assert_eq!(
                            decoded.slice(row, 1).as_ref(),
                            expected.as_ref(),
                            "{arm}: {row}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn unparseable_timestamp_values_or_zones_are_data_loss() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "instant",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("Etc/UTC".into())),
            true,
        )]));
        for (zone, value) in [
            ("not-a-time-zone", "2026-12-17 12:34:56"),
            ("America/Los_Angeles", "not-a-timestamp"),
            ("America/Los_Angeles", "2026-03-08 02:30:00"),
            ("America/Los_Angeles", "2026-11-01 01:30:00"),
        ] {
            let data: ColumnarData = serde_json::from_value(json!({"columns":[{
                "string_values":{"values":[value]}
            }]}))
            .unwrap();
            let error = decode(&data, schema.clone(), Some(zone)).unwrap_err();
            assert_eq!(error.code, crate::ErrorCode::DataLoss, "{zone}: {value}");
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
        }
    }

    #[test]
    fn unknown_zone_does_not_block_ntz_null_or_empty_timestamps() {
        for (zone, values, mask) in [
            (None, json!(["1970-01-01 00:00:00"]), vec![0]),
            (Some("Etc/UTC".into()), json!(["ignored"]), vec![1]),
            (Some("Etc/UTC".into()), json!([]), vec![]),
        ] {
            let data: ColumnarData = serde_json::from_value(json!({"columns":[{
                "string_values":{"values":values}, "null_mask":STANDARD.encode(&mask)
            }]}))
            .unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new(
                "t",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, zone),
                true,
            )]));
            let batch = decode(&data, schema.clone(), None).unwrap();
            assert_eq!(batch.schema(), schema);
            assert_eq!(batch.num_rows(), values.as_array().unwrap().len());
        }
    }

    #[test]
    fn nonfinite_doubles_and_nulls_are_not_string_coerced() {
        let data: ColumnarData = serde_json::from_value(json!({"columns":[{
            "double_values":{"values":["NaN","Infinity","-Infinity",{"null":"placeholder"}]},
            "null_mask":STANDARD.encode([8])
        }]}))
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, true)]));
        let batch = decode(&data, schema, Some("UTC")).unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(values.value(0).is_nan());
        assert_eq!(values.value(1), f64::INFINITY);
        assert_eq!(values.value(2), f64::NEG_INFINITY);
        assert!(values.is_null(3));
        // A plausible Arrow cast is not evidence of a matching SEA vector arm.
        let wrong = Arc::new(Schema::new(vec![Field::new("f", DataType::Utf8, true)]));
        let error = decode(&data, wrong, Some("UTC")).unwrap_err();
        assert_eq!(error.code, crate::ErrorCode::DataLoss);
        assert_eq!(error.sql_state.as_deref(), Some("HY000"));
    }
}
