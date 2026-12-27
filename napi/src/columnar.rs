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

//! Columnar result batches for `fetchNextColumnarBatch()`.
//!
//! Each column of a kernel `RecordBatch` crosses the napi boundary as a
//! [`ColumnarArray`]: the fields of an Arrow C Data Interface
//! `ArrowArray` (length, offset, null count, buffers, children,
//! dictionary), with every buffer handed to JS as a Node `Buffer` over
//! the kernel's Arrow memory. Nothing is re-encoded, and no value is
//! converted or formatted here. Column types come only from the
//! existing `schema()` payload.

use std::collections::HashMap;
use std::ffi::c_void;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_buffer::bit_mask::set_bits;
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_data::{layout, ArrayData};
use arrow_schema::DataType;
use napi::bindgen_prelude::ToNapiValue;
use napi::{check_status, sys};

/// Every non-empty exported buffer starts at a multiple of this many
/// bytes: enough for any typed-array view over Arrow data
/// (`BigInt64Array`, `Float64Array`, ...).
const BUFFER_ALIGNMENT: usize = 8;

/// One result batch returned by `fetchNextColumnarBatch()`, as Arrow
/// arrays instead of Arrow IPC bytes.
///
/// - `columns[i]` holds field `i` of the `schema()` payload. Types come
///   only from that schema: the batch carries no type information, and
///   no value is converted or formatted in native code.
/// - Each `Buffer` is a zero-copy view over the batch's native Arrow
///   memory, except dictionary values: the kernel shares those with its
///   later batches, so each batch gets its own copy. A `Buffer` stays
///   valid until JS garbage-collects it, whatever happens to this object,
///   to later fetches, or to `cancel()` / `close()` of the handle.
/// - V8 does not see that native memory on its own. While any buffer over
///   a native allocation is alive, the whole allocation is reported to V8
///   as external memory, so GC pressure covers what the buffers keep alive.
/// - Every non-empty `Buffer` starts at an 8-byte-aligned address with
///   `byteOffset` 0, so typed-array views over it never throw `RangeError`.
///   A buffer whose native start is not aligned is copied once. Where the
///   runtime forbids external buffers, every buffer is a copy.
/// - Never write to a `Buffer`. Node has no read-only `Buffer`, but
///   writes are unsupported: each `Buffer` is a view of immutable Arrow
///   data. A write cannot reach native state or other batches (native
///   code does not read a batch again once it is returned), but every
///   view over the same bytes sees it. To mutate, copy first (e.g.
///   `Buffer.from(buf)`).
#[napi(object, object_from_js = false)]
pub struct ColumnarBatch {
    /// Number of rows in the batch.
    pub num_rows: i64,
    /// One array per field of the `schema()` payload, in field order.
    pub columns: Vec<ColumnarArray>,
}

/// One column (or child, or dictionary) of a `ColumnarBatch`, with the
/// fields of an Arrow C Data Interface `ArrowArray`.
#[napi(object, object_from_js = false)]
pub struct ColumnarArray {
    /// Number of logical elements.
    pub length: i64,
    /// Logical offset, in elements, into the buffers. Non-zero for sliced
    /// arrays. Applies as the C Data Interface `offset` does: to every
    /// buffer, bit-wise for bitmaps.
    pub offset: i64,
    /// Number of null elements (`length` for the Null type).
    pub null_count: i64,
    /// Buffers in Arrow columnar-format order, as in the C Data
    /// Interface. For every type that can hold nulls, `buffers[0]` is the
    /// validity bitmap, or `null` when the array has no nulls. Then, for
    /// example: values (primitive types, a bitmap for Boolean); offsets
    /// then data (Utf8, Binary); offsets (List, Map); none (Struct, Null).
    /// View types list the views, then the data buffers (each `Buffer`
    /// has its own length, so the C Data Interface's extra buffer of data
    /// lengths is left out).
    #[napi(ts_type = "Array<Buffer | null>")]
    pub buffers: Vec<Option<ColumnarBuffer>>,
    /// Child arrays (List, Struct, Map, ...), in child-field order.
    pub children: Vec<ColumnarArray>,
    /// Dictionary values of a Dictionary-encoded array. Absent otherwise.
    #[napi(ts_type = "ColumnarArray")]
    pub dictionary: Option<ColumnarDictionary>,
}

/// The `dictionary` of a [`ColumnarArray`], boxed to break the type
/// recursion.
pub struct ColumnarDictionary(Box<ColumnarArray>);

/// One buffer of a [`ColumnarArray`], converted to a Node `Buffer` on
/// the JS thread (see the `ToNapiValue` impl).
pub struct ColumnarBuffer {
    buffer: Buffer,
    allocation: Arc<Allocation>,
}

/// The native allocation behind one or more [`ColumnarBuffer`]s of a
/// batch. The allocation stays alive while any JS buffer over it does,
/// so its whole size is reported to V8 from the first buffer created
/// until the last one is finalized. V8 does not count external
/// buffers itself.
struct Allocation {
    bytes: i64,
    live_buffers: AtomicUsize,
}

impl Allocation {
    fn new(bytes: usize) -> Self {
        Self {
            bytes: i64::try_from(bytes).unwrap_or(i64::MAX),
            live_buffers: AtomicUsize::new(0),
        }
    }

    /// Records a new JS buffer over this allocation. Returns the change
    /// to report to V8's external memory.
    fn attach(&self) -> i64 {
        if self.live_buffers.fetch_add(1, Ordering::AcqRel) == 0 {
            self.bytes
        } else {
            0
        }
    }

    /// Records a finalized JS buffer. Returns the change to report to
    /// V8's external memory.
    fn detach(&self) -> i64 {
        if self.live_buffers.fetch_sub(1, Ordering::AcqRel) == 1 {
            -self.bytes
        } else {
            0
        }
    }
}

/// Allocations seen so far in one batch, keyed by start address.
type Allocations = HashMap<usize, Arc<Allocation>>;

impl ColumnarBatch {
    /// Describes `batch` for JS. Shares its buffers rather than copying
    /// them, except for dictionary values and buffers that need
    /// realigning.
    pub(crate) fn from_record_batch(batch: &RecordBatch) -> Self {
        let mut allocations = Allocations::new();
        Self {
            num_rows: count(batch.num_rows()),
            columns: batch
                .columns()
                .iter()
                .map(|column| ColumnarArray::new(&column.to_data(), false, &mut allocations))
                .collect(),
        }
    }
}

impl ColumnarArray {
    /// Mirrors arrow-rs `FFI_ArrowArray::new`: the same buffer list,
    /// children, dictionary and null count. With `copy`, every non-empty
    /// buffer, at any depth, is copied into an allocation of its own.
    fn new(data: &ArrayData, copy: bool, allocations: &mut Allocations) -> Self {
        let validity = layout(data.data_type())
            .can_contain_null_mask
            .then(|| validity(data));
        let buffers = validity
            .into_iter()
            .chain(data.buffers().iter().cloned().map(Some))
            .map(|buffer| buffer.map(|buffer| ColumnarBuffer::new(buffer, copy, allocations)))
            .collect();
        let (children, dictionary) = match data.data_type() {
            DataType::Dictionary(..) => (&[][..], data.child_data().first()),
            _ => (data.child_data(), None),
        };
        let null_count = match data.data_type() {
            DataType::Null => data.len(),
            _ => data.null_count(),
        };
        Self {
            length: count(data.len()),
            offset: count(data.offset()),
            null_count: count(null_count),
            buffers,
            children: children
                .iter()
                .map(|child| Self::new(child, copy, allocations))
                .collect(),
            // Copied: the IPC reader decodes a dictionary once and shares
            // its values with every later batch that uses it, so a JS
            // write to a shared buffer would reach batches the kernel has
            // not returned yet. The copy also keeps each allocation
            // within one batch, so it is reported to V8 only once.
            dictionary: dictionary
                .map(|values| ColumnarDictionary(Box::new(Self::new(values, true, allocations)))),
        }
    }
}

/// The validity bitmap of `data`, starting at `data.offset()` as the C
/// Data Interface requires. Same rule as arrow-rs `align_nulls`.
fn validity(data: &ArrayData) -> Option<Buffer> {
    let nulls = data.nulls()?;
    if nulls.offset() == data.offset() {
        return Some(nulls.buffer().clone());
    }
    if data.offset() == 0 {
        return Some(nulls.inner().sliced());
    }
    let mut bitmap = MutableBuffer::new_null(data.offset() + nulls.len());
    set_bits(
        bitmap.as_slice_mut(),
        nulls.validity(),
        data.offset(),
        nulls.offset(),
        nulls.len(),
    );
    Some(bitmap.into())
}

impl ColumnarBuffer {
    fn new(buffer: Buffer, copy: bool, allocations: &mut Allocations) -> Self {
        let buffer = if buffer.is_empty() || (!copy && is_aligned(buffer.as_ptr())) {
            buffer
        } else {
            copy_aligned(&buffer)
        };
        let allocation = allocations
            .entry(buffer.data_ptr().as_ptr() as usize)
            .or_insert_with(|| Arc::new(Allocation::new(buffer.capacity())));
        Self {
            allocation: Arc::clone(allocation),
            buffer,
        }
    }
}

fn is_aligned(ptr: *const u8) -> bool {
    (ptr as usize).is_multiple_of(BUFFER_ALIGNMENT)
}

/// Copies `buffer` into a new allocation. arrow-buffer allocations are
/// aligned to at least 64 bytes.
fn copy_aligned(buffer: &Buffer) -> Buffer {
    Buffer::from_slice_ref(buffer.as_slice())
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

impl ToNapiValue for ColumnarBuffer {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        let len = val.buffer.len();
        let mut value = ptr::null_mut();
        if len == 0 {
            // Nothing to share. An empty buffer's pointer may be dangling.
            // SAFETY: `env` is the live env napi-rs passes in; `value` is a
            // valid out-pointer.
            check_status!(
                unsafe { sys::napi_create_buffer(env, 0, ptr::null_mut(), &mut value) },
                "Failed to create empty columnar buffer"
            )?;
            return Ok(value);
        }
        // SAFETY: `cast_mut()` is only there because
        // `napi_create_external_buffer` takes `*mut c_void`. This binding
        // never writes through `data`, and `ColumnarBatch` forbids JS
        // writes: the Arrow memory is immutable and may be shared.
        let data = val.buffer.as_ptr().cast_mut().cast::<c_void>();
        // Attach before Node can run `finalize_buffer`, so its detach
        // always has a matching attach, even when Node runs it inside
        // `napi_create_external_buffer` (as it does for oversized
        // buffers).
        adjust_external_memory(env, val.allocation.attach());
        // The hint owns a reference to the Arrow memory until
        // `finalize_buffer` runs, so `data` stays valid for the JS
        // buffer's whole life.
        let hint = Box::into_raw(Box::new(val));
        // SAFETY: `data` points to `len` readable bytes kept alive by
        // `hint`; the finalizer matches the hint type.
        let status = unsafe {
            sys::napi_create_external_buffer(
                env,
                len,
                data,
                Some(finalize_buffer),
                hint.cast(),
                &mut value,
            )
        };
        if status == sys::Status::napi_no_external_buffers_allowed {
            // The runtime forbids external buffers (V8 sandbox): copy once.
            // SAFETY: Node did not take the hint, so it is still ours.
            let val = unsafe { Box::from_raw(hint) };
            // No finalizer will run for it: undo the attach here.
            adjust_external_memory(env, val.allocation.detach());
            // SAFETY: the source holds `len` readable bytes.
            check_status!(
                unsafe {
                    sys::napi_create_buffer_copy(
                        env,
                        len,
                        val.buffer.as_ptr().cast(),
                        ptr::null_mut(),
                        &mut value,
                    )
                },
                "Failed to copy columnar buffer"
            )?;
            return Ok(value);
        }
        // On any other failure the hint is leaked, not freed, and the
        // attach is not undone: Node may already have run the finalizer
        // (it does for oversized buffers), which detaches.
        check_status!(status, "Failed to create external columnar buffer")?;
        Ok(value)
    }
}

/// Finalizer of an external columnar buffer. Releases its reference to
/// the Arrow memory and, for the last buffer over an allocation, removes
/// the allocation from V8's external memory.
unsafe extern "C" fn finalize_buffer(env: sys::napi_env, _data: *mut c_void, hint: *mut c_void) {
    // SAFETY: `hint` is the `Box<ColumnarBuffer>` leaked in `to_napi_value`;
    // Node runs this finalizer once.
    let buffer = unsafe { Box::from_raw(hint.cast::<ColumnarBuffer>()) };
    let delta = buffer.allocation.detach();
    drop(buffer);
    adjust_external_memory(env, delta);
}

/// Best effort: memory accounting never fails a fetch or a finalizer.
fn adjust_external_memory(env: sys::napi_env, delta: i64) {
    if delta == 0 {
        return;
    }
    let mut total = 0;
    // SAFETY: `env` is the live env of the calling fetch or finalizer.
    let _ = unsafe { sys::napi_adjust_external_memory(env, delta, &mut total) };
}

impl ToNapiValue for ColumnarDictionary {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        // SAFETY: forwarded unchanged from the caller's contract.
        unsafe { ColumnarArray::to_napi_value(env, *val.0) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
    use arrow_array::ffi::FFI_ArrowArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray,
        DurationMicrosecondArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        Int8Array, IntervalDayTimeArray, IntervalYearMonthArray, ListArray, NullArray, StringArray,
        StructArray, TimestampMicrosecondArray,
    };
    use arrow_buffer::{BooleanBuffer, IntervalDayTime, NullBuffer, ScalarBuffer};
    use arrow_ipc::reader::StreamReader;
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{Field, Fields};
    use std::io::Cursor;

    const ROWS: usize = 16;

    /// Row `i` is null when `i % 3 == 1`.
    fn valid(i: usize) -> bool {
        i % 3 != 1
    }

    fn opt<T>(i: usize, v: T) -> Option<T> {
        valid(i).then_some(v)
    }

    /// One column per Arrow type the kernel emits, plus a Dictionary
    /// column and a Boolean column whose values and validity start at
    /// different bit offsets.
    fn all_types_batch() -> RecordBatch {
        let rows = 0..ROWS;
        let strings = ["", "a", "héllo", "日本語", "ZZ", "€"];
        let map = {
            let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
            for i in 0..ROWS {
                for j in 0..i % 3 {
                    builder.keys().append_value(format!("k{j}"));
                    builder.values().append_option(opt(j, j as i32));
                }
                builder.append(valid(i)).unwrap();
            }
            builder.finish()
        };
        let struct_array = StructArray::new(
            Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ]),
            vec![
                Arc::new(Int32Array::from_iter(
                    rows.clone().map(|i| opt(i + 1, i as i32)),
                )),
                Arc::new(StringArray::from_iter(
                    rows.clone().map(|i| opt(i + 2, strings[i % strings.len()])),
                )),
            ],
            Some(NullBuffer::from(
                rows.clone().map(valid).collect::<Vec<_>>(),
            )),
        );
        let mixed_offsets = BooleanArray::new(
            BooleanBuffer::new(Buffer::from_slice_ref([0b1010_1010u8; 4]), 3, ROWS),
            Some(NullBuffer::new(BooleanBuffer::new(
                Buffer::from_slice_ref([0b0110_1101u8; 4]),
                5,
                ROWS,
            ))),
        );
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "bool",
                Arc::new(BooleanArray::from_iter(
                    rows.clone().map(|i| opt(i, i % 2 == 0)),
                )),
            ),
            (
                "i8",
                Arc::new(Int8Array::from_iter(
                    rows.clone().map(|i| opt(i, i as i8 - 8)),
                )),
            ),
            (
                "i16",
                Arc::new(Int16Array::from_iter(
                    rows.clone().map(|i| opt(i, i as i16 * 300)),
                )),
            ),
            (
                "i32",
                Arc::new(Int32Array::from_iter(
                    rows.clone().map(|i| opt(i, i as i32 * 70_000)),
                )),
            ),
            (
                "i64",
                Arc::new(Int64Array::from_iter(
                    rows.clone().map(|i| opt(i, (i as i64) << 40)),
                )),
            ),
            (
                "f32",
                Arc::new(Float32Array::from_iter(
                    rows.clone().map(|i| opt(i, i as f32 / 3.0)),
                )),
            ),
            (
                "f64",
                Arc::new(Float64Array::from_iter(
                    rows.clone().map(|i| opt(i, i as f64 * -1.5)),
                )),
            ),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from_iter(
                        rows.clone().map(|i| opt(i, i as i128 * 10_i128.pow(20))),
                    )
                    .with_precision_and_scale(38, 10)
                    .unwrap(),
                ),
            ),
            (
                "utf8",
                Arc::new(StringArray::from_iter(
                    rows.clone().map(|i| opt(i, strings[i % strings.len()])),
                )),
            ),
            (
                "bin",
                Arc::new(BinaryArray::from_iter(
                    rows.clone().map(|i| opt(i, vec![i as u8; i % 4])),
                )),
            ),
            (
                "date",
                Arc::new(Date32Array::from_iter(
                    rows.clone().map(|i| opt(i, 19_000 + i as i32)),
                )),
            ),
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from_iter(
                    rows.clone().map(|i| opt(i, i as i64 * 1_000_001)),
                )),
            ),
            (
                "ts_tz",
                Arc::new(
                    TimestampMicrosecondArray::from_iter(rows.clone().map(|i| opt(i, -(i as i64))))
                        .with_timezone("UTC"),
                ),
            ),
            (
                "dur",
                Arc::new(DurationMicrosecondArray::from_iter(
                    rows.clone().map(|i| opt(i, i as i64 * 7)),
                )),
            ),
            (
                "ym",
                Arc::new(IntervalYearMonthArray::from_iter(
                    rows.clone().map(|i| opt(i, i as i32 - 3)),
                )),
            ),
            (
                "dt",
                Arc::new(IntervalDayTimeArray::from_iter(
                    rows.clone()
                        .map(|i| opt(i, IntervalDayTime::new(i as i32, -(i as i32)))),
                )),
            ),
            (
                "list",
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
                    rows.clone()
                        .map(|i| opt(i, (0..i % 4).map(|j| opt(j, j as i32)))),
                )),
            ),
            ("struct", Arc::new(struct_array)),
            ("map", Arc::new(map)),
            ("null", Arc::new(NullArray::new(ROWS))),
            (
                "dict",
                Arc::new(
                    rows.clone()
                        .map(|i| opt(i, strings[i % 3]))
                        .collect::<DictionaryArray<Int32Type>>(),
                ),
            ),
            ("bool_mixed_offsets", Arc::new(mixed_offsets)),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    }

    /// Checks `ours` against arrow-rs's own C Data Interface export of the
    /// same data: same length, offset, null count, buffer list (bytes and
    /// presence), children and dictionary. Every non-empty buffer must be
    /// 8-byte aligned and, where the source buffer already was, shared
    /// rather than copied. Under a dictionary (`copied`), every buffer
    /// must instead be a copy. Returns how many buffers were copied to
    /// realign them.
    fn assert_c_data_interface(ours: &ColumnarArray, data: &ArrayData, copied: bool) -> usize {
        let ffi = FFI_ArrowArray::new(data);
        assert_eq!(ours.length, ffi.len() as i64, "{:?}", data.data_type());
        assert_eq!(ours.offset, ffi.offset() as i64, "{:?}", data.data_type());
        assert_eq!(
            ours.null_count,
            ffi.null_count() as i64,
            "{:?}",
            data.data_type()
        );
        assert_eq!(
            ours.buffers.len(),
            ffi.num_buffers(),
            "{:?}",
            data.data_type()
        );
        let has_validity = layout(data.data_type()).can_contain_null_mask;
        let mut copies = 0;
        for (i, buffer) in ours.buffers.iter().enumerate() {
            let expected = ffi.buffer(i);
            let Some(buffer) = buffer else {
                assert!(
                    expected.is_null(),
                    "buffer {i} of {:?} missing",
                    data.data_type()
                );
                continue;
            };
            let bytes = buffer.buffer.as_slice();
            // SAFETY: `ffi` exports the same source buffers (and the same
            // validity rule), so each is at least as long as ours.
            let expected_bytes = unsafe { std::slice::from_raw_parts(expected, bytes.len()) };
            assert_eq!(
                bytes,
                expected_bytes,
                "buffer {i} of {:?}",
                data.data_type()
            );
            if bytes.is_empty() {
                continue;
            }
            assert!(
                is_aligned(buffer.buffer.as_ptr()),
                "buffer {i} of {:?}",
                data.data_type()
            );
            // The source buffer the export must share when it is aligned:
            // every data buffer, and the validity bitmap when it already
            // starts at the array offset.
            let source = match i.checked_sub(usize::from(has_validity)) {
                Some(j) => Some(&data.buffers()[j]),
                None => data
                    .nulls()
                    .filter(|nulls| nulls.offset() == data.offset())
                    .map(|nulls| nulls.buffer()),
            };
            if let Some(source) = source {
                if copied {
                    assert_ne!(
                        buffer.buffer.data_ptr(),
                        source.data_ptr(),
                        "buffer {i} of {:?} shared",
                        data.data_type()
                    );
                } else if is_aligned(source.as_ptr()) {
                    assert_eq!(
                        buffer.buffer.as_ptr(),
                        source.as_ptr(),
                        "buffer {i} of {:?} copied",
                        data.data_type()
                    );
                } else {
                    copies += 1;
                }
            }
        }
        let children = match data.data_type() {
            DataType::Dictionary(..) => &[][..],
            _ => data.child_data(),
        };
        assert_eq!(
            ours.children.len(),
            ffi.num_children(),
            "{:?}",
            data.data_type()
        );
        for (child, child_data) in ours.children.iter().zip(children) {
            copies += assert_c_data_interface(child, child_data, copied);
        }
        match (&ours.dictionary, data.data_type()) {
            (Some(dictionary), DataType::Dictionary(..)) => {
                assert!(ffi.dictionary().is_some());
                copies += assert_c_data_interface(&dictionary.0, &data.child_data()[0], true);
            }
            (None, DataType::Dictionary(..)) => panic!("dictionary missing"),
            (dictionary, _) => assert!(dictionary.is_none() && ffi.dictionary().is_none()),
        }
        copies
    }

    fn assert_batch(batch: &RecordBatch) -> usize {
        let exported = ColumnarBatch::from_record_batch(batch);
        assert_eq!(exported.num_rows, batch.num_rows() as i64);
        assert_eq!(exported.columns.len(), batch.num_columns());
        exported
            .columns
            .iter()
            .zip(batch.columns())
            .map(|(ours, column)| assert_c_data_interface(ours, &column.to_data(), false))
            .sum()
    }

    fn all_buffers(array: &ColumnarArray) -> Vec<&ColumnarBuffer> {
        let mut out: Vec<&ColumnarBuffer> = array.buffers.iter().flatten().collect();
        out.extend(array.children.iter().flat_map(all_buffers));
        out.extend(array.dictionary.iter().flat_map(|d| all_buffers(&d.0)));
        out
    }

    #[test]
    fn export_matches_c_data_interface_for_every_kernel_type() {
        // Zero-copy apart from dictionary values: arrow-buffer allocations
        // are aligned, so nothing needs realigning.
        assert_eq!(assert_batch(&all_types_batch()), 0);
    }

    #[test]
    fn sliced_export_keeps_offsets_and_copies_only_misaligned_buffers() {
        // Offset 9: 1-, 2- and 4-byte values, offsets and dictionary keys
        // start off 8-byte boundaries and must be copied; 8- and 16-byte
        // values and the Utf8/Binary data stay shared.
        let sliced = all_types_batch().slice(9, 5);
        assert!(assert_batch(&sliced) > 0);
    }

    #[test]
    fn copied_buffers_hold_identical_bytes_at_aligned_starts() {
        // The copy path on every buffer of both batches.
        for batch in [all_types_batch(), all_types_batch().slice(9, 5)] {
            let exported = ColumnarBatch::from_record_batch(&batch);
            for buffer in exported.columns.iter().flat_map(all_buffers) {
                let buffer = &buffer.buffer;
                let copy = copy_aligned(buffer);
                assert_eq!(copy.as_slice(), buffer.as_slice());
                assert!(copy.is_empty() || is_aligned(copy.as_ptr()));
            }
        }
    }

    #[test]
    fn allocation_is_reported_once_while_any_buffer_over_it_lives() {
        // Two columns over one allocation (as for an IPC-decoded batch)
        // and one column over its own.
        let shared = Buffer::from_vec((0..64).collect::<Vec<i32>>());
        let own = Int32Array::from(vec![7; 16]);
        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Int32Array::new(
                    ScalarBuffer::new(shared.clone(), 0, 16),
                    None,
                )) as ArrayRef,
            ),
            (
                "b",
                Arc::new(Int32Array::new(
                    ScalarBuffer::new(shared.clone(), 32, 16),
                    None,
                )),
            ),
            ("c", Arc::new(own)),
        ])
        .unwrap();
        let exported = ColumnarBatch::from_record_batch(&batch);
        let buffer = |column: usize| exported.columns[column].buffers[1].as_ref().unwrap();
        let (a, b, c) = (buffer(0), buffer(1), buffer(2));
        assert!(Arc::ptr_eq(&a.allocation, &b.allocation));
        assert!(!Arc::ptr_eq(&a.allocation, &c.allocation));
        let bytes = shared.capacity() as i64;
        assert_eq!(a.allocation.bytes, bytes);

        assert_eq!(a.allocation.attach(), bytes);
        assert_eq!(b.allocation.attach(), 0);
        assert_eq!(c.allocation.attach(), c.allocation.bytes);
        assert_eq!(
            a.allocation.detach(),
            0,
            "b still keeps the allocation alive"
        );
        assert_eq!(b.allocation.detach(), -bytes);
        assert_eq!(c.allocation.detach(), -c.allocation.bytes);
        // Balanced: every detach had its attach, so no counter wrapped.
        for buffer in [a, c] {
            assert_eq!(buffer.allocation.live_buffers.load(Ordering::Acquire), 0);
        }
    }

    #[test]
    fn dictionary_shared_across_ipc_batches_is_copied_into_each_batch() {
        // One dictionary message, then two record batches that use it.
        let values: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), None, Some("zzz")]));
        let batch = |keys: Vec<i32>| {
            let column = DictionaryArray::new(Int32Array::from(keys), Arc::clone(&values));
            RecordBatch::try_from_iter([("d", Arc::new(column) as ArrayRef)]).unwrap()
        };
        let (first, second) = (batch(vec![0, 1, 2]), batch(vec![2, 2, 0, 1]));
        let mut ipc = Vec::new();
        let mut writer = StreamWriter::try_new(&mut ipc, &first.schema()).unwrap();
        writer.write(&first).unwrap();
        writer.write(&second).unwrap();
        writer.finish().unwrap();
        drop(writer);
        let decoded = StreamReader::try_new(Cursor::new(ipc), None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(decoded, [first, second]);

        // The trigger: the reader keeps the decoded dictionary and shares
        // its values allocation with every batch that uses it.
        let shared =
            |batch: &RecordBatch| batch.column(0).to_data().child_data()[0].buffers()[1].data_ptr();
        assert_eq!(shared(&decoded[0]), shared(&decoded[1]));

        let exported: Vec<_> = decoded
            .iter()
            .map(ColumnarBatch::from_record_batch)
            .collect();
        let mut owners: HashMap<_, usize> = HashMap::new();
        for (i, (ours, batch)) in exported.iter().zip(&decoded).enumerate() {
            // Same values, in copies (checked buffer by buffer).
            assert_c_data_interface(&ours.columns[0], &batch.column(0).to_data(), false);
            for buffer in all_buffers(&ours.columns[0]) {
                if buffer.buffer.is_empty() {
                    continue;
                }
                let owner = *owners.entry(buffer.buffer.data_ptr()).or_insert(i);
                assert_eq!(owner, i, "an allocation is exported by two batches");
            }
        }

        // V8 sees each live native allocation exactly once: what both
        // batches report while alive is the size of what they keep alive.
        let live: Vec<_> = exported
            .iter()
            .flat_map(|batch| all_buffers(&batch.columns[0]))
            .filter(|buffer| !buffer.buffer.is_empty())
            .collect();
        let kept_alive: HashMap<_, _> = live
            .iter()
            .map(|buffer| (buffer.buffer.data_ptr(), buffer.allocation.bytes))
            .collect();
        let reported: i64 = live.iter().map(|buffer| buffer.allocation.attach()).sum();
        assert_eq!(reported, kept_alive.values().sum::<i64>());
        let released: i64 = live.iter().map(|buffer| buffer.allocation.detach()).sum();
        assert_eq!(released, -reported);
        for buffer in live {
            assert_eq!(buffer.allocation.live_buffers.load(Ordering::Acquire), 0);
        }
    }
}
