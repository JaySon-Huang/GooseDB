// Copyright 2026 GooseDB Developers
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

//! Zero-copy 64-byte-aligned columnar frame format (`GooseFrame`).
//!
//! Layout:
//! ```text
//! [Header: 64 bytes (32B fields + 32B zero padding)]
//! [Metadata: meta_len bytes + zero padding to 64B boundary]
//! [Body: body_len bytes, every non-empty buffer starts at offset % 64 == 0]
//! ```
//!
//! When mounted from an [`AlignedSlab`] (e.g., directly after `lz4_flex::block::decompress_into`
//! or wire framing), all primitive buffers, bitmaps, `Variant` slices/arenas, `Dictionary`
//! indices, and out-of-line `Utf8` string payloads reference the shared slab with zero payload
//! copy and full 64-byte SIMD alignment (`as_ptr() as usize % 64 == 0`).

use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::hash::TableMap;

use crate::batch::RowVector;
use crate::bitmap::Bitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::AlignedSlab;
use crate::buffer::CACHE_LINE_ALIGN;
use crate::buffer::MutableAlignedSlab;
use crate::buffer::MutableBuffer;
use crate::error::VectorError;
use crate::source::WireColumnEncoding;
use crate::source::wire_column_codec;
use crate::vector::BinaryView;
use crate::vector::DictionaryVector;
use crate::vector::FlatVector;
use crate::vector::StringBuffer;
use crate::vector::StringView;
use crate::vector::VariantSlice;
use crate::vector::Vector;

pub const GOOSE_FRAME_MAGIC: [u8; 4] = *b"GSF1";
pub const GOOSE_FRAME_VERSION: u16 = 1;
pub const GOOSE_FRAME_HEADER_LEN: usize = 64;

const MAX_FRAME_ROWS: usize = 4_194_304;
const MAX_FRAME_LOGICAL_BYTES: usize = crate::serialize::MAX_DECOMPRESSED_CHUNK_BYTES;

const COL_ENC_NULL: u8 = 0;
const COL_ENC_FLAT: u8 = 1;
const COL_ENC_CONSTANT: u8 = 2;
const COL_ENC_DICTIONARY: u8 = 3;
const COL_ENC_FOR_BITPACK: u8 = 4;
const COL_ENC_DELTA_BITPACK: u8 = 5;
const COL_ENC_PFOR_FASTLANES_1024: u8 = 6;
const COL_ENC_LZ4: u8 = 7;

/// Options controlling optional column encodings inside a `GooseFrame`.
#[derive(Debug, Clone, Copy, Default)]
pub struct FrameEncodeOptions {
    /// Encodings the codec may select per column.
    pub allowed_encodings: crate::source::WireColumnEncodingSet,
    /// Test/benchmark override that forces a specific encoding instead of selecting one.
    pub forced_encoding: Option<WireColumnEncoding>,
}

impl FrameEncodeOptions {
    pub const fn column_encoding_enabled(&self) -> bool {
        !self.allowed_encodings.is_empty() || self.forced_encoding.is_some()
    }
}

/// Accounting produced while encoding one frame.
#[derive(Debug, Clone, Copy, Default)]
pub struct FrameEncodeStats {
    /// Number of columns emitted with an exchange integer encoding.
    pub encoded_columns: usize,
    /// Flat value bytes of those columns before encoding.
    pub column_raw_bytes: usize,
    /// Encoded body bytes of those columns.
    pub column_encoded_bytes: usize,
    /// Upper bound on memory used to decode column-encoded columns back into owned vectors,
    /// including transient codec scratch. Drives chunk-level decode reservations.
    pub decoded_column_bytes: usize,
    /// Number of material columns emitted without a column encoding. Zero means every
    /// non-trivial column is covered by the column-encoding layer.
    pub uncovered_material_columns: usize,
    /// Thread CPU nanoseconds spent selecting/encoding column bodies, when the CPU clock is
    /// available for at least one encoded column.
    pub column_encode_cpu_ns: Option<u64>,
}

/// Accounting produced while mounting one frame.
#[derive(Debug, Clone, Copy, Default)]
pub struct FrameDecodeStats {
    /// Thread CPU nanoseconds spent decoding column-encoded bodies, when the CPU clock is
    /// available for at least one decoded column.
    pub column_decode_cpu_ns: Option<u64>,
}

#[cfg(not(target_endian = "little"))]
compile_error!("GooseFrame assumes a little-endian host");

/// Sealed marker for little-endian plain-old-data primitives with no padding bytes.
///
/// # Safety
/// Every bit pattern must be valid and the type must have no uninitialized padding bytes.
unsafe trait Pod: Copy + Default + Send + Sync + 'static {}

unsafe impl Pod for u8 {}
unsafe impl Pod for i8 {}
unsafe impl Pod for i16 {}
unsafe impl Pod for u16 {}
unsafe impl Pod for i32 {}
unsafe impl Pod for i64 {}
unsafe impl Pod for i128 {}
unsafe impl Pod for u32 {}
unsafe impl Pod for u64 {}
unsafe impl Pod for f32 {}
unsafe impl Pod for f64 {}
unsafe impl Pod for VariantSlice {}

#[inline]
fn align_up_64(n: usize) -> usize {
    (n + (CACHE_LINE_ALIGN - 1)) & !(CACHE_LINE_ALIGN - 1)
}

#[derive(Debug, Clone, Copy)]
struct BufferDesc {
    offset: u64,
    byte_len: u64,
}

fn write_u8(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

fn write_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn write_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn checked_u32(len: usize) -> exn::Result<u32, VectorError> {
    u32::try_from(len)
        .map_err(|_| VectorError::overflow("GooseFrame field length exceeds u32::MAX").into())
}

fn write_str(buf: &mut Vec<u8>, s: &str) -> exn::Result<(), VectorError> {
    write_u32(buf, checked_u32(s.len())?);
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

fn write_buf_desc(buf: &mut Vec<u8>, desc: BufferDesc) {
    write_u64(buf, desc.offset);
    write_u64(buf, desc.byte_len);
}

fn read_u8(data: &[u8], pos: &mut usize) -> exn::Result<u8, VectorError> {
    if *pos >= data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u8 in GooseFrame"
        ));
    }
    let v = data[*pos];
    *pos += 1;
    Ok(v)
}

fn read_u16(data: &[u8], pos: &mut usize) -> exn::Result<u16, VectorError> {
    if *pos + 2 > data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u16 in GooseFrame"
        ));
    }
    let v = u16::from_le_bytes(data[*pos..*pos + 2].try_into().unwrap());
    *pos += 2;
    Ok(v)
}

fn read_u32(data: &[u8], pos: &mut usize) -> exn::Result<u32, VectorError> {
    if *pos + 4 > data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u32 in GooseFrame"
        ));
    }
    let v = u32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

fn read_u64(data: &[u8], pos: &mut usize) -> exn::Result<u64, VectorError> {
    if *pos + 8 > data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u64 in GooseFrame"
        ));
    }
    let v = u64::from_le_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

fn read_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
    len: usize,
) -> exn::Result<&'a [u8], VectorError> {
    if len > data.len() - *pos {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading bytes in GooseFrame"
        ));
    }
    let slice = &data[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

fn read_str(data: &[u8], pos: &mut usize) -> exn::Result<String, VectorError> {
    let len = read_u32(data, pos)? as usize;
    let bytes = read_bytes(data, pos, len)?;
    String::from_utf8(bytes.to_vec())
        .map_err(|e| VectorError::data_corruption(format!("Invalid UTF-8 in GooseFrame: {e}")))
        .map_err(Into::into)
}

fn read_buf_desc(data: &[u8], pos: &mut usize) -> exn::Result<BufferDesc, VectorError> {
    let offset = read_u64(data, pos)?;
    let byte_len = read_u64(data, pos)?;
    Ok(BufferDesc { offset, byte_len })
}

fn encode_datatype(buf: &mut Vec<u8>, dt: &DataType) {
    let tag = match dt {
        DataType::Boolean => 0,
        DataType::Int32 => 1,
        DataType::Int64 => 2,
        DataType::Float32 => 3,
        DataType::Float64 => 4,
        DataType::Utf8 => 5,
        DataType::Date32 => 6,
        DataType::TimestampMicros => 7,
        DataType::Null => 8,
        DataType::Decimal(p, s) => {
            buf.extend_from_slice(&[9, *p, *s as u8]);
            return;
        }
        DataType::Variant => 10,
        DataType::Int8 => 11,
        DataType::Int16 => 12,
        DataType::UInt8 => 13,
        DataType::UInt16 => 14,
        DataType::UInt32 => 15,
        DataType::UInt64 => 16,
        DataType::Binary => 17,
    };
    write_u8(buf, tag);
}

fn decode_datatype(data: &[u8], pos: &mut usize) -> exn::Result<DataType, VectorError> {
    match read_u8(data, pos)? {
        0 => Ok(DataType::Boolean),
        1 => Ok(DataType::Int32),
        2 => Ok(DataType::Int64),
        3 => Ok(DataType::Float32),
        4 => Ok(DataType::Float64),
        5 => Ok(DataType::Utf8),
        6 => Ok(DataType::Date32),
        7 => Ok(DataType::TimestampMicros),
        8 => Ok(DataType::Null),
        9 => {
            goose_ir::decimal::decimal_type(read_u8(data, pos)?.into(), read_u8(data, pos)?.into())
                .map_err(|e| VectorError::data_corruption(e.to_string()).into())
        }
        10 => Ok(DataType::Variant),
        11 => Ok(DataType::Int8),
        12 => Ok(DataType::Int16),
        13 => Ok(DataType::UInt8),
        14 => Ok(DataType::UInt16),
        15 => Ok(DataType::UInt32),
        16 => Ok(DataType::UInt64),
        17 => Ok(DataType::Binary),
        t => exn::bail!(VectorError::data_corruption(format!(
            "Unknown DataType tag {t} in GooseFrame"
        ))),
    }
}

fn encode_schema(buf: &mut Vec<u8>, schema: &Schema) -> exn::Result<(), VectorError> {
    write_u32(buf, checked_u32(schema.len())?);
    for field in &schema.fields {
        write_str(buf, &field.name)?;
        encode_datatype(buf, &field.data_type);
        write_u8(buf, u8::from(field.nullable));
        match field.id {
            Some(id) => {
                write_u8(buf, 1);
                write_u32(buf, id.0);
            }
            None => write_u8(buf, 0),
        }
        match &field.qualifier {
            Some(q) => {
                write_u8(buf, 1);
                write_str(buf, q)?;
            }
            None => write_u8(buf, 0),
        }
    }
    Ok(())
}

fn decode_schema(data: &[u8], pos: &mut usize) -> exn::Result<Schema, VectorError> {
    let num_cols = read_u32(data, pos)? as usize;
    if num_cols > (data.len() - *pos) / 7 {
        exn::bail!(VectorError::data_corruption(
            "Invalid schema field count in GooseFrame"
        ));
    }
    let mut fields = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let name = read_str(data, pos)?;
        let data_type = decode_datatype(data, pos)?;
        let nullable = read_u8(data, pos)? != 0;
        let mut field = Field::new(name, data_type, nullable);
        if read_u8(data, pos)? != 0 {
            field = field.with_id(ColumnId(read_u32(data, pos)?));
        }
        if read_u8(data, pos)? != 0 {
            field = field.with_qualifier(read_str(data, pos)?);
        }
        fields.push(field);
    }
    Ok(Schema::new(fields))
}

#[derive(Default)]
struct BodyBuilder {
    bytes: Vec<u8>,
}

impl BodyBuilder {
    fn pad_to_64(&mut self) {
        let aligned = align_up_64(self.bytes.len());
        if aligned > self.bytes.len() {
            self.bytes.resize(aligned, 0);
        }
    }

    fn push_bytes(&mut self, raw: &[u8]) -> BufferDesc {
        if raw.is_empty() {
            return BufferDesc {
                offset: 0,
                byte_len: 0,
            };
        }
        self.pad_to_64();
        let offset = self.bytes.len() as u64;
        self.bytes.extend_from_slice(raw);
        BufferDesc {
            offset,
            byte_len: raw.len() as u64,
        }
    }

    fn push_pod_slice<T: Pod>(&mut self, slice: &[T]) -> BufferDesc {
        let byte_len = std::mem::size_of_val(slice);
        if byte_len == 0 {
            return BufferDesc {
                offset: 0,
                byte_len: 0,
            };
        }
        // SAFETY: `T: Pod` has no padding bytes and target is little-endian.
        let raw = unsafe { std::slice::from_raw_parts(slice.as_ptr().cast::<u8>(), byte_len) };
        self.push_bytes(raw)
    }

    fn push_bitmap(&mut self, bm: &Bitmap) -> BufferDesc {
        let words = bm.to_aligned_words();
        self.push_pod_slice(words.as_slice())
    }
}

// Null slots may contain stale views. Inspect only valid slots in both passes.
fn write_arena<'a, T>(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    values: &'a [T],
    nulls: Option<&Bitmap>,
    kind: &str,
    len: impl Fn(&T) -> u32,
    bytes: impl Fn(&'a T) -> &'a [u8],
) -> exn::Result<(), VectorError> {
    let valid = |row| nulls.is_none_or(|bitmap| bitmap.is_set(row));
    let total = values
        .iter()
        .enumerate()
        .filter(|(row, _)| valid(*row))
        .try_fold(0u32, |total, (_, v)| total.checked_add(len(v)))
        .ok_or_else(|| {
            VectorError::overflow(format!("GooseFrame {kind} arena exceeds 32-bit size limit"))
        })?;
    let mut slices = Vec::with_capacity(values.len());
    let mut arena = Vec::with_capacity(total as usize);
    for (row, v) in values.iter().enumerate() {
        if valid(row) {
            slices.push(VariantSlice {
                offset: checked_u32(arena.len())?,
                len: len(v),
            });
            arena.extend_from_slice(bytes(v));
        } else {
            slices.push(VariantSlice::default());
        }
    }
    write_buf_desc(meta, body.push_pod_slice(&slices));
    write_buf_desc(meta, body.push_bytes(&arena));
    Ok(())
}

fn encode_nulls_meta(meta: &mut Vec<u8>, body: &mut BodyBuilder, nulls: Option<&Bitmap>) {
    match nulls {
        None => write_u8(meta, 0),
        Some(n) => {
            write_u8(meta, 1);
            let desc = body.push_bitmap(n);
            write_buf_desc(meta, desc);
        }
    }
}

/// Serialized FLAT body bytes for a flat string column: one 8-byte slice per row plus valid
/// payload bytes. Used for real-size threshold checks and column metrics.
fn flat_string_body_bytes(flat: &FlatVector) -> usize {
    match flat {
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            let payload: usize = views
                .as_slice()
                .iter()
                .enumerate()
                .filter(|(row, _)| nulls.as_ref().is_none_or(|b| b.is_set(*row)))
                .map(|(_, v)| v.as_bytes(buffers).len())
                .sum();
            views.len().saturating_mul(8).saturating_add(payload)
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            let payload: usize = views
                .as_slice()
                .iter()
                .enumerate()
                .filter(|(row, _)| nulls.as_ref().is_none_or(|b| b.is_set(*row)))
                .map(|(_, v)| v.0.as_bytes(buffers).len())
                .sum();
            views.len().saturating_mul(8).saturating_add(payload)
        }
        _ => flat
            .len()
            .saturating_mul(flat.data_type().nominal_byte_width()),
    }
}

/// Attempts to encode `flat` with an exchange column encoding. On success appends the tag,
/// null metadata, and body descriptor to `meta`/`body` and accumulates decode accounting.
fn try_encode_wire_column(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    flat: &FlatVector,
    data_type: &DataType,
    options: FrameEncodeOptions,
    stats: &mut FrameEncodeStats,
) -> bool {
    if !options.column_encoding_enabled() {
        return false;
    }
    let rows = flat.len();
    if rows == 0 {
        return false;
    }
    let Some(codec) = wire_column_codec() else {
        return false;
    };
    let cpu_start = goose_ir::GlobalContext::current().thread_cpu_time_ns();
    let Some(encoding) = options
        .forced_encoding
        .or_else(|| codec.choose(data_type, flat, options.allowed_encodings))
    else {
        return false;
    };
    let mut encoded = Vec::new();
    if codec
        .encode(encoding, data_type, flat, &mut encoded)
        .is_err()
    {
        return false;
    }
    let is_lz4_string = encoding == WireColumnEncoding::Lz4;
    let flat_bytes = if is_lz4_string {
        flat_string_body_bytes(flat)
    } else {
        rows.saturating_mul(data_type.nominal_byte_width())
    };
    if options.forced_encoding.is_none() {
        if is_lz4_string {
            if flat_bytes == 0 || encoded.len() >= flat_bytes {
                return false;
            }
        } else if encoded.len().saturating_mul(8) > flat_bytes.saturating_mul(7) {
            return false;
        }
    }
    if encoded.len() > MAX_FRAME_LOGICAL_BYTES {
        return false;
    }
    let decoded =
        match codec.decoded_column_bytes(encoding, data_type, &encoded, rows, flat.nulls()) {
            Ok(decoded) if decoded <= MAX_FRAME_LOGICAL_BYTES => decoded,
            _ => return false,
        };
    write_u8(meta, encoding.tag());
    encode_nulls_meta(meta, body, flat.nulls());
    let desc = body.push_bytes(&encoded);
    write_buf_desc(meta, desc);
    stats.encoded_columns = stats.encoded_columns.saturating_add(1);
    stats.column_raw_bytes = stats.column_raw_bytes.saturating_add(flat_bytes);
    stats.column_encoded_bytes = stats.column_encoded_bytes.saturating_add(encoded.len());
    stats.decoded_column_bytes = stats.decoded_column_bytes.saturating_add(decoded);
    if let Some(start) = cpu_start
        && let Some(elapsed) = goose_ir::GlobalContext::current()
            .thread_cpu_time_ns()
            .and_then(|end| end.checked_sub(start))
    {
        stats.column_encode_cpu_ns = Some(
            stats
                .column_encode_cpu_ns
                .unwrap_or(0)
                .saturating_add(elapsed),
        );
    }
    true
}

fn encode_flat_meta_and_body(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    flat: &FlatVector,
) -> exn::Result<(), VectorError> {
    encode_nulls_meta(meta, body, flat.nulls());
    crate::match_primitive_types!(|Kind, Prim|
        match flat {
            #(FlatVector::Kind { values, .. } => write_buf_desc(meta, body.push_pod_slice(values.as_slice())),)*
            FlatVector::Boolean { values, .. } => write_buf_desc(meta, body.push_bitmap(values)),
            FlatVector::Decimal128 { values, .. } => write_buf_desc(meta, body.push_pod_slice(values.as_slice())),
            FlatVector::Utf8 { views, buffers, nulls } => write_arena(
                meta, body, views.as_slice(), nulls.as_ref(), "UTF-8", |v| v.len, |v| v.as_bytes(buffers),
            )?,
            FlatVector::Binary { views, buffers, nulls } => write_arena(
                meta, body, views.as_slice(), nulls.as_ref(), "Binary", |v| v.0.len, |v| v.0.as_bytes(buffers),
            )?,
            FlatVector::Variant { slices, arena, nulls } => write_arena(
                meta, body, slices.as_slice(), nulls.as_ref(), "Variant", |v| v.len, |v| v.as_bytes(arena.as_slice()),
            )?,
        }
    );
    Ok(())
}

/// The proved-ASCII prefix has no interior UTF-8 code-point boundaries to reject.
/// Validate the remainder starting at the first block containing a non-ASCII byte.
fn unicode_suffix(bytes: &[u8]) -> exn::Result<Option<(usize, &str)>, VectorError> {
    const BLOCK: usize = 4096;
    let Some(block) = bytes.chunks(BLOCK).position(|chunk| !chunk.is_ascii()) else {
        return Ok(None);
    };
    let prefix = block * BLOCK;
    let suffix = std::str::from_utf8(&bytes[prefix..]).map_err(|e| {
        VectorError::data_corruption(format!("Invalid UTF-8 slab in GooseFrame: {e}"))
    })?;
    Ok(Some((prefix, suffix)))
}

struct BodyMount<'a> {
    slab: &'a AlignedSlab,
    body_start: usize,
    body_len: usize,
    last_end: usize,
    validate_untrusted: bool,
    logical_bytes_left: usize,
    variant_bytes_left: usize,
}

impl<'a> BodyMount<'a> {
    fn charge_logical_bytes(&mut self, bytes: usize, rows: usize) -> exn::Result<(), VectorError> {
        if self.validate_untrusted {
            self.logical_bytes_left = self
                .logical_bytes_left
                .checked_sub(bytes.saturating_mul(rows))
                .ok_or_else(|| {
                    VectorError::data_corruption("GooseFrame exceeds logical byte limit")
                })?;
        }
        Ok(())
    }

    fn claim_region(
        &mut self,
        desc: BufferDesc,
        expected_bytes: Option<usize>,
    ) -> exn::Result<(usize, usize), VectorError> {
        let byte_len = usize::try_from(desc.byte_len)
            .map_err(|_| VectorError::data_corruption("GooseFrame buffer length overflow"))?;
        if let Some(exp) = expected_bytes
            && byte_len != exp
        {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer byte_len {byte_len} != expected {exp}"
            )));
        }
        if byte_len == 0 {
            if desc.offset != 0 {
                exn::bail!(VectorError::data_corruption(
                    "GooseFrame empty buffer has non-zero offset"
                ));
            }
            return Ok((self.body_start, 0));
        }
        let offset = usize::try_from(desc.offset)
            .map_err(|_| VectorError::data_corruption("GooseFrame buffer offset overflow"))?;
        if offset % CACHE_LINE_ALIGN != 0 {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer offset {offset} is not 64-byte aligned"
            )));
        }
        if offset < self.last_end {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame overlapping or out-of-order buffer offset {offset} < {}",
                self.last_end
            )));
        }
        let end = offset
            .checked_add(byte_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame buffer end overflow"))?;
        if end > self.body_len {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer [{offset}..{end}) exceeds body_len {}",
                self.body_len
            )));
        }
        self.last_end = end;
        Ok((self.body_start + offset, byte_len))
    }

    fn mount_pod<T: Pod>(
        &mut self,
        desc: BufferDesc,
        expected_len: usize,
    ) -> exn::Result<AlignedBuffer<T>, VectorError> {
        let exp_bytes = expected_len
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| VectorError::data_corruption("GooseFrame element size overflow"))?;
        let (abs_offset, byte_len) = self.claim_region(desc, Some(exp_bytes))?;
        if byte_len == 0 {
            return Ok(AlignedBuffer::empty());
        }
        // SAFETY: `T: Pod` accepts every bit pattern, `abs_offset % 64 == 0`, and
        // `[abs_offset..abs_offset + byte_len)` is bounds-checked inside `self.slab`.
        Ok(unsafe { AlignedBuffer::<T>::from_shared_slab(self.slab, abs_offset, expected_len) })
    }

    fn mount_bitmap(
        &mut self,
        desc: BufferDesc,
        bit_len: usize,
    ) -> exn::Result<Bitmap, VectorError> {
        let num_words = bit_len.div_ceil(64);
        let words = self.mount_pod::<u64>(desc, num_words)?;
        Ok(Bitmap::from_raw_words(words, bit_len))
    }

    fn mount_optional_nulls(
        &mut self,
        meta: &[u8],
        pos: &mut usize,
        bit_len: usize,
    ) -> exn::Result<Option<Bitmap>, VectorError> {
        let has_nulls = read_u8(meta, pos)?;
        match has_nulls {
            0 => Ok(None),
            1 => {
                let desc = read_buf_desc(meta, pos)?;
                Ok(Some(self.mount_bitmap(desc, bit_len)?))
            }
            v => exn::bail!(VectorError::data_corruption(format!(
                "Invalid has_nulls tag {v} in GooseFrame"
            ))),
        }
    }

    fn mount_flat(
        &mut self,
        meta: &[u8],
        pos: &mut usize,
        dt: &DataType,
        num_rows: usize,
        payload_repetitions: usize,
    ) -> exn::Result<FlatVector, VectorError> {
        let nulls = self.mount_optional_nulls(meta, pos, num_rows)?;
        macro_rules! mount_values {
            ($kind:ident) => {
                FlatVector::$kind {
                    values: self.mount_pod(read_buf_desc(meta, pos)?, num_rows)?,
                    nulls,
                }
            };
        }
        let flat = match dt {
            DataType::Boolean => {
                let desc = read_buf_desc(meta, pos)?;
                FlatVector::Boolean {
                    values: self.mount_bitmap(desc, num_rows)?,
                    nulls,
                    len: num_rows,
                }
            }
            DataType::Int8 => mount_values!(Int8),
            DataType::Int16 => mount_values!(Int16),
            DataType::Int32 => mount_values!(Int32),
            DataType::Int64 => mount_values!(Int64),
            DataType::UInt8 => mount_values!(UInt8),
            DataType::UInt16 => mount_values!(UInt16),
            DataType::UInt32 => mount_values!(UInt32),
            DataType::UInt64 => mount_values!(UInt64),
            DataType::Float32 => mount_values!(Float32),
            DataType::Float64 => mount_values!(Float64),
            DataType::Date32 => mount_values!(Date32),
            DataType::TimestampMicros => mount_values!(TimestampMicros),
            DataType::Decimal(p, s) => {
                let desc = read_buf_desc(meta, pos)?;
                let values = self.mount_pod::<i128>(desc, num_rows)?;
                if self.validate_untrusted {
                    for (row, v) in values.as_slice().iter().enumerate() {
                        if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                            goose_ir::decimal::checked(*v, *p, *s)
                                .map_err(|e| VectorError::data_corruption(e.to_string()))?;
                        }
                    }
                }
                FlatVector::Decimal128 {
                    values,
                    precision: *p,
                    scale: *s,
                    nulls,
                }
            }
            DataType::Utf8 | DataType::Binary => {
                let slices_desc = read_buf_desc(meta, pos)?;
                let data_desc = read_buf_desc(meta, pos)?;
                let slices = self.mount_pod::<VariantSlice>(slices_desc, num_rows)?;
                let (data_abs_offset, data_byte_len) = self.claim_region(data_desc, None)?;
                let data_bytes =
                    &self.slab.as_slice()[data_abs_offset..data_abs_offset + data_byte_len];
                let utf8 = if *dt == DataType::Utf8 {
                    unicode_suffix(data_bytes)?
                } else {
                    None
                };
                let mut views = MutableBuffer::with_capacity(num_rows);
                let mut external = false;
                for (i, sl) in slices.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                        views.push(StringView::default());
                        continue;
                    }
                    let start = sl.offset as usize;
                    let len = sl.len as usize;
                    let end = start.checked_add(len).ok_or_else(|| {
                        VectorError::data_corruption("UTF-8 slice overflow in GooseFrame")
                    })?;
                    if end > data_byte_len {
                        exn::bail!(VectorError::data_corruption(
                            "UTF-8 slice out of bounds in GooseFrame"
                        ));
                    }
                    if utf8.is_some_and(|(prefix, text)| {
                        !text.is_char_boundary(start.saturating_sub(prefix))
                            || !text.is_char_boundary(end.saturating_sub(prefix))
                    }) {
                        exn::bail!(VectorError::data_corruption(
                            "String length splits a UTF-8 character in GooseFrame"
                        ));
                    }
                    self.charge_logical_bytes(len, payload_repetitions)?;
                    let bytes = &data_bytes[start..end];
                    views.push(if len <= StringView::INLINE_MAX {
                        StringView::new_inline(bytes)
                    } else {
                        external = true;
                        StringView::try_new_out_of_line(bytes, 0, sl.offset)?
                    });
                }
                let buffers = if external {
                    let shared = AlignedBuffer::from_shared_slab_bytes(
                        self.slab,
                        data_abs_offset,
                        data_byte_len,
                    );
                    vec![StringBuffer::Aligned(shared)]
                } else {
                    Vec::new()
                };
                let buffers = Arc::new(buffers);
                if *dt == DataType::Binary {
                    let mut binary_views = MutableBuffer::with_capacity(num_rows);
                    for view in views.iter().copied() {
                        binary_views.push(BinaryView(view));
                    }
                    FlatVector::Binary {
                        views: binary_views.freeze(),
                        buffers,
                        nulls,
                    }
                } else {
                    FlatVector::Utf8 {
                        views: views.freeze(),
                        buffers,
                        nulls,
                    }
                }
            }
            DataType::Variant => {
                let slices_desc = read_buf_desc(meta, pos)?;
                let arena_desc = read_buf_desc(meta, pos)?;
                let slices = self.mount_pod::<VariantSlice>(slices_desc, num_rows)?;
                let (arena_abs_offset, arena_byte_len) = self.claim_region(arena_desc, None)?;
                let arena = AlignedBuffer::from_shared_slab_bytes(
                    self.slab,
                    arena_abs_offset,
                    arena_byte_len,
                );
                let arena_bytes = arena.as_slice();
                for (i, sl) in slices.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                        continue;
                    }
                    let start = sl.offset as usize;
                    let len = sl.len as usize;
                    let end = start.checked_add(len).ok_or_else(|| {
                        VectorError::data_corruption("Variant slice overflow in GooseFrame")
                    })?;
                    if end > arena_byte_len {
                        exn::bail!(VectorError::data_corruption(
                            "Variant slice out of bounds in GooseFrame"
                        ));
                    }
                    self.charge_logical_bytes(len, payload_repetitions)?;
                    if self.validate_untrusted {
                        self.variant_bytes_left =
                            self.variant_bytes_left.checked_sub(len).ok_or_else(|| {
                                VectorError::data_corruption(
                                    "GooseFrame exceeds Variant validation budget",
                                )
                            })?;
                        let vref = goose_ir::VariantRef::from_bytes(&arena_bytes[start..end])
                            .map_err(|e| {
                                VectorError::data_corruption(format!(
                                    "Invalid Variant payload in GooseFrame: {e}"
                                ))
                            })?;
                        vref.validate_deep().map_err(|e| {
                            VectorError::data_corruption(format!(
                                "Corrupt Variant payload in GooseFrame: {e}"
                            ))
                        })?;
                    }
                }
                FlatVector::Variant {
                    slices,
                    arena,
                    nulls,
                }
            }
            DataType::Null => exn::bail!(VectorError::data_corruption(
                "Unexpected DataType::Null in GooseFrame flat column"
            )),
        };
        Ok(flat)
    }
}

/// Encodes a dictionary column as `COL_ENC_DICTIONARY` directly when already compact,
/// compacts referenced `Utf8`/`Binary` entries from a larger or sparse parent dictionary into
/// a dense per-batch dictionary when doing so saves wire bytes, or falls back to `COL_ENC_FLAT`.
fn encode_dictionary_candidate(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    col: &Vector,
    d: &DictionaryVector,
    data_type: &DataType,
    num_rows: usize,
) -> exn::Result<(), VectorError> {
    let dict_len = d.values.len();
    let write_dict_direct = |meta: &mut Vec<u8>,
                             body: &mut BodyBuilder,
                             values: &FlatVector,
                             indices: &[u32],
                             nulls: Option<&Bitmap>|
     -> exn::Result<(), VectorError> {
        write_u8(meta, COL_ENC_DICTIONARY);
        write_u32(meta, checked_u32(values.len())?);
        encode_flat_meta_and_body(meta, body, values)?;
        let idx_desc = body.push_pod_slice(indices);
        write_buf_desc(meta, idx_desc);
        match nulls {
            None => write_u8(meta, 0),
            Some(n) => {
                write_u8(meta, 1);
                let n_desc = body.push_bitmap(n);
                write_buf_desc(meta, n_desc);
            }
        }
        Ok(())
    };

    let encode_raw_dict =
        |meta: &mut Vec<u8>, body: &mut BodyBuilder| -> exn::Result<(), VectorError> {
            let flat_values = d.values.try_to_flat_shared()?;
            let normalized;
            let indices = if let Some(valid) = &d.nulls {
                normalized = d
                    .indices
                    .iter()
                    .enumerate()
                    .map(|(row, &index)| if valid.is_set(row) { index } else { 0 })
                    .collect::<Vec<_>>();
                &normalized
            } else {
                d.indices.as_slice()
            };
            write_dict_direct(meta, body, &flat_values, indices, d.nulls.as_ref())
        };

    if !matches!(data_type, DataType::Utf8 | DataType::Binary) {
        if dict_len <= num_rows {
            return encode_raw_dict(meta, body);
        }
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // Already small relative to the batch: keep the dictionary directly with zero remapping.
    if dict_len <= num_rows / 4 {
        return encode_raw_dict(meta, body);
    }
    if num_rows < 8 {
        if dict_len <= num_rows {
            return encode_raw_dict(meta, body);
        }
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // Compact referenced dictionary entries for this batch. Cap uniqueness at 7/8 of rows
    // so the compacted frame stays strictly below `GooseFrame::encoded_size_bound` and aborts
    // early on high-uniqueness batches.
    let max_unique = (num_rows * 7) / 8;
    let indices = d.indices.as_slice();
    let valid = d.nulls.as_ref();
    let mut used_old = Vec::<u32>::with_capacity(max_unique.min(dict_len).min(256));
    let mut remapped = Vec::<u32>::with_capacity(num_rows);
    let mut unique_payload_bytes = 0usize;
    let mut total_payload_bytes = 0usize;
    let payload_len = |idx: usize| -> usize {
        match d.values.as_ref() {
            Vector::Flat(FlatVector::Utf8 { views, .. }) => views[idx].len as usize,
            Vector::Flat(FlatVector::Binary { views, .. }) => views[idx].0.len as usize,
            _ => 0,
        }
    };

    let mut aborted = false;
    if dict_len <= num_rows.saturating_mul(4) {
        let mut dense = vec![u32::MAX; dict_len];
        for (row, &old_idx) in indices.iter().enumerate() {
            if let Some(bm) = valid
                && !bm.is_set(row)
            {
                remapped.push(0);
                continue;
            }
            let idx_usize = old_idx as usize;
            if idx_usize >= dict_len {
                exn::bail!(VectorError::data_corruption(
                    "Dictionary index out of bounds during GooseFrame encode"
                ));
            }
            let extra = payload_len(idx_usize);
            total_payload_bytes = total_payload_bytes.saturating_add(extra);
            let slot = &mut dense[idx_usize];
            let new_idx = if *slot != u32::MAX {
                *slot
            } else {
                if used_old.len() >= max_unique {
                    aborted = true;
                    break;
                }
                let next = used_old.len() as u32;
                used_old.push(old_idx);
                unique_payload_bytes = unique_payload_bytes.saturating_add(extra);
                *slot = next;
                next
            };
            remapped.push(new_idx);
        }
    } else {
        let mut map = TableMap::<u32, u32>::with_capacity_and_hasher(
            max_unique.min(dict_len),
            Default::default(),
        );
        for (row, &old_idx) in indices.iter().enumerate() {
            if let Some(bm) = valid
                && !bm.is_set(row)
            {
                remapped.push(0);
                continue;
            }
            let idx_usize = old_idx as usize;
            if idx_usize >= dict_len {
                exn::bail!(VectorError::data_corruption(
                    "Dictionary index out of bounds during GooseFrame encode"
                ));
            }
            let extra = payload_len(idx_usize);
            total_payload_bytes = total_payload_bytes.saturating_add(extra);
            let new_idx = match map.entry(old_idx) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    if used_old.len() >= max_unique {
                        aborted = true;
                        break;
                    }
                    let next = used_old.len() as u32;
                    used_old.push(old_idx);
                    unique_payload_bytes = unique_payload_bytes.saturating_add(extra);
                    *e.insert(next)
                }
            };
            remapped.push(new_idx);
        }
    }

    if aborted || used_old.is_empty() {
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // Match `write_arena`'s exact wire layout (8B `VariantSlice` + payload bytes per entry):
    // require compacted dictionary encoding (unique entries + 4B index/row) to beat flat.
    let compact_est = used_old
        .len()
        .saturating_mul(8)
        .saturating_add(unique_payload_bytes)
        .saturating_add(num_rows.saturating_mul(4));
    let flat_est = num_rows
        .saturating_mul(8)
        .saturating_add(total_payload_bytes);
    if compact_est >= flat_est {
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // If most of the parent dictionary is already referenced and fits within `num_rows`,
    // avoid copying `d.values`.
    if dict_len <= num_rows && used_old.len().saturating_mul(4) >= dict_len.saturating_mul(3) {
        return encode_raw_dict(meta, body);
    }

    let compact_values = d.values.take_shared(&used_old).try_to_flat_shared()?;
    write_dict_direct(meta, body, &compact_values, &remapped, d.nulls.as_ref())
}

/// Encodes a dictionary column, optionally competing its existing dictionary representation
/// against an LZ4-compressed flattened string representation. If the existing dictionary/FLAT
/// candidate survives, the column is marked uncovered for chunk-level compression fallback.
#[expect(
    clippy::too_many_arguments,
    reason = "frame encoding bytes plus dictionary context and stats are threaded explicitly"
)]
fn encode_dictionary_or_flat(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    col: &Vector,
    d: &DictionaryVector,
    data_type: &DataType,
    num_rows: usize,
    options: FrameEncodeOptions,
    stats: &mut FrameEncodeStats,
) -> exn::Result<(), VectorError> {
    let lz4_allowed = matches!(data_type, DataType::Utf8 | DataType::Binary)
        && options.allowed_encodings.contains(WireColumnEncoding::Lz4);
    if !lz4_allowed {
        stats.uncovered_material_columns = stats.uncovered_material_columns.saturating_add(1);
        return encode_dictionary_candidate(meta, body, col, d, data_type, num_rows);
    }

    let meta_start = meta.len();
    let body_start = body.bytes.len();
    let stats_start = *stats;

    // Try the LZ4-flat candidate first so accepted strings pay one flatten/encode.
    let flat = col.try_to_flat_shared()?;
    let lz4_ok = try_encode_wire_column(meta, body, &flat, data_type, options, stats);
    if lz4_ok {
        let lz4_len =
            meta.len().saturating_sub(meta_start) + body.bytes.len().saturating_sub(body_start);
        let mut dict_meta = Vec::new();
        let mut dict_body = BodyBuilder::default();
        encode_dictionary_candidate(&mut dict_meta, &mut dict_body, col, d, data_type, num_rows)?;
        let dict_len = dict_meta.len().saturating_add(dict_body.bytes.len());
        if dict_len < lz4_len {
            // Existing dictionary/flat representation is smaller; re-emit it into the real frame.
            meta.truncate(meta_start);
            body.bytes.truncate(body_start);
            *stats = stats_start;
            encode_dictionary_candidate(meta, body, col, d, data_type, num_rows)?;
            stats.uncovered_material_columns = stats.uncovered_material_columns.saturating_add(1);
        }
        return Ok(());
    }

    // LZ4 did not shrink the column; fall back to the existing dictionary/flat candidate.
    meta.truncate(meta_start);
    body.bytes.truncate(body_start);
    *stats = stats_start;
    encode_dictionary_candidate(meta, body, col, d, data_type, num_rows)?;
    stats.uncovered_material_columns = stats.uncovered_material_columns.saturating_add(1);
    Ok(())
}

/// Zero-copy 64-byte-aligned columnar frame encoder/decoder.
pub struct GooseFrame;

impl GooseFrame {
    /// Conservative peak workspace for gathering columns, packing the aligned body,
    /// and copying the finished frame into an initially empty destination buffer.
    pub fn encode_workspace_bound(batch: &RowVector) -> usize {
        Self::encode_workspace_bound_with_options(batch, FrameEncodeOptions::default())
    }

    /// Peak workspace bound including per-column selection/encoding scratch when enabled.
    pub fn encode_workspace_bound_with_options(
        batch: &RowVector,
        options: FrameEncodeOptions,
    ) -> usize {
        // Gathered values, packed variable-width columns, a growing body and
        // the destination frame can all coexist until the encoder returns.
        let base = Self::encoded_size_bound(batch).saturating_mul(5);
        if !options.column_encoding_enabled() {
            return base;
        }
        let rows = batch.active_rows();
        let sampled = rows.min(3 * 4096);
        let per_column = rows
            .saturating_mul(24)
            .saturating_add(sampled.saturating_mul(24))
            .saturating_add(1024);
        base.saturating_add(batch.schema.len().saturating_mul(per_column))
    }

    /// Upper bound on the serialized frame including metadata and alignment.
    pub fn encoded_size_bound(batch: &RowVector) -> usize {
        fn flattened(
            column: &Vector,
            dt: &DataType,
            rows: usize,
            select: Option<&crate::bitmap::SelectivityVector>,
        ) -> usize {
            // The nominal widths include room for inline byte views. A gathered
            // dictionary may also own an index and null flag per output row.
            let descriptors = rows.saturating_mul(dt.nominal_byte_width().saturating_add(5));
            descriptors.saturating_add(column.payload_bytes_for(0..column.len(), select, rows))
        }

        let rows = batch.active_rows();
        let mut bytes = 2 * GOOSE_FRAME_HEADER_LEN;
        for (column, field) in batch.columns.iter().zip(&batch.schema.fields) {
            let width = match column.as_ref() {
                Vector::Constant(_) => flattened(column, &field.data_type, 1, None),
                Vector::Dictionary(d) if d.values.len() <= rows => {
                    flattened(&d.values, &field.data_type, d.values.len(), None)
                        .saturating_add(rows.saturating_mul(5))
                }
                _ => flattened(column, &field.data_type, rows, batch.selection.as_ref()),
            };
            // At most five aligned buffers and their descriptors per column.
            bytes = bytes
                .saturating_add(8 * CACHE_LINE_ALIGN)
                .saturating_add(field.name.len())
                .saturating_add(field.qualifier.as_deref().map_or(0, str::len))
                .saturating_add(width);
        }
        bytes
    }

    /// Encodes a [`RowVector`] into a single 64-byte-aligned `GooseFrame` byte buffer.
    pub fn encode_batch(batch: &RowVector) -> Vec<u8> {
        let mut out = Vec::new();
        Self::encode_batch_into(batch, &mut out);
        out
    }

    /// Encodes a [`RowVector`] directly into a 64-byte-aligned [`AlignedSlab`].
    pub fn encode_batch_aligned(batch: &RowVector) -> AlignedSlab {
        let bytes = Self::encode_batch(batch);
        MutableAlignedSlab::from_slice(&bytes).freeze()
    }

    /// Appends one complete `GooseFrame` encoding of `batch` into `out`.
    pub fn encode_batch_into(batch: &RowVector, out: &mut Vec<u8>) {
        Self::try_encode_batch_into(batch, out).expect("validated frame dimensions");
    }

    pub fn try_encode_batch_into(
        batch: &RowVector,
        out: &mut Vec<u8>,
    ) -> exn::Result<(), VectorError> {
        Self::try_encode_batch_into_with_options(batch, out, FrameEncodeOptions::default())
            .map(|_| ())
    }

    pub fn try_encode_batch_into_with_options(
        batch: &RowVector,
        out: &mut Vec<u8>,
        options: FrameEncodeOptions,
    ) -> exn::Result<FrameEncodeStats, VectorError> {
        let rows = u32::try_from(batch.active_rows())
            .map_err(|_| VectorError::overflow("Frame row count exceeds u32"))?;
        let cols = u32::try_from(batch.schema.len())
            .map_err(|_| VectorError::overflow("Frame column count exceeds u32"))?;
        let compacted;
        let batch = if batch.selection.is_some() {
            compacted = batch.compact();
            &compacted
        } else {
            batch
        };
        let mut meta = Vec::new();
        let mut body = BodyBuilder::default();
        let mut stats = FrameEncodeStats::default();

        encode_schema(&mut meta, &batch.schema)?;
        for (col, field) in batch.columns.iter().zip(&batch.schema.fields) {
            if field.data_type == DataType::Null {
                write_u8(&mut meta, COL_ENC_NULL);
                continue;
            }
            match col.as_ref() {
                Vector::Constant(c) => {
                    write_u8(&mut meta, COL_ENC_CONSTANT);
                    let one = Vector::new_constant(c.value.clone(), 1).try_to_flat()?;
                    encode_flat_meta_and_body(&mut meta, &mut body, &one)?;
                }
                Vector::Dictionary(d) => {
                    encode_dictionary_or_flat(
                        &mut meta,
                        &mut body,
                        col.as_ref(),
                        d,
                        &field.data_type,
                        batch.num_rows,
                        options,
                        &mut stats,
                    )?;
                }
                _ => {
                    let flat = col.try_to_flat()?;
                    if !try_encode_wire_column(
                        &mut meta,
                        &mut body,
                        &flat,
                        &field.data_type,
                        options,
                        &mut stats,
                    ) {
                        write_u8(&mut meta, COL_ENC_FLAT);
                        encode_flat_meta_and_body(&mut meta, &mut body, &flat)?;
                        stats.uncovered_material_columns =
                            stats.uncovered_material_columns.saturating_add(1);
                    }
                }
            }
        }

        let meta_len = meta.len();
        let meta_len_wire = u32::try_from(meta_len)
            .map_err(|_| VectorError::overflow("Frame metadata exceeds u32"))?;
        let padded_meta_len = align_up_64(meta_len);
        let body_len = body.bytes.len();
        let total_len = GOOSE_FRAME_HEADER_LEN + padded_meta_len + body_len;

        let start = out.len();
        out.reserve(total_len);
        out.extend_from_slice(&GOOSE_FRAME_MAGIC);
        out.extend_from_slice(&GOOSE_FRAME_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // flags
        out.extend_from_slice(&rows.to_le_bytes());
        out.extend_from_slice(&cols.to_le_bytes());
        out.extend_from_slice(&meta_len_wire.to_le_bytes());
        out.extend_from_slice(&(body_len as u64).to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes()); // reserved
        out.resize(start + GOOSE_FRAME_HEADER_LEN, 0);
        out.extend_from_slice(&meta);
        out.resize(start + GOOSE_FRAME_HEADER_LEN + padded_meta_len, 0);
        out.extend_from_slice(&body.bytes);
        Ok(stats)
    }

    /// Zero-copy mounts a [`RowVector`] from a 64-byte-aligned [`AlignedSlab`] with full untrusted
    /// validation (schema, alignment, bounds, non-overlap, UTF-8 boundaries, Decimal bounds,
    /// dictionary domain, and deep Variant validation).
    pub fn mount_slab(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        let mut stats = FrameDecodeStats::default();
        Self::mount_slab_inner(&slab, None, true, &mut stats, None)
    }

    /// Mounts a frame and returns the column-decoding accounting gathered while mounting it.
    pub fn mount_slab_with_stats(
        slab: AlignedSlab,
    ) -> exn::Result<(RowVector, FrameDecodeStats), VectorError> {
        let mut stats = FrameDecodeStats::default();
        let batch = Self::mount_slab_inner(&slab, None, true, &mut stats, None)?;
        Ok((batch, stats))
    }

    /// Zero-copy mounts a [`RowVector`] from a CRC32-verified local spill [`AlignedSlab`],
    /// preserving all structural, alignment, UTF-8 boundary, and dictionary-domain checks while
    /// skipping redundant deep recursive `VariantRef::validate_deep` traversals. Writer-origin
    /// views and a valid compression checksum alone do not certify the text payload.
    pub fn mount_slab_trusted(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        let mut stats = FrameDecodeStats::default();
        Self::mount_slab_inner(&slab, None, false, &mut stats, None)
    }

    /// Zero-copy mounts a [`RowVector`] while optionally reusing a shared `Arc<Schema>` when the
    /// frame's decoded schema matches.
    pub fn mount_slab_with_schema(
        slab: AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
    ) -> exn::Result<RowVector, VectorError> {
        let mut stats = FrameDecodeStats::default();
        Self::mount_slab_inner(&slab, shared_schema, true, &mut stats, None)
    }

    pub(crate) fn mount_slab_with_schema_and_stats(
        slab: &AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
        stats: &mut FrameDecodeStats,
        column_decoded_budget: Option<&mut usize>,
    ) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(slab, shared_schema, true, stats, column_decoded_budget)
    }

    fn mount_slab_inner(
        slab: &AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
        validate_untrusted: bool,
        stats: &mut FrameDecodeStats,
        mut column_decoded_budget: Option<&mut usize>,
    ) -> exn::Result<RowVector, VectorError> {
        let bytes = slab.as_slice();
        if bytes.len() < GOOSE_FRAME_HEADER_LEN {
            exn::bail!(VectorError::data_corruption(format!(
                "Truncated GooseFrame header: {} < {GOOSE_FRAME_HEADER_LEN}",
                bytes.len()
            )));
        }
        if bytes[0..4] != GOOSE_FRAME_MAGIC {
            exn::bail!(VectorError::data_corruption(
                "Invalid GooseFrame magic bytes"
            ));
        }
        let mut hpos = 4usize;
        let version = read_u16(bytes, &mut hpos)?;
        if version != GOOSE_FRAME_VERSION {
            exn::bail!(VectorError::data_corruption(format!(
                "Unsupported GooseFrame version {version}"
            )));
        }
        let flags = read_u16(bytes, &mut hpos)?;
        if flags != 0 {
            exn::bail!(VectorError::data_corruption(format!(
                "Unsupported GooseFrame flags {flags:#x}"
            )));
        }
        let num_rows = read_u32(bytes, &mut hpos)? as usize;
        if validate_untrusted && num_rows > MAX_FRAME_ROWS {
            exn::bail!(VectorError::data_corruption("GooseFrame exceeds row limit"));
        }
        let num_cols = read_u32(bytes, &mut hpos)? as usize;
        let meta_len = read_u32(bytes, &mut hpos)? as usize;
        let body_len = usize::try_from(read_u64(bytes, &mut hpos)?)
            .map_err(|_| VectorError::data_corruption("GooseFrame body_len overflow"))?;
        let reserved = read_u32(bytes, &mut hpos)?;
        if reserved != 0 {
            exn::bail!(VectorError::data_corruption(
                "Non-zero reserved field in GooseFrame header"
            ));
        }
        let padded_meta_len = align_up_64(meta_len);
        let body_start = GOOSE_FRAME_HEADER_LEN
            .checked_add(padded_meta_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame metadata length overflow"))?;
        let expected_total = body_start
            .checked_add(body_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame total length overflow"))?;
        if bytes.len() != expected_total {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame length {} != expected {expected_total}",
                bytes.len()
            )));
        }

        let meta = &bytes[GOOSE_FRAME_HEADER_LEN..GOOSE_FRAME_HEADER_LEN + meta_len];
        let mut mpos = 0usize;
        let decoded_schema = decode_schema(meta, &mut mpos)?;
        if decoded_schema.len() != num_cols {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame schema column count {} != header num_cols {num_cols}",
                decoded_schema.len()
            )));
        }
        let schema = match shared_schema {
            Some(existing) if existing.as_ref() == &decoded_schema => Arc::clone(existing),
            _ => Arc::new(decoded_schema),
        };

        let mut mount = BodyMount {
            slab,
            body_start,
            body_len,
            last_end: 0,
            validate_untrusted,
            logical_bytes_left: MAX_FRAME_LOGICAL_BYTES,
            variant_bytes_left: MAX_FRAME_LOGICAL_BYTES,
        };

        let mut cols = Vec::with_capacity(num_cols);
        for field in &schema.fields {
            let dt = &field.data_type;
            mount.charge_logical_bytes(dt.nominal_byte_width(), num_rows)?;
            let enc = read_u8(meta, &mut mpos)?;
            let col = match enc {
                COL_ENC_NULL => {
                    if *dt != DataType::Null {
                        exn::bail!(VectorError::data_corruption(
                            "Null column encoding used for non-Null DataType in GooseFrame"
                        ));
                    }
                    Vector::new_null(DataType::Null, num_rows)
                }
                COL_ENC_FLAT => Vector::Flat(mount.mount_flat(meta, &mut mpos, dt, num_rows, 1)?),
                COL_ENC_CONSTANT => {
                    let single = mount.mount_flat(meta, &mut mpos, dt, 1, num_rows)?;
                    Vector::new_constant(single.get_scalar(0), num_rows)
                }
                COL_ENC_DICTIONARY => {
                    let dict_len = read_u32(meta, &mut mpos)? as usize;
                    if dict_len > num_rows {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary exceeds chunk row count"
                        ));
                    }
                    let values = mount.mount_flat(meta, &mut mpos, dt, dict_len, 0)?;
                    let idx_desc = read_buf_desc(meta, &mut mpos)?;
                    let indices = mount.mount_pod::<u32>(idx_desc, num_rows)?;
                    let has_nulls = read_u8(meta, &mut mpos)?;
                    let nulls = match has_nulls {
                        0 => None,
                        1 => {
                            let n_desc = read_buf_desc(meta, &mut mpos)?;
                            Some(mount.mount_bitmap(n_desc, num_rows)?)
                        }
                        v => exn::bail!(VectorError::data_corruption(format!(
                            "Invalid dictionary has_nulls tag {v} in GooseFrame"
                        ))),
                    };
                    if dict_len == 0
                        && num_rows != 0
                        && nulls.as_ref().is_some_and(|v| !v.any_set())
                    {
                        Vector::new_null(dt.clone(), num_rows)
                    } else {
                        for (row, &index) in indices.iter().enumerate() {
                            if nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) {
                                continue;
                            }
                            let index = index as usize;
                            if index >= dict_len {
                                exn::bail!(VectorError::data_corruption(
                                    "Dictionary key outside value domain"
                                ));
                            }
                            if validate_untrusted
                                && dt.is_variable_width()
                                && !values.is_null(index)
                            {
                                let len = match &values {
                                    FlatVector::Utf8 { views, .. } => views[index].len,
                                    FlatVector::Binary { views, .. } => views[index].0.len,
                                    FlatVector::Variant { slices, .. } => slices[index].len,
                                    _ => unreachable!("variable-width dictionary datatype"),
                                };
                                mount.charge_logical_bytes(len as usize, 1)?;
                            }
                        }
                        Vector::Dictionary(DictionaryVector {
                            values: Arc::new(Vector::Flat(values)),
                            indices,
                            nulls,
                        })
                    }
                }
                COL_ENC_FOR_BITPACK
                | COL_ENC_DELTA_BITPACK
                | COL_ENC_PFOR_FASTLANES_1024
                | COL_ENC_LZ4 => {
                    let encoding = WireColumnEncoding::from_tag(enc).ok_or_else(|| {
                        VectorError::data_corruption(format!(
                            "Unknown column encoding {enc} in GooseFrame"
                        ))
                    })?;
                    let nulls = mount.mount_optional_nulls(meta, &mut mpos, num_rows)?;
                    let body_desc = read_buf_desc(meta, &mut mpos)?;
                    let (abs, len) = mount.claim_region(body_desc, None)?;
                    let body_bytes = &mount.slab.as_slice()[abs..abs + len];
                    let codec = wire_column_codec().ok_or_else(|| {
                        VectorError::data_corruption(
                            "Encoded GooseFrame column received without WireColumnCodec installed",
                        )
                    })?;
                    let needed = codec.decoded_column_bytes(
                        encoding,
                        dt,
                        body_bytes,
                        num_rows,
                        nulls.as_ref(),
                    )?;
                    if needed > MAX_FRAME_LOGICAL_BYTES {
                        exn::bail!(VectorError::data_corruption(
                            "Encoded GooseFrame column exceeds logical byte limit"
                        ));
                    }
                    if encoding == WireColumnEncoding::Lz4 {
                        mount.charge_logical_bytes(needed, 1)?;
                    }
                    if let Some(budget) = column_decoded_budget.as_deref_mut() {
                        *budget = budget.checked_sub(needed).ok_or_else(|| {
                            VectorError::data_corruption(
                                "Chunk column-decoded bytes exceed header hint",
                            )
                        })?;
                    }
                    let cpu_start = goose_ir::GlobalContext::current().thread_cpu_time_ns();
                    let col = codec.decode(encoding, dt, body_bytes, num_rows, nulls)?;
                    if let Some(start) = cpu_start
                        && let Some(elapsed) = goose_ir::GlobalContext::current()
                            .thread_cpu_time_ns()
                            .and_then(|end| end.checked_sub(start))
                    {
                        stats.column_decode_cpu_ns = Some(
                            stats
                                .column_decode_cpu_ns
                                .unwrap_or(0)
                                .saturating_add(elapsed),
                        );
                    }
                    if col.len() != num_rows || col.data_type() != *dt {
                        exn::bail!(VectorError::data_corruption(
                            "Decoded column shape does not match GooseFrame schema"
                        ));
                    }
                    if mount.validate_untrusted
                        && matches!(dt, DataType::Decimal(..))
                        && let Vector::Flat(FlatVector::Decimal128 {
                            values,
                            precision,
                            scale,
                            nulls,
                        }) = &col
                    {
                        for (row, &v) in values.as_slice().iter().enumerate() {
                            if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                                goose_ir::decimal::checked(v, *precision, *scale)
                                    .map_err(|e| VectorError::data_corruption(e.to_string()))?;
                            }
                        }
                    }
                    col
                }
                other => exn::bail!(VectorError::data_corruption(format!(
                    "Unknown column encoding {other} in GooseFrame"
                ))),
            };
            cols.push(Arc::new(col));
        }

        if mpos != meta.len() {
            exn::bail!(VectorError::data_corruption(
                "Trailing metadata bytes in GooseFrame"
            ));
        }

        RowVector::new_with_rows(schema, cols, num_rows)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::ScalarValue;

    use super::*;

    #[test]
    fn frame_materialization_budget_counts_width_and_repetitions() {
        let slab = AlignedSlab::from_slice(&[]);
        let mut mount = BodyMount {
            slab: &slab,
            body_start: 0,
            body_len: 0,
            last_end: 0,
            validate_untrusted: true,
            logical_bytes_left: 128,
            variant_bytes_left: 128,
        };
        mount.charge_logical_bytes(24, 4).unwrap();
        mount.charge_logical_bytes(8, 4).unwrap();
        assert_eq!(mount.logical_bytes_left, 0);
        assert!(mount.charge_logical_bytes(1, 1).is_err());
    }

    #[test]
    fn local_and_public_mounts_validate_utf8_after_ascii_prefixes() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let column = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("a".repeat(4096) + "wx"),
                ScalarValue::Utf8("yz".into()),
            ],
        )
        .unwrap();
        let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
        let encoded = GooseFrame::encode_batch(&batch);
        let start = encoded.windows(4).position(|part| part == b"wxyz").unwrap();
        for pair in [[0xc3, 0xa9], [0xff, 0x80]] {
            let mut bytes = encoded.clone();
            bytes[start + 1..start + 3].copy_from_slice(&pair);
            let slab = AlignedSlab::from_slice(&bytes);
            assert!(GooseFrame::mount_slab(slab.clone()).is_err());
            assert!(GooseFrame::mount_slab_trusted(slab).is_err());
        }
        assert!(unicode_suffix(&vec![b'x'; 12000]).unwrap().is_none());
    }

    #[test]
    fn untrusted_mount_rejects_variant_decimal_scale_outside_range() {
        // Distinct coefficient bytes locate the scale byte that precedes them in the payload.
        const COEFFICIENT: i128 = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff;
        for nested in [false, true] {
            let mut builder = goose_ir::VariantBuilder::new();
            if nested {
                builder.begin_array();
            }
            builder.add_decimal128(COEFFICIENT, 2);
            if nested {
                builder.end_array().unwrap();
            }
            let value = builder.finish().unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, false)]));
            let column =
                Vector::from_scalars(&DataType::Variant, &[ScalarValue::Variant(value)]).unwrap();
            let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
            let encoded = GooseFrame::encode_batch(&batch);
            let at = encoded
                .windows(16)
                .position(|w| w == COEFFICIENT.to_le_bytes())
                .unwrap();
            GooseFrame::mount_slab(AlignedSlab::from_slice(&encoded)).unwrap();
            for scale in [-128i8, -1, 39, 127] {
                let mut bytes = encoded.clone();
                bytes[at - 1] = scale as u8;
                assert!(GooseFrame::mount_slab(AlignedSlab::from_slice(&bytes)).is_err());
            }
        }
    }

    #[test]
    fn zero_copy_mounts_all_types_with_64b_alignment_and_dedup_memory() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("d", DataType::Decimal(12, 2), true),
            Field::new("s", DataType::Utf8, true),
            Field::new("v", DataType::Variant, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("c", DataType::Int32, false),
            Field::new("dict", DataType::Utf8, true),
        ]));
        let i_col = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(30),
                ],
            )
            .unwrap(),
        );
        let d_col = Arc::new(
            Vector::from_scalars(
                &DataType::Decimal(12, 2),
                &[
                    ScalarValue::Decimal128(12345, 12, 2),
                    ScalarValue::Decimal128(-67890, 12, 2),
                    ScalarValue::Null(DataType::Decimal(12, 2)),
                ],
            )
            .unwrap(),
        );
        let s_col = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("short".into()),
                    ScalarValue::Utf8("this_is_a_zero_copy_out_of_line_utf8_payload_12345".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
        );
        let v0 = goose_ir::variant::parse_json(r#"{"k":[1,2,3],"s":"hello_variant"}"#).unwrap();
        let v2 = goose_ir::variant::parse_json(r#"{"nested":{"ok":true}}"#).unwrap();
        let v_col = Arc::new(
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(v0),
                    ScalarValue::Null(DataType::Variant),
                    ScalarValue::Variant(v2),
                ],
            )
            .unwrap(),
        );
        let b_col = Arc::new(
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(false),
                    ScalarValue::Null(DataType::Boolean),
                ],
            )
            .unwrap(),
        );
        let c_col = Arc::new(Vector::new_constant(ScalarValue::Int32(99), 3));
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("dict_long_entry_alpha_0001".into()),
                    ScalarValue::Utf8("dict_long_entry_beta_0002".into()),
                ],
            )
            .unwrap(),
        );
        let dict_col = Arc::new(Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 1, 0]),
            values: dict_vals,
            nulls: Some(Bitmap::from_bools(&[true, false, true])),
        }));

        let batch = RowVector::new(
            schema,
            vec![i_col, d_col, s_col, v_col, b_col, c_col, dict_col],
        )
        .unwrap();
        let slab = GooseFrame::encode_batch_aligned(&batch);
        let slab_start = slab.as_ptr() as usize;
        let slab_end = slab_start + slab.len();
        assert_eq!(slab_start % CACHE_LINE_ALIGN, 0);

        let mounted = GooseFrame::mount_slab(slab).unwrap();
        assert_eq!(mounted, batch);

        let check_in_slab = |ptr: usize| {
            assert_eq!(ptr % CACHE_LINE_ALIGN, 0, "pointer must be 64B-aligned");
            assert!(
                ptr >= slab_start && ptr < slab_end,
                "pointer {ptr:#x} must lie inside slab [{slab_start:#x}..{slab_end:#x})"
            );
        };
        if let Vector::Flat(FlatVector::Int64 { values, .. }) = mounted.column(0).as_ref() {
            check_in_slab(values.as_ptr() as usize);
        } else {
            panic!("expected Int64");
        }
        if let Vector::Flat(FlatVector::Decimal128 { values, .. }) = mounted.column(1).as_ref() {
            check_in_slab(values.as_ptr() as usize);
        } else {
            panic!("expected Decimal128");
        }
        if let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = mounted.column(2).as_ref() {
            assert_eq!(buffers.len(), 1);
            check_in_slab(buffers[0].as_ptr() as usize);
        } else {
            panic!("expected Utf8");
        }
        if let Vector::Flat(FlatVector::Variant { slices, arena, .. }) = mounted.column(3).as_ref()
        {
            check_in_slab(slices.as_ptr() as usize);
            check_in_slab(arena.as_ptr() as usize);
        } else {
            panic!("expected Variant");
        }
        if let Vector::Dictionary(d) = mounted.column(6).as_ref() {
            check_in_slab(d.indices.as_ptr() as usize);
        } else {
            panic!("expected Dictionary");
        }
    }

    #[test]
    fn frame_compacts_large_parent_utf8_dictionary_and_respects_bounds() {
        // Parent dictionary is much larger than the batch (200 entries > 64 rows),
        // but this batch only references 5 distinct entries (plus nulls with OOB sentinel index).
        let dict_scalars: Vec<ScalarValue> = (0..200)
            .map(|i| ScalarValue::Utf8(format!("product_name_long_dictionary_entry_{i:04}")))
            .collect();
        let parent_vals = Arc::new(Vector::from_scalars(&DataType::Utf8, &dict_scalars).unwrap());
        let picked = [17u32, 42, 88, 131, 199];
        let mut indices = Vec::with_capacity(64);
        let mut valid = Vec::with_capacity(64);
        for row in 0..64 {
            if row % 16 == 0 {
                indices.push(u32::MAX);
                valid.push(false);
            } else {
                indices.push(picked[row % picked.len()]);
                valid.push(true);
            }
        }
        let dict_col = Arc::new(Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&indices),
            values: parent_vals,
            nulls: Some(Bitmap::from_bools(&valid)),
        }));
        let schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Utf8, true)]));
        let batch = RowVector::new(Arc::clone(&schema), vec![dict_col]).unwrap();

        let bound = GooseFrame::encoded_size_bound(&batch);
        let encoded = GooseFrame::encode_batch(&batch);
        assert!(
            encoded.len() <= bound,
            "compacted frame {} exceeded encoded_size_bound {}",
            encoded.len(),
            bound
        );

        let flat_batch = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::new(Vector::Flat(batch.column(0).to_flat()))],
        )
        .unwrap();
        let flat_encoded = GooseFrame::encode_batch(&flat_batch);
        assert!(
            encoded.len() < flat_encoded.len() / 2,
            "expected compacted dictionary ({}) to be less than half of flat ({})",
            encoded.len(),
            flat_encoded.len()
        );

        let mounted = GooseFrame::mount_slab(MutableAlignedSlab::from_slice(&encoded).freeze())
            .expect("mount compacted dictionary frame");
        assert_eq!(mounted, batch);
        let Vector::Dictionary(d) = mounted.column(0).as_ref() else {
            panic!("expected compacted dictionary column on mount");
        };
        assert_eq!(d.values.len(), picked.len());
    }

    #[test]
    fn frame_dictionary_high_uniqueness_and_all_null_fall_back_to_flat() {
        let dict_scalars: Vec<ScalarValue> = (0..100)
            .map(|i| ScalarValue::Utf8(format!("unique_long_string_value_{i:04}")))
            .collect();
        let parent_vals = Arc::new(Vector::from_scalars(&DataType::Utf8, &dict_scalars).unwrap());
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));

        // 100% unique (64 distinct in 64 rows) -> falls back to flat.
        let unique_col = Arc::new(Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&(0u32..64).collect::<Vec<_>>()),
            values: Arc::clone(&parent_vals),
            nulls: None,
        }));
        let unique_batch = RowVector::new(Arc::clone(&schema), vec![unique_col]).unwrap();
        let mounted_unique =
            GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&unique_batch)).unwrap();
        assert_eq!(mounted_unique, unique_batch);
        assert!(matches!(
            mounted_unique.column(0).as_ref(),
            Vector::Flat(FlatVector::Utf8 { .. })
        ));

        // All-null dictionary with OOB indices -> falls back to flat cleanly.
        let all_null_col = Arc::new(Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[u32::MAX; 16]),
            values: parent_vals,
            nulls: Some(Bitmap::new_all_unset(16)),
        }));
        let all_null_batch = RowVector::new(schema, vec![all_null_col]).unwrap();
        let mounted_null =
            GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&all_null_batch)).unwrap();
        assert_eq!(mounted_null, all_null_batch);
        assert!(matches!(
            mounted_null.column(0).as_ref(),
            Vector::Flat(FlatVector::Utf8 { .. })
        ));
    }
}
