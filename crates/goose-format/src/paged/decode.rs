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

use std::sync::Arc;

use exn::Result;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::GooseFrame;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use super::PageEncoding;
use super::V2_PAGE_ROWS;
use super::alp::decode_alp_f32_selected;
use super::alp::decode_alp_f32_to_buffer;
use super::alp::decode_alp_f64_selected;
use super::alp::decode_alp_f64_to_buffer;
use super::bitpack::V2PageDecompressor;
use super::bitpack::V2StripeDecomp;
use super::bitpack::bitmap_from_le_bytes;
use super::bitpack::decode_null_header;
use super::bitpack::decode_null_header_selected;
use super::bitpack::low_bits_mask;
use super::bitpack::read_packed_bits;
use super::bitpack::read_varint_u32;
use super::bitpack::unpack_bits_with;
use super::bitpack::unpack_u64_lanes;
use super::bitpack::unpack_u64_selected;
use super::bitpack::zigzag_decode;
use super::decode_bytes::decode_dict_codes;
use super::decode_bytes::decode_dict_codes_selected;
use super::decode_bytes::decode_plain_bytes_selected_to_vector;
use super::decode_bytes::decode_plain_bytes_to_vector;
use super::decode_bytes::decode_v2_plain_bytes_owned;
use super::decode_bytes::materialize_dict_vector;
use super::decode_bytes::select_dict_codes;
use super::encode::IntLikeFill;
use super::encode::IntLikeKind;
use super::index::PageEntry;
use super::index::SubBlockEntry;
use super::pfor::decode_pfor_selected;
use super::pfor::decode_pfor_to_vector;
use super::pfor::eval_pfor_predicates;
use super::pfor::pfor_supports_predicate;
use crate::IoError;
use crate::fsst::FsstTable;
use crate::fsst::decode_utf8_fsst_selected_to_vector;
use crate::fsst::decode_utf8_fsst_to_vector;
use crate::fsst::eval_fsst_eq_page;
use crate::fsst::eval_fsst_like_page;
use crate::fsst::eval_fsst_prefix_page;
use crate::fsst::literal_like_prefix;
use crate::predicate::EarlyPredicate;
use crate::predicate::eval_early_predicates;

fn check_packed_bytes(
    body_len: usize,
    header_len: usize,
    count: usize,
    bw: u8,
) -> Result<(), IoError> {
    let packed_bytes = count
        .checked_mul(usize::from(bw))
        .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
        .div_ceil(8);
    let required = header_len
        .checked_add(packed_bytes)
        .ok_or_else(|| IoError::data_corruption("Bit-packed byte length overflow"))?;
    if body_len < required {
        exn::bail!(IoError::data_corruption(
            "Truncated bit-packed page payload"
        ));
    }
    Ok(())
}

/// Splits a `ForBitPack` body into `(min_v, bw, packed deltas)` after checking that the deltas
/// of `num_rows` rows are present.
fn for_bitpack_header(body: &[u8], num_rows: usize) -> Result<(i64, u8, &[u8]), IoError> {
    if body.len() < 9 {
        exn::bail!(IoError::data_corruption("Truncated FOR page header"));
    }
    let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows, bw)?;
    Ok((min_v, bw, &body[9..]))
}

/// `ForBitPack` values `min_v + delta` of every row, or only of `rows`, decoded straight into
/// the output buffer.
struct ForBitPackValues<'a> {
    min_v: i64,
    bw: u8,
    packed: &'a [u8],
    rows: Option<&'a [u32]>,
}

impl IntLikeFill for ForBitPackValues<'_> {
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        let value = |d: u64| conv((self.min_v as u64).wrapping_add(d) as i64);
        match self.rows {
            None => unpack_bits_with(self.packed, out.len(), self.bw, |i, d| out[i] = value(d)),
            Some(rows) => {
                let mask = low_bits_mask(self.bw);
                let bw = usize::from(self.bw);
                for (slot, &row) in out.iter_mut().zip(rows) {
                    *slot = value(read_packed_bits(self.packed, row as usize * bw, mask));
                }
            }
        }
        Ok(())
    }
}

/// The integer family of a column, when its pages store `i64` values.
fn int_like_kind(field: &Field, narrow_decimal_i64: bool) -> Option<IntLikeKind> {
    match &field.data_type {
        DataType::Decimal(p, s) if narrow_decimal_i64 => Some(IntLikeKind::NarrowDecimal(*p, *s)),
        dt => IntLikeKind::from_data_type(dt),
    }
}

fn decode_i64_for_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
    unpack_u64_lanes(packed, num_rows, bw, tmp);
    out.clear();
    out.extend(tmp.iter().map(|&d| (min_v as u64).wrapping_add(d) as i64));
    Ok(())
}

fn decode_i64_delta_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    out.clear();
    if num_rows == 0 {
        return Ok(());
    }
    if body.len() < 9 {
        exn::bail!(IoError::data_corruption("Truncated Delta page header"));
    }
    let first = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid Delta bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows - 1, bw)?;
    unpack_u64_lanes(&body[9..], num_rows - 1, bw, tmp);
    out.reserve(num_rows);
    out.push(first);
    let mut cur = first;
    out.extend(tmp.iter().map(|&z| {
        cur = cur.wrapping_add(zigzag_decode(z));
        cur
    }));
    Ok(())
}

/// Decodes an exchange integer column body (no page null header) into its typed vector.
pub(crate) fn decode_exchange_i64_body(
    encoding: PageEncoding,
    body: &[u8],
    num_rows: usize,
    kind: IntLikeKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    match encoding {
        PageEncoding::ForBitPack => {
            let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
            let values = ForBitPackValues {
                min_v,
                bw,
                packed,
                rows: None,
            };
            kind.vector_from_fill(num_rows, nulls, &values)
        }
        PageEncoding::DeltaBitPack => {
            let mut tmp_u64 = Vec::new();
            let mut out = Vec::new();
            decode_i64_delta_to_vec(body, num_rows, &mut tmp_u64, &mut out)?;
            Ok(kind.vector_from_i64(&out, nulls))
        }
        PageEncoding::PforFastLanes1024 => decode_pfor_to_vector(body, num_rows, kind, nulls),
        _ => exn::bail!(IoError::data_corruption(
            "Unsupported exchange integer encoding"
        )),
    }
}

fn decode_u64_for_body(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    if body.len() < 9 {
        exn::bail!(IoError::data_corruption("Truncated UInt64 FOR page"));
    }
    let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid UInt64 FOR bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows, bw)?;
    let mut tmp_u64 = Vec::new();
    unpack_u64_lanes(&body[9..], num_rows, bw, &mut tmp_u64);
    let mut b = MutableBuffer::<u64>::with_capacity(num_rows);
    b.resize(num_rows, 0);
    for (d, &delta) in b.iter_mut().zip(tmp_u64.iter()) {
        *d = min_v.wrapping_add(delta);
    }
    Ok(Vector::Flat(FlatVector::UInt64 {
        values: b.freeze(),
        nulls,
    }))
}

/// Decodes an exchange `UInt64` column body (no page null header) into its vector.
pub(crate) fn decode_exchange_u64_body(
    encoding: PageEncoding,
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    if encoding != PageEncoding::ForBitPack {
        exn::bail!(IoError::data_corruption(
            "Unsupported exchange UInt64 encoding"
        ));
    }
    decode_u64_for_body(body, num_rows, nulls)
}

fn decode_i64_rle_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    out.clear();
    if body.len() < 4 {
        exn::bail!(IoError::data_corruption("Truncated RLE page header"));
    }
    let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    if nruns == 0 {
        if num_rows != 0 {
            exn::bail!(IoError::data_corruption("Zero RLE runs for non-empty page"));
        }
        return Ok(());
    }
    if nruns > num_rows {
        exn::bail!(IoError::data_corruption(
            "RLE run count exceeds page row count"
        ));
    }
    if body.len() < 8 {
        exn::bail!(IoError::data_corruption("Truncated RLE value length"));
    }
    let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
    let vend = 8usize
        .checked_add(vlen)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated RLE run values"))?;
    let mut run_vals = Vec::with_capacity(nruns);
    decode_i64_for_to_vec(&body[8..vend], nruns, tmp, &mut run_vals)?;
    out.reserve(num_rows);
    let mut pos = vend;
    for &v in &run_vals {
        let cnt = read_varint_u32(body, &mut pos)? as usize + 1;
        if out.len().saturating_add(cnt) > num_rows {
            exn::bail!(IoError::data_corruption("RLE run lengths exceed page rows"));
        }
        out.resize(out.len() + cnt, v);
    }
    if out.len() != num_rows {
        exn::bail!(IoError::data_corruption("RLE decoded row count mismatch"));
    }
    Ok(())
}

pub struct PageDecodeScratch {
    pub tmp_u64: Vec<u64>,
    pub tmp_i64: Vec<i64>,
    pub fsst_slab: Vec<u8>,
    pub fsst_spans: Vec<(usize, usize, usize)>,
}

impl Default for PageDecodeScratch {
    fn default() -> Self {
        Self::new()
    }
}

impl PageDecodeScratch {
    pub fn new() -> Self {
        Self {
            tmp_u64: Vec::with_capacity(V2_PAGE_ROWS),
            tmp_i64: Vec::with_capacity(V2_PAGE_ROWS),
            fsst_slab: Vec::new(),
            fsst_spans: Vec::with_capacity(V2_PAGE_ROWS),
        }
    }
}

/// Decodes a single compressed sub-block from a `PageEncoding::SubBlocks` page.
pub fn decode_sub_block_raw(
    compressed: &[u8],
    sb: &SubBlockEntry,
    field: &Field,
    decomp: &mut V2PageDecompressor,
    decomp_ctx: &mut V2StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if !matches!(field.data_type, DataType::Utf8 | DataType::Binary) {
        exn::bail!(IoError::data_corruption(
            "SubBlocks page on non-bytes column"
        ));
    }
    if crc32fast::hash(compressed) != sb.crc32 {
        exn::bail!(IoError::data_corruption(
            "Goose sub-block checksum mismatch"
        ));
    }
    let raw = decomp.decompress_owned(
        compressed,
        sb.uncompressed_len as usize,
        sb.codec,
        decomp_ctx,
    )?;
    decode_v2_plain_bytes_owned(raw, sb.num_rows as usize, &field.data_type, scratch)
}

/// Decodes a whole `PageEncoding::SubBlocks` page from its stored (compressed) bytes. Each
/// sub-block is decompressed with the column's decompressor, so a Zstd dictionary applies,
/// and with the caller's pooled `V2StripeDecomp` state.
pub fn decode_v2_sub_blocks(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    decomp: &mut V2PageDecompressor,
    decomp_ctx: &mut V2StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let mut parts = Vec::with_capacity(entry.sub_blocks.len());
    for sb in &entry.sub_blocks {
        let start = sb.rel_offset as usize;
        let end = start
            .checked_add(sb.compressed_len as usize)
            .filter(|&e| e <= raw.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Goose sub-block payload"))?;
        parts.push(decode_sub_block_raw(
            &raw[start..end],
            sb,
            field,
            decomp,
            decomp_ctx,
            scratch,
        )?);
    }
    if parts.len() == 1 {
        Ok(parts.pop().unwrap())
    } else {
        let refs: Vec<&Vector> = parts.iter().collect();
        Vector::concat(&field.data_type, &refs).map_err(IoError::from_vector)
    }
}

/// Gathers `W`-byte values from `ByteStreamSplit` lanes, either every row or only `active_rows`.
/// Each value is read directly from its lanes, so a selective decode costs O(1) per row.
fn gather_byte_stream_split<T: Copy + Default + Send + Sync + 'static, const W: usize>(
    lanes: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    decode: impl Fn([u8; W]) -> T,
) -> Result<MutableBuffer<T>, IoError> {
    if num_rows.checked_mul(W) != Some(lanes.len()) {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose ByteStreamSplit page length"
        ));
    }
    let value = |row: usize| decode(std::array::from_fn(|lane| lanes[lane * num_rows + row]));
    let mut out = MutableBuffer::with_capacity(active_rows.map_or(num_rows, <[u32]>::len));
    match active_rows {
        Some(rows) => {
            for &row in rows {
                out.push(value(row as usize));
            }
        }
        None => {
            for row in 0..num_rows {
                out.push(value(row));
            }
        }
    }
    Ok(out)
}

/// Decodes a `ByteStreamSplit` page body. Lane width follows the physical type: 8 bytes for
/// `Int64`, `UInt64` and `Float64` (including narrow integers, dates, timestamps, `Float32` and
/// `Decimal(p <= 18)`), and 16 bytes for `Int128` wide decimals.
pub fn decode_byte_stream_split(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    data_type: &DataType,
    int_kind: Option<IntLikeKind>,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    if let Some(kind) = int_kind {
        let vals = gather_byte_stream_split(body, num_rows, active_rows, i64::from_le_bytes)?;
        return Ok(kind.vector_from_i64(&vals, nulls));
    }
    let flat = match data_type {
        DataType::UInt64 => FlatVector::UInt64 {
            values: gather_byte_stream_split(body, num_rows, active_rows, u64::from_le_bytes)?
                .freeze(),
            nulls,
        },
        DataType::Float64 => FlatVector::Float64 {
            values: gather_byte_stream_split(body, num_rows, active_rows, f64::from_le_bytes)?
                .freeze(),
            nulls,
        },
        DataType::Float32 => FlatVector::Float32 {
            values: gather_byte_stream_split(body, num_rows, active_rows, |b| {
                f64::from_le_bytes(b) as f32
            })?
            .freeze(),
            nulls,
        },
        DataType::Decimal(precision, scale) => FlatVector::Decimal128 {
            values: gather_byte_stream_split(body, num_rows, active_rows, i128::from_le_bytes)?
                .freeze(),
            precision: *precision,
            scale: *scale,
            nulls,
        },
        _ => exn::bail!(IoError::data_corruption(
            "ByteStreamSplit page on unsupported type"
        )),
    };
    Ok(Vector::Flat(flat))
}

pub fn decode_v2_page(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    narrow_decimal_i64: bool,
    dict: Option<&Arc<Vector>>,
    fsst: Option<&FsstTable>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let num_rows = entry.num_rows as usize;
    if entry.encoding == PageEncoding::SubBlocks {
        exn::bail!(IoError::internal(
            "SubBlocks pages decode through decode_v2_sub_blocks with the column decompressor"
        ));
    }
    if entry.encoding == PageEncoding::Frame {
        let mut slab = MutableBuffer::with_capacity(raw.len());
        slab.extend_from_slice(raw);
        let mut one = GooseFrame::mount_slab(goose_vector::MutableAlignedSlab::from(slab).freeze())
            .map_err(IoError::from_vector)?;
        if one.num_rows != num_rows
            || one.schema.len() != 1
            || one.schema.field(0).data_type != field.data_type
        {
            exn::bail!(IoError::data_corruption(
                "Goose v2 Frame page schema/rows mismatch"
            ));
        }
        return Ok(one.columns.remove(0).as_ref().clone());
    }

    let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector {
            value: ScalarValue::Null(field.data_type.clone()),
            len: num_rows,
        }));
    }
    let body = &raw[body_start..];
    let int_kind = int_like_kind(field, narrow_decimal_i64);

    match entry.encoding {
        PageEncoding::Constant => {
            if let Some(kind) = int_kind {
                if body.len() < 8 {
                    exn::bail!(IoError::data_corruption("Truncated Constant int page"));
                }
                let v = i64::from_le_bytes(body[0..8].try_into().unwrap());
                if nulls.is_none() {
                    return Ok(Vector::Constant(ConstantVector {
                        value: kind.to_scalar(v),
                        len: num_rows,
                    }));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.resize(num_rows, v);
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < 16 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Decimal page"));
                    }
                    let v = i128::from_le_bytes(body[0..16].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Decimal128(v, *p, *s),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<i128>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::Decimal128 {
                            values: b.freeze(),
                            precision: *p,
                            scale: *s,
                            nulls,
                        }))
                    }
                }
                DataType::UInt64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant UInt64 page"));
                    }
                    let v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::UInt64(v),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<u64>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::UInt64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float32 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float32 page"));
                    }
                    let v =
                        f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap())) as f32;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float32(v),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f32>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::Float32 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float64 page"));
                    }
                    let v = f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap()));
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float64(v),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f64>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::Float64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Boolean => {
                    if body.is_empty() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Bool page"));
                    }
                    let v = body[0] != 0;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Boolean(v),
                            len: num_rows,
                        }))
                    } else {
                        let bm = if v {
                            Bitmap::new_all_set(num_rows)
                        } else {
                            Bitmap::new_all_unset(num_rows)
                        };
                        Ok(Vector::Flat(FlatVector::Boolean {
                            values: bm,
                            nulls,
                            len: num_rows,
                        }))
                    }
                }
                DataType::Utf8 => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 payload"));
                    }
                    let s = std::str::from_utf8(&body[4..4 + slen])
                        .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Constant page"))?;
                    if let Some(bm) = &nulls {
                        let mut b = StringViewBuilder::with_capacity(num_rows);
                        for i in 0..num_rows {
                            if bm.is_set(i) {
                                b.try_append_str(s).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Utf8(s.to_owned()),
                            len: num_rows,
                        }))
                    }
                }
                DataType::Binary => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Binary page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption(
                            "Truncated Constant Binary payload"
                        ));
                    }
                    let bytes = &body[4..4 + slen];
                    if let Some(bm) = &nulls {
                        let mut b = BinaryViewBuilder::with_capacity(num_rows);
                        for i in 0..num_rows {
                            if bm.is_set(i) {
                                b.try_append(bytes).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Binary(bytes.to_vec()),
                            len: num_rows,
                        }))
                    }
                }
                _ => exn::bail!(IoError::data_corruption("Unsupported Constant page type")),
            }
        }
        PageEncoding::DictBitPack => {
            let dict_vec = dict.ok_or_else(|| {
                IoError::data_corruption("Missing dictionary for DictBitPack page")
            })?;
            let indices = decode_dict_codes(body, num_rows, dict_vec.len(), &mut scratch.tmp_u64)?;
            Ok(materialize_dict_vector(dict_vec, indices, nulls))
        }
        PageEncoding::ForBitPack => {
            if field.data_type == DataType::UInt64 {
                return decode_u64_for_body(body, num_rows, nulls);
            }
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("ForBitPack page on non-integer type"))?;
            let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
            let values = ForBitPackValues {
                min_v,
                bw,
                packed,
                rows: None,
            };
            kind.vector_from_fill(num_rows, nulls, &values)
        }
        PageEncoding::PforFastLanes1024 => {
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("PFOR page on non-integer type"))?;
            decode_pfor_to_vector(body, num_rows, kind, nulls)
        }
        PageEncoding::AlpFloat => match &field.data_type {
            DataType::Float32 => {
                let buf = decode_alp_f32_to_buffer(body, num_rows)?;
                Ok(Vector::Flat(FlatVector::Float32 {
                    values: buf.freeze(),
                    nulls,
                }))
            }
            DataType::Float64 => {
                let buf = decode_alp_f64_to_buffer(body, num_rows)?;
                Ok(Vector::Flat(FlatVector::Float64 {
                    values: buf.freeze(),
                    nulls,
                }))
            }
            _ => exn::bail!(IoError::data_corruption("AlpFloat page on non-float type")),
        },
        PageEncoding::DeltaBitPack => {
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("DeltaBitPack page on non-integer type"))?;
            decode_i64_delta_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::Rle => {
            let kind =
                int_kind.ok_or_else(|| IoError::data_corruption("Rle page on non-integer type"))?;
            decode_i64_rle_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::Fsst => {
            if field.data_type != DataType::Utf8 {
                exn::bail!(IoError::data_corruption("FSST page on non-Utf8 column"));
            }
            let tbl =
                fsst.ok_or_else(|| IoError::data_corruption("Missing FSST table for FSST page"))?;
            decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)
        }
        PageEncoding::Plain => {
            if let Some(kind) = int_kind {
                if body.len() < num_rows * 8 {
                    exn::bail!(IoError::data_corruption("Truncated Plain int page"));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.extend(
                    body[..num_rows * 8]
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|&c| i64::from_le_bytes(c)),
                );
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < num_rows * 16 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Decimal page"));
                    }
                    let mut b = MutableBuffer::<i128>::with_capacity(num_rows);
                    b.resize(num_rows, 0);
                    for (dst, chunk) in b
                        .iter_mut()
                        .zip(body[..num_rows * 16].as_chunks::<16>().0.iter())
                    {
                        *dst = i128::from_le_bytes(*chunk);
                    }
                    Ok(Vector::Flat(FlatVector::Decimal128 {
                        values: b.freeze(),
                        precision: *p,
                        scale: *s,
                        nulls,
                    }))
                }
                DataType::Float32 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float32 page"));
                    }
                    let mut b = MutableBuffer::<f32>::with_capacity(num_rows);
                    b.resize(num_rows, 0.0);
                    for (dst, chunk) in b
                        .iter_mut()
                        .zip(body[..num_rows * 8].as_chunks::<8>().0.iter())
                    {
                        *dst = f64::from_le_bytes(*chunk) as f32;
                    }
                    Ok(Vector::Flat(FlatVector::Float32 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Float64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float64 page"));
                    }
                    let mut b = MutableBuffer::<f64>::with_capacity(num_rows);
                    b.extend_from_le_bytes(&body[..num_rows * 8]);
                    Ok(Vector::Flat(FlatVector::Float64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::UInt64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain UInt64 page"));
                    }
                    let mut b = MutableBuffer::<u64>::with_capacity(num_rows);
                    b.resize(num_rows, 0);
                    for (dst, chunk) in b
                        .iter_mut()
                        .zip(body[..num_rows * 8].as_chunks::<8>().0.iter())
                    {
                        *dst = u64::from_le_bytes(*chunk);
                    }
                    Ok(Vector::Flat(FlatVector::UInt64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Boolean => {
                    let nbytes = num_rows.div_ceil(8);
                    if body.len() < nbytes {
                        exn::bail!(IoError::data_corruption("Truncated Plain Bool page"));
                    }
                    let bm = bitmap_from_le_bytes(&body[..nbytes], num_rows);
                    Ok(Vector::Flat(FlatVector::Boolean {
                        values: bm,
                        nulls,
                        len: num_rows,
                    }))
                }
                DataType::Utf8 => {
                    decode_plain_bytes_to_vector(body, num_rows, nulls, true, &mut scratch.tmp_u64)
                }
                DataType::Binary => {
                    decode_plain_bytes_to_vector(body, num_rows, nulls, false, &mut scratch.tmp_u64)
                }
                _ => exn::bail!(IoError::data_corruption("Unsupported Plain page type")),
            }
        }
        PageEncoding::ByteStreamSplit => {
            decode_byte_stream_split(body, num_rows, None, &field.data_type, int_kind, nulls)
        }
        PageEncoding::Frame | PageEncoding::SubBlocks => unreachable!("handled above"),
    }
}

/// Decodes ONLY the sorted row positions in `active_rows` from an uncompressed Goose v2 page
/// directly into a dense `active_rows.len()`-row `goose_vector::Vector`.
///
/// For random-access encodings (`Constant`, `DictBitPack`, `ForBitPack`, `Plain` fixed-width/bool,
/// `Fsst`), skips unpacking and materializing filtered-out rows. Sequential encodings
/// (`DeltaBitPack`, `Rle`, `SubBlocks`, `Frame`, and plain variable-width) decode the page and
/// gather `active_rows`.
#[expect(
    clippy::too_many_arguments,
    reason = "Selective page decoder mirrors decode_v2_page with explicit active row indices"
)]
pub fn decode_v2_page_selected(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    narrow_decimal_i64: bool,
    dict: Option<&Arc<Vector>>,
    fsst: Option<&FsstTable>,
    active_rows: &[u32],
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.len();
    if matches!(
        entry.encoding,
        PageEncoding::DeltaBitPack
            | PageEncoding::Rle
            | PageEncoding::SubBlocks
            | PageEncoding::Frame
    ) {
        let full = decode_v2_page(raw, entry, field, narrow_decimal_i64, dict, fsst, scratch)?;
        return Ok(full.take(active_rows));
    }

    let (nulls, body_start, all_null) = decode_null_header_selected(raw, num_rows, active_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector {
            value: ScalarValue::Null(field.data_type.clone()),
            len: out_rows,
        }));
    }
    let body = &raw[body_start..];
    let int_kind = int_like_kind(field, narrow_decimal_i64);

    match entry.encoding {
        PageEncoding::Constant => {
            if let Some(kind) = int_kind {
                if body.len() < 8 {
                    exn::bail!(IoError::data_corruption("Truncated Constant int page"));
                }
                let v = i64::from_le_bytes(body[0..8].try_into().unwrap());
                if nulls.is_none() {
                    return Ok(Vector::Constant(ConstantVector {
                        value: kind.to_scalar(v),
                        len: out_rows,
                    }));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.resize(out_rows, v);
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < 16 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Decimal page"));
                    }
                    let v = i128::from_le_bytes(body[0..16].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Decimal128(v, *p, *s),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<i128>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::Decimal128 {
                            values: b.freeze(),
                            precision: *p,
                            scale: *s,
                            nulls,
                        }))
                    }
                }
                DataType::UInt64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant UInt64 page"));
                    }
                    let v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::UInt64(v),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<u64>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::UInt64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float32 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float32 page"));
                    }
                    let v =
                        f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap())) as f32;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float32(v),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f32>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::Float32 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float64 page"));
                    }
                    let v = f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap()));
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float64(v),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f64>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::Float64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Boolean => {
                    if body.is_empty() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Bool page"));
                    }
                    let v = body[0] != 0;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Boolean(v),
                            len: out_rows,
                        }))
                    } else {
                        let bm = if v {
                            Bitmap::new_all_set(out_rows)
                        } else {
                            Bitmap::new_all_unset(out_rows)
                        };
                        Ok(Vector::Flat(FlatVector::Boolean {
                            values: bm,
                            nulls,
                            len: out_rows,
                        }))
                    }
                }
                DataType::Utf8 => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 payload"));
                    }
                    let s = std::str::from_utf8(&body[4..4 + slen])
                        .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Constant page"))?;
                    if let Some(bm) = &nulls {
                        let mut b = StringViewBuilder::with_capacity(out_rows);
                        for i in 0..out_rows {
                            if bm.is_set(i) {
                                b.try_append_str(s).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Utf8(s.to_owned()),
                            len: out_rows,
                        }))
                    }
                }
                DataType::Binary => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Binary page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption(
                            "Truncated Constant Binary payload"
                        ));
                    }
                    let bytes = &body[4..4 + slen];
                    if let Some(bm) = &nulls {
                        let mut b = BinaryViewBuilder::with_capacity(out_rows);
                        for i in 0..out_rows {
                            if bm.is_set(i) {
                                b.try_append(bytes).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Binary(bytes.to_vec()),
                            len: out_rows,
                        }))
                    }
                }
                _ => exn::bail!(IoError::data_corruption("Unsupported Constant page type")),
            }
        }
        PageEncoding::DictBitPack => {
            let dict_vec = dict.ok_or_else(|| {
                IoError::data_corruption("Missing dictionary for DictBitPack page")
            })?;
            let indices = decode_dict_codes_selected(
                body,
                num_rows,
                dict_vec.len(),
                active_rows,
                &mut scratch.tmp_u64,
            )?;
            Ok(materialize_dict_vector(dict_vec, indices, nulls))
        }
        PageEncoding::ForBitPack => {
            if field.data_type == DataType::UInt64 {
                if body.len() < 9 {
                    exn::bail!(IoError::data_corruption("Truncated UInt64 FOR page"));
                }
                let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                let bw = body[8];
                if bw > 64 {
                    exn::bail!(IoError::data_corruption("Invalid UInt64 FOR bit width"));
                }
                check_packed_bytes(body.len(), 9, num_rows, bw)?;
                unpack_u64_selected(&body[9..], active_rows, bw, &mut scratch.tmp_u64);
                let mut b = MutableBuffer::<u64>::with_capacity(out_rows);
                b.resize(out_rows, 0);
                for (d, &delta) in b.iter_mut().zip(scratch.tmp_u64.iter()) {
                    *d = min_v.wrapping_add(delta);
                }
                return Ok(Vector::Flat(FlatVector::UInt64 {
                    values: b.freeze(),
                    nulls,
                }));
            }
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("ForBitPack page on non-integer type"))?;
            let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
            let values = ForBitPackValues {
                min_v,
                bw,
                packed,
                rows: Some(active_rows),
            };
            kind.vector_from_fill(out_rows, nulls, &values)
        }
        PageEncoding::PforFastLanes1024 => {
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("PFOR page on non-integer type"))?;
            decode_pfor_selected(body, num_rows, active_rows, kind, nulls)
        }
        PageEncoding::AlpFloat => match &field.data_type {
            DataType::Float32 => {
                let buf = decode_alp_f32_selected(body, num_rows, active_rows)?;
                Ok(Vector::Flat(FlatVector::Float32 {
                    values: buf.freeze(),
                    nulls,
                }))
            }
            DataType::Float64 => {
                let buf = decode_alp_f64_selected(body, num_rows, active_rows)?;
                Ok(Vector::Flat(FlatVector::Float64 {
                    values: buf.freeze(),
                    nulls,
                }))
            }
            _ => exn::bail!(IoError::data_corruption("AlpFloat page on non-float type")),
        },
        PageEncoding::Fsst => {
            if field.data_type != DataType::Utf8 {
                exn::bail!(IoError::data_corruption("FSST page on non-Utf8 column"));
            }
            let tbl =
                fsst.ok_or_else(|| IoError::data_corruption("Missing FSST table for FSST page"))?;
            decode_utf8_fsst_selected_to_vector(
                body,
                num_rows,
                nulls,
                active_rows,
                tbl,
                &mut scratch.tmp_u64,
            )
        }
        PageEncoding::Plain => {
            if let Some(kind) = int_kind {
                if body.len() < num_rows * 8 {
                    exn::bail!(IoError::data_corruption("Truncated Plain int page"));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.reserve(out_rows);
                for &r in active_rows {
                    let off = (r as usize) * 8;
                    scratch
                        .tmp_i64
                        .push(i64::from_le_bytes(body[off..off + 8].try_into().unwrap()));
                }
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < num_rows * 16 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Decimal page"));
                    }
                    let mut b = MutableBuffer::<i128>::with_capacity(out_rows);
                    b.resize(out_rows, 0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 16;
                        *dst = i128::from_le_bytes(body[off..off + 16].try_into().unwrap());
                    }
                    Ok(Vector::Flat(FlatVector::Decimal128 {
                        values: b.freeze(),
                        precision: *p,
                        scale: *s,
                        nulls,
                    }))
                }
                DataType::Float32 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float32 page"));
                    }
                    let mut b = MutableBuffer::<f32>::with_capacity(out_rows);
                    b.resize(out_rows, 0.0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 8;
                        *dst = f64::from_le_bytes(body[off..off + 8].try_into().unwrap()) as f32;
                    }
                    Ok(Vector::Flat(FlatVector::Float32 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Float64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float64 page"));
                    }
                    let mut b = MutableBuffer::<f64>::with_capacity(out_rows);
                    b.resize(out_rows, 0.0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 8;
                        *dst = f64::from_le_bytes(body[off..off + 8].try_into().unwrap());
                    }
                    Ok(Vector::Flat(FlatVector::Float64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::UInt64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain UInt64 page"));
                    }
                    let mut b = MutableBuffer::<u64>::with_capacity(out_rows);
                    b.resize(out_rows, 0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 8;
                        *dst = u64::from_le_bytes(body[off..off + 8].try_into().unwrap());
                    }
                    Ok(Vector::Flat(FlatVector::UInt64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Boolean => {
                    let nbytes = num_rows.div_ceil(8);
                    if body.len() < nbytes {
                        exn::bail!(IoError::data_corruption("Truncated Plain Bool page"));
                    }
                    let mut bm = MutableBitmap::with_capacity(out_rows);
                    for &r in active_rows {
                        let idx = r as usize;
                        bm.push((body[idx >> 3] & (1u8 << (idx & 7))) != 0);
                    }
                    Ok(Vector::Flat(FlatVector::Boolean {
                        values: bm.freeze(),
                        nulls,
                        len: out_rows,
                    }))
                }
                DataType::Utf8 => decode_plain_bytes_selected_to_vector(
                    body,
                    num_rows,
                    nulls,
                    active_rows,
                    true,
                    &mut scratch.tmp_u64,
                ),
                DataType::Binary => decode_plain_bytes_selected_to_vector(
                    body,
                    num_rows,
                    nulls,
                    active_rows,
                    false,
                    &mut scratch.tmp_u64,
                ),
                _ => exn::bail!(IoError::data_corruption("Unsupported Plain page type")),
            }
        }
        PageEncoding::ByteStreamSplit => decode_byte_stream_split(
            body,
            num_rows,
            Some(active_rows),
            &field.data_type,
            int_kind,
            nulls,
        ),
        PageEncoding::DeltaBitPack
        | PageEncoding::Rle
        | PageEncoding::SubBlocks
        | PageEncoding::Frame => unreachable!("handled above"),
    }
}

/// Evaluates `EarlyPredicate`s on a Goose v2 page, using encoded-domain fast paths for FSST
/// (`Eq`, prefix `Like`, and slab-matched `Like`/`NotLike`) and DictBitPack (dictionary-level
/// bitmask cached per stripe, with sparse active-row unpacking) before falling back to selective
/// or full page decode. Returns `(selection, optional_decoded_vector)`.
#[expect(
    clippy::too_many_arguments,
    reason = "Page predicate evaluator takes explicit metadata and scratch buffers without extra allocation"
)]
pub fn eval_v2_page_predicates(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    narrow_decimal_i64: bool,
    dict: Option<&Arc<Vector>>,
    dict_match_mask: Option<&[bool]>,
    fsst: Option<&FsstTable>,
    preds: &[EarlyPredicate],
    initial_active: Option<&SelectivityVector>,
    need_output_vector: bool,
    scratch: &mut PageDecodeScratch,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let num_rows = entry.num_rows as usize;

    // Fast path 1: FSST encoded-domain Eq, prefix LIKE, and zero-StringView slab LIKE/NOT LIKE.
    if entry.encoding == PageEncoding::Fsst
        && field.data_type == DataType::Utf8
        && let Some(tbl) = fsst
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            let body = &raw[body_start..];
            let mut cur_sel: Option<SelectivityVector> = initial_active.cloned();
            let mut residual: Vec<&EarlyPredicate> = Vec::new();
            for pred in preds {
                match pred {
                    EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: ScalarValue::Utf8(target),
                    } => {
                        let next = eval_fsst_eq_page(
                            body,
                            num_rows,
                            nulls.as_ref(),
                            cur_sel.as_ref(),
                            tbl,
                            target.as_bytes(),
                            &mut scratch.tmp_u64,
                        )?;
                        if next.active_count() == 0 {
                            return Ok((next, None));
                        }
                        cur_sel = Some(next);
                    }
                    EarlyPredicate::Like(pat) => {
                        if let Some(prefix) = literal_like_prefix(pat) {
                            let next = eval_fsst_prefix_page(
                                body,
                                num_rows,
                                nulls.as_ref(),
                                cur_sel.as_ref(),
                                tbl,
                                prefix,
                                &mut scratch.tmp_u64,
                            )?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        } else if !need_output_vector {
                            let next = eval_fsst_like_page(
                                body,
                                num_rows,
                                nulls.as_ref(),
                                cur_sel.as_ref(),
                                tbl,
                                pat,
                                false,
                                &mut scratch.tmp_u64,
                                &mut scratch.fsst_slab,
                                &mut scratch.fsst_spans,
                            )?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        } else {
                            residual.push(pred);
                        }
                    }
                    EarlyPredicate::NotLike(pat) if !need_output_vector => {
                        let next = eval_fsst_like_page(
                            body,
                            num_rows,
                            nulls.as_ref(),
                            cur_sel.as_ref(),
                            tbl,
                            pat,
                            true,
                            &mut scratch.tmp_u64,
                            &mut scratch.fsst_slab,
                            &mut scratch.fsst_spans,
                        )?;
                        if next.active_count() == 0 {
                            return Ok((next, None));
                        }
                        cur_sel = Some(next);
                    }
                    _ => residual.push(pred),
                }
            }
            if residual.is_empty() {
                let sel = cur_sel.unwrap_or_else(|| SelectivityVector::all(num_rows));
                let vec = if need_output_vector {
                    Some(decode_utf8_fsst_to_vector(
                        body,
                        num_rows,
                        nulls,
                        tbl,
                        &mut scratch.tmp_u64,
                    )?)
                } else {
                    None
                };
                return Ok((sel, vec));
            }
            let vec = decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)?;
            let rem: Vec<EarlyPredicate> = residual.into_iter().cloned().collect();
            let sel = eval_early_predicates(&rem, &vec, cur_sel.as_ref())?;
            return Ok((sel, need_output_vector.then_some(vec)));
        }
    }

    // Fast path 2: DictBitPack pages select rows through the stripe dictionary's predicate mask,
    // a 64-row word at a time, and decode codes only when an output vector is needed.
    if entry.encoding == PageEncoding::DictBitPack
        && let (Some(dict_vec), Some(mask)) = (dict, dict_match_mask)
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            let body = &raw[body_start..];
            let sel = select_dict_codes(
                body,
                num_rows,
                dict_vec.len(),
                mask,
                nulls.as_ref(),
                initial_active,
                &mut scratch.tmp_u64,
            )?;
            let vec = if need_output_vector && sel.active_count() > 0 {
                let indices =
                    decode_dict_codes(body, num_rows, dict_vec.len(), &mut scratch.tmp_u64)?;
                Some(materialize_dict_vector(dict_vec, indices, nulls))
            } else {
                None
            };
            return Ok((sel, vec));
        }
    }

    // Fast path 3: PFOR pages answer integer comparisons, `BETWEEN`, `IN` lists and NULL tests
    // on the packed lanes, patching only exception rows.
    if entry.encoding == PageEncoding::PforFastLanes1024
        && let Some(kind) = int_like_kind(field, narrow_decimal_i64)
            .filter(|&kind| preds.iter().any(|p| pfor_supports_predicate(kind, p)))
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            return eval_pfor_predicates(
                &raw[body_start..],
                num_rows,
                kind,
                nulls,
                preds,
                initial_active,
                need_output_vector,
            );
        }
    }

    // Fast path 4: Unprojected sparse predicate evaluation — decode ONLY active rows.
    if !need_output_vector && let Some(active) = initial_active {
        let active_cnt = active.active_count();
        if active_cnt == 0 {
            return Ok((SelectivityVector::empty(num_rows), None));
        }
        if active_cnt.saturating_mul(4) < num_rows {
            let active_rows = active.to_indices();
            let dense_vec = decode_v2_page_selected(
                raw,
                entry,
                field,
                narrow_decimal_i64,
                dict,
                fsst,
                &active_rows,
                scratch,
            )?;
            let dense_sel = eval_early_predicates(preds, &dense_vec, None)?;
            let mut bits = MutableBitmap::new_all_unset(num_rows);
            for (slot, &row_idx) in active_rows.iter().enumerate() {
                if dense_sel.is_selected(slot) {
                    bits.set(row_idx as usize);
                }
            }
            return Ok((SelectivityVector::from_bitmap(bits.freeze()), None));
        }
    }

    // General path: decode page directly to Vector and run eval_early_predicates.
    let vec = decode_v2_page(raw, entry, field, narrow_decimal_i64, dict, fsst, scratch)?;
    let sel = eval_early_predicates(preds, &vec, initial_active)?;
    let keep = need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

/// Pre-evaluates all non-null-sensitive predicates against a stripe's dictionary vector once,
/// returning `Some(mask)` when every predicate can be answered purely from non-null dictionary
/// entries.
///
/// Every predicate that contributes to the mask rejects NULL rows, so an all-false mask proves
/// that no row of a `DictBitPack` page can pass. `IS NULL` and the distinct comparisons
/// (`IS [NOT] DISTINCT FROM`), which can select NULL rows, disable the mask.
pub fn precompute_dict_pred_mask(
    dict_vec: &Vector,
    preds: &[EarlyPredicate],
) -> Result<Option<Vec<bool>>, IoError> {
    let null_selecting = |p: &EarlyPredicate| match p {
        EarlyPredicate::IsNull => true,
        EarlyPredicate::Cmp { op, .. } => !op.is_comparison(),
        _ => false,
    };
    if preds.is_empty() || preds.iter().any(null_selecting) {
        return Ok(None);
    }
    let non_null_preds: Vec<EarlyPredicate> = preds
        .iter()
        .filter(|p| !matches!(p, EarlyPredicate::IsNotNull))
        .cloned()
        .collect();
    if non_null_preds.is_empty() {
        return Ok(Some(vec![true; dict_vec.len()]));
    }
    let sel = eval_early_predicates(&non_null_preds, dict_vec, None)?;
    Ok(Some(
        (0..dict_vec.len()).map(|i| sel.is_selected(i)).collect(),
    ))
}
