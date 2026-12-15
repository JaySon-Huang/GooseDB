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

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;

use exn::Result;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::hash_bytes;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::GooseFrame;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::MAX_DICT_CARD;
use super::PageCodec;
use super::PageEncoding;
use super::PagedColumnMeta;
use super::alp::try_encode_alp_f32_body;
use super::alp::try_encode_alp_f64_body;
use super::bitpack::bit_width_u64;
use super::bitpack::compress_page;
use super::bitpack::encode_null_header;
use super::bitpack::pack_u64_lanes;
use super::bitpack::write_varint_u32;
use super::bitpack::zigzag_encode;
use super::encode_bytes::encode_dict_codes_body;
use super::encode_bytes::write_bytes_column;
use super::fastlanes::FL_BLOCK;
use super::index::PageEntry;
use super::index::PageIndex;
use super::index::PageMinMax;
use super::pfor::encode_pfor_body;
use crate::IoError;
use crate::catalog::EncoderProfile;
use crate::codec::CodecChoice;
use crate::codec::ColumnCodec;
use crate::codec::DEFAULT_ZSTD_LEVEL;
use crate::encoding::EncodingChoice;
use crate::encoding::fixed_bytes;
use crate::encoding::lane_payload;
use crate::io_error;
use crate::schema::PhysicalType;
use crate::schema::TableHll;
use crate::schema::micros_to_nanos;
use crate::schema::nanos_to_micros;
use crate::schema::physical_type_for_ir;
use crate::skip_index::build_flat_bloom;
use crate::skip_index::build_page_dict_masks;
use crate::skip_index::build_stripe_bloom;
use crate::stripe::BlockSpan;
use crate::stripe::DistinctCount;

pub(crate) fn encode_i64_for_body(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(start + i)) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let range = (max_v as u64).wrapping_sub(min_v as u64);
    let bw = bit_width_u64(range);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if nulls.is_none_or(|b| b.is_set(start + i)) {
                (v as u64).wrapping_sub(min_v as u64)
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

pub(crate) fn encode_i64_delta_body(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(start + i)))
        .map_or(0, |(_, &v)| v);
    let mut zdeltas = Vec::with_capacity(vals.len().saturating_sub(1));
    let mut max_z = 0u64;
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate().skip(1) {
        let cur = if nulls.is_none_or(|b| b.is_set(start + i)) {
            v
        } else {
            prev
        };
        let z = zigzag_encode(cur.wrapping_sub(prev));
        max_z |= z;
        zdeltas.push(z);
        prev = cur;
    }
    let bw = bit_width_u64(max_z);
    out.extend_from_slice(&first.to_le_bytes());
    out.push(bw);
    pack_u64_lanes(&zdeltas, bw, out);
}

fn encode_i64_rle_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0u32.to_le_bytes());
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(start + i)))
        .map_or(0, |(_, &v)| v);
    let mut run_vals: Vec<i64> = Vec::new();
    let mut run_lens: Vec<u32> = Vec::new();
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate() {
        let cur = if nulls.is_none_or(|b| b.is_set(start + i)) {
            v
        } else {
            prev
        };
        prev = cur;
        if let Some(&last_v) = run_vals.last()
            && last_v == cur
        {
            *run_lens.last_mut().unwrap() += 1;
            continue;
        }
        run_vals.push(cur);
        run_lens.push(1);
    }
    let mut val_buf = Vec::new();
    encode_i64_for_body(&run_vals, None, 0, &mut val_buf);
    out.extend_from_slice(&(run_vals.len() as u32).to_le_bytes());
    out.extend_from_slice(&(val_buf.len() as u32).to_le_bytes());
    out.extend_from_slice(&val_buf);
    for cnt in run_lens {
        write_varint_u32(cnt - 1, out);
    }
}

/// Writes the body of an unsigned `UInt64` frame-of-reference page. The body excludes the
/// null header and stores `pmin`, `bw`, and LSB-first packed `value - pmin` deltas.
pub(crate) fn encode_u64_for_body(
    vals: &[u64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0u64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut pmin = u64::MAX;
    let mut pmax = u64::MIN;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(start + i)) {
            pmin = pmin.min(v);
            pmax = pmax.max(v);
            any = true;
        }
    }
    if !any {
        pmin = 0;
        pmax = 0;
    }
    let bw = bit_width_u64(pmax - pmin);
    out.extend_from_slice(&pmin.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if nulls.is_none_or(|b| b.is_set(start + i)) {
                v.wrapping_sub(pmin)
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

/// Scoring weights shared by storage `Auto` selection and exchange selection.
fn int_candidate_score(enc: PageEncoding, total: u64, profile: EncoderProfile) -> u64 {
    if enc == PageEncoding::PforFastLanes1024 {
        total.saturating_mul(97) / 100
    } else if enc == PageEncoding::ForBitPack {
        total.saturating_mul(98) / 100
    } else if enc == PageEncoding::Rle && profile == EncoderProfile::FastQuery {
        total.saturating_mul(103) / 100
    } else {
        total
    }
}

/// Scores `candidates` over `sample_ranges` and returns the winning encoding together with its
/// unweighted total encoded size. The first candidate wins exact ties.
pub(crate) fn choose_int_candidate(
    candidates: &[PageEncoding],
    profile: EncoderProfile,
    sample_ranges: &[(usize, usize)],
    dict_overhead: u64,
    mut measure: impl FnMut(PageEncoding, usize, usize) -> Result<usize, IoError>,
) -> Result<(PageEncoding, u64), IoError> {
    let mut best = candidates[0];
    let mut best_total = u64::MAX;
    let mut best_score = u64::MAX;
    for &enc in candidates {
        let mut total = if enc == PageEncoding::DictBitPack {
            dict_overhead
        } else {
            0
        };
        for &(st, ln) in sample_ranges {
            total += measure(enc, st, ln)? as u64;
        }
        let score = int_candidate_score(enc, total, profile);
        if score < best_score {
            best_score = score;
            best_total = total;
            best = enc;
        }
    }
    Ok((best, best_total))
}

#[derive(Clone, Copy, Debug)]
pub enum IntLikeKind {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    Date32,
    TimestampMicros,
    NarrowDecimal(u8, i8),
}

impl IntLikeKind {
    pub fn from_data_type(dt: &DataType) -> Option<Self> {
        match *dt {
            DataType::Int8 => Some(Self::Int8),
            DataType::Int16 => Some(Self::Int16),
            DataType::Int32 => Some(Self::Int32),
            DataType::Int64 => Some(Self::Int64),
            DataType::UInt8 => Some(Self::UInt8),
            DataType::UInt16 => Some(Self::UInt16),
            DataType::UInt32 => Some(Self::UInt32),
            DataType::Date32 => Some(Self::Date32),
            DataType::TimestampMicros => Some(Self::TimestampMicros),
            _ => None,
        }
    }

    fn physical_type(&self) -> PhysicalType {
        PhysicalType::Int64
    }

    pub fn to_scalar(self, v: i64) -> ScalarValue {
        match self {
            Self::Int8 => ScalarValue::Int8(v as i8),
            Self::Int16 => ScalarValue::Int16(v as i16),
            Self::Int32 => ScalarValue::Int32(v as i32),
            Self::Int64 => ScalarValue::Int64(v),
            Self::UInt8 => ScalarValue::UInt8(v as u8),
            Self::UInt16 => ScalarValue::UInt16(v as u16),
            Self::UInt32 => ScalarValue::UInt32(v as u32),
            Self::Date32 => ScalarValue::Date32(v as i32),
            Self::TimestampMicros => ScalarValue::TimestampMicros(nanos_to_micros(v)),
            Self::NarrowDecimal(p, s) => ScalarValue::Decimal128(i128::from(v), p, s),
        }
    }

    pub fn vector_from_i64(&self, vals: &[i64], nulls: Option<Bitmap>) -> Vector {
        match *self {
            Self::Int8 => {
                let mut b = MutableBuffer::<i8>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i8;
                }
                Vector::Flat(FlatVector::Int8 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Int16 => {
                let mut b = MutableBuffer::<i16>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i16;
                }
                Vector::Flat(FlatVector::Int16 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Int32 => {
                let mut b = MutableBuffer::<i32>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i32;
                }
                Vector::Flat(FlatVector::Int32 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Date32 => {
                let mut b = MutableBuffer::<i32>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i32;
                }
                Vector::Flat(FlatVector::Date32 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Int64 => Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(vals),
                nulls,
            }),
            Self::TimestampMicros => {
                let mut b = MutableBuffer::<i64>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = nanos_to_micros(v);
                }
                Vector::Flat(FlatVector::TimestampMicros {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::UInt8 => {
                let mut b = MutableBuffer::<u8>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as u8;
                }
                Vector::Flat(FlatVector::UInt8 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::UInt16 => {
                let mut b = MutableBuffer::<u16>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as u16;
                }
                Vector::Flat(FlatVector::UInt16 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::UInt32 => {
                let mut b = MutableBuffer::<u32>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as u32;
                }
                Vector::Flat(FlatVector::UInt32 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::NarrowDecimal(precision, scale) => {
                let mut b = MutableBuffer::<i128>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = i128::from(v);
                }
                Vector::Flat(FlatVector::Decimal128 {
                    values: b.freeze(),
                    precision,
                    scale,
                    nulls,
                })
            }
        }
    }
}

/// A page's integer values, written by the decoder straight into a typed output buffer.
pub trait IntLikeFill {
    /// Writes `conv(value)` into every slot of `out`, in order.
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError>;
}

impl IntLikeKind {
    /// Builds a `len`-row flat vector whose values `src` writes directly into the output
    /// buffer of this kind, without an intermediate `i64` buffer.
    pub fn vector_from_fill(
        self,
        len: usize,
        nulls: Option<Bitmap>,
        src: &impl IntLikeFill,
    ) -> Result<Vector, IoError> {
        fn values<T: Copy + Default + Send + Sync + 'static>(
            len: usize,
            src: &impl IntLikeFill,
            conv: impl Fn(i64) -> T + Copy,
        ) -> Result<AlignedBuffer<T>, IoError> {
            let mut buf = MutableBuffer::<T>::zeroed(len);
            src.fill(buf.as_mut_slice(), conv)?;
            Ok(buf.freeze())
        }
        Ok(Vector::Flat(match self {
            Self::Int8 => FlatVector::Int8 {
                values: values(len, src, |v| v as i8)?,
                nulls,
            },
            Self::Int16 => FlatVector::Int16 {
                values: values(len, src, |v| v as i16)?,
                nulls,
            },
            Self::Int32 => FlatVector::Int32 {
                values: values(len, src, |v| v as i32)?,
                nulls,
            },
            Self::Date32 => FlatVector::Date32 {
                values: values(len, src, |v| v as i32)?,
                nulls,
            },
            Self::Int64 => FlatVector::Int64 {
                values: values(len, src, |v| v)?,
                nulls,
            },
            Self::TimestampMicros => FlatVector::TimestampMicros {
                values: values(len, src, nanos_to_micros)?,
                nulls,
            },
            Self::UInt8 => FlatVector::UInt8 {
                values: values(len, src, |v| v as u8)?,
                nulls,
            },
            Self::UInt16 => FlatVector::UInt16 {
                values: values(len, src, |v| v as u16)?,
                nulls,
            },
            Self::UInt32 => FlatVector::UInt32 {
                values: values(len, src, |v| v as u32)?,
                nulls,
            },
            Self::NarrowDecimal(precision, scale) => FlatVector::Decimal128 {
                values: values(len, src, i128::from)?,
                precision,
                scale,
                nulls,
            },
        }))
    }
}

pub fn write_block_span(out: &mut (impl Seek + Write), bytes: &[u8]) -> Result<BlockSpan, IoError> {
    let offset = out.stream_position().map_err(io_error)?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| IoError::overflow("Goose v2 metadata block exceeds 4 GiB"))?;
    let crc32 = crc32fast::hash(bytes);
    out.write_all(bytes).map_err(io_error)?;
    Ok(BlockSpan {
        offset,
        compressed_len: len,
        uncompressed_len: len,
        crc32,
    })
}

/// Appends the compressed, checksummed pages of one column chunk and builds its `PGI1` index.
pub struct PageSink {
    data_offset: u64,
    pages: Vec<PageEntry>,
    pub rel_offset: u32,
    total_uncompressed: u64,
    pub total_nulls: u64,
    pub zstd_level: i32,
}

/// Byte layout of a finished paged column chunk.
pub struct PageSinkSummary {
    data_offset: u64,
    data_len: u64,
    page_index: BlockSpan,
    page_count: u32,
    pub uncompressed_len: u64,
    pub null_count: u64,
}

impl PageSink {
    pub fn new(
        out: &mut impl Seek,
        num_rows: usize,
        page_rows: usize,
        zstd_level: i32,
    ) -> Result<Self, IoError> {
        Ok(Self {
            data_offset: out.stream_position().map_err(io_error)?,
            pages: Vec::with_capacity(num_rows.div_ceil(page_rows.max(1))),
            rel_offset: 0,
            total_uncompressed: 0,
            total_nulls: 0,
            zstd_level,
        })
    }

    /// Compresses `raw` with `codec`, keeping it uncompressed when compression does not shrink
    /// it, and appends it as one page.
    #[expect(
        clippy::too_many_arguments,
        reason = "One argument per fixed PGI1 page entry field"
    )]
    pub fn push(
        &mut self,
        out: &mut impl Write,
        raw: &[u8],
        encoding: PageEncoding,
        codec: PageCodec,
        num_rows: usize,
        null_count: u32,
        min_max: PageMinMax,
    ) -> Result<(), IoError> {
        let compressed = compress_page(raw, codec, self.zstd_level, None)?;
        let (bytes, codec) = if codec != PageCodec::None && compressed.len() < raw.len() {
            (compressed.as_slice(), codec)
        } else {
            (raw, PageCodec::None)
        };
        out.write_all(bytes).map_err(io_error)?;
        self.record(PageEntry {
            rel_offset: self.rel_offset,
            compressed_len: page_len(bytes.len())?,
            uncompressed_len: page_len(raw.len())?,
            crc32: crc32fast::hash(bytes),
            num_rows: num_rows as u32,
            null_count,
            encoding,
            codec,
            min_max,
            sub_blocks: Vec::new(),
        })
    }

    /// Records an entry whose bytes the caller already wrote at `rel_offset`.
    pub fn record(&mut self, entry: PageEntry) -> Result<(), IoError> {
        self.rel_offset = self
            .rel_offset
            .checked_add(entry.compressed_len)
            .ok_or_else(|| IoError::overflow("Goose v2 stripe column exceeds 4 GiB"))?;
        self.total_uncompressed += u64::from(entry.uncompressed_len);
        self.total_nulls += u64::from(entry.null_count);
        self.pages.push(entry);
        Ok(())
    }

    pub fn finish(self, out: &mut (impl Seek + Write)) -> Result<PageSinkSummary, IoError> {
        let page_count = self.pages.len() as u32;
        let page_index = write_block_span(out, &PageIndex { pages: self.pages }.encode()?)?;
        Ok(PageSinkSummary {
            data_offset: self.data_offset,
            data_len: u64::from(self.rel_offset),
            page_index,
            page_count,
            uncompressed_len: self.total_uncompressed.max(1),
            null_count: self.total_nulls,
        })
    }
}

pub fn page_len(len: usize) -> Result<u32, IoError> {
    u32::try_from(len).map_err(|_| IoError::overflow("Goose v2 page exceeds 4 GiB").into())
}

impl PageSinkSummary {
    pub fn meta(&self, physical_type: PhysicalType) -> PagedColumnMeta {
        PagedColumnMeta {
            data_offset: self.data_offset,
            data_len: self.data_len,
            page_index: self.page_index,
            dict: None,
            fsst: None,
            zstd_dict: None,
            page_count: self.page_count,
            physical_type,
            page_dict_masks: None,
            bloom_filter: None,
        }
    }
}

pub fn sample_page_ranges(num_rows: usize, page_rows: usize) -> Vec<(usize, usize)> {
    let num_pages = num_rows.div_ceil(page_rows);
    if num_pages == 0 {
        return Vec::new();
    }
    let indices: Vec<usize> = if num_pages <= 4 {
        vec![0]
    } else {
        vec![0, num_pages / 2, num_pages - 1]
    };
    indices
        .into_iter()
        .map(|p| {
            let start = p * page_rows;
            (start, (num_rows - start).min(page_rows))
        })
        .collect()
}

pub fn codec_choice_to_page_codec(choice: CodecChoice, default_codec: PageCodec) -> PageCodec {
    match choice {
        CodecChoice::Auto => default_codec,
        CodecChoice::Explicit(ColumnCodec::Uncompressed) => PageCodec::None,
        CodecChoice::Explicit(ColumnCodec::Lz4) => PageCodec::Lz4,
        CodecChoice::Explicit(ColumnCodec::Snappy) => PageCodec::Snappy,
        CodecChoice::Explicit(ColumnCodec::Zstd { .. }) => PageCodec::Zstd,
    }
}

/// Zstd level for `PageCodec::Zstd` pages: the explicit `zstd(N)` level, else the default.
pub fn zstd_level(choice: CodecChoice) -> i32 {
    match choice {
        CodecChoice::Explicit(ColumnCodec::Zstd { level }) => level,
        _ => DEFAULT_ZSTD_LEVEL,
    }
}

pub struct PagedColumnWriteResult {
    pub meta: PagedColumnMeta,
    pub uncompressed_len: u64,
    pub logical_bytes: u64,
    pub null_count: u64,
    pub distinct_count: Option<DistinctCount>,
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    pub hll: Option<TableHll>,
}

#[derive(Clone, Copy)]
pub struct WriteColOpts {
    pub logical_bytes: u64,
    pub encoding_choice: EncodingChoice,
    pub codec_choice: CodecChoice,
    pub profile: EncoderProfile,
    pub page_rows: usize,
}

/// Writes a single column of a stripe using the `.goose` v1 paged format (configurable `page_rows`,
/// default `4,096`, with extensible `PGI1` per-page zone maps, Pareto-3page adaptive encoding,
/// byte-capped `SubBlocks` for large binary/string pages, and optional Dict/FSST/PFOR/ALP).
pub fn write_paged_column(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Arc<Vector>,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let page_rows = page_rows.max(1);
    let num_rows = vector.len();
    let flat = vector.to_flat();
    let nulls = flat.nulls().cloned();

    // Validate non-nullable constraint upfront.
    if !field.nullable
        && let Some(bm) = &nulls
        && bm.count_ones() < num_rows
    {
        exn::bail!(IoError::type_mismatch(format!(
            "Null in Goose column '{}'",
            field.name
        )));
    }

    let logical_bytes = compute_logical_bytes(field, vector, &nulls);
    let opts = WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    };

    let nanosecond_overflow = exceeds_nanosecond_range(vector);
    if field.data_type == DataType::Null
        || encoding_choice == EncodingChoice::Frame
        || nanosecond_overflow
    {
        let zone_maps =
            !nanosecond_overflow && !matches!(field.data_type, DataType::Null | DataType::Variant);
        return write_frame_paged_column(
            out,
            field,
            vector,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            zone_maps,
        );
    }
    // Dispatch by flat storage family.
    let mut res = match &flat {
        FlatVector::Int8 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Int8, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Int16 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Int16, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Int32 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Int32, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Date32 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Date32, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Int64 { values, .. } => write_int_like_column(
            out,
            IntLikeKind::Int64,
            values.as_slice(),
            nulls.as_ref(),
            opts,
        ),
        FlatVector::TimestampMicros { values, .. } => {
            let slice = values.as_slice();
            let mut nanos = Vec::with_capacity(slice.len());
            if let Some(bm) = nulls.as_ref() {
                for (i, &v) in slice.iter().enumerate() {
                    if bm.is_set(i) {
                        nanos.push(micros_to_nanos(v)?);
                    } else {
                        nanos.push(0);
                    }
                }
            } else {
                for &v in slice {
                    nanos.push(micros_to_nanos(v)?);
                }
            }
            write_int_like_column(
                out,
                IntLikeKind::TimestampMicros,
                &nanos,
                nulls.as_ref(),
                opts,
            )
        }
        FlatVector::UInt8 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::UInt8, &vals, nulls.as_ref(), opts)
        }
        FlatVector::UInt16 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::UInt16, &vals, nulls.as_ref(), opts)
        }
        FlatVector::UInt32 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::UInt32, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        } => {
            // The chunk's values decide its physical type, whatever the declared precision:
            // a `DECIMAL(38, s)` chunk whose non-null values fit in `i64` takes the integer
            // encodings, and readers widen it back to `i128`.
            let slice = values.as_slice();
            let fits_i64 = slice.iter().enumerate().all(|(i, &v)| {
                nulls.as_ref().is_some_and(|b| !b.is_set(i)) || i64::try_from(v).is_ok()
            });
            if fits_i64 {
                let vals: Vec<i64> = slice.iter().map(|&v| v as i64).collect();
                write_int_like_column(
                    out,
                    IntLikeKind::NarrowDecimal(*precision, *scale),
                    &vals,
                    nulls.as_ref(),
                    opts,
                )
            } else {
                write_wide_decimal_column(out, slice, *precision, *scale, nulls.as_ref(), opts)
            }
        }
        FlatVector::UInt64 { values, .. } => write_u64_column(
            out,
            values.as_slice(),
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            encoding_choice,
        ),
        FlatVector::Float32 { values, .. } => {
            let widened: Vec<f64> = values.as_slice().iter().map(|&v| f64::from(v)).collect();
            write_f64_column(
                out,
                &widened,
                Some(values.as_slice()),
                nulls.as_ref(),
                logical_bytes,
                codec_choice,
                page_rows,
                encoding_choice,
            )
        }
        FlatVector::Float64 { values, .. } => write_f64_column(
            out,
            values.as_slice(),
            None,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            encoding_choice,
        ),
        FlatVector::Boolean { values, len, .. } => write_bool_column(
            out,
            values,
            *len,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
        ),
        FlatVector::Utf8 { views, buffers, .. } => write_bytes_column(
            out,
            views.len(),
            |i| views.as_slice()[i].as_bytes(buffers),
            true,
            nulls.as_ref(),
            opts,
        ),
        FlatVector::Binary { views, buffers, .. } => write_bytes_column(
            out,
            views.len(),
            |i| views.as_slice()[i].0.as_bytes(buffers),
            false,
            nulls.as_ref(),
            opts,
        ),
        _ => write_frame_paged_column(
            out,
            field,
            vector,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            false,
        ),
    }?;
    if res.meta.dict.is_none() {
        res.meta.bloom_filter = build_flat_bloom(&field.data_type, &flat, nulls.as_ref());
    }
    Ok(res)
}

fn compute_logical_bytes(field: &Field, vector: &Arc<Vector>, nulls: &Option<Bitmap>) -> u64 {
    let n = vector.len();
    let mut bytes = fixed_bytes(&field.data_type, n);
    let has_nulls = nulls.as_ref().is_some_and(|bm| bm.count_ones() < n);
    if has_nulls {
        bytes += n.div_ceil(8);
    }
    if matches!(
        field.data_type,
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        for i in 0..n {
            if !vector.is_null(i) {
                bytes += lane_payload(vector, i);
            }
        }
    }
    bytes as u64
}

fn write_int_like_column(
    out: &mut (impl Seek + Write),
    kind: IntLikeKind,
    vals: &[i64],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    } = opts;
    let num_rows = vals.len();
    // Patched frame-of-reference is a candidate once a page holds a full 1,024-value transposed
    // block; smaller chunks use sequential FOR/Delta/RLE/Dict pages.
    let pfor_allowed = num_rows.min(page_rows) >= FL_BLOCK;
    let sample_ranges = sample_page_ranges(num_rows, page_rows);
    let explicit_codec = match codec_choice {
        CodecChoice::Explicit(_) => Some(codec_choice_to_page_codec(codec_choice, PageCodec::None)),
        CodecChoice::Auto => None,
    };

    // Quick low-cardinality pre-check before building a full stripe dictionary.
    let mut dict_vals: Option<Vec<i64>> = None;
    let mut dict_codes: Option<Vec<u32>> = None;
    let try_dict = matches!(
        encoding_choice,
        EncodingChoice::Auto | EncodingChoice::Dictionary
    ) && num_rows >= 32;
    if try_dict {
        let low_card = if encoding_choice == EncodingChoice::Dictionary {
            true
        } else {
            let mut seen = HashSet::with_capacity(512);
            let mut ok = true;
            let mut sample_n = 0usize;
            for &(st, ln) in &sample_ranges {
                for (i, &val) in vals.iter().enumerate().skip(st).take(ln) {
                    if nulls.is_none_or(|b| b.is_set(i)) {
                        sample_n += 1;
                        seen.insert(val);
                        if seen.len() > MAX_DICT_CARD
                            || (sample_n >= 256 && seen.len() * 2 > sample_n)
                        {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    break;
                }
            }
            ok && !seen.is_empty() && seen.len() * 4 <= num_rows.max(1)
        };
        if low_card {
            let mut map: HashMap<i64, u32> = HashMap::with_capacity(256);
            let mut dv: Vec<i64> = Vec::with_capacity(256);
            let mut codes = Vec::with_capacity(num_rows);
            let mut fits = true;
            for (i, &v) in vals.iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    let c = if let Some(&existing) = map.get(&v) {
                        existing
                    } else {
                        if dv.len() >= MAX_DICT_CARD {
                            fits = false;
                            break;
                        }
                        let id = dv.len() as u32;
                        dv.push(v);
                        map.insert(v, id);
                        id
                    };
                    codes.push(c);
                } else {
                    codes.push(0);
                }
            }
            if fits && !dv.is_empty() {
                dict_vals = Some(dv);
                dict_codes = Some(codes);
            }
        }
    }

    // Choose stripe encoding via Pareto-3page sampling.
    let (chosen_enc, chosen_codec) = match encoding_choice {
        EncodingChoice::Plain => (
            PageEncoding::Plain,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::ForBitPack => (
            PageEncoding::ForBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::DeltaBitPack => (
            PageEncoding::DeltaBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::Rle => (PageEncoding::Rle, explicit_codec.unwrap_or(PageCodec::None)),
        EncodingChoice::ByteStreamSplit => (
            PageEncoding::ByteStreamSplit,
            explicit_codec.unwrap_or(PageCodec::Lz4),
        ),
        EncodingChoice::Dictionary if dict_codes.is_some() => (
            PageEncoding::DictBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        _ => {
            let mut candidates: Vec<PageEncoding> = vec![
                PageEncoding::ForBitPack,
                PageEncoding::PforFastLanes1024,
                PageEncoding::DeltaBitPack,
                PageEncoding::Rle,
            ];
            if !pfor_allowed {
                candidates.retain(|&enc| enc != PageEncoding::PforFastLanes1024);
            }
            if dict_codes.is_some() {
                candidates.push(PageEncoding::DictBitPack);
            }
            let codec = explicit_codec.unwrap_or(PageCodec::None);
            let dict_overhead = dict_vals.as_ref().map_or(0u64, |dv| {
                (dv.len() * 8) as u64 * sample_ranges.len() as u64
                    / num_rows.div_ceil(page_rows).max(1) as u64
            });
            let mut buf = Vec::with_capacity(16 * 1024);
            let (chosen, _) = choose_int_candidate(
                &candidates,
                profile,
                &sample_ranges,
                dict_overhead,
                |enc, st, ln| {
                    buf.clear();
                    encode_null_header(ln, nulls, st, &mut buf);
                    match enc {
                        PageEncoding::ForBitPack => {
                            encode_i64_for_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::PforFastLanes1024 => {
                            encode_pfor_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::DeltaBitPack => {
                            encode_i64_delta_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::Rle => {
                            encode_i64_rle_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::DictBitPack => encode_dict_codes_body(
                            &dict_codes.as_ref().unwrap()[st..st + ln],
                            &mut buf,
                        ),
                        _ => {}
                    }
                    let sz = if codec == PageCodec::None {
                        buf.len()
                    } else {
                        compress_page(&buf, codec, DEFAULT_ZSTD_LEVEL, None)?.len()
                    };
                    Ok(sz)
                },
            )?;
            (chosen, codec)
        }
    };

    if chosen_enc != PageEncoding::DictBitPack {
        dict_vals = None;
        dict_codes = None;
    }

    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<i64> = None;
    let mut stripe_max: Option<i64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = i64::MAX;
        let mut pmax = i64::MIN;
        let mut any = false;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                pmin = pmin.min(v);
                pmax = pmax.max(v);
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            match kind {
                IntLikeKind::NarrowDecimal(..) => {
                    PageMinMax::I128(i128::from(pmin), i128::from(pmax))
                }
                _ => PageMinMax::I64(pmin, pmax),
            }
        } else {
            PageMinMax::None
        };

        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let all_null = pnulls as usize == len;
        let (page_enc, page_codec) = if all_null {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else {
            match chosen_enc {
                PageEncoding::Plain => {
                    for &v in slice {
                        raw.extend_from_slice(&v.to_le_bytes());
                    }
                }
                PageEncoding::ForBitPack => encode_i64_for_body(slice, nulls, page_start, &mut raw),
                PageEncoding::PforFastLanes1024 => {
                    encode_pfor_body(slice, nulls, page_start, &mut raw)
                }
                PageEncoding::DeltaBitPack => {
                    encode_i64_delta_body(slice, nulls, page_start, &mut raw)
                }
                PageEncoding::Rle => encode_i64_rle_body(slice, nulls, page_start, &mut raw),
                PageEncoding::ByteStreamSplit => {
                    encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw)
                }
                PageEncoding::DictBitPack => encode_dict_codes_body(
                    &dict_codes.as_ref().unwrap()[page_start..page_start + len],
                    &mut raw,
                ),
                _ => encode_i64_for_body(slice, nulls, page_start, &mut raw),
            }
            (chosen_enc, chosen_codec)
        };

        sink.push(out, &raw, page_enc, page_codec, len, pnulls, min_max)?;
    }

    let non_null = num_rows as u64 - sink.total_nulls;
    let distinct_count = if let Some(dv) = dict_vals.as_ref() {
        Some(DistinctCount::Exact(dv.len() as u64))
    } else if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        if let Some(dv) = dict_vals.as_ref() {
            for &v in dv {
                h.add_u64(v as u64);
            }
        } else if let Some(bm) = nulls {
            for (i, &v) in vals.iter().enumerate() {
                if bm.is_set(i) {
                    h.add_u64(v as u64);
                }
            }
        } else {
            for &v in vals {
                h.add_u64(v as u64);
            }
        }
        Some(h)
    } else {
        None
    };
    let page_dict_masks = dict_vals
        .as_ref()
        .zip(dict_codes.as_ref())
        .and_then(|(dv, codes)| build_page_dict_masks(codes, nulls, page_rows, dv.len()));
    let bloom_filter = dict_vals.as_ref().and_then(|values| match kind {
        IntLikeKind::Int32 | IntLikeKind::Int64 | IntLikeKind::Date32 => build_stripe_bloom(
            non_null,
            values.iter().map(|v| hash_bytes(&v.to_le_bytes())),
        ),
        IntLikeKind::NarrowDecimal(..) => build_stripe_bloom(
            non_null,
            values
                .iter()
                .map(|&v| hash_bytes(&i128::from(v).to_le_bytes())),
        ),
        _ => None,
    });
    let dict_span = if let Some(dv) = dict_vals {
        let mut dict_bytes = Vec::with_capacity(4 + dv.len() * 8);
        dict_bytes.extend_from_slice(&(dv.len() as u32).to_le_bytes());
        for v in dv {
            dict_bytes.extend_from_slice(&v.to_le_bytes());
        }
        Some(write_block_span(out, &dict_bytes)?)
    } else {
        None
    };

    let summary = sink.finish(out)?;
    Ok(PagedColumnWriteResult {
        meta: PagedColumnMeta {
            dict: dict_span,
            bloom_filter,
            page_dict_masks,
            ..summary.meta(kind.physical_type())
        },
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(|v| kind.to_scalar(v)),
        max: stripe_max.map(|v| kind.to_scalar(v)),
        hll,
    })
}

fn write_wide_decimal_column(
    out: &mut (impl Seek + Write),
    vals: &[i128],
    precision: u8,
    scale: i8,
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<i128> = None;
    let mut stripe_max: Option<i128> = None;
    let mut raw = Vec::with_capacity(64 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = i128::MAX;
        let mut pmax = i128::MIN;
        let mut any = false;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                pmin = pmin.min(v);
                pmax = pmax.max(v);
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::I128(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else {
            for &v in slice {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    let non_null = vals.len() as u64 - summary.null_count;
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        for (i, &v) in vals.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(i)) {
                let lo = v as u64;
                let hi = (v >> 64) as u64;
                h.add_u64(lo ^ hi.rotate_left(29));
            }
        }
        Some(h)
    } else {
        None
    };
    let distinct_count = if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Int128),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(|v| ScalarValue::Decimal128(v, precision, scale)),
        max: stripe_max.map(|v| ScalarValue::Decimal128(v, precision, scale)),
        hll,
    })
}

/// Writes a `UInt64` column as `Constant`, frame-of-reference bit-packed, `Plain`, or
/// `ByteStreamSplit` pages. `Plain` stores each row as 8 little-endian bytes; it is used when
/// requested and whenever a page's value range needs all 64 bits, where bit packing saves
/// nothing. `ByteStreamSplit` is used only when requested.
pub fn write_u64_column(
    out: &mut (impl Seek + Write),
    vals: &[u64],
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
    encoding_choice: EncodingChoice,
) -> Result<PagedColumnWriteResult, IoError> {
    let num_rows = vals.len();
    let plain = encoding_choice == EncodingChoice::Plain;
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let page_codec = codec_choice_to_page_codec(
        codec_choice,
        if split {
            PageCodec::Lz4
        } else {
            PageCodec::None
        },
    );
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<u64> = None;
    let mut stripe_max: Option<u64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = u64::MAX;
        let mut pmax = u64::MIN;
        let mut any = false;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                pmin = pmin.min(v);
                pmax = pmax.max(v);
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::U64(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if plain || bit_width_u64(pmax - pmin) == 64 {
            for &v in slice {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        } else {
            // FOR bitpack in unsigned domain.
            encode_u64_for_body(slice, nulls, page_start, &mut raw);
            (PageEncoding::ForBitPack, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    let non_null = vals.len() as u64 - summary.null_count;
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        for (i, &v) in vals.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(i)) {
                h.add_u64(v);
            }
        }
        Some(h)
    } else {
        None
    };
    let distinct_count = if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::UInt64),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(ScalarValue::UInt64),
        max: stripe_max.map(ScalarValue::UInt64),
        hll,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Float writer takes the shared column write options plus the optional f32 slice"
)]
fn write_f64_column(
    out: &mut (impl Seek + Write),
    vals: &[f64],
    f32_vals: Option<&[f32]>,
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
    encoding_choice: EncodingChoice,
) -> Result<PagedColumnWriteResult, IoError> {
    let is_f32 = f32_vals.is_some();
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let try_alp = encoding_choice == EncodingChoice::Auto;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let alp_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<f64> = None;
    let mut stripe_max: Option<f64> = None;
    let mut stripe_has_nan = false;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = f64::INFINITY;
        let mut pmax = f64::NEG_INFINITY;
        let mut any = false;
        let mut has_nan = false;
        let mut first_bits: Option<u64> = None;
        let mut all_same_bits = true;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                any = true;
                let bits = v.to_bits();
                if let Some(fb) = first_bits {
                    if fb != bits {
                        all_same_bits = false;
                    }
                } else {
                    first_bits = Some(bits);
                }
                if v.is_nan() {
                    has_nan = true;
                    stripe_has_nan = true;
                } else {
                    if v < pmin {
                        pmin = v;
                    }
                    if v > pmax {
                        pmax = v;
                    }
                }
            }
        }
        let min_max = if any && !has_nan {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::F64(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && all_same_bits {
            raw.extend_from_slice(&first_bits.unwrap().to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if try_alp
            && match f32_vals {
                Some(f32s) => try_encode_alp_f32_body(
                    &f32s[page_start..page_start + len],
                    nulls,
                    page_start,
                    &mut raw,
                ),
                None => try_encode_alp_f64_body(slice, nulls, page_start, &mut raw),
            }
        {
            (PageEncoding::AlpFloat, alp_codec)
        } else {
            for &v in slice {
                raw.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    let to_scalar = |v: f64| {
        if is_f32 {
            ScalarValue::Float32(v as f32)
        } else {
            ScalarValue::Float64(v)
        }
    };
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Float64),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: None,
        min: (!stripe_has_nan)
            .then_some(stripe_min)
            .flatten()
            .map(to_scalar),
        max: (!stripe_has_nan)
            .then_some(stripe_max)
            .flatten()
            .map(to_scalar),
        hll: None,
    })
}

fn write_bool_column(
    out: &mut (impl Seek + Write),
    values: &Bitmap,
    num_rows: usize,
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<bool> = None;
    let mut stripe_max: Option<bool> = None;
    let mut raw = Vec::with_capacity(1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let mut pmin = true;
        let mut pmax = false;
        let mut any = false;
        for i in 0..len {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                let v = values.is_set(page_start + i);
                pmin &= v;
                pmax |= v;
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m & pmin));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m | pmax));
            PageMinMax::Bool(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.push(u8::from(pmin));
            (PageEncoding::Constant, PageCodec::None)
        } else {
            let nbytes = len.div_ceil(8);
            let base = raw.len();
            raw.resize(base + nbytes, 0);
            let dst = &mut raw[base..];
            for i in 0..len {
                if values.is_set(page_start + i) {
                    dst[i >> 3] |= 1u8 << (i & 7);
                }
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Boolean),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: match (stripe_min, stripe_max) {
            (Some(a), Some(b)) => Some(DistinctCount::Exact(if a == b { 1 } else { 2 })),
            _ => Some(DistinctCount::Exact(0)),
        },
        min: stripe_min.map(ScalarValue::Boolean),
        max: stripe_max.map(ScalarValue::Boolean),
        hll: None,
    })
}

/// Writes each page as a self-describing single-column `GooseFrame` (`PageEncoding::Frame`).
///
/// Frame pages carry the in-memory vector layout, so they hold `Null` and `Variant` columns,
/// timestamps outside the nanosecond range (kept as microseconds), and columns that request
/// `ENCODING 'frame'`. With `zone_maps`, the stripe keeps `min`/`max` bounds; NaN or an
/// unordered type leaves the bounds empty. Pages carry no per-page bounds.
#[expect(
    clippy::too_many_arguments,
    reason = "Frame writer takes the shared column write options plus the bounds switch"
)]
fn write_frame_paged_column(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Arc<Vector>,
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
    zone_maps: bool,
) -> Result<PagedColumnWriteResult, IoError> {
    let num_rows = vector.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let col_schema = Arc::new(Schema::new(vec![field.clone()]));
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut raw = Vec::with_capacity(16 * 1024);
    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let pnulls = nulls.map_or(0u32, |bm| {
            (0..len).filter(|&i| !bm.is_set(page_start + i)).count() as u32
        });
        let sub_vec = Arc::new(vector.slice(page_start, len));
        let row =
            RowVector::new(col_schema.clone(), vec![sub_vec]).map_err(IoError::from_vector)?;
        raw.clear();
        GooseFrame::encode_batch_into(&row, &mut raw);
        sink.push(
            out,
            &raw,
            PageEncoding::Frame,
            page_codec,
            len,
            pnulls,
            PageMinMax::None,
        )?;
    }
    let (min, max) = if zone_maps {
        frame_zone_map(vector, nulls)
    } else {
        (None, None)
    };
    let summary = sink.finish(out)?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(physical_type_for_ir(&field.data_type)),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: None,
        min,
        max,
        hll: None,
    })
}

/// Stripe `min`/`max` of the non-null rows, or no bounds when any value is NaN.
fn frame_zone_map(
    vector: &Vector,
    nulls: Option<&Bitmap>,
) -> (Option<ScalarValue>, Option<ScalarValue>) {
    let mut min: Option<ScalarValue> = None;
    let mut max: Option<ScalarValue> = None;
    for row in (0..vector.len()).filter(|&row| nulls.is_none_or(|bm| bm.is_set(row))) {
        let value = vector.get_scalar(row);
        if matches!(value, ScalarValue::Float32(v) if v.is_nan())
            || matches!(value, ScalarValue::Float64(v) if v.is_nan())
        {
            return (None, None);
        }
        if min.as_ref().is_none_or(|m| value < *m) {
            min = Some(value.clone());
        }
        if max.as_ref().is_none_or(|m| value > *m) {
            max = Some(value);
        }
    }
    (min, max)
}

/// Paged integer columns and zone-map bounds store timestamps as i64 nanoseconds, which cover
/// 1677-09-21 to 2262-04-11. A column holding a timestamp outside that range is written as
/// `Frame` pages, which keep microseconds, and without bounds.
fn exceeds_nanosecond_range(vector: &Vector) -> bool {
    vector.data_type() == DataType::TimestampMicros
        && (0..vector.len()).any(|row| {
            !vector.is_null(row)
                && matches!(
                    vector.get_scalar(row),
                    ScalarValue::TimestampMicros(micros) if micros_to_nanos(micros).is_err()
                )
        })
}

// =============================================================================
// Dictionary decoding & per-stripe reader state
// =============================================================================

/// Appends `ByteStreamSplit` lanes after the null header: byte `b` of row `r` is stored at
/// `b * rows + r`, so each of the `W` lanes holds one byte position of every row.
fn encode_byte_stream_split_body<const W: usize>(
    values: impl ExactSizeIterator<Item = [u8; W]>,
    out: &mut Vec<u8>,
) {
    let rows = values.len();
    let base = out.len();
    out.resize(base + rows * W, 0);
    let lanes = &mut out[base..];
    for (row, bytes) in values.enumerate() {
        for (lane, byte) in bytes.into_iter().enumerate() {
            lanes[lane * rows + row] = byte;
        }
    }
}
