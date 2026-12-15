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

//! Wire and shuffle chunk codec unified over 64-byte-aligned [`GooseFrame`].

use std::sync::Arc;

use goose_ir::Schema;

use crate::batch::RowVector;
use crate::buffer::MutableAlignedSlab;
use crate::error::VectorError;
use crate::frame::FrameDecodeStats;
use crate::frame::GooseFrame;

fn write_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn write_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn read_u32(data: &[u8], pos: &mut usize) -> exn::Result<u32, VectorError> {
    if *pos + 4 > data.len() {
        exn::bail!(VectorError::data_corruption("Unexpected EOF reading u32"));
    }
    let v = u32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

fn read_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
    len: usize,
) -> exn::Result<&'a [u8], VectorError> {
    if len > data.len() - *pos {
        exn::bail!(VectorError::data_corruption("Unexpected EOF reading bytes"));
    }
    let slice = &data[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

/// Bit 31 in the leading `batch_count` header word marks a compressed chunk payload:
/// `[batch_count | COMPRESSED_CHUNK_FLAG: u32 LE][uncompressed_len: u32 LE][compressed_frames]`.
pub const COMPRESSED_CHUNK_FLAG: u32 = 0x8000_0000;
/// Bit 30 marks a chunk whose frames may contain column-encoded columns. Its header carries a
/// u64 decoded-column byte hint immediately after the leading word:
/// `[batch_count | flags: u32 LE][decoded_column_bytes: u64 LE]`
/// optionally followed by `[uncompressed_len: u32 LE][compressed_frames]` when compressed.
pub const COLUMN_ENCODED_CHUNK_FLAG: u32 = 0x4000_0000;

/// Minimum raw frame payload size (`1 KiB`) before attempting wire block compression.
const MIN_COMPRESS_RAW_BYTES: usize = 1024;
pub(crate) const MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;

/// Accounting gathered while decoding one wire chunk.
#[derive(Debug, Clone, Copy, Default)]
pub struct ChunkDecodeStats {
    /// Thread CPU nanoseconds spent decoding column-encoded bodies, when available.
    pub column_decode_cpu_ns: Option<u64>,
}

/// Options for building a wire chunk.
#[derive(Debug, Clone, Copy, Default)]
pub struct ChunkEncodeOptions {
    /// Encodings the per-column codec may select while frames are pushed.
    pub allowed_encodings: crate::source::WireColumnEncodingSet,
    /// Test/benchmark override that forces one column encoding instead of selecting.
    pub forced_encoding: Option<crate::source::WireColumnEncoding>,
    /// Compress the finished chunk with the installed block codec when it shrinks.
    pub block_compress: bool,
    /// Skip whole-chunk block compression when every material column was emitted with a
    /// column encoding.
    pub skip_chunk_lz4_when_covered: bool,
}

impl ChunkEncodeOptions {
    pub const fn column_encoding_enabled(&self) -> bool {
        !self.allowed_encodings.is_empty() || self.forced_encoding.is_some()
    }
}

/// Incrementally encodes morsels from one physical exchange as length-prefixed [`GooseFrame`]s.
/// Each append consumes only the selected values, so the wire size is independent of shared arenas.
pub struct RowVectorChunkEncoder {
    buf: Vec<u8>,
    batch_count: u32,
    options: ChunkEncodeOptions,
    column_encoded_columns: u64,
    column_raw_bytes: u64,
    column_encoded_bytes: u64,
    column_decoded_bytes: u64,
    uncovered_material_columns: u64,
    column_encode_cpu_ns: Option<u64>,
}

impl Default for RowVectorChunkEncoder {
    fn default() -> Self {
        Self::with_options(ChunkEncodeOptions::default())
    }
}

impl RowVectorChunkEncoder {
    pub fn with_options(options: ChunkEncodeOptions) -> Self {
        Self {
            buf: Vec::new(),
            batch_count: 0,
            options,
            column_encoded_columns: 0,
            column_raw_bytes: 0,
            column_encoded_bytes: 0,
            column_decoded_bytes: 0,
            uncovered_material_columns: 0,
            column_encode_cpu_ns: None,
        }
    }

    pub fn push(&mut self, batch: &RowVector) {
        self.try_push(batch)
            .expect("validated wire chunk dimensions");
    }

    pub fn try_push(&mut self, batch: &RowVector) -> exn::Result<(), VectorError> {
        if self.batch_count >= COLUMN_ENCODED_CHUNK_FLAG - 1 {
            exn::bail!(VectorError::overflow(
                "Wire chunk batch count exceeds 2^30 - 1"
            ));
        }
        let initial = self.buf.len();
        if self.buf.is_empty() {
            let header_len = if self.options.column_encoding_enabled() {
                12
            } else {
                4
            };
            self.buf.resize(header_len, 0);
        }
        let len_pos = self.buf.len();
        write_u32(&mut self.buf, 0);
        let frame_options = crate::frame::FrameEncodeOptions {
            allowed_encodings: self.options.allowed_encodings,
            forced_encoding: self.options.forced_encoding,
        };
        let result =
            GooseFrame::try_encode_batch_into_with_options(batch, &mut self.buf, frame_options);
        match result {
            Ok(stats) => {
                let frame_len = match u32::try_from(self.buf.len() - len_pos - 4) {
                    Ok(len) => len,
                    Err(_) => {
                        self.buf.truncate(initial);
                        return Err(VectorError::overflow("Wire frame exceeds u32 length").into());
                    }
                };
                self.buf[len_pos..len_pos + 4].copy_from_slice(&frame_len.to_le_bytes());
                self.batch_count += 1;
                self.column_encoded_columns = self
                    .column_encoded_columns
                    .saturating_add(stats.encoded_columns as u64);
                self.column_raw_bytes = self
                    .column_raw_bytes
                    .saturating_add(stats.column_raw_bytes as u64);
                self.column_encoded_bytes = self
                    .column_encoded_bytes
                    .saturating_add(stats.column_encoded_bytes as u64);
                self.column_decoded_bytes = self
                    .column_decoded_bytes
                    .saturating_add(stats.decoded_column_bytes as u64);
                self.uncovered_material_columns = self
                    .uncovered_material_columns
                    .saturating_add(stats.uncovered_material_columns as u64);
                if let Some(ns) = stats.column_encode_cpu_ns {
                    self.column_encode_cpu_ns =
                        Some(self.column_encode_cpu_ns.unwrap_or(0).saturating_add(ns));
                }
                Ok(())
            }
            Err(error) => {
                self.buf.truncate(initial);
                Err(error)
            }
        }
    }

    /// Append only if a consumer can mount the complete chunk within its decode
    /// workspace, including compression scratch and all batch descriptors.
    pub fn try_push_bounded(
        &mut self,
        batch: &RowVector,
        decode_budget: usize,
    ) -> exn::Result<bool, VectorError> {
        let previous = self.buf.len();
        let previous_columns = self.column_encoded_columns;
        let previous_raw = self.column_raw_bytes;
        let previous_encoded = self.column_encoded_bytes;
        let previous_decoded = self.column_decoded_bytes;
        let previous_uncovered = self.uncovered_material_columns;
        let previous_cpu = self.column_encode_cpu_ns;
        self.try_push(batch)?;
        let peak = self
            .buf
            .len()
            .saturating_mul(5)
            .saturating_add(
                (self.batch_count as usize).saturating_mul(std::mem::size_of::<RowVector>()),
            )
            .saturating_add(usize::try_from(self.column_decoded_bytes).unwrap_or(usize::MAX));
        if peak <= decode_budget {
            return Ok(true);
        }
        self.buf.truncate(previous);
        self.batch_count -= 1;
        self.column_encoded_columns = previous_columns;
        self.column_raw_bytes = previous_raw;
        self.column_encoded_bytes = previous_encoded;
        self.column_decoded_bytes = previous_decoded;
        self.uncovered_material_columns = previous_uncovered;
        self.column_encode_cpu_ns = previous_cpu;
        Ok(false)
    }

    pub fn encoded_bytes(&self) -> usize {
        self.buf.len()
    }

    pub fn column_encoded_columns(&self) -> u64 {
        self.column_encoded_columns
    }

    pub fn column_raw_bytes(&self) -> u64 {
        self.column_raw_bytes
    }

    pub fn column_encoded_bytes(&self) -> u64 {
        self.column_encoded_bytes
    }

    pub fn column_decoded_bytes(&self) -> u64 {
        self.column_decoded_bytes
    }

    pub fn column_encode_cpu_ns(&self) -> Option<u64> {
        self.column_encode_cpu_ns
    }

    pub fn uncovered_material_columns(&self) -> u64 {
        self.uncovered_material_columns
    }

    /// Resolves whether the chunk should attempt whole-chunk block compression. When the
    /// column-encoding policy is active and every material column was covered, skip the chunk
    /// compression attempt; otherwise preserve the normal fallback.
    pub fn should_compress_chunk(&self, requested: bool) -> bool {
        requested
            && !(self.options.skip_chunk_lz4_when_covered
                && self.options.column_encoding_enabled()
                && self.uncovered_material_columns == 0)
    }

    /// Retained allocation for the encoded chunk, including spare capacity.
    pub fn capacity_bytes(&self) -> usize {
        self.buf.capacity()
    }

    pub fn batch_count(&self) -> u32 {
        self.batch_count
    }

    pub fn finish(self) -> Vec<u8> {
        let compress = self.options.block_compress;
        self.finish_maybe_compressed(compress)
    }

    /// Finalizes the chunk, optionally compressing the concatenated [`GooseFrame`] payload via
    /// [`crate::wire_chunk_compression`] when `compress` is `true`, raw frame bytes `>= 1024`,
    /// and the compressed representation is strictly smaller than the uncompressed buffer.
    pub fn finish_maybe_compressed(mut self, compress: bool) -> Vec<u8> {
        let compress = self.should_compress_chunk(compress);
        if self.batch_count == 0 {
            return 0u32.to_le_bytes().to_vec();
        }
        let column_encoded = self.options.column_encoding_enabled();
        let header_len = if column_encoded { 12 } else { 4 };
        if compress
            && self.buf.len() >= header_len + MIN_COMPRESS_RAW_BYTES
            && let Some(codec) = crate::source::wire_chunk_compression()
        {
            let raw = &self.buf[header_len..];
            if raw.len() <= MAX_DECOMPRESSED_CHUNK_BYTES {
                let uncompressed_len = raw.len() as u32;
                if let Some(compressed) = codec.compress(raw)
                    && compressed.len().saturating_add(8 + header_len) < self.buf.len()
                {
                    let mut out = Vec::with_capacity(8 + header_len + compressed.len());
                    let mut flags = self.batch_count | COMPRESSED_CHUNK_FLAG;
                    if column_encoded {
                        flags |= COLUMN_ENCODED_CHUNK_FLAG;
                    }
                    write_u32(&mut out, flags);
                    if column_encoded {
                        write_u64(&mut out, self.column_decoded_bytes);
                    }
                    write_u32(&mut out, uncompressed_len);
                    out.extend_from_slice(&compressed);
                    return out;
                }
            }
        }
        let mut flags = self.batch_count;
        if column_encoded {
            flags |= COLUMN_ENCODED_CHUNK_FLAG;
        }
        self.buf[..4].copy_from_slice(&flags.to_le_bytes());
        if column_encoded {
            self.buf[4..12].copy_from_slice(&self.column_decoded_bytes.to_le_bytes());
        }
        self.buf
    }
}

pub fn encode_row_vector_chunk(batches: &[RowVector]) -> Vec<u8> {
    let mut chunk = RowVectorChunkEncoder::default();
    for batch in batches {
        chunk.push(batch);
    }
    chunk.finish()
}

pub fn encode_row_vector_chunk_with_options(
    batches: &[RowVector],
    options: ChunkEncodeOptions,
) -> Vec<u8> {
    let mut chunk = RowVectorChunkEncoder::with_options(options);
    for batch in batches {
        chunk.push(batch);
    }
    chunk.finish()
}

pub fn encode_row_vector_chunk_compressed(batches: &[RowVector]) -> Vec<u8> {
    try_encode_row_vector_chunk_compressed(batches).expect("validated wire chunk dimensions")
}

pub fn try_encode_row_vector_chunk_compressed(
    batches: &[RowVector],
) -> exn::Result<Vec<u8>, VectorError> {
    let mut chunk = RowVectorChunkEncoder::with_options(ChunkEncodeOptions {
        block_compress: true,
        ..ChunkEncodeOptions::default()
    });
    for batch in batches {
        chunk.try_push(batch)?;
    }
    Ok(chunk.finish_maybe_compressed(true))
}

struct ChunkHeader {
    count: usize,
    compressed: bool,
    column_decoded: usize,
    decoded: usize,
    offset: usize,
}

fn read_u64(data: &[u8], pos: &mut usize) -> exn::Result<u64, VectorError> {
    if *pos + 8 > data.len() {
        exn::bail!(VectorError::data_corruption("Unexpected EOF reading u64"));
    }
    let v = u64::from_le_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

fn chunk_header(data: &[u8]) -> exn::Result<ChunkHeader, VectorError> {
    let mut pos = 0;
    let raw = read_u32(data, &mut pos)?;
    let count = (raw & !(COMPRESSED_CHUNK_FLAG | COLUMN_ENCODED_CHUNK_FLAG)) as usize;
    let compressed = raw & COMPRESSED_CHUNK_FLAG != 0;
    let column_encoded = raw & COLUMN_ENCODED_CHUNK_FLAG != 0;
    if column_encoded && count == 0 {
        exn::bail!(VectorError::data_corruption(
            "Invalid column-encoded empty chunk header"
        ));
    }
    let column_decoded = if column_encoded {
        let bytes = read_u64(data, &mut pos)?;
        usize::try_from(bytes)
            .map_err(|_| VectorError::data_corruption("Column-decoded chunk hint overflow"))?
    } else {
        0
    };
    let decoded = if compressed {
        let bytes = read_u32(data, &mut pos)? as usize;
        if count == 0 || bytes == 0 || bytes > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(
                "Invalid compressed chunk header"
            ));
        }
        bytes
    } else {
        data.len() - pos
    };
    if count > decoded / (crate::frame::GOOSE_FRAME_HEADER_LEN + 4) || (count == 0 && decoded != 0)
    {
        exn::bail!(VectorError::data_corruption("Invalid chunk batch count"));
    }
    if column_decoded > MAX_DECOMPRESSED_CHUNK_BYTES.saturating_mul(count.max(1)) {
        exn::bail!(VectorError::data_corruption(
            "Invalid column-decoded chunk hint"
        ));
    }
    Ok(ChunkHeader {
        count,
        compressed,
        column_decoded,
        decoded,
        offset: pos,
    })
}

/// Preflight the encoded input, optional inflation buffer, aligned frame copies
/// and space for mounted views. Consumers settle retained batches to actual size.
pub fn row_vector_chunk_decode_reservation(data: &[u8]) -> exn::Result<usize, VectorError> {
    let h = chunk_header(data)?;
    Ok(data
        .len()
        .saturating_add(h.decoded.saturating_mul(3 + usize::from(h.compressed)))
        .saturating_add(h.count.saturating_mul(std::mem::size_of::<RowVector>()))
        .saturating_add(h.column_decoded))
}

const MAX_RETAINED_DECODE_SCRATCH: usize = 2 << 20;

thread_local! {
    static DECODE_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn mount_chunk_frames(
    payload: &[u8],
    count: usize,
    stats: &mut FrameDecodeStats,
    column_decoded_budget: &mut usize,
) -> exn::Result<Vec<RowVector>, VectorError> {
    let mut fpos = 0usize;
    let mut shared_schema: Option<Arc<Schema>> = None;
    let mut batches = Vec::with_capacity(count);
    for _ in 0..count {
        let frame_len = read_u32(payload, &mut fpos)? as usize;
        let frame_bytes = read_bytes(payload, &mut fpos, frame_len)?;
        let slab = MutableAlignedSlab::from_slice(frame_bytes).freeze();
        let batch = GooseFrame::mount_slab_with_schema_and_stats(
            &slab,
            shared_schema.as_ref(),
            stats,
            Some(column_decoded_budget),
        )?;
        if shared_schema.is_none() {
            shared_schema = Some(Arc::clone(&batch.schema));
        }
        batches.push(batch);
    }
    if fpos != payload.len() {
        exn::bail!(VectorError::data_corruption("Trailing chunk bytes"));
    }
    Ok(batches)
}

pub fn decode_row_vector_chunk(data: &[u8]) -> exn::Result<Vec<RowVector>, VectorError> {
    decode_row_vector_chunk_with_stats(data).map(|(batches, _)| batches)
}

/// Decodes a wire chunk and returns column-decoding accounting gathered while mounting frames.
pub fn decode_row_vector_chunk_with_stats(
    data: &[u8],
) -> exn::Result<(Vec<RowVector>, ChunkDecodeStats), VectorError> {
    let h = chunk_header(data)?;
    let count = h.count;
    let pos = h.offset;
    if count == 0 {
        return Ok((Vec::new(), ChunkDecodeStats::default()));
    }
    let mut stats = FrameDecodeStats::default();
    let mut column_decoded_budget = h.column_decoded;
    let batches = if !h.compressed {
        mount_chunk_frames(&data[pos..], count, &mut stats, &mut column_decoded_budget)?
    } else {
        let uncompressed_len = h.decoded;
        let codec = crate::source::wire_chunk_compression().ok_or_else(|| {
            VectorError::data_corruption(
                "Compressed wire chunk received without WireChunkCompression installed",
            )
        })?;
        let compressed_bytes = &data[pos..];
        if uncompressed_len > MAX_RETAINED_DECODE_SCRATCH {
            let decompressed = codec.decompress(compressed_bytes, uncompressed_len)?;
            if decompressed.len() != uncompressed_len {
                exn::bail!(VectorError::data_corruption(format!(
                    "Decompressed wire chunk length {} does not match expected {uncompressed_len}",
                    decompressed.len()
                )));
            }
            mount_chunk_frames(&decompressed, count, &mut stats, &mut column_decoded_budget)?
        } else {
            DECODE_SCRATCH.with(|cell| {
                let mut scratch = cell.borrow_mut();
                if scratch.len() < uncompressed_len {
                    scratch.resize(uncompressed_len, 0);
                }
                codec.decompress_into(compressed_bytes, &mut scratch[..uncompressed_len])?;
                mount_chunk_frames(
                    &scratch[..uncompressed_len],
                    count,
                    &mut stats,
                    &mut column_decoded_budget,
                )
            })?
        }
    };
    Ok((
        batches,
        ChunkDecodeStats {
            column_decode_cpu_ns: stats.column_decode_cpu_ns,
        },
    ))
}

#[cfg(test)]
mod chunk_tests {

    #[test]
    fn wire_accepts_null_dictionary_slots_and_normalizes_their_indices() {
        use crate::Bitmap;
        use crate::MutableBitmap;

        let mut valid = MutableBitmap::with_capacity(2);
        valid.push(true);
        valid.push(false);
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int32,
                true,
            )])),
            vec![Arc::new(Vector::Dictionary(DictionaryVector {
                indices: vec![0, u32::MAX].into(),
                values: Arc::new(Vector::new_constant(ScalarValue::Int32(7), 1)),
                nulls: Some(valid.freeze()),
            }))],
        )
        .unwrap();
        let round_trip = decode_row_vector_chunk(&encode_row_vector_chunk(&[batch])).unwrap();
        let Vector::Dictionary(dictionary) = round_trip[0].column(0).as_ref() else {
            panic!("expected dictionary")
        };
        assert_eq!(dictionary.indices.as_slice(), &[0, 0]);
        assert_eq!(dictionary.nulls.as_ref().map(Bitmap::count_ones), Some(1));
        assert_eq!(
            round_trip[0].get_row(1),
            vec![ScalarValue::Null(DataType::Int32)]
        );
    }

    #[test]
    fn bounded_chunk_rejection_preserves_previously_accepted_frames() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 4))],
        )
        .unwrap();
        let budget = encode_row_vector_chunk(std::slice::from_ref(&batch)).len() * 5
            + std::mem::size_of::<RowVector>();
        let mut encoder = RowVectorChunkEncoder::default();
        assert!(!encoder.try_push_bounded(&batch, budget - 1).unwrap());
        assert_eq!(encoder.encoded_bytes(), 0);
        assert!(encoder.try_push_bounded(&batch, budget).unwrap());
        assert!(!encoder.try_push_bounded(&batch, budget).unwrap());
        let bytes = encoder.finish_maybe_compressed(true);
        assert!(row_vector_chunk_decode_reservation(&bytes).unwrap() <= budget);
        assert_eq!(decode_row_vector_chunk(&bytes).unwrap().len(), 1);
    }

    #[test]
    fn wire_caps_decoded_length_before_consulting_the_codec() {
        let mut frame = (COMPRESSED_CHUNK_FLAG | 1).to_le_bytes().to_vec();
        frame.extend_from_slice(&((MAX_DECOMPRESSED_CHUNK_BYTES as u32) + 1).to_le_bytes());
        frame.push(0);
        let error = decode_row_vector_chunk(&frame).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
    }

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;

    use super::*;
    use crate::bitmap::Bitmap;
    use crate::vector::DictionaryVector;
    use crate::vector::Vector;

    #[test]
    fn encoded_morsels_share_schema_and_preserve_values_and_encodings() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Int64, true),
            Field::new("d", DataType::Utf8, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let words = [
            ScalarValue::Utf8("短".into()),
            ScalarValue::Utf8("long text with 🦀".into()),
            ScalarValue::Null(DataType::Utf8),
        ];
        let values = Arc::new(Vector::from_scalars(&DataType::Utf8, &words).unwrap());
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Int64(17), 3)),
                Arc::new(Vector::Dictionary(DictionaryVector {
                    indices: vec![0, 1, 2].into(),
                    values: values.clone(),
                    nulls: Some(Bitmap::from_bools(&[true, false, true])),
                })),
                values,
            ],
        )
        .unwrap();
        let selective = batch.take(&[1]);
        let wire = encode_row_vector_chunk(&[batch.clone(), selective.clone()]);
        let decoded = decode_row_vector_chunk(&wire).unwrap();
        assert!(Arc::ptr_eq(&decoded[0].schema, &decoded[1].schema));
        assert!(matches!(
            decoded[0].columns[0].as_ref(),
            Vector::Constant(_)
        ));
        assert!(matches!(
            decoded[0].columns[1].as_ref(),
            Vector::Dictionary(_)
        ));
        assert!(matches!(decoded[1].columns[1].as_ref(), Vector::Flat(_)));
        for (a, b) in decoded.iter().zip([batch, selective]) {
            for row in 0..b.num_rows {
                assert_eq!(a.get_row(row), b.get_row(row));
            }
        }
        for len in 0..wire.len() {
            assert!(decode_row_vector_chunk(&wire[..len]).is_err());
        }
        assert!(
            decode_row_vector_chunk(&encode_row_vector_chunk(&[]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn utf8_boundary_and_dictionary_domain_are_checked() {
        // 1. Corrupt a GooseFrame UTF-8 slice length so it splits a multi-byte character ("é").
        let s_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let s_batch = RowVector::new(
            s_schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("é".into())]).unwrap(),
            )],
        )
        .unwrap();
        let mut s_frame = GooseFrame::encode_batch(&s_batch);
        // Locate the [offset=0u32, len=2u32] slice entry at body_start and corrupt len from 2 -> 1.
        let meta_len = u32::from_le_bytes(s_frame[16..20].try_into().unwrap()) as usize;
        let body_start = 64 + ((meta_len + 63) & !63);
        assert_eq!(
            &s_frame[body_start..body_start + 8],
            &[0, 0, 0, 0, 2, 0, 0, 0]
        );
        s_frame[body_start + 4] = 1;
        let s_err =
            GooseFrame::mount_slab(MutableAlignedSlab::from_slice(&s_frame).freeze()).unwrap_err();
        assert_eq!(s_err.code, goose_ir::ErrorCode::DataCorruption);

        // 2. Corrupt a dictionary index in a chunk wire payload so it points outside value domain.
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::Dictionary(DictionaryVector {
                indices: vec![0, 0].into(),
                values: Arc::new(Vector::new_constant(ScalarValue::Int32(3), 1)),
                nulls: None,
            }))],
        )
        .unwrap();
        let mut wire = encode_row_vector_chunk(&[batch]);
        // Chunk layout: [count:4][frame_len:4][GooseFrame...].
        // Inside GooseFrame body: values (4B, padded to 64B), then indices ([0u32, 0u32] = 8B at
        // end).
        let idx_offset = wire.len() - 8;
        wire[idx_offset] = 1;
        let err = decode_row_vector_chunk(&wire).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        assert!(err.message.contains("Dictionary key"));
    }
    #[test]
    fn covered_chunks_skip_block_compression_but_uncovered_chunks_keep_fallback() {
        let constant_schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, false)]));
        let constant_batch = RowVector::new(
            constant_schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), 64))],
        )
        .unwrap();
        let options = ChunkEncodeOptions {
            allowed_encodings: crate::source::WireColumnEncodingSet::ALL,
            forced_encoding: None,
            block_compress: true,
            skip_chunk_lz4_when_covered: true,
        };
        let mut covered = RowVectorChunkEncoder::with_options(options);
        covered.push(&constant_batch);
        assert_eq!(covered.uncovered_material_columns(), 0);
        assert!(!covered.should_compress_chunk(true));
        let bytes = covered.finish_maybe_compressed(true);
        let header = u32::from_le_bytes(bytes[..4].try_into().unwrap());
        assert_ne!(header & COLUMN_ENCODED_CHUNK_FLAG, 0);
        assert_eq!(header & COMPRESSED_CHUNK_FLAG, 0);
        assert_eq!(
            decode_row_vector_chunk(&bytes).unwrap(),
            vec![constant_batch]
        );

        let flat_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let flat_batch = RowVector::new(
            flat_schema,
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..64).map(|_| ScalarValue::Int64(7)).collect::<Vec<_>>(),
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let mut uncovered = RowVectorChunkEncoder::with_options(options);
        uncovered.push(&flat_batch);
        assert!(uncovered.uncovered_material_columns() > 0);
        assert!(uncovered.should_compress_chunk(true));
        assert!(!uncovered.should_compress_chunk(false));
    }
}
