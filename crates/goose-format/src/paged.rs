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

//! Paged column layout for `.goose` v1 files: 4,096-row pages, extensible `PGI1` binary per-page
//! zone-map directory, adaptive Pareto-3page encoding selection, pure-Rust FSST string pushdown,
//! dictionary-level predicate pruning, and direct vectorized decode into `goose_vector::Vector`.

pub mod alp;
pub(crate) mod bitpack;
pub(crate) mod decode;
mod decode_bytes;
pub(crate) mod encode;
mod encode_bytes;
pub(crate) use self::decode_bytes::decode_plain_bytes_owned_body;
pub(crate) use self::encode_bytes::encode_utf8_plain_body;
pub(crate) mod fastlanes;
mod index;
pub(crate) mod pfor;
mod pruning;
mod snappy;
#[cfg(test)]
mod tests;
mod zstd_dict;

use bytes::Bytes;
use exn::Result;
use goose_ir::DataType;

pub use self::bitpack::V2PageDecompressor;
pub use self::bitpack::V2StripeDecomp;
pub use self::bitpack::bit_width_u64;
pub use self::bitpack::pack_u64_lanes;
pub use self::bitpack::unpack_u64_lanes;
pub use self::decode::PageDecodeScratch;
pub use self::decode::decode_sub_block_raw;
pub use self::decode::decode_v2_page;
pub use self::decode::decode_v2_page_selected;
pub use self::decode::decode_v2_sub_blocks;
pub use self::decode::eval_v2_page_predicates;
pub use self::decode::precompute_dict_pred_mask;
pub use self::decode_bytes::decode_dict_vector;
pub use self::decode_bytes::decode_v2_plain_bytes_owned;
pub use self::encode::write_paged_column;
pub use self::index::PageEntry;
pub use self::index::PageIndex;
pub use self::index::PageMinMax;
pub use self::index::SubBlockEntry;
pub use self::pfor::aggregate_pfor_i64;
pub use self::pfor::decode_pfor_i64_slice;
pub use self::pruning::page_pruned_by_predicates;
pub use self::zstd_dict::write_zstd_dict_utf8_column;
use super::DATA_START;
use super::stripe;
use super::stripe::BlockSpan;
use crate::IoError;
use crate::schema::PhysicalType;

pub const V2_PAGE_ROWS: usize = 4_096;
/// Maximum uncompressed byte target per physical sub-block inside a large variable-width page.
pub const MAX_PAGE_SUB_BLOCK_BYTES: usize = 1 << 20;
const MAX_DICT_CARD: usize = 65_536;
/// Set in the leading entry count of a dictionary sidecar whose entries follow as
/// `[raw_len: u32][Zstd frame]` instead of inline. `MAX_DICT_CARD` leaves the bit free, and readers
/// that predate it reject such a sidecar for exceeding the cardinality limit.
const DICT_ENTRIES_ZSTD: u32 = 1 << 31;
/// Largest raw entry payload a dictionary sidecar is compressed from, and so the largest a reader
/// inflates one to.
const MAX_ZSTD_DICT_ENTRY_BYTES: usize = 64 << 20;
pub const PAGE_INDEX_MAGIC: &[u8; 4] = b"PGI1";
pub const PAGE_INDEX_VERSION: u16 = 1;
const PAGE_INDEX_HEADER_BYTES: usize = 16;
const PAGE_INDEX_FIXED_ENTRY_BYTES: u16 = 26;
const PAGE_INDEX_INCOMPAT_SUB_BLOCKS: u16 = 1 << 0;
const SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS: u16 = PAGE_INDEX_INCOMPAT_SUB_BLOCKS;
const STAT_KIND_MINMAX: u8 = 1;
const STAT_KIND_SUB_BLOCKS: u8 = 2;
const SUB_BLOCK_ENTRY_BYTES: usize = 21;
/// Byte-string min/max bounds longer than `MAX_MINMAX_BYTES` are truncated to a 64-byte prefix
/// and marked with `MINMAX_BYTES_TRUNC_LO` / `MINMAX_BYTES_TRUNC_HI` in the page index.
/// Readers must decline exact/upper-bound pruning whenever truncation bits are set.
const MAX_MINMAX_BYTES: usize = 64;
const MINMAX_BYTES_TRUNC_LO: u8 = 1 << 0;
const MINMAX_BYTES_TRUNC_HI: u8 = 1 << 1;
const MAX_ZSTD_WINDOW_LOG: u32 = 22;

#[derive(Clone, Debug)]
pub struct PagedColumnMeta {
    pub data_offset: u64,
    pub data_len: u64,
    pub page_index: BlockSpan,
    pub dict: Option<BlockSpan>,
    pub fsst: Option<BlockSpan>,
    pub zstd_dict: Option<BlockSpan>,
    pub page_count: u32,
    pub physical_type: PhysicalType,
    /// Optional page-level dictionary inverted bitmap (see `skip_index`), held only between
    /// encoding the chunk and writing it immediately after the chunk's `page_index`. Read metadata
    /// never carries the bytes; `ColumnChunkMeta::page_dict_mask` locates them instead.
    pub page_dict_masks: Option<Bytes>,
    /// Optional stripe Bloom filter over the chunk's non-null values (see `skip_index`).
    pub bloom_filter: Option<Bytes>,
}

impl PagedColumnMeta {
    #[inline]
    pub fn is_narrow_decimal(&self, dt: &DataType) -> bool {
        matches!(dt, DataType::Decimal(..)) && self.physical_type == PhysicalType::Int64
    }
    pub fn validate(&self, end: u64) -> Result<(), IoError> {
        if self.page_count == 0
            || self.data_offset < DATA_START
            || self
                .data_offset
                .checked_add(self.data_len)
                .is_none_or(|e| e > end)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose v2 paged column bounds"
            ));
        }
        let check_span = |span: &BlockSpan, label: &str| -> Result<(), IoError> {
            if span.offset < DATA_START
                || span.compressed_len == 0
                || span.uncompressed_len == 0
                || span
                    .offset
                    .checked_add(u64::from(span.compressed_len))
                    .is_none_or(|e| e > end)
            {
                exn::bail!(IoError::data_corruption(format!(
                    "Invalid Goose v2 {label} span"
                )));
            }
            Ok(())
        };
        check_span(&self.page_index, "page index")?;
        if let Some(span) = &self.dict {
            check_span(span, "dictionary")?;
        }
        if let Some(span) = &self.fsst {
            check_span(span, "fsst table")?;
        }
        if let Some(span) = &self.zstd_dict {
            check_span(span, "zstd dict")?;
        }
        Ok(())
    }

    pub fn storage_bytes(&self) -> u64 {
        let mut total = self
            .data_len
            .saturating_add(u64::from(self.page_index.compressed_len));
        if let Some(s) = &self.dict {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = &self.fsst {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = &self.zstd_dict {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        total
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PageEncoding {
    Constant = 0,
    Plain = 1,
    ForBitPack = 2,
    DeltaBitPack = 3,
    Rle = 4,
    DictBitPack = 5,
    Fsst = 6,
    Frame = 7,
    SubBlocks = 8,
    ByteStreamSplit = 9,
    /// Patched frame-of-reference over 1,024-lane transposed bit-packing (see `pfor`).
    PforFastLanes1024 = 10,
    /// Adaptive lossless decimal-scaled floating-point codec (`f32`/`f64`; see `alp`).
    AlpFloat = 11,
}

impl PageEncoding {
    fn from_u8(v: u8) -> Result<Self, IoError> {
        Ok(match v {
            0 => Self::Constant,
            1 => Self::Plain,
            2 => Self::ForBitPack,
            3 => Self::DeltaBitPack,
            4 => Self::Rle,
            5 => Self::DictBitPack,
            6 => Self::Fsst,
            7 => Self::Frame,
            8 => Self::SubBlocks,
            9 => Self::ByteStreamSplit,
            10 => Self::PforFastLanes1024,
            11 => Self::AlpFloat,
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unknown Goose v2 page encoding {v}"
            ))),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PageCodec {
    None = 0,
    Lz4 = 1,
    Zstd = 2,
    ZstdDict = 3,
    Snappy = 4,
}

impl PageCodec {
    fn from_u8(v: u8) -> Result<Self, IoError> {
        Ok(match v {
            0 => Self::None,
            1 => Self::Lz4,
            2 => Self::Zstd,
            3 => Self::ZstdDict,
            4 => Self::Snappy,
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unknown Goose v2 page codec {v}"
            ))),
        })
    }
}
