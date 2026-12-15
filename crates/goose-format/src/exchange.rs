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

//! Exchange wire column codec facade.
//!
//! The exchange wire format reuses the storage integer page bodies without the page null header.
//! This module owns type conversion, candidate selection, and decode validation for the exchange
//! encodings so `goose-io` can implement `goose_vector::WireColumnCodec` without duplicating
//! storage logic. String columns use an LZ4-compressed plain byte body.

use std::borrow::Cow;

use exn::Result;
use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::StringView;
use goose_vector::Vector;
use goose_vector::VectorError;
use goose_vector::WireColumnEncoding;
use goose_vector::WireColumnEncodingSet;

use crate::IoError;
use crate::catalog::EncoderProfile;
use crate::paged::PageEncoding;
use crate::paged::V2_PAGE_ROWS;
use crate::paged::decode;
use crate::paged::decode_plain_bytes_owned_body;
use crate::paged::encode;
use crate::paged::encode::IntLikeKind;
use crate::paged::encode_utf8_plain_body;
use crate::paged::fastlanes::FL_BLOCK;
use crate::paged::pfor;
use crate::schema::micros_to_nanos;

/// Columns smaller than this are left flat: codec selection and headers do not pay off.
pub const MIN_EXCHANGE_ENCODING_ROWS: usize = 64;
/// Upper bound on decompressed LZ4 column bodies; matches the frame logical limit.
pub const MAX_EXCHANGE_LZ4_UNCOMPRESSED_BYTES: usize = 512 << 20;

enum ExchangeValues<'a> {
    Signed { values: Cow<'a, [i64]> },
    UInt64(&'a [u64]),
}

struct ExchangeColumn<'a> {
    values: ExchangeValues<'a>,
    nulls: Option<&'a Bitmap>,
    row_bytes: usize,
}

impl<'a> ExchangeColumn<'a> {
    /// Converts a flat column into the canonical `i64`/`u64` domain used by the storage bodies.
    /// Returns `Ok(None)` when the type is not eligible. Returns `Err` when the type is eligible
    /// but the column cannot be represented losslessly (timestamp overflow).
    fn from_flat(flat: &'a FlatVector) -> Result<Option<Self>, VectorError> {
        let nulls = flat.nulls();
        let valid = |row: usize| nulls.is_none_or(|b| b.is_set(row));
        let column = match flat {
            FlatVector::Int8 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Owned(values.as_slice().iter().map(|&v| i64::from(v)).collect()),
                },
                nulls,
                row_bytes: 1,
            },
            FlatVector::Int16 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Owned(values.as_slice().iter().map(|&v| i64::from(v)).collect()),
                },
                nulls,
                row_bytes: 2,
            },
            FlatVector::Int32 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Owned(values.as_slice().iter().map(|&v| i64::from(v)).collect()),
                },
                nulls,
                row_bytes: 4,
            },
            FlatVector::Date32 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Owned(values.as_slice().iter().map(|&v| i64::from(v)).collect()),
                },
                nulls,
                row_bytes: 4,
            },
            FlatVector::Int64 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Borrowed(values.as_slice()),
                },
                nulls,
                row_bytes: 8,
            },
            FlatVector::UInt8 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Owned(values.as_slice().iter().map(|&v| i64::from(v)).collect()),
                },
                nulls,
                row_bytes: 1,
            },
            FlatVector::UInt16 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Owned(values.as_slice().iter().map(|&v| i64::from(v)).collect()),
                },
                nulls,
                row_bytes: 2,
            },
            FlatVector::UInt32 { values, .. } => Self {
                values: ExchangeValues::Signed {
                    values: Cow::Owned(values.as_slice().iter().map(|&v| i64::from(v)).collect()),
                },
                nulls,
                row_bytes: 4,
            },
            FlatVector::TimestampMicros { values, .. } => {
                let mut nanos = Vec::with_capacity(values.len());
                for (row, &micros) in values.as_slice().iter().enumerate() {
                    if valid(row) {
                        match micros_to_nanos(micros) {
                            Ok(v) => nanos.push(v),
                            Err(_) => {
                                return Err(VectorError::overflow(
                                    "TimestampMicros column exceeds nanosecond range",
                                )
                                .into());
                            }
                        }
                    } else {
                        nanos.push(0);
                    }
                }
                Self {
                    values: ExchangeValues::Signed {
                        values: Cow::Owned(nanos),
                    },
                    nulls,
                    row_bytes: 8,
                }
            }
            FlatVector::Decimal128 { values, .. } => {
                let slice = values.as_slice();
                let mut narrowed = Vec::with_capacity(slice.len());
                for (row, &value) in slice.iter().enumerate() {
                    if !valid(row) {
                        narrowed.push(0);
                        continue;
                    }
                    let Ok(value) = i64::try_from(value) else {
                        return Ok(None);
                    };
                    narrowed.push(value);
                }
                Self {
                    values: ExchangeValues::Signed {
                        values: Cow::Owned(narrowed),
                    },
                    nulls,
                    row_bytes: 16,
                }
            }
            FlatVector::UInt64 { values, .. } => Self {
                values: ExchangeValues::UInt64(values.as_slice()),
                nulls,
                row_bytes: 8,
            },
            _ => return Ok(None),
        };
        Ok(Some(column))
    }

    fn supports(&self, encoding: WireColumnEncoding) -> bool {
        match &self.values {
            ExchangeValues::Signed { .. } => true,
            ExchangeValues::UInt64(_) => encoding == WireColumnEncoding::ForBitPack,
        }
    }

    fn encode_sample(
        &self,
        encoding: PageEncoding,
        start: usize,
        len: usize,
        out: &mut Vec<u8>,
    ) -> std::result::Result<(), VectorError> {
        match &self.values {
            ExchangeValues::Signed { values } => {
                let slice = &values[start..start + len];
                match encoding {
                    PageEncoding::ForBitPack => {
                        encode::encode_i64_for_body(slice, self.nulls, start, out)
                    }
                    PageEncoding::DeltaBitPack => {
                        encode::encode_i64_delta_body(slice, self.nulls, start, out)
                    }
                    PageEncoding::PforFastLanes1024 => {
                        pfor::encode_pfor_body(slice, self.nulls, start, out)
                    }
                    _ => {
                        return Err(VectorError::data_corruption(
                            "Unsupported exchange integer encoding",
                        ));
                    }
                }
            }
            ExchangeValues::UInt64(values) => {
                if encoding != PageEncoding::ForBitPack {
                    return Err(VectorError::data_corruption(
                        "Unsupported exchange UInt64 encoding",
                    ));
                }
                encode::encode_u64_for_body(&values[start..start + len], self.nulls, start, out);
            }
        }
        Ok(())
    }
}

fn page_encoding(encoding: WireColumnEncoding) -> PageEncoding {
    match encoding {
        WireColumnEncoding::ForBitPack => PageEncoding::ForBitPack,
        WireColumnEncoding::DeltaBitPack => PageEncoding::DeltaBitPack,
        WireColumnEncoding::PforFastLanes1024 => PageEncoding::PforFastLanes1024,
        WireColumnEncoding::Lz4 => PageEncoding::Plain,
    }
}

fn wire_encoding(encoding: PageEncoding) -> Option<WireColumnEncoding> {
    match encoding {
        PageEncoding::ForBitPack => Some(WireColumnEncoding::ForBitPack),
        PageEncoding::DeltaBitPack => Some(WireColumnEncoding::DeltaBitPack),
        PageEncoding::PforFastLanes1024 => Some(WireColumnEncoding::PforFastLanes1024),
        _ => None,
    }
}

/// Selects an allowed exchange encoding for `column`, or `None` to keep the flat representation.
pub fn choose_encoding(
    data_type: &DataType,
    column: &FlatVector,
    allowed: WireColumnEncodingSet,
) -> Option<WireColumnEncoding> {
    if column.data_type() != *data_type || allowed.is_empty() {
        return None;
    }
    let rows = column.len();
    if rows < MIN_EXCHANGE_ENCODING_ROWS {
        return None;
    }
    if matches!(data_type, DataType::Utf8 | DataType::Binary) {
        let flat_bytes = matches!(column, FlatVector::Utf8 { .. } | FlatVector::Binary { .. });
        return (flat_bytes && allowed.contains(WireColumnEncoding::Lz4))
            .then_some(WireColumnEncoding::Lz4);
    }
    let col = ExchangeColumn::from_flat(column).ok().flatten()?;
    let sample_ranges = encode::sample_page_ranges(rows, V2_PAGE_ROWS);
    let pfor_allowed = rows.min(V2_PAGE_ROWS) >= FL_BLOCK;
    let signed = matches!(col.values, ExchangeValues::Signed { .. });
    let mut candidates = Vec::new();
    if allowed.contains(WireColumnEncoding::ForBitPack) {
        candidates.push(PageEncoding::ForBitPack);
    }
    if pfor_allowed && signed && allowed.contains(WireColumnEncoding::PforFastLanes1024) {
        candidates.push(PageEncoding::PforFastLanes1024);
    }
    if signed && allowed.contains(WireColumnEncoding::DeltaBitPack) {
        candidates.push(PageEncoding::DeltaBitPack);
    }
    if candidates.is_empty() {
        return None;
    }
    let mut scratch = Vec::new();
    let (best, best_total) = encode::choose_int_candidate(
        &candidates,
        EncoderProfile::Balanced,
        &sample_ranges,
        0,
        |enc, st, ln| {
            scratch.clear();
            col.encode_sample(enc, st, ln, &mut scratch)
                .map_err(|e| exn::Exn::new(IoError::new(e.code, e.message)))?;
            Ok(scratch.len())
        },
    )
    .ok()?;
    let sampled_rows: u64 = sample_ranges.iter().map(|&(_, ln)| ln as u64).sum();
    let sampled_flat = sampled_rows.saturating_mul(col.row_bytes as u64);
    if best_total.saturating_mul(8) <= sampled_flat.saturating_mul(7) {
        wire_encoding(best)
    } else {
        None
    }
}

fn encode_lz4_body(
    data_type: &DataType,
    column: &FlatVector,
    out: &mut Vec<u8>,
) -> Result<(), VectorError> {
    let rows = column.len();
    let mut plain = Vec::new();
    match (data_type, column) {
        (
            DataType::Utf8,
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
            },
        ) => {
            encode_utf8_plain_body(
                rows,
                |i| {
                    nulls
                        .as_ref()
                        .is_none_or(|b| b.is_set(i))
                        .then(|| views.as_slice()[i].as_bytes(buffers))
                },
                &mut plain,
            );
        }
        (
            DataType::Binary,
            FlatVector::Binary {
                views,
                buffers,
                nulls,
            },
        ) => {
            encode_utf8_plain_body(
                rows,
                |i| {
                    nulls
                        .as_ref()
                        .is_none_or(|b| b.is_set(i))
                        .then(|| views.as_slice()[i].0.as_bytes(buffers))
                },
                &mut plain,
            );
        }
        _ => {
            exn::bail!(VectorError::type_mismatch(
                "LZ4 column encoding only supports Utf8 and Binary columns"
            ));
        }
    }
    let uncompressed_len = u32::try_from(plain.len())
        .map_err(|_| VectorError::overflow("LZ4 column body exceeds u32::MAX"))?;
    let compressed = lz4_flex::block::compress(&plain);
    out.extend_from_slice(&uncompressed_len.to_le_bytes());
    out.extend_from_slice(&compressed);
    Ok(())
}

fn parse_lz4_body(body: &[u8]) -> Result<(usize, &[u8]), VectorError> {
    let Some((header, compressed)) = body.split_first_chunk::<4>() else {
        exn::bail!(VectorError::data_corruption(
            "Truncated LZ4 column body header"
        ));
    };
    let uncompressed_len = u32::from_le_bytes(*header) as usize;
    if uncompressed_len > MAX_EXCHANGE_LZ4_UNCOMPRESSED_BYTES {
        exn::bail!(VectorError::data_corruption(format!(
            "LZ4 column uncompressed length {uncompressed_len} exceeds {MAX_EXCHANGE_LZ4_UNCOMPRESSED_BYTES} bytes"
        )));
    }
    if compressed.is_empty() && uncompressed_len != 0 {
        exn::bail!(VectorError::data_corruption(
            "Truncated LZ4 column body payload"
        ));
    }
    Ok((uncompressed_len, compressed))
}

/// Writes the exchange encoding body for `column` into `out` (without a null header).
pub fn encode_column(
    encoding: WireColumnEncoding,
    data_type: &DataType,
    column: &FlatVector,
    out: &mut Vec<u8>,
) -> Result<(), VectorError> {
    if column.data_type() != *data_type {
        exn::bail!(VectorError::type_mismatch(
            "Exchange column type does not match schema"
        ));
    }
    if encoding == WireColumnEncoding::Lz4 {
        return encode_lz4_body(data_type, column, out);
    }
    let rows = column.len();
    let col = match ExchangeColumn::from_flat(column) {
        Ok(Some(column)) => column,
        Ok(None) => {
            exn::bail!(VectorError::type_mismatch(
                "Column type does not support exchange integer encoding"
            ));
        }
        Err(error) => return Err(error),
    };
    if !col.supports(encoding) {
        exn::bail!(VectorError::type_mismatch(
            "Encoding does not support this column type"
        ));
    }
    col.encode_sample(page_encoding(encoding), 0, rows, out)
        .map_err(Into::into)
}

/// Upper bound on decoded memory for one exchange column body. For variable-width LZ4 columns
/// this inspects the trusted size header and accounts for decompressed payload, views and decode
/// scratch; integer encodings keep the fixed-width formula used by the chunk hint.
pub fn decoded_column_bytes(
    encoding: WireColumnEncoding,
    data_type: &DataType,
    body: &[u8],
    num_rows: usize,
    nulls: Option<&Bitmap>,
) -> Result<usize, VectorError> {
    let null_bytes = if nulls.is_some() {
        num_rows.div_ceil(64).saturating_mul(8)
    } else {
        0
    };
    if encoding == WireColumnEncoding::Lz4 {
        if !matches!(data_type, DataType::Utf8 | DataType::Binary) {
            exn::bail!(VectorError::type_mismatch(
                "LZ4 column decoding only supports Utf8 and Binary columns"
            ));
        }
        let (uncompressed_len, _) = parse_lz4_body(body)?;
        return Ok(uncompressed_len
            .saturating_add(num_rows.saturating_mul(std::mem::size_of::<StringView>()))
            .saturating_add(null_bytes)
            .saturating_add(num_rows.saturating_mul(16)));
    }
    Ok(data_type
        .nominal_byte_width()
        .saturating_mul(num_rows)
        .saturating_add(null_bytes)
        .saturating_add(num_rows.saturating_mul(16)))
}

/// Decodes an exchange encoding body into a typed vector with the supplied null bitmap.
pub fn decode_column(
    encoding: WireColumnEncoding,
    data_type: &DataType,
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
) -> Result<Vector, VectorError> {
    if encoding == WireColumnEncoding::Lz4 {
        let is_utf8 = match data_type {
            DataType::Utf8 => true,
            DataType::Binary => false,
            _ => {
                exn::bail!(VectorError::data_corruption(
                    "LZ4 column encoding on non-bytes type"
                ));
            }
        };
        let (uncompressed_len, compressed) = parse_lz4_body(body)?;
        let mut raw = vec![0u8; uncompressed_len];
        let written = if uncompressed_len == 0 {
            0
        } else {
            lz4_flex::block::decompress_into(compressed, &mut raw).map_err(|e| {
                VectorError::data_corruption(format!("LZ4 column decompression failed: {e}"))
            })?
        };
        if written != uncompressed_len {
            exn::bail!(VectorError::data_corruption(format!(
                "LZ4 column decompressed {written} bytes, expected {uncompressed_len}"
            )));
        }
        return decode_plain_bytes_owned_body(raw, num_rows, nulls, is_utf8)
            .map_err(|e| VectorError::new(e.code, e.message.clone()).into());
    }
    let page = page_encoding(encoding);
    let decoded = match data_type {
        DataType::UInt64 => decode::decode_exchange_u64_body(page, body, num_rows, nulls),
        DataType::Decimal(p, s) => decode::decode_exchange_i64_body(
            page,
            body,
            num_rows,
            IntLikeKind::NarrowDecimal(*p, *s),
            nulls,
        ),
        dt => match IntLikeKind::from_data_type(dt) {
            Some(kind) => decode::decode_exchange_i64_body(page, body, num_rows, kind, nulls),
            None => {
                exn::bail!(VectorError::data_corruption(
                    "Encoded column type does not support exchange integer encoding"
                ));
            }
        },
    };
    decoded.map_err(|e| VectorError::new(e.code, e.message.clone()).into())
}

#[cfg(test)]
mod tests {
    use goose_ir::ScalarValue;
    use goose_vector::Vector;

    use super::*;

    fn flat_of(dt: &DataType, values: Vec<ScalarValue>) -> FlatVector {
        Vector::from_scalars(dt, &values)
            .unwrap()
            .try_to_flat()
            .unwrap()
    }

    fn assert_same(flat: &FlatVector, decoded: &Vector) {
        let decoded = decoded.try_to_flat().unwrap();
        assert_eq!(flat.len(), decoded.len());
        for row in 0..flat.len() {
            assert_eq!(flat.get_scalar(row), decoded.get_scalar(row), "row {row}");
        }
    }

    fn sample_values(dt: &DataType, rows: usize) -> Vec<ScalarValue> {
        let mut out = Vec::with_capacity(rows);
        for i in 0..rows {
            if i % 17 == 5 {
                out.push(ScalarValue::Null(dt.clone()));
                continue;
            }
            let v = (i % 7) as i64;
            out.push(match dt {
                DataType::Int8 => ScalarValue::Int8(v as i8),
                DataType::Int16 => ScalarValue::Int16(v as i16),
                DataType::Int32 => ScalarValue::Int32(v as i32),
                DataType::Int64 => ScalarValue::Int64(v),
                DataType::UInt8 => ScalarValue::UInt8(v as u8),
                DataType::UInt16 => ScalarValue::UInt16(v as u16),
                DataType::UInt32 => ScalarValue::UInt32(v as u32),
                DataType::UInt64 => ScalarValue::UInt64(v as u64),
                DataType::Date32 => ScalarValue::Date32(v as i32),
                DataType::TimestampMicros => ScalarValue::TimestampMicros(v * 1_000),
                DataType::Decimal(p, s) => ScalarValue::Decimal128(i128::from(v), *p, *s),
                _ => unreachable!(),
            });
        }
        out
    }

    #[test]
    fn round_trips_every_eligible_type_and_encoding() {
        let types = vec![
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Date32,
            DataType::TimestampMicros,
            DataType::Decimal(15, 2),
        ];
        for dt in types {
            let flat = flat_of(&dt, sample_values(&dt, 4096));
            assert!(
                choose_encoding(&dt, &flat, WireColumnEncodingSet::ALL).is_some(),
                "{dt:?}"
            );
            let encodings: &[WireColumnEncoding] = if dt == DataType::UInt64 {
                &[WireColumnEncoding::ForBitPack]
            } else {
                &[
                    WireColumnEncoding::ForBitPack,
                    WireColumnEncoding::DeltaBitPack,
                    WireColumnEncoding::PforFastLanes1024,
                ]
            };
            for &encoding in encodings {
                let mut body = Vec::new();
                encode_column(encoding, &dt, &flat, &mut body).unwrap();
                let nulls = flat.nulls().cloned();
                let decoded = decode_column(encoding, &dt, &body, flat.len(), nulls).unwrap();
                assert_same(&flat, &decoded);
            }
        }
    }

    #[test]
    fn selects_delta_for_sequential_and_round_trips() {
        let dt = DataType::Int64;
        let values: Vec<_> = (0..4096i64).map(ScalarValue::Int64).collect();
        let flat = flat_of(&dt, values);
        let encoding = choose_encoding(&dt, &flat, WireColumnEncodingSet::ALL).unwrap();
        let mut body = Vec::new();
        encode_column(encoding, &dt, &flat, &mut body).unwrap();
        let decoded =
            decode_column(encoding, &dt, &body, flat.len(), flat.nulls().cloned()).unwrap();
        assert_same(&flat, &decoded);
    }

    #[test]
    fn skips_overflowing_timestamps_and_wide_decimals() {
        let dt = DataType::TimestampMicros;
        let flat = flat_of(
            &dt,
            vec![
                ScalarValue::TimestampMicros(i64::MAX),
                ScalarValue::TimestampMicros(1),
            ],
        );
        assert!(ExchangeColumn::from_flat(&flat).is_err());
        assert!(choose_encoding(&dt, &flat, WireColumnEncodingSet::ALL_INTEGER).is_none());
        let mut body = Vec::new();
        assert!(encode_column(WireColumnEncoding::ForBitPack, &dt, &flat, &mut body).is_err());

        let dt = DataType::Decimal(38, 2);
        let flat = flat_of(&dt, vec![ScalarValue::Decimal128(i128::MAX, 38, 2)]);
        assert!(choose_encoding(&dt, &flat, WireColumnEncodingSet::ALL_INTEGER).is_none());
        assert!(encode_column(WireColumnEncoding::ForBitPack, &dt, &flat, &mut body).is_err());
    }

    #[test]
    fn rejects_malformed_bodies() {
        let dt = DataType::Int64;
        let flat = flat_of(&dt, sample_values(&dt, 4096));
        for encoding in [
            WireColumnEncoding::ForBitPack,
            WireColumnEncoding::DeltaBitPack,
            WireColumnEncoding::PforFastLanes1024,
        ] {
            let mut body = Vec::new();
            encode_column(encoding, &dt, &flat, &mut body).unwrap();
            for cut in [0, 1, 8, 9, body.len() / 2, body.len().saturating_sub(1)] {
                if cut < body.len() {
                    let err = decode_column(encoding, &dt, &body[..cut], flat.len(), None);
                    assert!(err.is_err(), "{encoding:?} cut {cut}");
                }
            }
            let mut bad_bw = body.clone();
            if encoding == WireColumnEncoding::ForBitPack {
                bad_bw[8] = 65;
                assert!(decode_column(encoding, &dt, &bad_bw, flat.len(), None).is_err());
            }
        }
    }
    fn round_trip_forced(dt: &DataType, values: Vec<ScalarValue>) {
        let flat = flat_of(dt, values);
        let encodings: &[WireColumnEncoding] = if *dt == DataType::UInt64 {
            &[WireColumnEncoding::ForBitPack]
        } else {
            &[
                WireColumnEncoding::ForBitPack,
                WireColumnEncoding::DeltaBitPack,
                WireColumnEncoding::PforFastLanes1024,
            ]
        };
        for &encoding in encodings {
            let mut body = Vec::new();
            encode_column(encoding, dt, &flat, &mut body).unwrap();
            let decoded =
                decode_column(encoding, dt, &body, flat.len(), flat.nulls().cloned()).unwrap();
            assert_same(&flat, &decoded);
        }
    }

    #[test]
    fn round_trips_boundaries_nulls_and_small_batches() {
        let mut int64 = Vec::new();
        for i in 0..256 {
            int64.push(if i % 13 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else if i == 1 {
                ScalarValue::Int64(i64::MIN)
            } else if i == 2 {
                ScalarValue::Int64(i64::MAX)
            } else {
                ScalarValue::Int64(i as i64 - 128)
            });
        }
        round_trip_forced(&DataType::Int64, int64);
        round_trip_forced(
            &DataType::Int8,
            vec![
                ScalarValue::Int8(i8::MIN),
                ScalarValue::Null(DataType::Int8),
                ScalarValue::Int8(i8::MAX),
                ScalarValue::Int8(0),
            ],
        );
        round_trip_forced(
            &DataType::UInt64,
            vec![
                ScalarValue::UInt64(0),
                ScalarValue::Null(DataType::UInt64),
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::UInt64(u64::MAX - 1),
            ],
        );
        round_trip_forced(
            &DataType::Date32,
            vec![
                ScalarValue::Date32(i32::MIN),
                ScalarValue::Date32(0),
                ScalarValue::Date32(i32::MAX),
            ],
        );
        let max_micros = i64::MAX / 1_000;
        round_trip_forced(
            &DataType::TimestampMicros,
            vec![
                ScalarValue::TimestampMicros(-max_micros),
                ScalarValue::TimestampMicros(max_micros),
            ],
        );
        round_trip_forced(
            &DataType::Decimal(38, 0),
            vec![
                ScalarValue::Decimal128(i128::from(i64::MIN), 38, 0),
                ScalarValue::Decimal128(i128::from(i64::MAX), 38, 0),
            ],
        );

        let all_null = flat_of(
            &DataType::Int64,
            vec![ScalarValue::Null(DataType::Int64); 128],
        );
        assert!(choose_encoding(&DataType::Int64, &all_null, WireColumnEncodingSet::ALL).is_some());
        let short = flat_of(&DataType::Int64, vec![ScalarValue::Int64(1); 63]);
        assert!(choose_encoding(&DataType::Int64, &short, WireColumnEncodingSet::ALL).is_none());
        let strings = flat_of(&DataType::Utf8, vec![ScalarValue::Utf8("x".into()); 128]);
        assert!(
            choose_encoding(
                &DataType::Utf8,
                &strings,
                WireColumnEncodingSet::ALL_INTEGER
            )
            .is_none()
        );
        assert_eq!(
            choose_encoding(&DataType::Utf8, &strings, WireColumnEncodingSet::ALL),
            Some(WireColumnEncoding::Lz4)
        );
        let mut body = Vec::new();
        assert!(
            encode_column(
                WireColumnEncoding::ForBitPack,
                &DataType::Utf8,
                &strings,
                &mut body
            )
            .is_err()
        );
        encode_column(
            WireColumnEncoding::Lz4,
            &DataType::Utf8,
            &strings,
            &mut body,
        )
        .unwrap();
        let decoded = decode_column(
            WireColumnEncoding::Lz4,
            &DataType::Utf8,
            &body,
            strings.len(),
            None,
        )
        .unwrap();
        assert_same(&strings, &decoded);
        let mut bad_body = Vec::new();
        encode_column(
            WireColumnEncoding::ForBitPack,
            &DataType::Int64,
            &all_null,
            &mut bad_body,
        )
        .unwrap();
        assert_eq!(
            decode_column(
                WireColumnEncoding::ForBitPack,
                &DataType::Utf8,
                &bad_body,
                all_null.len(),
                None,
            )
            .unwrap_err()
            .code,
            goose_ir::ErrorCode::DataCorruption
        );
    }
    #[test]
    fn round_trips_lz4_strings_and_binary_with_nulls() {
        let long = "prefix-".repeat(20);
        let mut utf8_values = Vec::new();
        for i in 0..1024 {
            if i % 23 == 0 {
                utf8_values.push(ScalarValue::Null(DataType::Utf8));
            } else if i % 5 == 0 {
                utf8_values.push(ScalarValue::Utf8(format!("{long}-{i}")));
            } else if i % 7 == 0 {
                utf8_values.push(ScalarValue::Utf8("héllo-世界".into()));
            } else {
                utf8_values.push(ScalarValue::Utf8(format!("v{}", i % 4)));
            }
        }
        let utf8 = flat_of(&DataType::Utf8, utf8_values);
        let mut body = Vec::new();
        encode_column(WireColumnEncoding::Lz4, &DataType::Utf8, &utf8, &mut body).unwrap();
        let budget = decoded_column_bytes(
            WireColumnEncoding::Lz4,
            &DataType::Utf8,
            &body,
            utf8.len(),
            utf8.nulls(),
        )
        .unwrap();
        assert!(budget >= body.len());
        let decoded = decode_column(
            WireColumnEncoding::Lz4,
            &DataType::Utf8,
            &body,
            utf8.len(),
            utf8.nulls().cloned(),
        )
        .unwrap();
        assert_same(&utf8, &decoded);

        let binary_values = (0..512)
            .map(|i| {
                if i % 17 == 0 {
                    ScalarValue::Null(DataType::Binary)
                } else {
                    ScalarValue::Binary(vec![i as u8; if i % 3 == 0 { 0 } else { i % 40 }])
                }
            })
            .collect();
        let binary = flat_of(&DataType::Binary, binary_values);
        let mut body = Vec::new();
        encode_column(
            WireColumnEncoding::Lz4,
            &DataType::Binary,
            &binary,
            &mut body,
        )
        .unwrap();
        let decoded = decode_column(
            WireColumnEncoding::Lz4,
            &DataType::Binary,
            &body,
            binary.len(),
            binary.nulls().cloned(),
        )
        .unwrap();
        assert_same(&binary, &decoded);
    }

    #[test]
    fn rejects_malformed_lz4_bodies_and_bad_utf8() {
        let dt = DataType::Utf8;
        let flat = flat_of(
            &dt,
            (0..256)
                .map(|i| ScalarValue::Utf8(format!("value-{i}")))
                .collect(),
        );
        let mut body = Vec::new();
        encode_column(WireColumnEncoding::Lz4, &dt, &flat, &mut body).unwrap();
        for cut in [0, 1, 4, body.len() / 2, body.len().saturating_sub(1)] {
            if cut < body.len() {
                assert!(
                    decode_column(WireColumnEncoding::Lz4, &dt, &body[..cut], flat.len(), None)
                        .is_err()
                );
            }
        }
        let mut oversized = body.clone();
        oversized[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            decode_column(WireColumnEncoding::Lz4, &dt, &oversized, flat.len(), None)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::DataCorruption
        );
        // A valid LZ4 block whose decompressed plain body contains invalid UTF-8.
        let invalid_plain = {
            let mut plain = Vec::new();
            encode_utf8_plain_body(2, |_| Some(b"\xff\xfe"), &mut plain);
            plain
        };
        let mut bad = Vec::new();
        bad.extend_from_slice(&(invalid_plain.len() as u32).to_le_bytes());
        bad.extend_from_slice(&lz4_flex::block::compress(&invalid_plain));
        assert_eq!(
            decode_column(WireColumnEncoding::Lz4, &dt, &bad, 2, None)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::DataCorruption
        );
    }
}
