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

//! Distributed wire decoding: RPC messages, row vector chunks, and plan, expression, schema,
//! scalar, type, sink, partitioning, and profile codecs.
//!
//! The first input byte selects the decoder and the remaining bytes are its payload. Every value
//! that decodes must re-encode to bytes that decode again and re-encode identically.

use std::sync::OnceLock;

use goose_dataframe::SessionContext;
use goose_exec::DistributedError;
use goose_exec::distributed::protocol::BufReader;
use goose_exec::distributed::protocol::BufWriter;
use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::protocol::decode_datatype;
use goose_exec::distributed::protocol::decode_expr;
use goose_exec::distributed::protocol::decode_partitioning;
use goose_exec::distributed::protocol::decode_physical_plan;
use goose_exec::distributed::protocol::decode_profile_node;
use goose_exec::distributed::protocol::decode_scalar;
use goose_exec::distributed::protocol::decode_schema;
use goose_exec::distributed::protocol::decode_sink_spec;
use goose_exec::distributed::protocol::encode_datatype;
use goose_exec::distributed::protocol::encode_expr;
use goose_exec::distributed::protocol::encode_partitioning;
use goose_exec::distributed::protocol::encode_physical_plan;
use goose_exec::distributed::protocol::encode_profile_node;
use goose_exec::distributed::protocol::encode_scalar;
use goose_exec::distributed::protocol::encode_schema;
use goose_exec::distributed::protocol::encode_sink_spec;
use goose_io::ensure_wire_codecs;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::col_typed;
use goose_ir::lit;
use goose_vector::ChunkEncodeOptions;
use goose_vector::WireColumnEncoding;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk_compressed;
use goose_vector::encode_row_vector_chunk_with_options;

use super::goose_file::seed_batch;

const MESSAGE: u8 = 0;
const CHUNK: u8 = 1;
const PLAN: u8 = 2;
const EXPR: u8 = 3;
const SCHEMA: u8 = 4;
const SCALAR: u8 = 5;
const DATATYPE: u8 = 6;
const SINK: u8 = 7;
const PARTITIONING: u8 = 8;
const PROFILE: u8 = 9;
const DECODERS: u8 = 10;
/// Rows in the seed chunk; enough for dictionary and run encodings.
const WIRE_SEED_ROWS: usize = 300;

type Decoded<T> = exn::Result<T, DistributedError>;

/// Decodes `data[1..]` with the decoder selected by `data[0]`.
pub fn fuzz_once(data: &[u8]) {
    let Some((&selector, payload)) = data.split_first() else {
        return;
    };
    ensure_wire_codecs();
    match selector % DECODERS {
        MESSAGE => {
            if let Ok(message) = WireMessage::decode(payload) {
                let encoded = message.encode();
                let again = WireMessage::decode(&encoded)
                    .unwrap_or_else(|err| panic!("re-encoded {message:?} does not decode: {err}"));
                assert_eq!(again.encode(), encoded, "unstable encoding of {message:?}");
            }
        }
        CHUNK => {
            if let Ok(batches) = decode_row_vector_chunk(payload) {
                for batch in &batches {
                    for row in batch.active_indices().take(8) {
                        let _ = batch.get_row(row);
                    }
                }
                let encoded = encode_row_vector_chunk(&batches);
                let again = decode_row_vector_chunk(&encoded)
                    .unwrap_or_else(|err| panic!("re-encoded chunk does not decode: {err}"));
                assert_eq!(encode_row_vector_chunk(&again), encoded);
            }
        }
        PLAN => round_trip(payload, decode_physical_plan, encode_physical_plan),
        EXPR => round_trip(payload, decode_expr, encode_expr),
        SCHEMA => round_trip(payload, decode_schema, encode_schema),
        SCALAR => round_trip(payload, decode_scalar, encode_scalar),
        DATATYPE => round_trip(payload, decode_datatype, encode_datatype),
        SINK => round_trip(payload, decode_sink_spec, encode_sink_spec),
        PARTITIONING => round_trip(payload, decode_partitioning, encode_partitioning),
        PROFILE => round_trip(payload, decode_profile_node, encode_profile_node),
        _ => unreachable!("selector is reduced modulo DECODERS"),
    }
}

/// Checks that a successfully decoded value re-encodes to a stable byte form.
fn round_trip<T: std::fmt::Debug>(
    payload: &[u8],
    decode: impl Fn(&mut BufReader) -> Decoded<T>,
    encode: impl Fn(&mut BufWriter, &T),
) {
    let Ok(value) = decode(&mut BufReader::new(payload)) else {
        return;
    };
    let encoded = encode_with(&encode, &value);
    let again = decode(&mut BufReader::new(&encoded))
        .unwrap_or_else(|err| panic!("re-encoded {value:?} does not decode: {err}"));
    assert_eq!(
        encode_with(&encode, &again),
        encoded,
        "unstable encoding of {value:?}"
    );
}

fn encode_with<T>(encode: impl Fn(&mut BufWriter, &T), value: &T) -> Vec<u8> {
    let mut writer = BufWriter::new();
    encode(&mut writer, value);
    writer.buf
}

fn framed(selector: u8, payload: Vec<u8>) -> Vec<u8> {
    let mut input = Vec::with_capacity(payload.len() + 1);
    input.push(selector);
    input.extend(payload);
    input
}

/// Valid encodings for every decoder, including physical plans produced by the planner.
pub fn corpus() -> Vec<Vec<u8>> {
    static CORPUS: OnceLock<Vec<Vec<u8>>> = OnceLock::new();
    CORPUS.get_or_init(build_corpus).clone()
}

fn build_corpus() -> Vec<Vec<u8>> {
    ensure_wire_codecs();
    let (schema, batch) = seed_batch(WIRE_SEED_ROWS);
    let column_encoded = |forced_encoding: Option<WireColumnEncoding>, block_compress: bool| {
        encode_row_vector_chunk_with_options(
            std::slice::from_ref(&batch),
            ChunkEncodeOptions {
                allowed_encodings: goose_vector::WireColumnEncodingSet::ALL,
                forced_encoding,
                block_compress,
                skip_chunk_lz4_when_covered: false,
            },
        )
    };
    let mut corpus = vec![
        framed(MESSAGE, WireMessage::ping().encode()),
        framed(
            MESSAGE,
            WireMessage::error(ErrorCode::DataCorruption, "fuzz seed").encode(),
        ),
        framed(CHUNK, encode_row_vector_chunk(&[batch.slice(0, 40)])),
        framed(
            CHUNK,
            encode_row_vector_chunk_compressed(std::slice::from_ref(&batch)),
        ),
        framed(CHUNK, column_encoded(None, false)),
        framed(
            CHUNK,
            column_encoded(Some(WireColumnEncoding::ForBitPack), false),
        ),
        framed(
            CHUNK,
            column_encoded(Some(WireColumnEncoding::DeltaBitPack), false),
        ),
        framed(
            CHUNK,
            column_encoded(Some(WireColumnEncoding::PforFastLanes1024), false),
        ),
        framed(CHUNK, column_encoded(Some(WireColumnEncoding::Lz4), false)),
        framed(CHUNK, column_encoded(Some(WireColumnEncoding::Lz4), true)),
        framed(
            CHUNK,
            column_encoded(Some(WireColumnEncoding::ForBitPack), true),
        ),
        framed(SCHEMA, encode_with(encode_schema, &schema)),
    ];
    for field in &schema.fields {
        corpus.push(framed(
            DATATYPE,
            encode_with(encode_datatype, &field.data_type),
        ));
    }
    for value in [
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Int64(i64::MIN),
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Utf8("héllo 日本語".into()),
        ScalarValue::Binary(vec![0, 0xFF]),
        ScalarValue::Decimal128(-1, 38, 10),
        ScalarValue::Date32(-1),
        ScalarValue::TimestampMicros(i64::MAX),
    ] {
        corpus.push(framed(SCALAR, encode_with(encode_scalar, &value)));
    }
    let amount = col_typed(Some("t".into()), "amount", DataType::Decimal(18, 2));
    let name = col_typed(None, "name", DataType::Utf8);
    for expr in [
        amount
            .clone()
            .mul(lit(ScalarValue::Int64(3)))
            .gt(lit(ScalarValue::Int64(10))),
        name.eq(lit(ScalarValue::Utf8("goose".into())))
            .or(amount.lte(lit(ScalarValue::Null(DataType::Int64)))),
    ] {
        corpus.push(framed(EXPR, encode_with(encode_expr, &expr)));
    }

    let mut ctx = SessionContext::new();
    ctx.register_memory("t", schema, vec![batch]);
    for sql in [
        "SELECT name, COUNT(*), SUM(amount) FROM t WHERE score > 1 GROUP BY name",
        "SELECT a.id, b.day FROM t a JOIN t b ON a.small = b.small ORDER BY a.id LIMIT 5",
        "SELECT id, SUM(id) OVER (PARTITION BY flag ORDER BY day) FROM t",
        "SELECT DISTINCT upper(name) FROM t UNION ALL SELECT CAST(id AS VARCHAR) FROM t",
    ] {
        let plan = ctx
            .query_logical_plan(sql)
            .and_then(|logical| ctx.physical_query_plan(&logical))
            .unwrap_or_else(|err| panic!("plan seed {sql}: {err}"));
        corpus.push(framed(PLAN, encode_with(encode_physical_plan, &plan)));
    }
    corpus
}
