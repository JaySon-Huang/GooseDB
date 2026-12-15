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

use super::*;
use crate::ProfileHashAggMode;
use crate::ProfileOperatorKind;
use crate::ProfileRuntimeFilterMeta;
use crate::config::StageSplitPolicy;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;

#[test]
fn optional_fields_reject_invalid_presence_bytes() {
    for tag in [2, 255] {
        let bytes = [tag, 42];
        let mut reader = BufReader::new(&bytes);
        assert!(reader.read_opt(BufReader::u8).is_err());
    }
}

#[test]
fn owned_committed_response_keeps_its_socket_buffer_through_forwarding() {
    let frame = vec![60, 3, 0, 0, 0, 11, 13, 17];
    let original_body = frame[5..].as_ptr();
    let message = WireMessage::decode_owned(frame).unwrap();
    let forwarded = message.clone();
    drop(message);
    let (header, body) = forwarded.payload_parts();
    assert_eq!(header, [60, 3, 0, 0, 0]);
    assert_eq!(body, [11, 13, 17]);
    assert_eq!(body.as_ptr(), original_body);
}

#[test]
fn builtin_sink_formats_roundtrip_the_version_one_wire_layout() {
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    for (tag, format) in [
        (0, SinkFormat::Parquet),
        (1, SinkFormat::Iceberg),
        (3, SinkFormat::Jsonl),
        (4, SinkFormat::Csv),
        (5, SinkFormat::Goose),
        (6, SinkFormat::Memory),
    ] {
        for encoding in [None, Some("plain")] {
            let mut spec = SinkSpec::new("out", format.clone(), SinkWriteMode::Overwrite);
            if let Some(enc) = encoding {
                spec.options = spec.options.with_column_encoding("a", enc);
            }

            let mut expected = vec![3, 0, 0, 0, b'o', b'u', b't', 0];
            expected.push(tag | if encoding.is_some() { 0x80 } else { 0 });
            expected.extend([0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
            if format == SinkFormat::Goose {
                expected.push(0);
            }
            if let Some(encoding) = encoding {
                expected.extend([1, 0, 0, 0, 1, 0, 0, 0, b'a', 1]);
                expected.extend([encoding.len() as u8, 0, 0, 0]);
                expected.extend(encoding.bytes());
                expected.push(0);
            }
            let mut writer = BufWriter::new();
            encode_sink_spec(&mut writer, &spec);
            assert_eq!(writer.buf, expected, "{format}");
            assert_eq!(
                decode_sink_spec(&mut BufReader::new(&expected)).unwrap(),
                spec
            );
        }
    }
    let mut retired = BufWriter::new();
    encode_sink_spec(
        &mut retired,
        &SinkSpec::new("out", SinkFormat::Parquet, SinkWriteMode::Overwrite),
    );
    retired.buf[8] = 2;
    assert_eq!(
        decode_sink_spec(&mut BufReader::new(&retired.buf))
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::DataCorruption
    );
}

#[test]
fn catalog_sink_keeps_the_pinned_base_in_the_worker_plan() {
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;
    let mut spec = SinkSpec::new(
        "s3://bucket/lake/t",
        SinkFormat::Iceberg,
        SinkWriteMode::Append,
    );
    spec.options.explicit_location = true;
    spec.options.iceberg_catalog = Some(goose_ir::plan::IcebergCatalogWrite {
        warehouse: "s3://bucket/lake".into(),
        namespace: vec!["sales".into()],
        name: "t".into(),
        base: Some((
            "commit-1".into(),
            "s3://bucket/lake/t/metadata/v1.metadata.json".into(),
        )),
    });
    let mut writer = BufWriter::new();
    encode_sink_spec(&mut writer, &spec);
    let mut reader = BufReader::new(&writer.buf);
    assert_eq!(decode_sink_spec(&mut reader).unwrap(), spec);
    assert_eq!(reader.remaining(), 0);
}

#[test]
fn column_options_reject_invalid_counts_lengths_and_duplicates() {
    use goose_ir::ErrorCode;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;
    let spec = SinkSpec::new("out", SinkFormat::Parquet, SinkWriteMode::Append);
    let mut prefix = BufWriter::new();
    encode_sink_spec(&mut prefix, &spec);
    prefix.buf[8] |= 0x80;

    let reject = |count, entries: &[(&str, Option<&str>, Option<&str>)]| {
        let mut payload = BufWriter::new();
        payload.buf.extend_from_slice(&prefix.buf);
        payload.u32(count);
        for (column, enc, codec) in entries {
            payload.str(column);
            payload.opt_str(*enc);
            payload.opt_str(*codec);
        }
        assert_eq!(
            decode_sink_spec(&mut BufReader::new(&payload.buf))
                .unwrap_err()
                .code,
            ErrorCode::DataCorruption
        );
    };
    let mut invalid_utf8 = BufWriter::new();
    invalid_utf8.buf.extend_from_slice(&prefix.buf);
    invalid_utf8.u32(1);
    invalid_utf8.u32(1);
    invalid_utf8.u8(0xff);
    invalid_utf8.opt_str(Some("plain"));
    invalid_utf8.opt_str(None);
    assert_eq!(
        decode_sink_spec(&mut BufReader::new(&invalid_utf8.buf))
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );
    reject(0, &[]);
    let oversized: Vec<_> = (0..4097).map(|i| format!("column{i}")).collect();
    let entries: Vec<_> = oversized
        .iter()
        .map(|s| (s.as_str(), Some("plain"), None))
        .collect();
    reject(4097, &entries);
    let names: Vec<_> = (0..1024).map(|i| format!("{i:01024}")).collect();
    let entries: Vec<_> = names
        .iter()
        .map(|s| (s.as_str(), Some("plain"), None))
        .collect();
    reject(1024, &entries);
    reject(1, &[("", Some("plain"), None)]);
    reject(1, &[(&"x".repeat(1025), Some("plain"), None)]);
    reject(1, &[("id", None, None)]);
    reject(1, &[("id", Some(""), None)]);
    reject(1, &[("id", None, Some(&"x".repeat(129)))]);
    reject(
        2,
        &[("id", None, Some("none")), ("id", Some("plain"), None)],
    );
}

#[test]
fn custom_sink_format_roundtrips_and_rejects_invalid_wire_data() {
    use goose_ir::ErrorCode;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let format = SinkFormat::from_str_or_custom(" BCOL-2 ").unwrap();
    assert_eq!(format.custom_driver(), Some("bcol-2"));
    let mut spec = SinkSpec::new("out", format, SinkWriteMode::Append);
    spec.options = spec
        .options
        .with_column_encoding("a", "custom")
        .with_column_compression("a", "none")
        .with_column_compression("b", "zstd");
    spec.options.format_options =
        [("alpha".into(), "1".into()), ("gamma".into(), "二".into())].into();
    let mut writer = BufWriter::new();
    encode_sink_spec(&mut writer, &spec);
    assert_eq!(writer.buf[8], 0xc7);
    let mut reader = BufReader::new(&writer.buf);
    assert_eq!(decode_sink_spec(&mut reader).unwrap(), spec);
    assert_eq!(reader.remaining(), 0);
    for len in 0..writer.buf.len() {
        assert!(decode_sink_spec(&mut BufReader::new(&writer.buf[..len])).is_err());
    }

    let duplicate = writer
        .buf
        .windows(5)
        .position(|window| window == b"gamma")
        .unwrap();
    writer.buf[duplicate..duplicate + 5].copy_from_slice(b"alpha");
    assert_eq!(
        decode_sink_spec(&mut BufReader::new(&writer.buf))
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    for invalid_name in [
        "",
        "BCOL",
        "bad/name",
        "parquet",
        "json",
        "tsv",
        "range",
        "generate_series",
        &"x".repeat(65),
    ] {
        spec.format = SinkFormat::Custom(invalid_name.into());
        let mut writer = BufWriter::new();
        encode_sink_spec(&mut writer, &spec);
        assert_eq!(
            decode_sink_spec(&mut BufReader::new(&writer.buf))
                .unwrap_err()
                .code,
            ErrorCode::DataCorruption,
            "{invalid_name:?}"
        );
    }
}

#[test]
fn custom_sink_options_enforce_wire_limits() {
    use goose_ir::ErrorCode;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let mut spec = SinkSpec::new(
        "out",
        SinkFormat::Custom("bcol".into()),
        SinkWriteMode::Append,
    );
    let roundtrip = |spec: &SinkSpec| {
        let mut writer = BufWriter::new();
        encode_sink_spec(&mut writer, spec);
        decode_sink_spec(&mut BufReader::new(&writer.buf))
    };
    let mut writer = BufWriter::new();
    encode_sink_spec(&mut writer, &spec);
    writer.buf[8] |= 0x40;
    writer.u32(0);
    assert_eq!(
        decode_sink_spec(&mut BufReader::new(&writer.buf))
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    spec.options.format_options = [("x".repeat(1024), "x".repeat(64 * 1024))].into();
    assert_eq!(roundtrip(&spec).unwrap(), spec);
    for options in [
        [(String::new(), "valid".into())].into_iter().collect(),
        [("x".repeat(1025), String::new())].into_iter().collect(),
        [("valid".into(), "x".repeat(64 * 1024 + 1))]
            .into_iter()
            .collect(),
        (0..129).map(|i| (i.to_string(), String::new())).collect(),
        (0..16)
            .map(|i| (i.to_string(), "x".repeat(64 * 1024)))
            .collect(),
    ] {
        spec.options.format_options = options;
        assert_eq!(
            roundtrip(&spec).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }

    spec.format = SinkFormat::Parquet;
    spec.options.format_options = [("valid".into(), "value".into())].into();
    assert_eq!(
        roundtrip(&spec).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}

#[test]
fn sink_plan_displays_sorted_keys_without_option_values() {
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let mut spec = SinkSpec::new(
        "out",
        SinkFormat::Custom("bcol".into()),
        SinkWriteMode::Append,
    );
    spec.options.format_options = [
        ("mode".into(), "private-setting".into()),
        ("access".into(), "opaque-setting".into()),
    ]
    .into();
    let logical = LogicalPlan::Sink {
        input: Box::new(LogicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::empty(),
        }),
        spec: spec.clone(),
    };
    let physical = PhysicalPlan::Sink {
        input: Box::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::empty(),
        }),
        spec,
    };
    for tree in [logical.display_tree(), physical.display_tree()] {
        assert!(tree.contains("format=bcol"));
        assert!(tree.contains("format_options=[\"access\", \"mode\"]"));
        assert!(!tree.contains("setting"));
    }
}

#[cfg(test)]
mod scan_projection_tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;

    use super::*;

    #[test]
    fn stage_requests_roundtrip_split_policy() {
        let plan = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::new(vec![]),
        };
        let policy = |all_loopback, replay_off_owner| {
            Some(StageSplitPolicy {
                worker_ring: vec![101, 83].into(),
                replay_off_owner,
                all_loopback,
                base_morsel_size: 3072,
                target_morsel_bytes: 7 << 20,
                target_drivers: 6,
            })
        };
        for split_policy in [
            None,
            policy(false, false),
            policy(true, false),
            policy(false, true),
            policy(true, true),
        ] {
            for tag in [
                goose_ir::TenantTag::default(),
                goose_ir::TenantTag::new("default", 300).unwrap(),
                goose_ir::TenantTag::new("ops/team", 90).unwrap(),
            ] {
                let _scope = tag.enter();
                let requests = [
                    WireMessage::RunStage {
                        stream_results: false,
                        job_id: 12,
                        stage_id: 1,
                        worker_id: 0,
                        num_workers: 2,
                        plan: plan.clone(),
                        stage_scans: vec![],
                        incoming_shuffle: None,
                        incoming_object_store_exchanges: vec![],
                        incoming_exchanges: vec![],
                        split_policy: split_policy.clone(),
                        memory_limit_bytes: Some(17),
                        deadline: goose_vector::QueryDeadline::after_ms(Some(37)),
                        tenant: goose_ir::TenantTag::current(),
                        max_scan_bytes: None,
                        outgoing: None,
                    },
                    WireMessage::RunSinkStage {
                        job_id: 12,
                        stage_id: 1,
                        worker_id: 0,
                        num_workers: 2,
                        plan: plan.clone(),
                        stage_scans: vec![],
                        incoming_shuffle: None,
                        incoming_object_store_exchanges: vec![],
                        incoming_exchanges: vec![],
                        split_policy: split_policy.clone(),
                        memory_limit_bytes: Some(17),
                        deadline: goose_vector::QueryDeadline::after_ms(Some(37)),
                        tenant: goose_ir::TenantTag::current(),
                        max_scan_bytes: None,
                        run_id: "test".into(),
                        sink_credentials: vec![],
                    },
                ];
                for request in requests {
                    let data = request.encode();
                    let decoded = WireMessage::decode(&data).unwrap();
                    assert_eq!(decoded.stage_tenant(), tag);
                    if !tag.is_default() {
                        let end = data.len() - 8 - tag.id().len();
                        assert_eq!(
                            WireMessage::decode(&data[..end]).unwrap_err().code,
                            goose_ir::ErrorCode::DataCorruption
                        );
                        let mut invalid = data.clone();
                        let at = invalid.len() - 4;
                        invalid[at..].copy_from_slice(&0u32.to_le_bytes());
                        assert_eq!(
                            WireMessage::decode(&invalid).unwrap_err().code,
                            goose_ir::ErrorCode::DataCorruption
                        );
                    }
                    match &decoded {
                        WireMessage::RunStage {
                            split_policy: actual,
                            ..
                        }
                        | WireMessage::RunSinkStage {
                            split_policy: actual,
                            ..
                        } => assert_eq!(actual, &split_policy),
                        _ => panic!("unexpected stage request"),
                    }
                    assert!(
                        decoded
                            .stage_deadline()
                            .remaining_ms()
                            .is_some_and(|ms| ms <= 37)
                    );
                }
            }
        }
    }

    #[test]
    fn decode_physical_plan_rejects_oob_scan_projection() {
        let plan = PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: "t".into(),
                schema: Schema::new(vec![Field::new("a", DataType::Int64, false)]),
                projection: Some(vec![3]),
                filters: vec![],
                key_sets: Vec::new(),
                limit: None,
            },
        };
        let mut w = BufWriter::new();
        encode_physical_plan(&mut w, &plan);
        let mut reader = BufReader::new(&w.buf);
        let err = decode_physical_plan(&mut reader).unwrap_err();
        assert!(err.message.contains("Invalid TableScan projection index 3"));
    }

    #[test]
    fn hash_join_uses_one_tag_for_all_null_equality_modes() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_ir::JoinType;
        use goose_ir::binary;
        use goose_ir::lit;

        let empty = || {
            Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: true,
                schema: Schema::empty(),
            })
        };
        for flags in [Vec::new(), vec![false], vec![true]] {
            let plan = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: empty(),
                right: empty(),
                join_type: JoinType::Inner,
                on: vec![(lit(3i64), lit(3i64))],
                filter: Some(Expr::Try(Box::new(binary(
                    lit(1i64),
                    BinaryOp::IsDistinctFrom,
                    lit(2i64),
                )))),
                schema: Schema::empty(),
                output_projection: None,
                null_equals_null: flags.clone(),
            };
            let mut w = BufWriter::new();
            encode_physical_plan(&mut w, &plan);
            assert_eq!(w.buf[0], 6);
            let decoded = decode_physical_plan(&mut BufReader::new(&w.buf)).unwrap();
            let PhysicalPlan::HashJoin {
                null_equals_null,
                filter,
                ..
            } = decoded
            else {
                panic!("expected decoded HashJoin");
            };
            assert_eq!(null_equals_null, flags);
            assert!(
                matches!(filter, Some(Expr::Try(ref inner)) if matches!(inner.as_ref(),
                    Expr::BinaryExpr { op: BinaryOp::IsDistinctFrom, .. }
                ))
            );
            if !flags.is_empty() {
                let last = w.buf.len() - 1;
                w.buf[last - 4] = 2;
                assert!(decode_physical_plan(&mut BufReader::new(&w.buf)).is_err());
            }
        }
    }

    #[test]
    fn builtin_scalar_functions_roundtrip_with_stable_tags() {
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::lit;

        for (func, tag, args, data_type) in [
            (
                ScalarFunc::DateParse,
                67,
                vec![lit("2024-04-28"), lit("%Y-%m-%d")],
                DataType::TimestampMicros,
            ),
            (
                ScalarFunc::FromUnixtime,
                68,
                vec![lit(123i64)],
                DataType::TimestampMicros,
            ),
            (
                ScalarFunc::JsonExtractScalar,
                69,
                vec![lit(r#"{"a":42}"#), lit("$.a")],
                DataType::Utf8,
            ),
        ] {
            let expr = Expr::ScalarFunction {
                func,
                args,
                data_type,
            };
            let mut writer = BufWriter::new();
            encode_expr(&mut writer, &expr);
            assert_eq!(&writer.buf[..2], &[7, tag]);
            let decoded = decode_expr(&mut BufReader::new(&writer.buf)).unwrap();
            assert_eq!(decoded, expr);
        }
    }

    #[test]
    fn asof_join_wire_preserves_match_direction_and_rejects_invalid_projection() {
        use goose_ir::AsofJoinType;
        use goose_ir::AsofMatchOp;
        use goose_ir::lit;

        let left = Field::new("left", DataType::Int64, false);
        let right = Field::new("right", DataType::Int64, false);
        let leaf = |field| {
            Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Schema::new(vec![field]),
            })
        };
        for op in [
            AsofMatchOp::GtEq,
            AsofMatchOp::Gt,
            AsofMatchOp::LtEq,
            AsofMatchOp::Lt,
        ] {
            for valid in [true, false] {
                let mut projected = right.clone();
                projected.nullable = true;
                let plan = PhysicalPlan::AsofJoin {
                    left: leaf(left.clone()),
                    right: leaf(right.clone()),
                    join_type: AsofJoinType::Left,
                    on: vec![(lit(0_i64), lit(0_i64))],
                    left_time: lit(17_i64),
                    right_time: lit(23_i64),
                    match_op: op,
                    schema: Schema::new(vec![projected]),
                    output_projection: Some((vec![], vec![usize::from(!valid)])),
                };
                let mut encoded = BufWriter::new();
                encode_physical_plan(&mut encoded, &plan);
                assert_eq!(encoded.buf[0], 24);
                let decoded = decode_physical_plan(&mut BufReader::new(&encoded.buf));
                if valid {
                    let mut roundtrip = BufWriter::new();
                    encode_physical_plan(&mut roundtrip, &decoded.unwrap());
                    assert_eq!(roundtrip.buf, encoded.buf);
                } else {
                    assert_eq!(
                        decoded.unwrap_err().code,
                        goose_ir::ErrorCode::DataCorruption
                    );
                }
            }
        }
    }

    #[test]
    fn shuffle_mux_tags_roundtrip_all_stream_fields() {
        use WireMessage::*;

        use crate::distributed::protocol::ShuffleStreamId;
        let stream = ShuffleStreamId {
            job: u64::MAX,
            exchange: 300,
            producer: 257,
        };
        let messages = [
            OpenShuffleMux,
            OpenShuffleMuxAck,
            MuxStreamOpen {
                receiver: 0,
                stream,
                producers: 3,
            },
            MuxShuffleChunk {
                stream,
                sequence: 900,
                bucket: 17,
                bytes: vec![4, 3, 2, 1],
            },
            MuxStreamFinish {
                stream,
                sequence: 901,
            },
            MuxStreamAbort { stream },
            MuxGrantCredit {
                stream,
                credit_bytes: 10_000,
                acked_seq: 901,
            },
            MuxStreamFinishAck { stream },
            MuxStreamReset {
                stream,
                code: goose_ir::ErrorCode::Cancelled,
            },
            MuxPing,
            MuxPong,
        ];
        for (tag, msg) in (65..=75).zip(messages) {
            let bytes = msg.encode();
            assert_eq!(bytes[0], tag);
            assert_eq!(WireMessage::decode(&bytes).unwrap().encode(), bytes);
        }
    }

    #[test]
    fn round_trips_exchange_v2_wire_messages() {
        let msgs = vec![
            WireMessage::OpenStreamExchange {
                job_id: 99,
                exchange_id: 7,
                expected_producers: 4,
                credit_window_bytes: 32 * 1024 * 1024,
            },
            WireMessage::FinishShuffleStream {
                job_id: 99,
                exchange_id: 7,
                producer_id: 2,
            },
            WireMessage::PushShuffleBackpressure { retry_micros: 500 },
            WireMessage::TakeExchangeChunks {
                job_id: 99,
                exchange_id: 7,
            },
            WireMessage::ExchangeChunks {
                chunks: vec![(3, vec![1, 2, 3]), (17, vec![4, 5])],
            },
        ];
        for msg in msgs {
            let decoded = WireMessage::decode(&msg.encode()).unwrap();
            assert_eq!(decoded.encode(), msg.encode());
        }
    }
}

#[cfg(test)]
mod profile_tests {
    use super::*;

    #[test]
    fn profile_identity_survives_the_wire() {
        use ProfileHashAggMode as A;
        use ProfileOperatorKind as K;
        // Independent v1 kind bytes. If this layout changes, update the handshake layout.
        let cases: &[(K, &[u8])] = &[
            (
                K::Scan {
                    table_name: "t".into(),
                },
                &[0, 1, 0, 0, 0, b't'],
            ),
            (K::Filter, &[1]),
            (K::Project, &[2]),
            (K::HashJoin, &[3]),
            (K::HashAgg(A::Single), &[4]),
            (K::HashAgg(A::Partial), &[5]),
            (K::HashAgg(A::Final), &[6]),
            (K::HashAgg(A::CascadingRollup), &[7]),
            (K::Distinct { partial: false }, &[8]),
            (K::Distinct { partial: true }, &[9]),
            (K::Sort, &[10]),
            (K::TopN, &[11]),
            (K::Limit, &[12]),
            (K::Window, &[13]),
            (K::Expand, &[14]),
            (K::Union, &[15]),
            (K::Intersect, &[16]),
            (K::Except, &[17]),
            (
                K::ExchangeSource {
                    exchange_id: 0x123456789,
                },
                &[18, 0x89, 0x67, 0x45, 0x23, 1, 0, 0, 0],
            ),
            (K::ShuffleExchange, &[19]),
            (K::RuntimeFilter, &[20]),
            (
                K::MaterializeCte { id: Some(7) },
                &[21, 1, 7, 0, 0, 0, 0, 0, 0, 0],
            ),
            (K::MaterializeCte { id: None }, &[21, 0]),
            (
                K::CteScan { id: Some(u64::MAX) },
                &[22, 1, 255, 255, 255, 255, 255, 255, 255, 255],
            ),
            (K::CteScan { id: None }, &[22, 0]),
            (K::Sink, &[23]),
            (K::Values, &[24]),
            (K::EmptyRelation, &[25]),
            (K::Other, &[26]),
            (K::Unnest, &[27]),
            (K::AsofJoin, &[28]),
        ];
        for (kind, expected) in cases {
            let incomplete = matches!(kind, K::Scan { .. });
            let node = ExecutionProfileNode {
                kind: kind.clone(),
                rf_meta: ProfileRuntimeFilterMeta {
                    join_id: 19,
                    elided_exact_rf: false,
                    applied_producer_join_ids: vec![3, 8],
                },
                operator: "presentation only".into(),
                metrics: crate::metrics::MetricsSnapshot {
                    file_counts_incomplete: incomplete,
                    ..Default::default()
                },
                children: vec![],
            };
            let mut w = BufWriter::new();
            encode_profile_node(&mut w, &node);
            let mut fixture = Vec::from(17u32.to_le_bytes());
            fixture.extend(b"presentation only");
            fixture.extend(*expected);
            fixture.extend(19u64.to_le_bytes());
            fixture.push(0);
            fixture.extend(2u32.to_le_bytes());
            fixture.extend(3u64.to_le_bytes());
            fixture.extend(8u64.to_le_bytes());
            fixture.extend([0; 10 * 8]); // counters through pruned files
            fixture.push(u8::from(incomplete));
            fixture.extend([0; 2 * 8 + 1 + 4]); // spills, absent output schedule and zero children
            assert_eq!(w.buf, fixture, "{kind:?}");
            let mut measured = node.clone();
            measured.metrics.scan_timing.cpu_samples = 1;
            measured.metrics.scan_timing.sampled_cpu_ns = 15;
            let mut measured_wire = BufWriter::new();
            encode_profile_node(&mut measured_wire, &measured);
            assert_eq!(measured_wire.buf, w.buf);
            let read = decode_profile_node(&mut BufReader::new(&w.buf)).unwrap();
            assert!(!read.metrics.scan_timing.recorded());
            assert_eq!(read.metrics.file_counts_incomplete, incomplete);
            assert_eq!(read.kind, node.kind);
            assert_eq!(read.rf_meta, node.rf_meta);
            assert_eq!(read.operator, node.operator);
            let mut scheduled = node.clone();
            scheduled.metrics.output_schedule = Some(Box::new(crate::metrics::OutputSchedule {
                runs: 1,
                finish_only_runs: 2,
                ordered_runs: 3,
                exchange_limited_runs: 4,
                memory_limited_runs: 5,
                requested: 6,
                admitted: 7,
                active: 8,
                batches: 9,
                finishes: 10,
                wall_ns: 11,
                finish_wall_ns: 12,
                cpu_samples: 13,
                cpu_ns: 14,
                finish_cpu_ns: 15,
            }));
            let mut wire = BufWriter::new();
            encode_profile_node(&mut wire, &scheduled);
            let read = decode_profile_node(&mut BufReader::new(&wire.buf)).unwrap();
            assert_eq!(
                read.metrics.output_schedule,
                scheduled.metrics.output_schedule
            );
        }
    }
}

#[test]
fn ordered_set_without_sort_key_is_rejected_before_execution() {
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    for func in [AggFunc::Mode, AggFunc::PercentileDisc] {
        let mut args = vec![Expr::Literal(ScalarValue::Int64(10))];
        if func == AggFunc::PercentileDisc {
            args.push(Expr::Literal(ScalarValue::Float64(0.9)));
        }
        let expr = Expr::Aggregate {
            func,
            args,
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Int64,
        };
        let mut writer = BufWriter::new();
        encode_expr(&mut writer, &expr);
        assert!(decode_expr(&mut BufReader::new(&writer.buf)).is_err());
    }
}

#[test]
fn exchange_membership_keeps_its_admitted_width_through_both_wire_hops() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    for last in [None, Some(810_i64), Some(i64::MAX)] {
        let mut key = KeyRange {
            words: vec![0; KeyRange::MAX_WORDS],
            ..Default::default()
        };
        if let Some(last) = last {
            for v in [-73, 0, last] {
                key.insert(v, None);
            }
        }
        let stats = vec![BucketStat {
            key_ranges: vec![(0, key.clone())],
            bucket_id: 0,
            rows: 3,
            bytes: 24,
            digest: 0,
            output: None,
        }];
        let msg = WireMessage::StageResult {
            task_path: Some(goose_ir::task_path::Sample {
                phases: [7, 3, 2, 1],
                driver_tail_ns: 4,
                skew: Some(goose_ir::task_path::DriverSkew {
                    span_ns: 8,
                    last_driver: 3,
                }),
                worker_wall_ns: 30,
                breakdown: goose_ir::task_path::RestBreakdown {
                    rpc_overhead_ns: 0,
                    stage_setup_ns: 2,
                    scan_io_ns: 3,
                    pool_queue_wait_ns: 4,
                    os_off_cpu_ns: 1,
                    exchange_finish_ns: 3,
                    residual_ns: 0,
                },
                first_frame_ns: Some(9),
            }),
            progress: Default::default(),
            batches_bytes: vec![],
            profile: ExecutionProfileNode {
                kind: ProfileOperatorKind::Other,
                rf_meta: Default::default(),
                operator: "source".into(),
                metrics: Default::default(),
                children: vec![],
            },
            peak_memory_bytes: 0,
            effective_memory_limit_bytes: Some(128 << 20),
            bucket_stats: stats,
        };
        let encoded = msg.encode();
        if last != Some(i64::MAX) {
            assert!(encoded.len() < 1024);
        }
        let WireMessage::StageResult {
            mut bucket_stats,
            effective_memory_limit_bytes,
            task_path,
            ..
        } = WireMessage::decode(&encoded).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(
            task_path,
            Some(goose_ir::task_path::Sample {
                phases: [7, 3, 2, 1],
                driver_tail_ns: 4,
                skew: Some(goose_ir::task_path::DriverSkew {
                    span_ns: 8,
                    last_driver: 3
                }),
                worker_wall_ns: 30,
                breakdown: goose_ir::task_path::RestBreakdown {
                    rpc_overhead_ns: 0,
                    stage_setup_ns: 2,
                    scan_io_ns: 3,
                    pool_queue_wait_ns: 4,
                    os_off_cpu_ns: 1,
                    exchange_finish_ns: 3,
                    residual_ns: 0,
                },
                first_frame_ns: Some(9),
            })
        );
        assert_eq!(effective_memory_limit_bytes, Some(128 << 20));
        let (slot, range) = bucket_stats[0].key_ranges.pop().unwrap();
        assert_eq!(slot, 0);
        let Some(last) = last else {
            // An empty range never reserves its producer's ring on the receiving side.
            assert_eq!(
                range,
                KeyRange {
                    words: Vec::new(),
                    ..key
                }
            );
            continue;
        };
        assert_eq!(range, key);
        let mut spec = TableScanSpec::new(
            "t",
            Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        );
        spec.key_sets.extend(range.into_scan_set(0));
        let mut wire = BufWriter::new();
        encode_physical_plan(&mut wire, &PhysicalPlan::Scan { spec });
        let PhysicalPlan::Scan { spec } =
            decode_physical_plan(&mut BufReader::new(&wire.buf)).unwrap()
        else {
            unreachable!()
        };
        let rf = goose_vector::RuntimeFilter::from_exchange_keys(
            spec.schema.field(0),
            &spec.key_sets[0],
        );
        let keys = goose_vector::Vector::from_scalars(
            &DataType::Int64,
            &[-73, 0, last].map(ScalarValue::Int64),
        )
        .unwrap();
        assert_eq!(rf.eval_on_vector(&keys, None).active_count(), 3);
        assert_eq!(rf.is_exact(), last != i64::MAX);
    }
}

#[test]
fn worker_open_encodes_read_caps_only_when_configured() {
    for cap in [None, std::num::NonZeroU32::new(2)] {
        let limits = goose_vector::ReadLimits {
            max_inflight: cap,
            stores: cap
                .into_iter()
                .map(|n| ("s3://events".to_owned(), n))
                .collect(),
        };
        for scan_credit in [
            None,
            Some((
                "a".into(),
                ScanCreditEndpoint {
                    addr: "127.0.0.1:1".into(),
                    instance: 7,
                },
            )),
        ] {
            let message = WireMessage::OpenJob {
                profile_shuffle: false,
                job_id: 19,
                read_limits: limits.clone(),
                scan_credit,
            };
            let bytes = message.encode();
            assert_eq!(bytes[0], 24);
            for unused_tag in [63, 79, 80] {
                let mut unsupported = bytes.clone();
                unsupported[0] = unused_tag;
                assert!(WireMessage::decode(&unsupported).is_err());
            }
            let decoded = WireMessage::decode(&bytes).unwrap();
            assert_eq!(decoded.encode(), bytes);
            let WireMessage::OpenJob { read_limits, .. } = decoded else {
                panic!("expected an open job")
            };
            assert_eq!(read_limits, limits);
        }
    }
}

#[test]
fn key_range_max_words_scales_to_multi_million_keys_and_trims_exact_spans() {
    assert_eq!(KeyRange::MAX_WORDS, 1 << 24);
    assert_eq!(KeyRange::capacity(Some(146_000_000.0)), KeyRange::MAX_WORDS);
    for rows in [67_108_864.0, 1e12, f64::MAX] {
        assert_eq!(KeyRange::capacity(Some(rows)), KeyRange::MAX_WORDS);
    }
    // Small builds still allocate proportionally, not MAX_WORDS.
    assert!(KeyRange::capacity(Some(1_000.0)) < 1024);
    assert_eq!(
        KeyRange::capacity(Some(-1.0)),
        KeyRange::capacity(Some(0.0))
    );
    assert!((1..40).all(|e| KeyRange::capacity(Some((1u64 << e) as f64)).is_power_of_two()));

    // Exact span well below MAX_WORDS shrinks its backing vector when converted.
    let mut exact = KeyRange {
        words: vec![0; KeyRange::MAX_WORDS],
        ..Default::default()
    };
    for k in [1i64, 5_000, 12_000_000] {
        exact.insert(k, None);
    }
    let set = exact.into_scan_set(0).expect("exact key set survives");
    assert_eq!(set.base, 0);
    assert_eq!(set.max, 12_000_000);
    assert_eq!(set.words.len(), 187_501);
    assert_eq!(set.words.capacity(), set.words.len());
}

#[test]
fn claimed_collection_counts_reserve_at_most_the_remaining_payload() {
    let payload = [0u8; 1000];
    let reader = BufReader::new(&payload);
    assert_eq!(reader.initial_capacity::<u8>(1000), 1000);
    assert_eq!(reader.initial_capacity::<u64>(1000), 125);
    assert!(reader.initial_capacity::<PhysicalPlan>(1000) * size_of::<PhysicalPlan>() <= 1000);
    let large = vec![0u8; 1 << 20];
    assert_eq!(
        BufReader::new(&large).initial_capacity::<u8>(1 << 20),
        64 * 1024
    );

    // A union that claims one child per remaining byte fails on its first malformed child.
    let mut union = vec![11u8];
    union.extend_from_slice(&999u32.to_le_bytes());
    union.resize(1004, 0xFF);
    assert!(decode_physical_plan(&mut BufReader::new(&union)).is_err());

    // Fixed-width chunk keys are 18 bytes each; a count the payload cannot hold is rejected.
    let keys = vec![(3, 1, 7), (3, 2, 8)];
    let fb = crate::distributed::protocol::PeerLinkFeedback {
        min_rtt_ns: 2_100_000,
        wire_bytes: 524_288,
        xfer_ns: 4_200_000,
        age_ns: 500_000,
        consumer_incast_bps: 720_000_000,
    };
    let encoded = WireMessage::ReadCommittedChunks {
        route: None,
        job: 9,
        keys: keys.clone(),
        feedback: Some(fb),
    }
    .encode();
    let WireMessage::ReadCommittedChunks {
        keys: decoded,
        feedback: decoded_fb,
        ..
    } = WireMessage::decode(&encoded).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(decoded, keys);
    assert_eq!(decoded_fb, Some(fb));
    let single = WireMessage::ReadCommittedChunk {
        route: Some((4, 1, 2)),
        job: 9,
        attempt: 3,
        bucket: 1,
        seq: 7,
        feedback: Some(fb),
    }
    .encode();
    let WireMessage::ReadCommittedChunk {
        feedback: single_fb,
        ..
    } = WireMessage::decode(&single).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(single_fb, Some(fb));
    let mut forged = vec![83u8, 0];
    forged.extend_from_slice(&9u64.to_le_bytes());
    forged.extend_from_slice(&100u32.to_le_bytes());
    forged.resize(forged.len() + 100, 0);
    assert!(WireMessage::decode(&forged).is_err());
}

#[test]
fn empty_membership_range_ignores_a_forged_ring_capacity() {
    let msg = WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats: vec![BucketStat {
            key_ranges: vec![(
                0,
                KeyRange {
                    words: vec![0; 64],
                    ..Default::default()
                },
            )],
            bucket_id: 0,
            rows: 0,
            bytes: 0,
            digest: 0,
            output: None,
        }],
    };
    let mut encoded = msg.encode();
    // min, max, mask and a zero ring capacity: an empty range sends no words.
    let mut empty = Vec::new();
    empty.extend_from_slice(&i64::MAX.to_le_bytes());
    empty.extend_from_slice(&i64::MIN.to_le_bytes());
    empty.extend_from_slice(&0u64.to_le_bytes());
    let at = encoded
        .windows(empty.len() + 4)
        .position(|w| w[..empty.len()] == empty[..] && w[empty.len()..] == [0; 4])
        .expect("empty range encodes a zero capacity")
        + empty.len();
    // A forged capacity on an empty range must not reserve a ring on the receiver.
    encoded[at..at + 4].copy_from_slice(&(KeyRange::MAX_WORDS as u32).to_le_bytes());
    assert!(encoded.len() < 1024);
    let WireMessage::StageResult {
        mut bucket_stats, ..
    } = WireMessage::decode(&encoded).unwrap()
    else {
        unreachable!()
    };
    let (slot, range) = bucket_stats[0].key_ranges.pop().unwrap();
    assert_eq!(slot, 0);
    assert_eq!(range.mask, 0);
    assert_eq!(range.words.capacity(), 0);
}

#[test]
fn multi_key_exchange_filter_roundtrips_and_enforces_total_capacity() {
    let mut out = OutgoingExchange::for_targets(
        7,
        goose_ir::Partitioning::Hash(vec![goose_ir::col("a")], 4),
        vec!["127.0.0.1:9000".into()],
        4,
        None,
        crate::ShuffleWireCompression::Auto,
    );
    out.filter_keys = vec![(0, 64), (2, 128), (5, 0)];
    let req = WireMessage::RunStage {
        job_id: 1,
        stage_id: 2,
        worker_id: 0,
        num_workers: 1,
        plan: PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        },
        stage_scans: vec![],
        outgoing: Some(out.clone()),
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        stream_results: false,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    let WireMessage::RunStage {
        outgoing: Some(decoded_out),
        ..
    } = WireMessage::decode(&req.encode()).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(decoded_out.filter_keys, vec![(0, 64), (2, 128), (5, 0)]);
    assert_eq!(
        decoded_out.wire_compression,
        crate::ShuffleWireCompression::Auto
    );

    for policy in [
        crate::ShuffleWireCompression::Never,
        crate::ShuffleWireCompression::Always,
        crate::ShuffleWireCompression::Auto,
    ] {
        let mut p_out = out.clone();
        p_out.wire_compression = policy;
        let p_req = WireMessage::RunStage {
            job_id: 1,
            stage_id: 2,
            worker_id: 0,
            num_workers: 1,
            plan: PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Default::default(),
            },
            stage_scans: vec![],
            outgoing: Some(p_out),
            incoming_shuffle: None,
            incoming_object_store_exchanges: vec![],
            incoming_exchanges: vec![],
            stream_results: false,
            split_policy: None,
            memory_limit_bytes: None,
            deadline: Default::default(),
            max_scan_bytes: None,
            tenant: Default::default(),
        };
        let WireMessage::RunStage {
            outgoing: Some(decoded),
            ..
        } = WireMessage::decode(&p_req.encode()).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(decoded.wire_compression, policy);
    }

    for policy in [
        crate::ShuffleColumnEncoding::OFF,
        crate::ShuffleColumnEncoding::AUTO,
        crate::ShuffleColumnEncoding::from_bits(
            goose_vector::WireColumnEncodingSet::FOR_BITPACK.bits(),
        )
        .unwrap(),
        crate::ShuffleColumnEncoding::from_bits(
            goose_vector::WireColumnEncodingSet::DELTA_BITPACK.bits(),
        )
        .unwrap(),
        crate::ShuffleColumnEncoding::from_bits(
            goose_vector::WireColumnEncodingSet::PFOR_FASTLANES_1024.bits(),
        )
        .unwrap(),
        crate::ShuffleColumnEncoding::from_bits(goose_vector::WireColumnEncodingSet::LZ4.bits())
            .unwrap(),
    ] {
        let mut p_out = out.clone();
        p_out.shuffle_column_encoding = policy;
        let p_req = WireMessage::RunStage {
            job_id: 1,
            stage_id: 2,
            worker_id: 0,
            num_workers: 1,
            plan: PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Default::default(),
            },
            stage_scans: vec![],
            outgoing: Some(p_out),
            incoming_shuffle: None,
            incoming_object_store_exchanges: vec![],
            incoming_exchanges: vec![],
            stream_results: false,
            split_policy: None,
            memory_limit_bytes: None,
            deadline: Default::default(),
            max_scan_bytes: None,
            tenant: Default::default(),
        };
        let WireMessage::RunStage {
            outgoing: Some(decoded),
            ..
        } = WireMessage::decode(&p_req.encode()).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(decoded.shuffle_column_encoding, policy);
    }

    // Duplicate slots or total capacity exceeding MAX_WORDS must be rejected on decode.
    let mut dup_out = out.clone();
    dup_out.filter_keys = vec![(1, 64), (1, 0)];
    let dup_req = WireMessage::RunStage {
        job_id: 1,
        stage_id: 2,
        worker_id: 0,
        num_workers: 1,
        plan: PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        },
        stage_scans: vec![],
        outgoing: Some(dup_out),
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        stream_results: false,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    assert!(WireMessage::decode(&dup_req.encode()).is_err());

    let mut over_out = out;
    over_out.filter_keys = vec![
        (0, KeyRange::MAX_WORDS as u32),
        (1, KeyRange::MAX_WORDS as u32),
    ];
    let over_req = WireMessage::RunStage {
        job_id: 1,
        stage_id: 2,
        worker_id: 0,
        num_workers: 1,
        plan: PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        },
        stage_scans: vec![],
        outgoing: Some(over_out),
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        stream_results: false,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    assert!(WireMessage::decode(&over_req.encode()).is_err());

    // BucketStat multi-key roundtrip (2 equality bitsets + 1 range-only key).
    let mut k0 = KeyRange {
        words: vec![0; 64],
        ..Default::default()
    };
    k0.insert(10, None);
    k0.insert(200, None);
    let mut k2 = KeyRange {
        words: vec![0; 64],
        ..Default::default()
    };
    k2.insert(2451180, None);
    k2.insert(2451544, None);
    let mut k5 = KeyRange::default();
    k5.insert(1, None);
    k5.insert(100, None);
    let resp = WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats: vec![BucketStat {
            key_ranges: vec![(0, k0.clone()), (2, k2.clone()), (5, k5.clone())],
            bucket_id: 0,
            rows: 2,
            bytes: 32,
            digest: 0,
            output: None,
        }],
    };
    let WireMessage::StageResult { bucket_stats, .. } =
        WireMessage::decode(&resp.encode()).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(
        bucket_stats[0].key_ranges,
        vec![(0, k0.clone()), (2, k2), (5, k5.clone())]
    );

    let wrap_stats = |bucket_stats: Vec<BucketStat>| WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats,
    };

    // read_bucket_stats rejects > MAX_FILTER_KEYS entries.
    let too_many_ranges: Vec<_> = (0..=(KeyRange::MAX_FILTER_KEYS as u32))
        .map(|s| (s, k5.clone()))
        .collect();
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![BucketStat {
                key_ranges: too_many_ranges,
                bucket_id: 0,
                rows: 1,
                bytes: 8,
                digest: 0,
                output: None,
            }])
            .encode()
        )
        .is_err()
    );

    // read_bucket_stats rejects duplicate slots.
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![BucketStat {
                key_ranges: vec![(0, k5.clone()), (0, k5.clone())],
                bucket_id: 0,
                rows: 1,
                bytes: 8,
                digest: 0,
                output: None,
            }])
            .encode()
        )
        .is_err()
    );

    // read_bucket_stats rejects total non-empty ring capacity > MAX_WORDS.
    let mut big = KeyRange {
        words: vec![0; KeyRange::MAX_WORDS],
        ..Default::default()
    };
    big.insert(1, None);
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![BucketStat {
                key_ranges: vec![(0, big.clone()), (1, big)],
                bucket_id: 0,
                rows: 1,
                bytes: 8,
                digest: 0,
                output: None,
            }])
            .encode()
        )
        .is_err()
    );

    // read_bucket_stats rejects non-empty key_ranges on more than one BucketStat.
    assert!(
        WireMessage::decode(
            &wrap_stats(vec![
                BucketStat {
                    key_ranges: vec![(0, k0)],
                    bucket_id: 0,
                    rows: 1,
                    bytes: 8,
                    digest: 0,
                    output: None,
                },
                BucketStat {
                    key_ranges: vec![(1, k5)],
                    bucket_id: 1,
                    rows: 1,
                    bytes: 8,
                    digest: 0,
                    output: None,
                },
            ])
            .encode()
        )
        .is_err()
    );
}

#[test]
fn partial_window_decode_rejects_unordered_or_filtered_ranking() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;

    let input_schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let out_schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("rn", DataType::Int64, false),
    ]);
    let encode_and_decode = |order_by: Vec<SortExpr>, filter: Option<Box<goose_ir::Expr>>| {
        let plan = PhysicalPlan::Window {
            input: Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: input_schema.clone(),
            }),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::Rank,
                args: vec![],
                partition_by: vec![],
                order_by,
                frame: None,
                filter,
                output_name: "rn".into(),
                data_type: DataType::Int64,
            }],
            partition_limit: Some(5),
            partial: true,
            schema: out_schema.clone(),
        };
        let mut w = BufWriter::new();
        encode_physical_plan(&mut w, &plan);
        decode_physical_plan(&mut BufReader::new(&w.buf))
    };

    // Valid ordered, unfiltered partial ranking Window roundtrips cleanly.
    let order = vec![SortExpr::new(goose_ir::col("x"), true, false)];
    assert!(encode_and_decode(order.clone(), None).is_ok());
    // Empty order_by must be rejected on decode.
    assert!(encode_and_decode(vec![], None).is_err());
    // Filtered ranking Window must be rejected on decode.
    assert!(encode_and_decode(order, Some(Box::new(goose_ir::lit(true)))).is_err());
}

#[test]
fn pruned_partial_rollup_roundtrips_and_rejects_invalid_specs() {
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;

    use crate::operators::hash_agg::HashAggMode;
    use crate::operators::hash_agg::RollupPruneSpec;

    let base_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]);
    let expand_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]);
    let final_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let expand = PhysicalPlan::Expand {
        input: Box::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: base_schema,
        }),
        projections: vec![
            vec![
                goose_ir::col("k0"),
                goose_ir::col("k1"),
                goose_ir::lit(0i64),
                goose_ir::col("v"),
            ],
            vec![
                goose_ir::col("k0"),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(1i64),
                goose_ir::col("v"),
            ],
            vec![
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(2i64),
                goose_ir::col("v"),
            ],
        ],
        schema: expand_schema.clone(),
    };
    let valid_win = WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![goose_ir::col("k0")],
        order_by: vec![SortExpr::new(goose_ir::col("total"), false, false)],
        frame: None,
        filter: None,
        output_name: "rk".into(),
        data_type: DataType::Int64,
    };
    let agg_expr = Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![goose_ir::col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
    };
    let roundtrip = |spec: RollupPruneSpec, default_groups: Vec<Vec<ScalarValue>>| {
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(expand.clone()),
            group_exprs: vec![
                goose_ir::col("k0"),
                goose_ir::col("k1"),
                goose_ir::col("gid"),
            ],
            aggr_exprs: vec![agg_expr.clone()],
            mode: HashAggMode::RollupPrunedPartial(Box::new(spec)),
            default_groups,
            default_key_positions: vec![],
            schema: expand_schema.clone(),
        };
        let mut w = BufWriter::new();
        encode_physical_plan(&mut w, &plan);
        decode_physical_plan(&mut BufReader::new(&w.buf))
    };

    let valid_spec = RollupPruneSpec {
        final_schema: final_schema.clone(),
        complete_levels: 2,
        window_exprs: vec![valid_win.clone()],
        partition_limit: 5,
    };
    assert!(roundtrip(valid_spec.clone(), vec![]).is_ok());

    // complete_levels == 0 or >= projections.len() rejected.
    let mut bad = valid_spec.clone();
    bad.complete_levels = 0;
    assert!(roundtrip(bad, vec![]).is_err());
    let mut bad = valid_spec.clone();
    bad.complete_levels = 3;
    assert!(roundtrip(bad, vec![]).is_err());

    // partition_limit == 0 rejected.
    let mut bad = valid_spec.clone();
    bad.partition_limit = 0;
    assert!(roundtrip(bad, vec![]).is_err());

    // Unordered or filtered window rejected.
    let mut bad = valid_spec.clone();
    bad.window_exprs[0].order_by.clear();
    assert!(roundtrip(bad, vec![]).is_err());
    let mut bad = valid_spec.clone();
    bad.window_exprs[0].filter = Some(Box::new(goose_ir::lit(true)));
    assert!(roundtrip(bad, vec![]).is_err());

    // final_schema length or key type mismatch rejected.
    let mut bad = valid_spec.clone();
    bad.final_schema = Schema::new(final_schema.fields[..3].to_vec());
    assert!(roundtrip(bad, vec![]).is_err());
    let mut bad = valid_spec.clone();
    bad.final_schema.fields[0].data_type = DataType::Utf8;
    assert!(roundtrip(bad, vec![]).is_err());

    // Partial pruned rollup cannot synthesize default groups.
    assert!(
        roundtrip(
            valid_spec,
            vec![vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(2),
            ]]
        )
        .is_err()
    );
}

#[test]
fn dense_bloom_admission_tracks_rejected_probes_and_preserves_members() {
    // About 1.45 bits/key. Most bits are set, yet many misses still
    // fail at least one of the three probes.
    const N: u64 = 45_000;
    let mut words = vec![0; 1024];
    let hash = |i| goose_ir::hash::hash_u64(i * 31);
    for i in 0..N {
        goose_vector::BloomFilter::insert_block_hash(&mut words, hash(i));
    }
    let ones: u32 = words.iter().map(|w| w.count_ones()).sum();
    assert!(ones > 48 * 1024);
    let range = |words| KeyRange::from_shared(0, (N * 31) as i64, u64::MAX, words, None);
    let set = range(words).into_scan_set(0).unwrap();
    let bloom = goose_vector::BloomFilter::from_blocks(set.words);
    assert!((0..N).all(|i| bloom.might_contain_hash(hash(i))));
    let misses = (N..2 * N)
        .filter(|&i| !bloom.might_contain_hash(hash(i)))
        .count();
    assert!(misses > N as usize / 4, "{misses}");
    // Same average density can be useless when whole blocks are full.
    let mut skewed = vec![u64::MAX; 1024];
    skewed[900..].fill(0);
    assert!(range(skewed).into_scan_set(0).is_none());
    assert!(range(vec![u64::MAX; 1024]).into_scan_set(0).is_none());
}

#[test]
fn key_range_keeps_tens_of_millions_of_keys_below_bloom_saturation() {
    // 32M distinct keys saturated the former 1M-word ring past the 75% cutoff.
    const KEYS: i64 = 32_000_000;
    let words = KeyRange::capacity(Some(KEYS as f64));
    assert_eq!(words, 1 << 23);
    let shared: Vec<std::sync::atomic::AtomicU64> = (0..words)
        .map(|_| std::sync::atomic::AtomicU64::new(0))
        .collect();
    let key = |i: i64| i.wrapping_mul(7_919) + 1;
    (0..KEYS).for_each(|i| KeyRange::insert_shared(&shared, key(i)));
    let words: Vec<u64> = shared
        .into_iter()
        .map(std::sync::atomic::AtomicU64::into_inner)
        .collect();
    let ones: u64 = words.iter().map(|w| u64::from(w.count_ones())).sum();
    assert!(ones * 2 < words.len() as u64 * 64, "{ones} bits set");
    let range = KeyRange::from_shared(key(0), key(KEYS - 1), u64::MAX, words, None);
    let set = range
        .into_scan_set(0)
        .expect("an unsaturated Bloom survives");
    assert!(set.is_bloom);
    assert_eq!(set.words.len(), 1 << 23);
    let bloom = goose_vector::BloomFilter::from_blocks(set.words);
    assert!(
        (0..KEYS)
            .step_by(997)
            .all(|i| bloom.might_contain_hash(goose_ir::hash::hash_u64(key(i) as u64)))
    );
}

#[test]
fn explicit_bloom_memberships_round_trip_untruncated_with_several_scan_sets() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    // A small observed span inside a large shared Bloom ring.
    let keys: Vec<i64> = (1_000..1_400).step_by(7).collect();
    let mut bloom = KeyRange {
        words: vec![0; 1 << 15],
        is_bloom: true,
        ..Default::default()
    };
    let mut exact = KeyRange {
        words: vec![0; 64],
        ..Default::default()
    };
    for &k in &keys {
        bloom.insert(k, None);
        exact.insert(k * 2, None);
    }
    assert!(!exact.is_bloom);
    let msg = WireMessage::StageResult {
        task_path: None,
        progress: Default::default(),
        batches_bytes: vec![],
        profile: ExecutionProfileNode {
            kind: ProfileOperatorKind::Other,
            rf_meta: Default::default(),
            operator: "source".into(),
            metrics: Default::default(),
            children: vec![],
        },
        peak_memory_bytes: 0,
        effective_memory_limit_bytes: None,
        bucket_stats: vec![BucketStat {
            key_ranges: vec![(0, bloom.clone()), (1, exact.clone())],
            bucket_id: 0,
            rows: keys.len() as u64,
            bytes: 8,
            digest: 0,
            output: None,
        }],
    };
    let WireMessage::StageResult {
        mut bucket_stats, ..
    } = WireMessage::decode(&msg.encode()).unwrap()
    else {
        unreachable!()
    };
    let ranges = std::mem::take(&mut bucket_stats[0].key_ranges);
    assert_eq!(ranges, vec![(0, bloom), (1, exact)]);
    let mut spec = TableScanSpec::new(
        "t",
        Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int32, true),
        ]),
    );
    for (slot, range) in ranges {
        spec.key_sets.extend(range.into_scan_set(slot as usize));
    }
    assert_eq!(spec.key_sets.len(), 2);
    assert!(spec.key_sets[0].is_bloom);
    assert_eq!(spec.key_sets[0].words.len(), 1 << 15);
    assert!(!spec.key_sets[1].is_bloom);
    let mut wire = BufWriter::new();
    encode_physical_plan(&mut wire, &PhysicalPlan::Scan { spec: spec.clone() });
    let PhysicalPlan::Scan { spec: decoded } =
        decode_physical_plan(&mut BufReader::new(&wire.buf)).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(decoded, spec);
    for (set, ty, scale) in [
        (&decoded.key_sets[0], DataType::Int64, 1),
        (&decoded.key_sets[1], DataType::Int32, 2),
    ] {
        let rf =
            goose_vector::RuntimeFilter::from_exchange_keys(decoded.schema.field(set.slot), set);
        assert_eq!(rf.is_exact(), !set.is_bloom);
        let values: Vec<_> = keys
            .iter()
            .map(|&k| match ty {
                DataType::Int32 => ScalarValue::Int32((k * scale) as i32),
                _ => ScalarValue::Int64(k * scale),
            })
            .collect();
        let vector = goose_vector::Vector::from_scalars(&ty, &values).unwrap();
        assert_eq!(rf.eval_on_vector(&vector, None).active_count(), keys.len());
    }
}

#[test]
fn scan_memberships_reject_excess_count_total_words_and_bad_bloom_rings() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScanKeySet;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    let width = KeyRange::MAX_FILTER_KEYS + 1;
    let schema = Schema::new(
        (0..width)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect(),
    );
    let set = |slot, is_bloom, words: usize| ScanKeySet {
        slot,
        base: 0,
        max: 64 * words as i64 - 1,
        is_bloom,
        words: std::sync::Arc::new(vec![1; words]),
    };
    let roundtrip = |key_sets: Vec<ScanKeySet>| {
        let mut spec = TableScanSpec::new("t", schema.clone());
        spec.key_sets = key_sets;
        let mut wire = BufWriter::new();
        encode_physical_plan(&mut wire, &PhysicalPlan::Scan { spec });
        decode_physical_plan(&mut BufReader::new(&wire.buf))
    };
    assert!(roundtrip((0..width - 1).map(|i| set(i, false, 2)).collect()).is_ok());
    assert!(roundtrip((0..width).map(|i| set(i, false, 2)).collect()).is_err());
    assert!(roundtrip(vec![set(0, false, 2), set(0, false, 2)]).is_err());
    // A Bloom ring is any non-empty power of two, independent of its span.
    let mut small_span = set(0, true, 1 << 10);
    small_span.max = 200;
    assert!(roundtrip(vec![small_span.clone()]).is_ok());
    small_span.words = std::sync::Arc::new(vec![1; 3 << 8]);
    assert!(roundtrip(vec![small_span]).is_err());
    let half = KeyRange::MAX_WORDS / 2;
    assert!(roundtrip(vec![set(0, true, half), set(1, true, half)]).is_ok());
    assert!(
        roundtrip(vec![
            set(0, true, half),
            set(1, true, half),
            set(2, true, 1)
        ])
        .is_err()
    );
}

#[test]
fn coalesce_shuffle_segments_and_mixed_incoming_exchanges_roundtrip() {
    let coalesce = WireMessage::CoalesceShuffleSegments {
        job_id: 99,
        exchange_id: 7,
        output_attempt: 500,
        output_fragment: 2,
        num_buckets: 64,
        bucket_owners: (0..64).map(|b| b / 4).collect(),
        input_runs: vec![
            ChunkRun {
                attempt: 101,
                fragment: 0,
                bucket: 3,
                count: 5,
            },
            ChunkRun {
                attempt: 102,
                fragment: 1,
                bucket: 3,
                count: 4,
            },
        ],
        object_store: ObjectStoreShuffleSpec {
            shuffle_uri: "file:///tmp/shuffle-test".into(),
            credentials: vec![],
        },
        memory_limit_bytes: Some(128 << 20),
        deadline: Default::default(),
    };
    let WireMessage::CoalesceShuffleSegments {
        job_id,
        exchange_id,
        output_attempt,
        output_fragment,
        num_buckets,
        bucket_owners,
        input_runs,
        object_store,
        memory_limit_bytes,
        ..
    } = WireMessage::decode(&coalesce.encode()).unwrap()
    else {
        panic!("expected CoalesceShuffleSegments");
    };
    assert_eq!(job_id, 99);
    assert_eq!(exchange_id, 7);
    assert_eq!(output_attempt, 500);
    assert_eq!(output_fragment, 2);
    assert_eq!(num_buckets, 64);
    assert_eq!(bucket_owners.len(), 64);
    assert_eq!(input_runs.len(), 2);
    assert_eq!(object_store.shuffle_uri, "file:///tmp/shuffle-test");
    assert_eq!(memory_limit_bytes, Some(128 << 20));

    let result = WireMessage::CoalescedShuffleResult {
        runs: vec![ChunkRun {
            attempt: 500,
            fragment: 2,
            bucket: 3,
            count: 9,
        }],
    };
    let WireMessage::CoalescedShuffleResult { runs } =
        WireMessage::decode(&result.encode()).unwrap()
    else {
        panic!("expected CoalescedShuffleResult");
    };
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].count, 9);

    let mixed = WireMessage::RunStage {
        job_id: 99,
        stage_id: 3,
        worker_id: 1,
        num_workers: 4,
        plan: PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        },
        stage_scans: vec![],
        outgoing: None,
        incoming_shuffle: Some(ObjectStoreShuffleSpec {
            shuffle_uri: "file:///tmp/shuffle-test".into(),
            credentials: vec![],
        }),
        incoming_object_store_exchanges: vec![7, 11],
        incoming_exchanges: vec![],
        stream_results: false,
        split_policy: None,
        memory_limit_bytes: None,
        deadline: Default::default(),
        max_scan_bytes: None,
        tenant: Default::default(),
    };
    let WireMessage::RunStage {
        incoming_object_store_exchanges,
        ..
    } = WireMessage::decode(&mixed.encode()).unwrap()
    else {
        panic!("expected RunStage");
    };
    assert_eq!(incoming_object_store_exchanges, vec![7, 11]);
}
