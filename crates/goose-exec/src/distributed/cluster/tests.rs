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
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::encode_row_vector_chunk;
use parking_lot::Mutex;

use super::Coordinator;
use super::SHARED_EXCHANGE;
use super::WorkerNode;
use super::coordinator::run_workers;
use super::exchange_stream::StageExchanges;
use super::worker::handle_worker_request;
use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::send_rpc;
use crate::distributed::transport::start_listener;
use crate::planner::PhysicalPlan;

#[test]
fn registration_advertises_the_capacity_enforced_by_each_worker() {
    for drivers in [1, 2, 16, 64] {
        let worker = WorkerNode::start(
            "127.0.0.1:0",
            ExecutionConfig::default().with_num_drivers(drivers),
        )
        .unwrap();
        let WireMessage::Pong {
            instance_id,
            slot_capacity,
            cpu_cores,
            ..
        } = send_rpc(&worker.addr(), &WireMessage::ping()).unwrap()
        else {
            panic!("expected worker handshake")
        };
        let WireMessage::WorkerSlots {
            instance_id: observed,
            snapshot,
        } = send_rpc(
            &worker.addr(),
            &WireMessage::ReadWorkerSlots { after: u64::MAX },
        )
        .unwrap()
        else {
            panic!("expected slot snapshot")
        };
        assert_eq!(instance_id, observed);
        assert_eq!(cpu_cores as usize, worker.cpu_cores());
        assert!(worker.cpu_cores() <= super::super::transport::host_cpus());
        assert_eq!(snapshot.capacity, slot_capacity as usize);
        assert_eq!(
            snapshot.capacity,
            crate::distributed::worker_capacity(drivers, None)
        );
        assert_eq!((snapshot.occupied, snapshot.pending), (0, 0));
    }
}

#[test]
fn prepared_consumer_rejects_replacement_at_the_same_address() {
    let mut original = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addr = original.addr();
    let rpc = |msg: &WireMessage| send_rpc(&addr, msg);
    let stage = super::PREPARED_STAGE | 1;
    let open_job = WireMessage::OpenJob {
        profile_shuffle: false,
        scan_credit: None,
        job_id: 81,
        read_limits: Default::default(),
    };
    let prepare = WireMessage::PreparePipelineStage {
        job_id: 81,
        stage_id: stage,
        reserve: true,
        tenant: Default::default(),
        deadline: Default::default(),
    };
    let open_exchange = WireMessage::OpenStreamExchange {
        job_id: 81,
        exchange_id: 7,
        expected_producers: 1,
        credit_window_bytes: 4096,
    };
    let run = WireMessage::RunStage {
        job_id: 81,
        stage_id: stage,
        worker_id: 0,
        num_workers: 1,
        plan: PhysicalPlan::ExchangeSource {
            has_filter_or_reduction: false,
            estimated_base_rows: None,
            exchange_id: 7,
            schema: goose_ir::Schema::empty(),
        },
        incoming_exchanges: vec![super::IncomingExchangeSpec::assigned(7, 1, false, vec![0])],
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        outgoing: None,
        stream_results: false,
        stage_scans: Vec::new(),
        split_policy: None,
        deadline: Default::default(),
        tenant: Default::default(),
        max_scan_bytes: None,
        memory_limit_bytes: None,
    };
    rpc(&open_job).unwrap();
    assert!(
        matches!(rpc(&prepare).unwrap(), WireMessage::Pong {instance_id, ..} if instance_id == original.instance_id())
    );
    rpc(&open_exchange).unwrap();
    original.stop();
    let replacement = WorkerNode::start(&addr, ExecutionConfig::default()).unwrap();
    assert_ne!(original.instance_id(), replacement.instance_id());
    // A producer can reach the replacement before the consumer RPC. Its failure
    // must also permit pre-publication replay.
    let stream = crate::distributed::protocol::ShuffleStreamId {
        job: 81,
        exchange: 7,
        producer: 0,
    };
    let err = replacement
        .state
        .inbox
        .mux_open(stream, 1, 4096, |_| {})
        .err()
        .unwrap();
    assert_eq!(err.code, goose_ir::ErrorCode::Transport);
    let finish = WireMessage::FinishShuffleStream {
        job_id: 81,
        exchange_id: 7,
        producer_id: 0,
    };
    assert_eq!(
        rpc(&finish).unwrap_err().code,
        goose_ir::ErrorCode::Transport
    );
    rpc(&open_job).unwrap();
    assert_eq!(rpc(&run).unwrap_err().code, goose_ir::ErrorCode::Transport);
    // Even a freshly opened exchange does not recreate the other generation's seat.
    rpc(&open_exchange).unwrap();
    assert_eq!(rpc(&run).unwrap_err().code, goose_ir::ErrorCode::Transport);
    rpc(&WireMessage::ClearJob { job_id: 81 }).unwrap();
    rpc(&open_job).unwrap();
    rpc(&prepare).unwrap();
    assert_eq!(rpc(&run).unwrap_err().code, goose_ir::ErrorCode::Transport);
    rpc(&WireMessage::ClearJob { job_id: 81 }).unwrap();
}

#[test]
fn draining_one_job_reports_other_worker_reservations() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let rpc = |msg| send_rpc(&worker.addr(), &msg).unwrap();
    for job_id in [71, 72] {
        rpc(WireMessage::OpenJob {
            profile_shuffle: false,
            scan_credit: None,
            job_id,
            read_limits: Default::default(),
        });
    }
    assert!(matches!(
        rpc(WireMessage::PreparePipelineStage {
            job_id: 72,
            stage_id: 1,
            reserve: true,
            tenant: Default::default(),
            deadline: Default::default(),
        }),
        WireMessage::Ack
    ));
    assert!(
        matches!(rpc(WireMessage::ClearJob { job_id: 71 }), WireMessage::Pong { instance_id, active_tasks: 1, .. } if instance_id == worker.instance_id())
    );
    assert!(
        matches!(rpc(WireMessage::ClearJob { job_id: 72 }), WireMessage::Pong { instance_id, active_tasks: 0, .. } if instance_id == worker.instance_id())
    );
}

#[test]
fn independent_stages_overlap_and_preserve_branch_order() {
    use std::sync::mpsc::sync_channel;

    use goose_ir::Schema;
    let catalog = HashMap::new();
    let stages = StageExchanges::new(&catalog, None);
    let mut plan = PhysicalPlan::Union {
        inputs: [false, true]
            .map(|flag| PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::EmptyRelation {
                    produce_one_row: flag,
                    schema: Schema::empty(),
                }),
                partitioning: Partitioning::Single,
            })
            .to_vec(),
        schema: Schema::empty(),
    };
    let (tx, rx) = sync_channel(1);
    let rx = Mutex::new(rx);
    let ids = Mutex::new([0; 2]);
    stages
        .resolve(
            &mut plan,
            4,
            &super::stage_layout::Layouts::new(None, 0),
            &|inner, id, _| {
                let PhysicalPlan::EmptyRelation {
                    produce_one_row, ..
                } = inner
                else {
                    unreachable!()
                };
                ids.lock()[usize::from(*produce_one_row)] = id;
                if *produce_one_row {
                    rx.lock()
                        .recv_timeout(std::time::Duration::from_secs(3))
                        .map_err(|e| DistributedError::internal(e.to_string()))?;
                } else {
                    tx.send(()).unwrap();
                }
                Ok(())
            },
        )
        .unwrap();
    let PhysicalPlan::Union { inputs, .. } = plan else {
        unreachable!()
    };
    assert_ne!(ids.lock()[0], 0);
    for (branch, id) in inputs.iter().zip(*ids.lock()) {
        assert!(
            matches!(branch, PhysicalPlan::ExchangeSource { exchange_id, .. } if *exchange_id == id)
        );
    }
    assert_eq!(stages.single.lock().len(), 2);
}

#[test]
fn concurrent_cte_consumers_observe_one_initialization_and_the_same_error() {
    use goose_ir::Schema;
    for fail in [false, true] {
        let catalog = HashMap::new();
        let stages = StageExchanges::new(&catalog, None);
        let leaf = PhysicalPlan::CteRef {
            id: 8,
            schema: Schema::empty(),
            partitioning: None,
        };
        let mut plan = PhysicalPlan::WithCtes {
            ctes: vec![crate::planner::PhysicalCteDef {
                id: 8,
                plan: PhysicalPlan::EmptyRelation {
                    produce_one_row: true,
                    schema: Schema::empty(),
                },
            }],
            body: Box::new(PhysicalPlan::Union {
                inputs: vec![leaf; 6],
                schema: Schema::empty(),
            }),
        };
        let count = AtomicUsize::new(0);
        let result = stages.resolve(
            &mut plan,
            4,
            &super::stage_layout::Layouts::new(None, 0),
            &|_, _, _| {
                count.fetch_add(1, Ordering::Relaxed);
                if fail {
                    Err(DistributedError::internal("CTE producer failed"))
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(stages.cancelled.load(Ordering::Acquire), fail);
        if fail {
            assert_eq!(result.unwrap_err().message, "CTE producer failed");
        } else {
            result.unwrap();
            let PhysicalPlan::Union { inputs, .. } = plan else {
                unreachable!()
            };
            assert!(inputs.iter().all(|p| matches!(
                p,
                PhysicalPlan::ExchangeSource { exchange_id, .. } if *exchange_id == 1 | SHARED_EXCHANGE
            )));
        }
    }
}

#[test]
fn shared_ctes_bind_nested_names_and_reject_only_reachable_cycles() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;

    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let reference = |id| PhysicalPlan::CteRef {
        id,
        schema: schema.clone(),
        partitioning: None,
    };
    let value = |v| PhysicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(v)]],
    };
    let define = |id, plan| crate::planner::PhysicalCteDef { id, plan };
    let union = |inputs| PhysicalPlan::Union {
        inputs,
        schema: schema.clone(),
    };
    let inner = PhysicalPlan::WithCtes {
        ctes: vec![define(7, reference(7)), define(8, value(2))],
        body: Box::new(union(vec![reference(7), reference(8)])),
    };
    let outer = PhysicalPlan::WithCtes {
        ctes: vec![define(7, value(1)), define(9, reference(9))],
        body: Box::new(union(vec![reference(7), inner, reference(7)])),
    };
    let cyclic = PhysicalPlan::WithCtes {
        ctes: vec![define(9, reference(9))],
        body: Box::new(reference(9)),
    };
    for num_workers in [1, 2] {
        let cfg = ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers });
        let (batches, profile) = Coordinator::execute(&outer, &cfg, &HashMap::new()).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        rows.sort();
        assert_eq!(rows, [1, 1, 1, 2].map(|v| vec![ScalarValue::Int64(v)]));
        if num_workers == 1 {
            assert!(profile.exchange_profiles.is_empty());
        }
        let error = Coordinator::execute(&cyclic, &cfg, &HashMap::new()).unwrap_err();
        assert!(error.to_string().contains("cyclic CTE"));
    }
}

#[test]
fn shared_hash_cte_stays_on_its_producer_workers_without_remote_pushes() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;
    let base = ExecutionConfig::default().with_num_drivers(2);
    let mut workers = Vec::new();
    let mut observed = Vec::new();
    let mut endpoints = Vec::new();
    let shared = Arc::new(AtomicUsize::new(0));
    let other = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    for _ in 0..3 {
        let worker = WorkerNode::start("127.0.0.1:0", base.clone()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        endpoints.push(listener.local_addr().unwrap().to_string());
        let (st, sh, cte, hash) = (
            worker.state.clone(),
            stop.clone(),
            shared.clone(),
            other.clone(),
        );
        observed.push(
            start_listener(listener, stop.clone(), false, move |msg| {
                if let WireMessage::PushShuffleChunk { exchange_id, .. } = &msg {
                    if exchange_id & SHARED_EXCHANGE != 0 {
                        &cte
                    } else {
                        &hash
                    }
                    .fetch_add(1, Ordering::Relaxed);
                }
                match &msg {
                    WireMessage::ReadCommittedChunk { .. } => {
                        hash.fetch_add(1, Ordering::Relaxed);
                    }
                    WireMessage::ReadCommittedChunks { keys, .. } => {
                        hash.fetch_add(keys.len(), Ordering::Relaxed);
                    }
                    _ => {}
                }
                handle_worker_request(msg, &st, &sh)
            })
            .unwrap(),
        );
        workers.push(worker);
    }
    let cfg = base.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: endpoints,
    });
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let source = PhysicalPlan::Values {
        schema: schema.clone(),
        rows: (0..90).map(|k| vec![ScalarValue::Int64(k)]).collect(),
    };
    let hash = PhysicalPlan::Exchange {
        input: Box::new(source),
        partitioning: Partitioning::Hash(vec![col("k")], 3),
    };
    let c = PhysicalPlan::CteRef {
        id: 1,
        schema: schema.clone(),
        partitioning: None,
    };
    let union = PhysicalPlan::WithCtes {
        ctes: vec![crate::planner::PhysicalCteDef { id: 1, plan: hash }],
        body: Box::new(PhysicalPlan::Union {
            inputs: vec![c.clone(), c],
            schema,
        }),
    };
    let (batches, _) = Coordinator::execute(&union, &cfg, &HashMap::new()).unwrap();
    let mut got = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
        .collect::<Vec<_>>();
    got.sort();
    let want = (0..90)
        .flat_map(|k| std::iter::repeat_n(vec![ScalarValue::Int64(k)], 2))
        .collect::<Vec<_>>();
    assert_eq!(got, want);
    assert!(other.load(Ordering::Relaxed) > 0);
    assert_eq!(shared.load(Ordering::Relaxed), 0);
    stop.store(true, Ordering::Release);
    for h in observed {
        h.thread().unpark();
        h.join().unwrap();
    }
}

#[test]
fn single_worker_stage_uses_the_callers_context() {
    let caller = std::thread::current().id();
    let ids = run_workers(&Mutex::new(None), 1, &["one".into()], 1, |i, _| {
        Ok((i, std::thread::current().id()))
    })
    .unwrap();
    assert_eq!(ids, [(0, caller)]);
}

#[test]
fn first_worker_error_cancels_sibling_before_its_stage_returns() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addr = worker.addr();
    send_rpc(
        &addr,
        &WireMessage::OpenJob {
            profile_shuffle: false,
            scan_credit: None,
            job_id: 77,
            read_limits: Default::default(),
        },
    )
    .unwrap();
    let flag = worker.state.inbox.flag(77).unwrap();
    let start = Instant::now();
    let result = run_workers(&Mutex::new(None), 77, &[addr.clone(), addr], 2, |i, _| {
        if i == 1 {
            return Err(DistributedError::internal("first stage error"));
        }
        while !flag.load(Ordering::Acquire) {
            assert!(start.elapsed() < std::time::Duration::from_secs(4));
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        Ok(())
    });
    assert_eq!(result.unwrap_err().message, "first stage error");
    assert!(worker.state.inbox.flag(77).is_err());
}

#[test]
fn over_limit_wire_push_keeps_worker_reachable_and_late_chunks_are_rejected() {
    let config = ExecutionConfig {
        worker_inbox_limit_bytes: 1,
        ..Default::default()
    };
    let worker = WorkerNode::start("127.0.0.1:0", config).unwrap();
    let addr = worker.addr();
    send_rpc(
        &addr,
        &WireMessage::OpenJob {
            profile_shuffle: false,
            scan_credit: None,
            job_id: 5,
            read_limits: Default::default(),
        },
    )
    .unwrap();
    let batch =
        RowVector::new_with_rows(Arc::new(goose_ir::Schema::empty()), Vec::new(), 3).unwrap();
    let push = WireMessage::PushShuffleChunk {
        job_id: 5,
        exchange_id: 1,
        bucket_id: 0,
        chunk_bytes: encode_row_vector_chunk(&[batch]),
    };
    assert!(
        send_rpc(&addr, &push)
            .unwrap_err()
            .message
            .contains("Worker shuffle inbox memory limit exceeded")
    );
    assert!(matches!(
        send_rpc(&addr, &WireMessage::ping()),
        Ok(WireMessage::Pong { .. })
    ));
    send_rpc(&addr, &WireMessage::CancelJob { job_id: 5 }).unwrap();
    assert_eq!(
        send_rpc(&addr, &push).unwrap_err().code,
        goose_ir::ErrorCode::Transport
    );
}

#[test]
fn direct_worker_explains_registration_version_mismatch() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let wrong = super::super::protocol::PROTOCOL_VERSION + 1;
    let err = send_rpc(&worker.addr(), &WireMessage::Ping { version: wrong }).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    assert!(
        err.message
            .contains("Incompatible distributed protocol version")
    );
    assert!(matches!(
        send_rpc(&worker.addr(), &WireMessage::ping()).unwrap(),
        WireMessage::Pong { .. }
    ));
}

#[test]
fn idle_connections_do_not_block_worker_or_credit_server_shutdown() {
    use std::io::Read;
    use std::net::TcpStream;
    use std::time::Duration;
    let mut worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let split = Coordinator::default()
        .register_credit_job(1, &[worker.addr()])
        .unwrap()
        .unwrap();
    let mut a = TcpStream::connect(worker.addr()).unwrap();
    let mut b = TcpStream::connect(&split.server.endpoint.addr).unwrap();
    crate::distributed::transport::write_frame(&mut a, &WireMessage::ping()).unwrap();
    assert!(matches!(
        crate::distributed::transport::read_frame(&mut a),
        Ok(WireMessage::Pong { .. })
    ));
    crate::distributed::transport::write_frame(
        &mut b,
        &WireMessage::ChargeScanBytes {
            worker: worker.addr(),
            job_id: 1,
            bytes: 1,
            desired_bytes: 2,
            refund_bytes: 0,
        },
    )
    .unwrap();
    assert!(matches!(
        crate::distributed::transport::read_frame(&mut b),
        Ok(WireMessage::ScanCreditGranted { granted_bytes: 2 })
    ));
    let start = Instant::now();
    worker.stop();
    drop(split);
    for stream in [&mut a, &mut b] {
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        assert_eq!(stream.read(&mut [0]).unwrap(), 0);
    }
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[test]
fn terminal_read_replays_its_original_shard_on_a_survivor() {
    let cfg = ExecutionConfig::default().with_num_drivers(1);
    let survivor = WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let failures = Arc::new(AtomicUsize::new(0));
    let seen = failures.clone();
    let worker = WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap();
    let state = worker.state.clone();
    let shutting_down = stop.clone();
    let server = start_listener(listener, stop.clone(), false, move |msg| {
        if matches!(msg, WireMessage::RunStage { .. })
            && seen
                .compare_exchange(0, 1, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            return WireMessage::error(goose_ir::ErrorCode::Transport, "Worker lost during stage");
        }
        handle_worker_request(msg, &state, &shutting_down)
    })
    .unwrap();
    let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: vec![addr, survivor.addr()],
    });
    let plan = PhysicalPlan::Values {
        schema: goose_ir::Schema::new(vec![goose_ir::Field::new(
            "k",
            goose_ir::DataType::Int64,
            false,
        )]),
        rows: (0..151)
            .map(|k| vec![goose_ir::ScalarValue::Int64(k)])
            .collect(),
    };
    let result = Coordinator::execute(&plan, &cfg, &HashMap::new());
    stop.store(true, Ordering::Release);
    server.thread().unpark();
    server.join().unwrap();
    let (batches, _) = result.unwrap();
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
        .collect();
    rows.sort();
    let PhysicalPlan::Values { rows: expected, .. } = plan else {
        unreachable!()
    };
    assert_eq!(rows, expected);
    assert_eq!(failures.load(Ordering::Relaxed), 1);
}

#[test]
fn direct_exchange_loss_retries_once_materialized_and_respects_cancellation() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;

    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let values: Vec<_> = (0..8).map(|i| vec![ScalarValue::Int64(i)]).collect();
    let edge = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Values {
            schema: schema.clone(),
            rows: values.clone(),
        }),
        partitioning: Partitioning::RoundRobin(2),
    };
    let plan = PhysicalPlan::Union {
        inputs: vec![edge.clone(), edge],
        schema,
    };
    #[derive(Clone, Copy, PartialEq)]
    enum Failure {
        Producer,
        Cancel,
        LostConsumer,
        LostConsumerAndRetry,
    }
    for failure in [
        Failure::Producer,
        Failure::Cancel,
        Failure::LostConsumer,
        Failure::LostConsumerAndRetry,
    ] {
        let cfg = ExecutionConfig::default().with_num_drivers(2);
        let jobs = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(AtomicBool::new(false));
        let mut proxies = Vec::new();
        for _ in 0..2 {
            let worker = WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let jobs = jobs.clone();
            let state = worker.state.clone();
            let stopped = stop.clone();
            let cancel = cancel.clone();
            let mux = crate::distributed::transport::mux::MuxServer::new(
                state.inbox.clone(),
                cfg.worker_inbox_limit_bytes,
                cfg.exchange_credit_window_bytes,
            );
            let server = crate::distributed::transport::start_stage_listener(
                listener,
                stop.clone(),
                false,
                None,
                Some(mux),
                move |msg, socket| {
                    if let WireMessage::RunStage {
                        job_id,
                        outgoing,
                        incoming_exchanges,
                        ..
                    } = &msg
                    {
                        let first = {
                            let mut jobs = jobs.lock();
                            if !jobs.contains(job_id) {
                                jobs.push(*job_id);
                            }
                            jobs[0] == *job_id
                        };
                        if first
                            && matches!(failure, Failure::Producer | Failure::Cancel)
                            && outgoing.as_ref().is_some_and(|out| out.attempt.is_none())
                        {
                            cancel.store(failure == Failure::Cancel, Ordering::Release);
                            return WireMessage::error(
                                goose_ir::ErrorCode::Transport,
                                "Lost direct producer",
                            );
                        }
                        if first
                            && matches!(
                                failure,
                                Failure::LostConsumer | Failure::LostConsumerAndRetry
                            )
                            && incoming_exchanges
                                .iter()
                                .any(|edge| edge.producer_addrs.is_empty())
                        {
                            // Both producer edges have succeeded. A fresh instance at the
                            // consumer's address has no copy of the pushed inbox.
                            state.inbox.clear(*job_id).unwrap();
                        }
                        if !first && failure == Failure::LostConsumerAndRetry && outgoing.is_none()
                        {
                            return WireMessage::error(
                                goose_ir::ErrorCode::Transport,
                                "Lost materialized retry consumer",
                            );
                        }
                    }
                    super::worker::handle_stage_request(
                        msg,
                        &state,
                        &stopped,
                        socket.map(crate::distributed::result_stream::ResultChannel::Tcp),
                    )
                },
            )
            .unwrap();
            proxies.push((worker, addr, server));
        }
        let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: proxies.iter().map(|(_, addr, _)| addr.clone()).collect(),
        });
        let result = Coordinator::default().execute_plan_cancellable(
            &plan,
            &cfg,
            &HashMap::new(),
            Some(cancel),
        );
        stop.store(true, Ordering::Release);
        for (_, _, server) in proxies {
            server.thread().unpark();
            server.join().unwrap();
        }
        if failure == Failure::Cancel {
            assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Cancelled);
            assert_eq!(jobs.lock().len(), 1);
        } else if failure == Failure::LostConsumerAndRetry {
            assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Transport);
            assert_eq!(jobs.lock().len(), 2);
        } else {
            let (batches, profile) = result.unwrap();
            let mut actual = batches
                .iter()
                .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)))
                .collect::<Vec<_>>();
            actual.sort();
            let mut expected = values.clone();
            expected.extend(values.iter().cloned());
            expected.sort();
            assert_eq!(actual, expected);
            assert_eq!(jobs.lock().len(), 2);
            assert!(
                profile
                    .exchange_profiles
                    .values()
                    .all(|p| !p.operator.contains("0 retained"))
            );
        }
    }
}

#[test]
fn published_direct_exchange_never_replays_the_root_output() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let workers: [WorkerNode; 2] =
        std::array::from_fn(|_| WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap());
    let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
    });
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let edge = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Values {
            schema: schema.clone(),
            rows: (0..8).map(|i| vec![ScalarValue::Int64(i)]).collect(),
        }),
        partitioning: Partitioning::RoundRobin(2),
    };
    let plan = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Union {
            inputs: vec![edge.clone(), edge],
            schema,
        }),
        partitioning: Partitioning::Single,
    };
    let delivered = Arc::new(AtomicUsize::new(0));
    let calls = delivered.clone();
    let output: crate::engine::RootOutput = Arc::new(move |rows| {
        assert!(rows.num_rows > 0);
        calls.fetch_add(1, Ordering::Relaxed);
        Err(crate::ExecError::transport("Root connection closed after delivery").into())
    });
    let error = Coordinator::default()
        .execute_plan_with_output(
            &plan,
            &cfg,
            &HashMap::new(),
            None,
            None,
            None,
            Some(&output),
        )
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Transport);
    assert_eq!(delivered.load(Ordering::Relaxed), 1);
}

#[test]
fn a_repeated_job_open_keeps_one_read_limit_per_worker() {
    let first = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let second = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let limits = goose_vector::ReadLimits {
        max_inflight: std::num::NonZeroU32::new(2),
        stores: [("s3://logs".to_owned(), 1u32.try_into().unwrap())].into(),
    };
    let open = WireMessage::OpenJob {
        profile_shuffle: false,
        scan_credit: None,
        job_id: 91,
        read_limits: limits.clone(),
    };
    for worker in [&first, &second] {
        assert!(matches!(
            send_rpc(&worker.addr(), &open).unwrap(),
            WireMessage::Ack
        ));
    }
    let gates = |worker: &WorkerNode| {
        let budget = worker.state.inbox.static_progress(91).unwrap();
        assert_eq!(budget.read_limits(), Some(&limits));
        let [store, query] = budget.read_limiters("s3://logs");
        (store.unwrap(), query.unwrap())
    };
    let (store, query) = gates(&first);
    assert_eq!((store.available(), query.available()), (1, 2));
    assert!(matches!(
        send_rpc(&first.addr(), &open).unwrap(),
        WireMessage::Ack
    ));
    assert!(Arc::ptr_eq(&query, &gates(&first).1));
    assert!(!Arc::ptr_eq(&store, &gates(&second).0));
}

#[test]
fn incompatible_worker_layouts_are_rejected_before_job_admission() {
    use std::io::Write;
    use std::net::TcpListener;
    use std::net::TcpStream;

    use crate::distributed::transport::probe_worker;
    use crate::distributed::transport::read_frame;

    fn write_payload(socket: &mut TcpStream, bytes: &[u8]) {
        socket
            .write_all(&(bytes.len() as u32).to_le_bytes())
            .unwrap();
        socket.write_all(bytes).unwrap();
    }

    for layout in [
        None,
        Some(*b"X3P1"),
        Some(*b"X3C1"),
        Some(*b"X3T1"),
        Some(*b"X3MD"),
        Some(*b"X3ME"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let old_peer = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            assert!(matches!(
                read_frame(&mut socket).unwrap(),
                WireMessage::Ping { .. }
            ));
            // Independent v1 Pong fixture from before the exchange hash contract.
            let mut pong = vec![10];
            pong.extend(1u32.to_le_bytes());
            pong.extend(7u64.to_le_bytes());
            pong.extend(1u32.to_le_bytes());
            pong.extend(0u32.to_le_bytes());
            pong.extend(1u32.to_le_bytes());
            if let Some(layout) = layout {
                pong.extend(layout);
            }
            write_payload(&mut socket, &pong);
        });
        let error = probe_worker(&address).unwrap_err();
        assert!(error.to_string().contains("worker layout"), "{error}");
        old_peer.join().unwrap();
    }

    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let job = 87u64;
    let mut open = vec![24];
    open.extend(job.to_le_bytes());
    open.extend([0, 0]); // no credit endpoint or read limits
    for marker in [
        None,
        Some(*b"DIFF"),
        Some(*b"X3P1"),
        Some(*b"X3C1"),
        Some(*b"X3T1"),
        Some(*b"X3MA"),
        Some(*b"X3MD"),
        Some(*b"X3ME"),
    ] {
        let mut bytes = open.clone();
        if let Some(marker) = marker {
            bytes.extend(marker);
        }
        assert!(
            WireMessage::decode(&bytes)
                .unwrap_err()
                .to_string()
                .contains("worker layout")
        );
        let mut socket = TcpStream::connect(worker.addr()).unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        write_payload(&mut socket, &bytes);
        assert!(!matches!(read_frame(&mut socket), Ok(WireMessage::Ack)));
        assert!(worker.state.inbox.flag(job).is_err());
    }
    let response = send_rpc(
        &worker.addr(),
        &WireMessage::OpenJob {
            profile_shuffle: false,
            job_id: job,
            scan_credit: None,
            read_limits: Default::default(),
        },
    )
    .unwrap();
    assert!(matches!(response, WireMessage::Ack));
    assert!(worker.state.inbox.flag(job).is_ok());
}

#[test]
fn two_workers_return_exchange_profile_by_peer() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;

    use crate::metrics::shuffle::ShuffleMetric as M;
    let base = ExecutionConfig::default().with_num_drivers(2);
    let workers: Vec<_> = (0..2)
        .map(|_| WorkerNode::start("127.0.0.1:0", base.clone()).unwrap())
        .collect();
    let mut cfg = base.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
    });
    cfg.stage_execution_mode = crate::StageExecutionMode::Interactive;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let plan = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Values {
            schema,
            rows: (0..8192).map(|v| vec![ScalarValue::Int64(v)]).collect(),
        }),
        partitioning: Partitioning::Hash(vec![col("k")], 2),
    };
    let (batches, profile) = Coordinator::execute(&plan, &cfg, &HashMap::new()).unwrap();
    let mut values: Vec<_> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
        .collect();
    values.sort();
    assert_eq!(
        values,
        (0..8192)
            .map(|v| vec![ScalarValue::Int64(v)])
            .collect::<Vec<_>>()
    );
    assert!(profile.missing_shuffle_workers.is_empty());
    let tails = profile.task_tails.as_ref().unwrap();
    assert!(!tails.stages.is_empty());
    let path = tails.critical_path().unwrap();
    assert_eq!(path.groups.len() + tails.pipelines.len(), 2);
    assert!(path.span_ns <= profile.total_wall_ns);
    for stage in tails.stages.values() {
        assert_eq!(stage.elapsed.n, stage.inputs.n);
        assert!(!stage.slowest.is_empty());
        assert!(stage.detail.is_empty());
        for attempt in &stage.slowest {
            assert_eq!(attempt.parts.iter().sum::<u64>(), attempt.wall());
            assert!(attempt.success);
        }
    }
    let edges = profile.shuffle.unwrap();
    let mut wire_bytes = 0;
    for counts in edges.edges.values() {
        assert_eq!(counts.get(&M::SentFrames), counts.get(&M::ReceivedFrames));
        assert_eq!(counts.get(&M::SentBytes), counts.get(&M::ReceivedBytes));
        assert_eq!(
            counts.get(&M::SentWireBytes),
            counts.get(&M::ReceivedWireBytes)
        );
        if let Some(&frames) = counts.get(&M::SentFrames) {
            assert_eq!(
                counts[&M::SentWireBytes],
                counts[&M::SentBytes] + 37 * frames
            );
        }
        wire_bytes += counts.get(&M::SentBytes).copied().unwrap_or_default();
    }
    assert!(wire_bytes > 0);

    cfg.stage_execution_mode = crate::StageExecutionMode::Batch;
    let (_, profile) = Coordinator::execute(&plan, &cfg, &HashMap::new()).unwrap();
    let path = profile.task_tails.unwrap().critical_path().unwrap();
    assert_eq!(path.path.len(), 2);
    assert_eq!(path.groups[&path.path[1]].predecessors, [path.path[0]]);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProducerLoss {
    Unpublished,
    Deterministic,
    Sink,
    Published,
}

#[test]
fn committed_producer_loss_after_partial_read_restarts_unpublished_consumers() {
    for width in [2, 4] {
        check_committed_producer_loss(width, ProducerLoss::Unpublished);
    }
}

#[test]
fn committed_deterministic_producer_replays_only_the_lost_fragment() {
    check_committed_producer_loss(2, ProducerLoss::Deterministic);
}

#[test]
fn committed_producer_loss_does_not_restart_a_sink() {
    check_committed_producer_loss(2, ProducerLoss::Sink);
}

#[test]
fn committed_producer_loss_after_root_publication_does_not_restart() {
    check_committed_producer_loss(2, ProducerLoss::Published);
}

fn check_committed_producer_loss(width: usize, case: ProducerLoss) {
    use std::sync::OnceLock;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;

    let mut cfg = ExecutionConfig::default().with_num_drivers(1);
    cfg.stage_execution_mode = crate::config::StageExecutionMode::Batch;
    cfg.aqe_enabled = false;
    let mut workers = Vec::new();
    let mut addrs = Vec::new();
    let mut listeners = Vec::new();
    let first_run = Arc::new(OnceLock::new());
    let failed = Arc::new(AtomicBool::new(false));
    let delivered = Arc::new(AtomicUsize::new(0));
    let storage = Arc::new(goose_io::IoStorageProvider::default());
    for id in 0..width {
        let worker =
            WorkerNode::start_with_storage("127.0.0.1:0", cfg.clone(), storage.clone()).unwrap();
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        addrs.push(socket.local_addr().unwrap().to_string());
        let stop = Arc::new(AtomicBool::new(false));
        let shutting_down = stop.clone();
        let state = worker.state.clone();
        let first_run = first_run.clone();
        let failed = failed.clone();
        let delivered = delivered.clone();
        let listener = crate::distributed::transport::start_stage_listener(
            socket,
            stop.clone(),
            false,
            None,
            None,
            move |mut msg, stream| {
                // Model a volatile producer with a controlled change after loss. Each
                // evaluation keeps the same row count and duplicates, with visibly
                // different keys so a mixed read cannot satisfy the result oracle.
                if failed.load(Ordering::Acquire)
                    && let WireMessage::RunStage {
                        plan: PhysicalPlan::Limit { input, .. },
                        ..
                    } = &mut msg
                    && let PhysicalPlan::Values { rows, .. } = input.as_mut()
                {
                    for row in rows {
                        if let ScalarValue::Int64(k) = &mut row[0] {
                            *k += 10_000;
                        }
                    }
                }
                let committed_pull = match &msg {
                    WireMessage::ReadCommittedChunk { job, attempt, .. } => Some((*job, *attempt)),
                    WireMessage::ReadCommittedChunks { job, keys, .. } => {
                        keys.first().map(|&(attempt, _, _)| (*job, attempt))
                    }
                    _ => None,
                };
                if let Some((job, attempt)) = committed_pull {
                    let identity = (id, job, attempt);
                    if first_run.get() == Some(&identity)
                        && (case != ProducerLoss::Published
                            || delivered.load(Ordering::Acquire) > 0)
                    {
                        failed.store(true, Ordering::Release);
                        shutting_down.store(true, Ordering::Release);
                        return WireMessage::error(goose_ir::ErrorCode::Transport, "producer lost");
                    }
                    if first_run.get().is_none()
                        && let WireMessage::ReadCommittedChunks { keys, .. } = &mut msg
                    {
                        keys.truncate(1);
                    }
                    let reply = super::worker::handle_stage_request(
                        msg,
                        &state,
                        &shutting_down,
                        stream.map(crate::distributed::result_stream::ResultChannel::Tcp),
                    );
                    if matches!(
                        reply,
                        WireMessage::CommittedChunk { .. } | WireMessage::CommittedChunks { .. }
                    ) {
                        first_run.get_or_init(|| identity);
                    }
                    return reply;
                }
                super::worker::handle_stage_request(
                    msg,
                    &state,
                    &shutting_down,
                    stream.map(crate::distributed::result_stream::ResultChannel::Tcp),
                )
            },
        )
        .unwrap();
        workers.push(worker);
        listeners.push((listener, stop));
    }
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let rows: Vec<_> = (0..4096).map(|i| vec![ScalarValue::Int64(i / 2)]).collect();
    let values = PhysicalPlan::Values {
        schema,
        rows: rows.clone(),
    };
    let producer = if case == ProducerLoss::Deterministic {
        values
    } else {
        PhysicalPlan::Limit {
            input: Box::new(values),
            skip: 0,
            fetch: Some(rows.len()),
        }
    };
    let exchange = PhysicalPlan::Exchange {
        input: Box::new(producer),
        partitioning: Partitioning::Hash(vec![col("k")], width),
    };
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let target = dir.join("result.parquet");
    let plan = if case == ProducerLoss::Sink {
        std::fs::create_dir_all(&dir).unwrap();
        PhysicalPlan::Sink {
            input: Box::new(exchange),
            spec: goose_ir::SinkSpec {
                target_path: target.to_str().unwrap().into(),
                table_name: None,
                format: goose_ir::SinkFormat::Parquet,
                write_mode: goose_ir::SinkWriteMode::Overwrite,
                partition_by: vec![],
                options: goose_ir::SinkOptions::new(),
            },
        }
    } else {
        exchange
    };
    let budget = goose_vector::ScanByteBudget::tracked(None);
    let _scope = budget.enter();
    let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: addrs,
    });
    let received = delivered.clone();
    let output: crate::engine::RootOutput = Arc::new(move |batch| {
        received.fetch_add(batch.num_rows, Ordering::Release);
        Ok(())
    });
    let result = Coordinator::default().execute_plan_with_output(
        &plan,
        &cfg,
        &HashMap::new(),
        None,
        Some(storage),
        None,
        (case == ProducerLoss::Published).then_some(&output),
    );
    for (listener, stop) in listeners {
        stop.store(true, Ordering::Release);
        listener.thread().unpark();
        listener.join().unwrap();
    }
    assert!(
        failed.load(Ordering::Acquire),
        "fixture must lose a partially read run"
    );
    let same_execution = budget.distributed_execution_id() == Some(first_run.get().unwrap().1);
    if matches!(case, ProducerLoss::Sink | ProducerLoss::Published) {
        assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Transport);
        assert!(same_execution);
        if case == ProducerLoss::Sink {
            assert!(!target.exists(), "a failed sink must not publish its file");
            std::fs::remove_dir_all(dir).unwrap();
        } else {
            assert!((1..rows.len()).contains(&delivered.load(Ordering::Acquire)));
        }
        return;
    }
    let (batches, _) = result.unwrap();
    let mut actual: Vec<_> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
        .collect();
    actual.sort();
    if case == ProducerLoss::Deterministic {
        assert!(same_execution);
        let attempts = budget.fragment_attempts();
        let replayed: Vec<_> = attempts
            .iter()
            .filter(|a| a.committed && a.replay)
            .collect();
        let original = attempts
            .iter()
            .find(|a| a.attempt == first_run.get().unwrap().2)
            .unwrap();
        assert!(
            replayed
                .iter()
                .any(|a| a.stage == original.stage && a.shard == original.shard)
        );
        assert!(
            replayed
                .iter()
                .filter(|a| a.stage == original.stage)
                .all(|a| a.shard == original.shard)
        );
        assert_eq!(actual, rows);
    } else {
        let expected = (0..4096)
            .map(|i| vec![ScalarValue::Int64(10_000 + i / 2)])
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        assert!(!same_execution);
    }
}

/// Gives each worker stage a disk spill directory and nothing else.
struct ScratchStorage(std::path::PathBuf);

impl goose_vector::SinkRuntime for ScratchStorage {
    fn new_run_id(&self) -> String {
        String::new()
    }
    fn staging_dir_for(&self, _target_path: &str, _run_id: &str) -> std::path::PathBuf {
        std::path::PathBuf::new()
    }
    fn validate_run_id(&self, _run_id: &str) -> exn::Result<(), goose_vector::IoError> {
        Ok(())
    }
    fn cleanup_staging_dir(&self, _staging_dir: &std::path::Path) {}
    fn open_driver_writer(
        &self,
        _spec: &goose_ir::SinkSpec,
        _input_schema: &goose_ir::Schema,
        _staging_dir: &std::path::Path,
        _worker_id: usize,
        _driver_id: usize,
    ) -> exn::Result<Box<dyn goose_vector::SinkDriverWriter>, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn commit_sink_local(
        &self,
        _spec: &goose_ir::SinkSpec,
        _input_schema: &goose_ir::Schema,
        _staged_outcomes: &[Vec<u8>],
    ) -> exn::Result<goose_vector::SinkCommitInfo, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn commit_sink_distributed(
        &self,
        _spec: &goose_ir::SinkSpec,
        _input_schema: &goose_ir::Schema,
        _staging_dir: &std::path::Path,
        _worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<goose_vector::SinkCommitInfo, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn encode_worker_outcomes(
        &self,
        _staged_outcomes: &[Vec<u8>],
    ) -> exn::Result<Vec<u8>, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn open_spill_runtime(
        &self,
    ) -> exn::Result<Option<Arc<dyn goose_vector::SpillRuntime>>, goose_vector::IoError> {
        Ok(Some(Arc::new(goose_io::DiskSpillRuntime::new(&self.0))))
    }
}

impl goose_vector::WorkerStorageProvider for ScratchStorage {
    fn decode_stage_source(
        &self,
        _name: &str,
        _schema: &goose_ir::Schema,
        _payload: &[u8],
        _credentials: Vec<goose_vector::WireGrantEntry>,
    ) -> exn::Result<Arc<dyn goose_vector::TableSource>, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn execute_compaction_task_json(
        &self,
        _task_json: &[u8],
    ) -> exn::Result<Vec<u8>, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
}

/// A high-cardinality `Partial -> hash exchange -> Final -> Filter` aggregation on workers
/// with an 8 MiB budget. Shuffle decoding shares that budget with the final aggregation,
/// so it must spill instead of failing, with and without overlapped stages.
#[test]
fn tight_worker_budget_spills_high_cardinality_final_aggregation() {
    use goose_ir::AggFunc;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::col_ref;
    use goose_ir::lit;

    use crate::operators::hash_agg::AggSpec;
    use crate::operators::hash_agg::HashAggMode;

    const KEYS: i64 = 60_000;

    let k = Field::new("k", DataType::Int64, false);
    let q = Field::new("q", DataType::Int64, false);
    let input = Schema::new(vec![k.clone(), q.clone()]);
    let total = Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![col_ref(&q)],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
    };
    let spec = AggSpec::from_expr(&total, &input).unwrap();
    let mut partial_fields = vec![k.clone()];
    partial_fields.extend(spec.partial_fields(0));
    let s = Field::new("s", spec.output_type.clone(), true);
    // Each key appears twice; its sum exceeds 40 only for 13 of every 50 keys.
    let rows = (0..KEYS)
        .flat_map(|key| {
            [
                vec![ScalarValue::Int64(key), ScalarValue::Int64(key % 50 + 1)],
                vec![ScalarValue::Int64(key), ScalarValue::Int64(3)],
            ]
        })
        .collect();
    let plan = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::HashAgg {
                    input: Box::new(PhysicalPlan::Values {
                        schema: input.clone(),
                        rows,
                    }),
                    group_exprs: vec![col_ref(&k)],
                    aggr_exprs: vec![total.clone()],
                    default_groups: vec![],
                    default_key_positions: vec![],
                    mode: HashAggMode::Partial,
                    schema: Schema::new(partial_fields),
                }),
                partitioning: Partitioning::Hash(vec![col("k")], 2),
            }),
            group_exprs: vec![col_ref(&k)],
            aggr_exprs: vec![total],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Final,
            schema: Schema::new(vec![k, s.clone()]),
        }),
        predicate: binary(col_ref(&s), BinaryOp::Gt, lit(40i64)),
    };
    let sorted = |batches: Vec<RowVector>| {
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.active_rows()).map(|i| b.get_row(i)))
            .collect();
        rows.sort();
        rows
    };
    let expected: Vec<_> = (0..KEYS)
        .filter(|key| key % 50 + 4 > 40)
        .map(|key| vec![ScalarValue::Int64(key), ScalarValue::Int64(key % 50 + 4)])
        .collect();
    let base = ExecutionConfig::default().with_num_drivers(2);
    let (local, _) = Coordinator::execute(&plan, &base, &HashMap::new()).unwrap();
    assert_eq!(sorted(local), expected);

    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    // Each worker models its own 16 MiB container: half of it is the worker budget, and
    // the container accounting that spill and receive buffers share is not shared with
    // the other worker in this process.
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let host = goose_ir::GlobalContext::isolated()
                .parallelism(4)
                .cgroup_memory_limit_bytes(Some(16 << 20))
                .build();
            let _host = host.enter();
            WorkerNode::start_with_storage(
                "127.0.0.1:0",
                base.clone(),
                Arc::new(ScratchStorage(dir.clone())),
            )
            .unwrap()
        })
        .collect();
    assert_eq!(workers[0].memory_limits().0, 8 << 20);
    for overlap in [true, false] {
        let mut cfg = base
            .clone()
            .with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
            });
        cfg.pipeline_overlap_enabled = overlap;
        let (batches, _) = Coordinator::execute(&plan, &cfg, &HashMap::new())
            .unwrap_or_else(|e| panic!("overlap={overlap}: {e}"));
        assert_eq!(sorted(batches), expected, "overlap={overlap}");
        // Workers release a job's frames when its clear request arrives.
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        for worker in &workers {
            while worker.state.memory.reserved_bytes() != 0 {
                assert!(
                    Instant::now() < deadline,
                    "overlap={overlap}: leaked reservation"
                );
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    }
    drop(workers);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn filter_summary_sizing_is_independent_of_inbox_credits() {
    use super::coordinator::filter_summary_budget;
    let mut cfg = ExecutionConfig::default().with_memory_limit_bytes(Some(192 << 20));
    cfg.remote_stage_memory_limit_bytes = None;
    cfg.worker_inbox_limit_bytes = 64 << 10;
    assert_eq!(filter_summary_budget(&cfg), 48 << 20);
    cfg.worker_inbox_limit_bytes = 2 << 30;
    assert_eq!(filter_summary_budget(&cfg), 48 << 20);
    cfg.remote_stage_memory_limit_bytes = Some(32 << 20);
    assert_eq!(filter_summary_budget(&cfg), 8 << 20);
}
