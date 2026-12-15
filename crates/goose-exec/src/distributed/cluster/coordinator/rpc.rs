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

//! Worker RPC dispatch, wire compression resolution, and parallel worker task runners.

use super::*;

pub(in super::super) fn send_tracked_stage(
    env: &TcpExecEnv<'_>,
    addr: &str,
    msg: &WireMessage,
    attempt_id: Option<u64>,
    replay: bool,
) -> Result<WireMessage, DistributedError> {
    if let Some(observer) = &env.config.dispatch_observer
        && let WireMessage::RunStage {
            stage_id,
            worker_id,
            ..
        }
        | WireMessage::RunSinkStage {
            stage_id,
            worker_id,
            ..
        } = msg
    {
        (observer.emit)(
            &observer.job,
            env.job_id,
            crate::config::DispatchEvent::Fragment {
                stage: *stage_id & !super::super::PREPARED_STAGE,
                shard: *worker_id,
                attempt: attempt_id,
                address: addr,
                replay,
            },
        );
    }
    let Some(tails) = &env.stages.task_tails else {
        return send_stage_rpc(env, addr, msg);
    };
    let start_ns = env.stages.task_origin.elapsed().as_nanos() as u64;
    let response = send_stage_rpc(env, addr, msg);
    let end_ns = env.stages.task_origin.elapsed().as_nanos() as u64;
    let (stage, shard, exchange) = match msg {
        WireMessage::RunStage {
            stage_id,
            worker_id,
            outgoing,
            ..
        } => (
            *stage_id,
            *worker_id,
            outgoing.as_ref().map(|out| out.exchange_id),
        ),
        WireMessage::RunSinkStage {
            stage_id,
            worker_id,
            ..
        } => (*stage_id, *worker_id, None),
        _ => return response,
    };
    let (success, path, rows) = match &response {
        Ok(
            WireMessage::StageResult {
                task_path, profile, ..
            }
            | WireMessage::SinkStageResult {
                task_path, profile, ..
            },
        ) => (
            true,
            *task_path,
            Some(profile.sum_metric(|n| {
                if n.children.is_empty() {
                    n.metrics.rows_out
                } else {
                    0
                }
            })),
        ),
        _ => (false, None, None),
    };
    let mut tails = tails.lock();
    let stage = stage & !super::super::PREPARED_STAGE;
    if tails.stages.len() >= crate::metrics::tails::MAX_STAGES && !tails.stages.contains_key(&stage)
    {
        tails.truncated = true;
        return response;
    }
    let summary = tails.stages.entry(stage).or_default();
    summary.exchange = exchange;
    summary.is_root = exchange.is_none();
    let (parts, rest_breakdown) = crate::metrics::tails::partition(end_ns - start_ns, path);
    summary.record(
        crate::metrics::tails::Attempt {
            id: attempt_id,
            shard,
            worker: addr.chars().take(128).collect(),
            start_ns,
            end_ns,
            input_rows: rows,
            success,
            replay,
            skew: path.and_then(|p| p.skew),
            parts,
            rest_breakdown,
            first_frame_ns: path.and_then(|p| p.first_frame_ns),
        },
        env.stages.task_details,
    );
    response
}

pub(super) fn send_stage_rpc(
    env: &TcpExecEnv<'_>,
    addr: &str,
    msg: &WireMessage,
) -> Result<WireMessage, DistributedError> {
    if goose_vector::ScanByteBudget::current().progress().is_some() {
        env.stages
            .static_progress
            .lock()
            .entry(addr.to_owned())
            .or_default();
    }
    let response = match (msg, env.output) {
        (
            WireMessage::RunStage {
                stream_results: true,
                ..
            },
            Some(output),
        ) => {
            let mut first_failure = false;
            let response = crate::distributed::transport::send_result_stage(
                addr,
                msg,
                output,
                env.stages.coordinator_pool.clone(),
                |error| first_failure = env.stages.record_first_failure(error.clone()).1,
            );
            if first_failure {
                broadcast_job_control(
                    &env.roster.opened(),
                    &WireMessage::CancelJob { job_id: env.job_id },
                );
            }
            response
        }
        _ => send_rpc_typed_in_pool(addr, msg, &env.stages.coordinator_pool),
    };
    let resp = match response {
        Ok(reply) => reply,
        Err(error)
            if error.code == goose_ir::ErrorCode::Transport
                && error
                    .report
                    .as_ref()
                    .is_none_or(|r| r.context.worker_id.is_none()) =>
        {
            // A producer can lose its reply after sealing the attempt. Read back that
            // exact completion record before the scheduler fences or replays its inputs.
            let (out, fragment) = match msg {
                WireMessage::RunStage {
                    outgoing: Some(out),
                    worker_id,
                    ..
                } => (out, *worker_id),
                _ => return Err((*error).clone()),
            };
            let Some(attempt) = out.attempt else {
                return Err((*error).clone());
            };
            let bucket = crate::distributed::protocol::COMPLETION_BUCKET;
            let bytes = if let Some(store) = env.shuffle_store {
                let id = goose_vector::ShuffleSegmentId {
                    job: env.job_id,
                    attempt,
                    fragment: fragment as u32,
                };
                match store.completion(id, crate::distributed::transport::MAX_FRAME_BYTES) {
                    Ok(bytes) => Some(ChunkPayload::from(bytes)),
                    Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => None,
                    Err(e) => return Err(DistributedError::from_io_value(&e)),
                }
            } else {
                match send_rpc_typed_in_pool(
                    addr,
                    &WireMessage::ReadCommittedChunk {
                        route: None,
                        job: env.job_id,
                        attempt,
                        bucket,
                        seq: 0,
                        feedback: None,
                    },
                    &env.stages.coordinator_pool,
                ) {
                    Ok(WireMessage::CommittedChunk { bytes }) => Some(bytes),
                    _ => None,
                }
            };
            let bytes = bytes.ok_or_else(|| (*error).clone())?;
            let result = WireMessage::decode(&bytes).map_err(|e| (*e).clone())?;
            if !matches!(&result,WireMessage::StageResult{bucket_stats,..} if bucket_stats.iter().all(|s| s.output.is_some_and(|r|r.attempt==attempt && r.fragment as usize==fragment)))
            {
                return Err(DistributedError::data_corruption(
                    "Invalid exchange completion record",
                ));
            }
            result
        }
        Err(error) => return Err((*error).clone()),
    };
    if let WireMessage::StageResult { progress, .. }
    | WireMessage::SinkStageResult { progress, .. } = &resp
    {
        {
            let mut workers = env.stages.static_progress.lock();
            let prior = workers.entry(addr.to_owned()).or_default();
            goose_vector::ScanByteBudget::current().observe_worker_cpu(addr, progress.cpu);
            goose_vector::ScanByteBudget::current()
                .merge_static_snapshot(prior, env.job_id, progress);
        }
    }
    Ok(resp)
}

fn parse_canonical_ip(addr: &str) -> Option<std::net::IpAddr> {
    addr.parse::<std::net::SocketAddr>()
        .ok()
        .map(|socket| socket.ip().to_canonical())
}

/// Membership words for one published key. Duplicate keys set no new bits, so the
/// row estimate is capped by the key's distinct count where the plan derives one.
pub(super) fn key_words(
    plan: &PhysicalPlan,
    slot: u32,
    rows: Option<f64>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u32 {
    let ndv = plan
        .schema()
        .fields
        .get(slot as usize)
        .and_then(|field| crate::planner::cardinality::key_ndv(plan, &field.name, catalog));
    let keys = rows.map(|rows| ndv.map_or(rows, |ndv| rows.min(ndv as f64)));
    KeyRange::capacity(keys) as u32
}

pub(super) fn loopback_endpoints(addrs: &[String]) -> bool {
    !addrs.is_empty()
        && addrs
            .iter()
            .all(|addr| parse_canonical_ip(addr).is_some_and(|ip| ip.is_loopback()))
}

fn same_host_endpoints(sources: &[String], targets: &[String]) -> bool {
    if sources.is_empty() || targets.is_empty() {
        return false;
    }
    if loopback_endpoints(sources) && loopback_endpoints(targets) {
        return true;
    }
    let Some(first) = parse_canonical_ip(&sources[0]) else {
        return false;
    };
    sources
        .iter()
        .chain(targets.iter())
        .all(|addr| parse_canonical_ip(addr) == Some(first))
}

pub(super) fn resolve_wire_compression(
    policy: crate::ShuffleWireCompression,
    object_store: bool,
    worker_addrs: &[String],
    target_addrs: &[String],
) -> crate::ShuffleWireCompression {
    if object_store {
        return crate::ShuffleWireCompression::Always;
    }
    if target_addrs.len() <= 1 {
        return crate::ShuffleWireCompression::Never;
    }
    match policy {
        crate::ShuffleWireCompression::Auto => {
            if same_host_endpoints(worker_addrs, target_addrs) {
                crate::ShuffleWireCompression::Never
            } else {
                crate::ShuffleWireCompression::Auto
            }
        }
        crate::ShuffleWireCompression::Always => crate::ShuffleWireCompression::Always,
        crate::ShuffleWireCompression::Never => crate::ShuffleWireCompression::Never,
    }
}

const DEFAULT_VIRTUAL_SHUFFLE_BUCKETS: usize = 64;
const ADAPTIVE_BUCKETS_PER_TARGET: usize = 4;
const MAX_ADAPTIVE_BUCKETS: usize = 512;

/// Virtual buckets of an exchange with `targets` consumers. Across several consumers the
/// count is a multiple of `targets`, so every consumer owns the same number of buckets.
fn shuffle_bucket_count(part: &Partitioning, targets: usize, virtual_buckets: usize) -> usize {
    if targets > 1 {
        virtual_buckets.max(targets).div_ceil(targets) * targets
    } else if matches!(part, Partitioning::Hash(_, n) if *n > 1) {
        virtual_buckets.max(targets)
    } else {
        1
    }
}

/// Scale default virtual buckets for wide exchanges so AQE can split and coalesce
/// work on both direct and object-store shuffles.
pub(super) fn shuffle_bucket_count_for_mode(
    part: &Partitioning,
    targets: usize,
    virtual_buckets: usize,
    _object_store: bool,
) -> usize {
    let effective = if virtual_buckets == DEFAULT_VIRTUAL_SHUFFLE_BUCKETS && targets > 16 {
        targets
            .saturating_mul(ADAPTIVE_BUCKETS_PER_TARGET)
            .min(MAX_ADAPTIVE_BUCKETS)
    } else {
        virtual_buckets
    };
    shuffle_bucket_count(part, targets, effective)
}

/// Estimates total output bytes of a stage plan, using exact observed bytes for completed
/// upstream `ExchangeSource` inputs and catalog cardinality estimates for leaf scans.
pub(super) fn estimate_stage_output_bytes(
    plan: &PhysicalPlan,
    env: &TcpExecEnv<'_>,
) -> Option<u64> {
    let completed = env.stages.completed_exchanges.lock();
    estimate_stage_bytes_inner(plan, env.stages.catalog, &completed)
}

fn estimate_stage_bytes_inner(
    plan: &PhysicalPlan,
    catalog: &std::collections::HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    completed: &std::collections::HashMap<u64, super::super::exchange_stream::CompletedExchange>,
) -> Option<u64> {
    let width = plan.schema().nominal_row_bytes().max(1) as u64;
    match plan {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => {
            completed.get(exchange_id).map(|e| e.total_bytes)
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. } => {
            let rows =
                crate::planner::cardinality::estimated_filter_rows(plan, catalog)?.ceil() as u64;
            Some(rows.saturating_mul(width))
        }
        PhysicalPlan::Filter { input, .. } => {
            if let Some(rows) = crate::planner::cardinality::estimated_filter_rows(plan, catalog) {
                return Some((rows.ceil() as u64).saturating_mul(width));
            }
            estimate_stage_bytes_inner(input, catalog, completed).map(|b| b / 2)
        }
        PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::Window { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Exchange { input, .. } => {
            let in_width = input.schema().nominal_row_bytes().max(1) as u64;
            estimate_stage_bytes_inner(input, catalog, completed)
                .map(|b| b.saturating_mul(width).div_ceil(in_width))
        }
        PhysicalPlan::Limit { input, fetch, .. } => {
            let in_bytes = estimate_stage_bytes_inner(input, catalog, completed);
            match fetch {
                Some(limit) => {
                    let cap = (*limit as u64).saturating_mul(width);
                    Some(in_bytes.map_or(cap, |b| b.min(cap)))
                }
                None => in_bytes,
            }
        }
        PhysicalPlan::TopN { input, fetch, .. } => {
            let in_bytes = estimate_stage_bytes_inner(input, catalog, completed);
            let cap = (*fetch as u64).saturating_mul(width);
            Some(in_bytes.map_or(cap, |b| b.min(cap)))
        }
        PhysicalPlan::HashAgg {
            input, group_exprs, ..
        } => {
            if group_exprs.is_empty() {
                return Some(width);
            }
            if let Some(rows) = crate::planner::cardinality::estimated_filter_rows(plan, catalog) {
                return Some((rows.ceil() as u64).saturating_mul(width));
            }
            let in_width = input.schema().nominal_row_bytes().max(1) as u64;
            estimate_stage_bytes_inner(input, catalog, completed)
                .map(|b| b.saturating_mul(width).div_ceil(in_width))
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } => {
            let lb = estimate_stage_bytes_inner(left, catalog, completed);
            let rb = estimate_stage_bytes_inner(right, catalog, completed);
            match (lb, rb) {
                (Some(l), Some(r)) => {
                    if matches!(
                        join_type,
                        goose_ir::JoinType::LeftSemi | goose_ir::JoinType::LeftAnti
                    ) {
                        Some(l)
                    } else if matches!(join_type, goose_ir::JoinType::RightSemi) {
                        Some(r)
                    } else {
                        Some(l.max(r))
                    }
                }
                (Some(b), None) | (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        }
        PhysicalPlan::Union { inputs, .. } | PhysicalPlan::SetOperation { inputs, .. } => {
            let mut sum = 0u64;
            let mut any = false;
            for child in inputs {
                if let Some(b) = estimate_stage_bytes_inner(child, catalog, completed) {
                    sum = sum.saturating_add(b);
                    any = true;
                }
            }
            any.then_some(sum)
        }
        _ => crate::planner::cardinality::estimated_filter_rows(plan, catalog)
            .map(|r| (r.ceil() as u64).saturating_mul(width)),
    }
}

/// Decides whether `ShuffleMode::Auto` (with a configured `--shuffle-uri` on a direct-TCP cluster)
/// should materialize this exchange to object storage so producer memory is released before the
/// downstream stage allocates its working set (`max(S1, S2) <= M < S1 + S2` or heavy crowding).
pub(super) fn should_auto_offload_to_object_store(
    producer_plan: &PhysicalPlan,
    part: &Partitioning,
    consumer_plan: Option<&PhysicalPlan>,
    env: &TcpExecEnv<'_>,
) -> bool {
    if env.shuffle_spec.is_some()
        || env.stages.auto_shuffle_spec.is_none()
        || env.worker_addrs.len() <= 1
        || matches!(part, Partitioning::Single)
    {
        return false;
    }
    let Some(limit) = env.effective_worker_memory_limit_bytes().filter(|&m| m > 0) else {
        return false;
    };
    let Some(s1_total) = estimate_stage_output_bytes(producer_plan, env) else {
        return false;
    };
    let workers = env.worker_addrs.len() as u64;
    let s1_per_worker = if matches!(part, Partitioning::Broadcast) {
        s1_total
    } else {
        s1_total.div_ceil(workers)
    };
    let min_offload = (limit / 8).min(4 << 20);
    if s1_per_worker < min_offload {
        return false;
    }
    let retained_prev = env
        .stages
        .retained_direct_bytes_per_worker(env.worker_addrs.len());
    let s2_per_worker = consumer_plan
        .and_then(|cons| estimate_stage_output_bytes(cons, env))
        .map_or(s1_per_worker, |b| b.div_ceil(workers).max(s1_per_worker));
    let combined = retained_prev
        .saturating_add(s1_per_worker)
        .saturating_add(s2_per_worker);
    combined > limit.saturating_mul(3) / 4
}

/// Returns the Tier-1 coalescing group count `G = ceil(sqrt(N))` when an object-store exchange
/// benefits from two-tier segment coalescing (`N` producer segments -> `G` coalesced segments).
pub(super) fn object_store_coalesce_groups(
    num_producers: usize,
    num_consumers: usize,
    total_bytes: u64,
    min_producers: usize,
    max_cell_bytes: u64,
) -> Option<usize> {
    if min_producers == 0
        || num_producers < min_producers.max(4)
        || num_consumers < 4
        || total_bytes == 0
    {
        return None;
    }
    let cells = (num_producers as u64).saturating_mul(num_consumers as u64);
    let avg_cell_bytes = total_bytes / cells.max(1);
    if avg_cell_bytes > max_cell_bytes {
        return None;
    }
    let groups = (num_producers as f64).sqrt().ceil() as usize;
    Some(groups.clamp(2, num_producers / 2))
}

pub(super) fn build_outgoing_exchange_with_store(
    eid: u64,
    part: Partitioning,
    target_addrs: Vec<String>,
    env: &TcpExecEnv<'_>,
    stream_overlap: bool,
    object_store_override: Option<crate::distributed::protocol::ObjectStoreShuffleSpec>,
) -> OutgoingExchange {
    let object_store = object_store_override.or_else(|| env.shuffle_spec.cloned());
    let hash_buckets = shuffle_bucket_count_for_mode(
        &part,
        target_addrs.len(),
        env.config.virtual_shuffle_buckets,
        object_store.is_some(),
    );
    let wire_compression = resolve_wire_compression(
        env.config.shuffle_wire_compression,
        object_store.is_some(),
        env.worker_addrs,
        &target_addrs,
    );
    let mut out = OutgoingExchange::for_targets(
        eid,
        part,
        target_addrs,
        hash_buckets,
        object_store,
        wire_compression,
    )
    .with_shuffle_column_encoding(env.config.shuffle_column_encoding);
    out.stream_overlap = stream_overlap;
    out
}

pub(super) fn open_consumer_stream_exchange(
    env: &TcpExecEnv<'_>,
    eid: u64,
    consumer_workers: usize,
    expected_producers: usize,
) -> Result<(), DistributedError> {
    let expected = u16::try_from(expected_producers).unwrap_or(u16::MAX);
    let credit = env.config.exchange_credit_window_bytes as u64;
    run_workers(
        &env.stages.failure,
        env.job_id,
        env.worker_addrs,
        consumer_workers,
        |_, addr| match send_rpc_typed(
            addr,
            &WireMessage::OpenStreamExchange {
                job_id: env.job_id,
                exchange_id: eid,
                expected_producers: expected,
                credit_window_bytes: credit,
            },
        )
        .map_err(|e| (*e).clone())?
        {
            WireMessage::Ack => Ok(()),
            other => Err(DistributedError::transport(format!(
                "Unexpected OpenStreamExchange response: {other:?}"
            ))),
        },
    )?;
    Ok(())
}

pub(in super::super) fn run_workers<T: Send>(
    first: &Mutex<Option<DistributedError>>,
    job: u64,
    addrs: &[String],
    n: usize,
    run: impl Fn(usize, &str) -> Result<T, DistributedError> + Sync,
) -> Result<Vec<T>, DistributedError> {
    run_tasks(
        first,
        || {
            broadcast_job_control(addrs, &WireMessage::CancelJob { job_id: job });
        },
        addrs.iter().take(n).enumerate(),
        |(i, addr)| run(i, addr),
    )
}

impl TcpExecEnv<'_> {
    pub(in super::super) fn run_tasks<I: Send, T: Send>(
        &self,
        tasks: impl IntoIterator<Item = I>,
        run: impl Fn(I) -> Result<T, DistributedError> + Sync,
    ) -> Result<Vec<T>, DistributedError> {
        run_tasks(
            &self.stages.failure,
            || {
                self.stages.cancelled.store(true, Ordering::Release);
                broadcast_job_control(
                    &self.roster.opened(),
                    &WireMessage::CancelJob {
                        job_id: self.job_id,
                    },
                );
            },
            tasks,
            run,
        )
    }
}

pub(super) fn map_workers<I: Send, T: Send>(
    workers: impl IntoIterator<Item = I>,
    run: impl Fn(I) -> T + Sync,
) -> Vec<T> {
    let mut workers = workers.into_iter();
    let Some(first) = workers.next() else {
        return Vec::new();
    };
    std::thread::scope(|scope| {
        let run = &run;
        let handles: Vec<_> = workers.map(|i| spawn_rpc(scope, move || run(i))).collect();
        std::iter::once(run(first))
            .chain(
                handles
                    .into_iter()
                    .map(|h| h.join().expect("stage worker panicked")),
            )
            .collect()
    })
}

fn run_tasks<I: Send, T: Send>(
    first: &Mutex<Option<DistributedError>>,
    abort: impl Fn() + Sync,
    tasks: impl IntoIterator<Item = I>,
    run: impl Fn(I) -> Result<T, DistributedError> + Sync,
) -> Result<Vec<T>, DistributedError> {
    let results = map_workers(tasks, |i| match run(i) {
        Ok(value) => Some(value),
        Err(error) => {
            let notify = {
                let mut guard = first.lock();
                if guard.is_none() {
                    *guard = Some(error);
                    true
                } else {
                    false
                }
            };
            if notify {
                abort();
            }
            None
        }
    });
    match first.lock().clone() {
        Some(e) => Err(e),
        None => Ok(results.into_iter().flatten().collect()),
    }
}

#[cfg(test)]
mod wire_compression_tests {
    use super::*;
    use crate::ShuffleWireCompression;

    #[test]
    fn resolve_wire_compression_respects_policy_same_host_and_object_store() {
        let loopback = vec!["127.0.0.1:9001".to_string(), "[::1]:9002".to_string()];
        let same_lan_ip = vec!["10.0.1.5:9001".to_string(), "10.0.1.5:9002".to_string()];
        let multi_lan_ip = vec!["10.0.1.5:9001".to_string(), "10.0.1.6:9002".to_string()];
        let hostnames = vec!["worker-0:9001".to_string(), "worker-1:9002".to_string()];
        let single_target = vec!["10.0.1.5:9001".to_string()];

        // Auto disables loopback and same-host IP pairs, delegates cross-host to worker-side
        // adaptive peer-link estimation, and always compresses object-store shuffle.
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Auto, false, &loopback, &loopback),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                false,
                &same_lan_ip,
                &same_lan_ip
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                false,
                &multi_lan_ip,
                &multi_lan_ip
            ),
            ShuffleWireCompression::Auto
        );
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Auto, false, &hostnames, &hostnames),
            ShuffleWireCompression::Auto
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                false,
                &multi_lan_ip,
                &single_target
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                true,
                &loopback,
                &single_target
            ),
            ShuffleWireCompression::Always
        );

        // Always compresses multi-target TCP even on loopback.
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Always, false, &loopback, &loopback),
            ShuffleWireCompression::Always
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Always,
                false,
                &multi_lan_ip,
                &single_target
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Always,
                true,
                &loopback,
                &single_target
            ),
            ShuffleWireCompression::Always
        );

        // Never disables inter-worker TCP compression across hosts, while keeping object store
        // compressed.
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Never,
                false,
                &multi_lan_ip,
                &multi_lan_ip
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Never, false, &hostnames, &hostnames),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Never,
                true,
                &multi_lan_ip,
                &multi_lan_ip
            ),
            ShuffleWireCompression::Always
        );
    }
}

#[cfg(test)]
mod bucket_count_tests {
    use super::*;

    #[test]
    fn shuffle_bucket_count_is_a_multiple_of_consumers() {
        let hash = Partitioning::Hash(vec![], 64);
        for (targets, want) in [
            (1, 64),
            (2, 64),
            (4, 64),
            (8, 64),
            (16, 64),
            (24, 72),
            (32, 64),
            (48, 96),
            (63, 63 * 2),
            (64, 64),
            (100, 100),
        ] {
            assert_eq!(shuffle_bucket_count(&hash, targets, 64), want, "{targets}");
        }
        assert_eq!(
            shuffle_bucket_count(&Partitioning::Hash(vec![], 1), 1, 64),
            1
        );
        assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 1, 64), 1);
        assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 0, 64), 1);
        assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 24, 64), 72);
    }

    #[test]
    fn adaptive_buckets_scale_for_wide_clusters_and_respect_overrides() {
        let hash = Partitioning::Hash(vec![], 64);
        for object_store in [false, true] {
            for (targets, buckets, want) in [
                (4, 64, 64),
                (8, 64, 64),
                (16, 64, 64),
                (17, 64, 68),
                (32, 64, 128),
                (64, 64, 256),
                (128, 64, 512),
                (256, 64, 512),
                (32, 32, 32),
                (64, 128, 128),
            ] {
                assert_eq!(
                    shuffle_bucket_count_for_mode(&hash, targets, buckets, object_store),
                    want,
                    "object_store={object_store} targets={targets} buckets={buckets}"
                );
            }
        }
    }

    #[test]
    fn object_store_coalesce_groups_scales_as_sqrt_n_with_cell_size_guard() {
        // Below min_producers or consumer threshold -> disabled.
        assert_eq!(
            object_store_coalesce_groups(8, 8, 1 << 20, 16, 4 << 20),
            None
        );
        assert_eq!(
            object_store_coalesce_groups(16, 2, 1 << 20, 16, 4 << 20),
            None
        );
        assert_eq!(
            object_store_coalesce_groups(16, 16, 1 << 20, 0, 4 << 20),
            None
        );
        // Standard wide clusters: 16 -> 4, 32 -> 6, 64 -> 8.
        assert_eq!(
            object_store_coalesce_groups(16, 16, 16 << 20, 16, 4 << 20),
            Some(4)
        );
        assert_eq!(
            object_store_coalesce_groups(32, 32, 64 << 20, 16, 4 << 20),
            Some(6)
        );
        assert_eq!(
            object_store_coalesce_groups(64, 64, 256 << 20, 16, 4 << 20),
            Some(8)
        );
        // Large cells (> 4 MiB average per producer-consumer cell) skip coalescing to avoid
        // doubling S3 bandwidth when range GETs are already large.
        let huge_bytes = 16u64 * 16 * (8 << 20);
        assert_eq!(
            object_store_coalesce_groups(16, 16, huge_bytes, 16, 4 << 20),
            None
        );
    }
}
