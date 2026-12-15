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
use std::net::SocketAddr;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;

use exn::Exn;
use goose_ir::ErrorCode;
use goose_vector::IoError;
use goose_vector::MemoryTableSource;
use goose_vector::STAGE_SOURCE_KIND_IO;
use goose_vector::STAGE_SOURCE_KIND_MEMORY;
use goose_vector::ShuffleStore;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use goose_vector::try_encode_row_vector_chunk_compressed;
use parking_lot::Mutex;

use super::ActiveTaskGuard;
use super::exchange_stream::StageStreamParams;
use super::exchange_stream::build_stage_exchange_stream_override;
use super::exchange_stream::virtual_bucket_assignment_for_stage;
use super::open_worker_shuffle_store;
use super::open_worker_spill_runtime;
use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::inbox::WorkerInbox;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::EncodedStageScan;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::ScanCreditEndpoint;
use crate::distributed::protocol::WireMessage;
use crate::distributed::result_stream::ResultChannel;
use crate::distributed::shuffle::ShuffleTransport;
use crate::distributed::shuffle::with_streaming_shuffle_with_transport;
use crate::distributed::slots::WorkerSlots;
use crate::distributed::slots::worker_capacity;
use crate::distributed::stage_sessions::StageSessions;
use crate::distributed::transport::RpcAuthScope;
use crate::distributed::transport::RpcAuthToken;
use crate::distributed::transport::TUNNEL_FRAME_REPLY;
use crate::distributed::transport::TUNNEL_FRAME_REQUEST;
use crate::distributed::transport::TunnelSender;
use crate::distributed::transport::clear_credit_connections;
use crate::distributed::transport::decode_tunnel_frame;
use crate::distributed::transport::encode_tunnel_frame;
use crate::distributed::transport::mux::MuxServer;
use crate::distributed::transport::send_rpc_typed;
use crate::distributed::transport::send_scan_charge;
use crate::distributed::transport::start_stage_listener;
use crate::distributed::transport::tunnel::PendingCall;
use crate::distributed::transport::tunnel::TunnelResultChannel;
use crate::engine::ExchangeStreamOverride;
use crate::engine::ExecutionContext;
use crate::engine::execute_physical_plan;
use crate::memory_pool::MemoryPool;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;
use crate::pool::MorselThreadPool;

/// Multi-threaded Worker node executing physical stages over direct TCP and/or an outbound
/// coordinator control tunnel.
pub struct WorkerNode {
    addr: Option<SocketAddr>,
    pub(super) state: Arc<WorkerState>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

type TunnelStageCall = (u64, WireMessage, Option<Arc<PendingCall>>);

/// Dispatches coordinator-initiated RPCs arriving on an outbound worker control tunnel into the
/// worker's bounded stage and control thread pools without blocking the tunnel reader loop.
pub struct WorkerTunnelDispatcher {
    stages: Arc<StageSessions<TunnelStageCall>>,
    control: Arc<StageSessions<(u64, WireMessage)>>,
    active_streams: Arc<Mutex<HashMap<u64, Arc<PendingCall>>>>,
    send_tx: TunnelSender,
    closed: AtomicBool,
}

impl WorkerTunnelDispatcher {
    fn new(state: Arc<WorkerState>, shutdown: Arc<AtomicBool>, send_tx: TunnelSender) -> Self {
        let (stage_threads, _) =
            super::super::transport::pool_sizes(super::super::transport::host_cpus());
        let active_streams: Arc<Mutex<HashMap<u64, Arc<PendingCall>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let st_stage = Arc::clone(&state);
        let sh_stage = Arc::clone(&shutdown);
        let tx_stage = Arc::clone(&send_tx);
        let streams_stage = Arc::clone(&active_streams);
        let stages = StageSessions::new(
            1024,
            stage_threads,
            move |(call_id, msg, stream_rx): (u64, WireMessage, Option<Arc<PendingCall>>)| {
                let channel = stream_rx.map(|rx| {
                    ResultChannel::Tunnel(TunnelResultChannel::new(
                        call_id,
                        Arc::clone(&tx_stage),
                        rx,
                    ))
                });
                let reply = handle_stage_request(msg, &st_stage, &sh_stage, channel);
                streams_stage.lock().remove(&call_id);
                let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                let _ = (tx_stage)(frame);
            },
        );

        let st_ctrl = Arc::clone(&state);
        let sh_ctrl = Arc::clone(&shutdown);
        let tx_ctrl = Arc::clone(&send_tx);
        let control = StageSessions::new(1024, stage_threads.clamp(2, 8), move |(call_id, msg)| {
            let reply = handle_stage_request(msg, &st_ctrl, &sh_ctrl, None);
            let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
            let _ = (tx_ctrl)(frame);
        });

        Self {
            stages,
            control,
            active_streams,
            send_tx,
            closed: AtomicBool::new(false),
        }
    }

    /// Dispatches one binary frame received from the coordinator over the control tunnel.
    pub fn dispatch_frame(&self, frame: &[u8]) -> exn::Result<(), DistributedError> {
        let (call_id, kind, payload) = decode_tunnel_frame(frame)?;
        match kind {
            TUNNEL_FRAME_REPLY => {
                let target = self.active_streams.lock().get(&call_id).cloned();
                if let Some(stream) = target {
                    stream.push(payload.to_vec());
                }
                Ok(())
            }
            TUNNEL_FRAME_REQUEST => {
                let msg = match WireMessage::decode(payload) {
                    Ok(msg) => msg,
                    Err(e) => {
                        let reply = WireMessage::error(e.code, e.message.clone());
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                        return Ok(());
                    }
                };
                if msg.is_blocking_stage_message() {
                    let stream_rx = if matches!(
                        msg,
                        WireMessage::RunStage {
                            stream_results: true,
                            ..
                        }
                    ) {
                        let rx = Arc::new(PendingCall::default());
                        self.active_streams.lock().insert(call_id, Arc::clone(&rx));
                        Some(rx)
                    } else {
                        None
                    };
                    if self.stages.push((call_id, msg, stream_rx)).is_err() {
                        self.active_streams.lock().remove(&call_id);
                        let reply = WireMessage::error(
                            ErrorCode::QuotaExceeded,
                            "Worker request queue is saturated",
                        );
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                    }
                } else if self.control.push((call_id, msg)).is_err() {
                    let reply = WireMessage::error(
                        ErrorCode::QuotaExceeded,
                        "Worker control queue is saturated",
                    );
                    let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                    let _ = (self.send_tx)(out);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Stops accepting new calls, wakes any blocked streaming stages, and joins worker threads.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let streams: Vec<_> = self
            .active_streams
            .lock()
            .drain()
            .map(|(_, rx)| rx)
            .collect();
        for rx in streams {
            rx.close("Control tunnel disconnected".to_owned());
        }
        self.control.close();
        self.stages.close();
    }
}

impl Drop for WorkerTunnelDispatcher {
    fn drop(&mut self) {
        self.close();
    }
}

/// Observes only physical fragment dispatch and its terminal reply.
pub type FragmentObserver =
    Box<dyn Fn(u64, u64, usize, Option<u64>) -> Box<dyn FnOnce(&WireMessage) + Send> + Send + Sync>;

struct WorkerScanCreditLease {
    remaining: AtomicU64,
    next_chunk: AtomicU64,
    refill_lock: Mutex<()>,
    worker: String,
    endpoint: ScanCreditEndpoint,
    auth: Option<RpcAuthToken>,
    job_id: u64,
}

impl WorkerScanCreditLease {
    fn request(&self, bytes: u64, desired_bytes: u64, refund_bytes: u64) -> Result<u64, IoError> {
        let _auth = RpcAuthScope::enter(self.auth.as_ref());
        let msg = WireMessage::ChargeScanBytes {
            job_id: self.job_id,
            worker: self.worker.clone(),
            bytes,
            desired_bytes,
            refund_bytes,
        };
        let granted = send_scan_charge(&self.endpoint, &msg)
            .map_err(|e| IoError::new(e.code, e.message.clone()))?;
        if granted < bytes {
            return Err(IoError::transport("Insufficient scan credit grant"));
        }
        Ok(granted)
    }

    fn spend(&self, bytes: u64) -> bool {
        self.remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_sub(bytes)
            })
            .is_ok()
    }

    fn charge(&self, bytes: usize) -> Result<(), IoError> {
        let bytes = bytes as u64;
        if bytes == 0 || self.spend(bytes) {
            return Ok(());
        }
        let _guard = self.refill_lock.lock();
        if self.spend(bytes) {
            return Ok(());
        }
        // Reserve the balance so other drivers cannot spend it during the RPC.
        let existing = self.remaining.swap(0, Ordering::AcqRel);
        let shortfall = bytes - existing;
        let chunk = self.next_chunk.load(Ordering::Relaxed);
        match self.request(shortfall, chunk.max(shortfall), 0) {
            Ok(granted) => {
                self.remaining.store(granted - shortfall, Ordering::Release);
                self.next_chunk
                    .store((chunk * 2).min(64 << 20), Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                self.remaining.store(existing, Ordering::Release);
                Err(e)
            }
        }
    }

    fn refund_remaining(&self) {
        let _guard = self.refill_lock.lock();
        let unused = self.remaining.swap(0, Ordering::AcqRel);
        if unused > 0 {
            let _ = self.request(0, 0, unused);
        }
    }
}

pub(crate) struct WorkerState {
    scan_credits: Mutex<HashMap<u64, Arc<WorkerScanCreditLease>>>,
    observer: Option<FragmentObserver>,
    retained: Arc<crate::distributed::retained::RetainedFrames>,
    slots: Arc<WorkerSlots>,
    cpu_pool: Arc<MorselThreadPool>,
    reads: Arc<super::exchange_stream::RemoteReads>,
    instance_id: u64,
    auth: Option<RpcAuthToken>,
    storage: Option<Arc<dyn WorkerStorageProvider>>,
    config: ExecutionConfig,
    pub(super) inbox: Arc<WorkerInbox>,
    pub(super) memory: Arc<MemoryPool>,
    active_tasks: AtomicUsize,
    accepting_stages: Mutex<bool>,
}

fn shuffle_overlap(root: usize, stage: usize, headroom: usize, reserved: usize) -> usize {
    reserved
        .saturating_sub(root.saturating_sub(stage))
        .min(stage.saturating_sub(headroom) / 2)
}

// The operator deduction is capped, but the shuffle reservation is not.
// Leave only the part that fits beside the requested working set.
fn replay_spill_target(
    root: usize,
    stage: usize,
    reserved: usize,
    capacity: usize,
    required: usize,
) -> usize {
    if required > capacity {
        return 0;
    }
    let slack = root
        .saturating_sub(stage)
        .saturating_add(capacity - required);
    reserved.saturating_sub(slack)
}

// Only cost a plain, sealed exchange. Filtered base counts need not resemble
// the rows that reach this worker. The estimate can trigger eviction but
// never grants capacity on its own.
fn join_working_set(plan: &PhysicalPlan, inputs: &[IncomingExchangeSpec]) -> usize {
    let mut peak = 0;
    plan.visit(&mut |node| {
        let PhysicalPlan::HashJoin {
            left,
            right,
            build_side,
            on,
            ..
        } = node
        else {
            return;
        };
        let build = match build_side {
            crate::planner::BuildSide::Right => right,
            crate::planner::BuildSide::Left(_) => left,
        };
        let PhysicalPlan::ExchangeSource {
            exchange_id,
            estimated_base_rows: Some(total),
            has_filter_or_reduction: false,
            schema,
        } = build.as_ref()
        else {
            return;
        };
        let Some(input) = inputs
            .iter()
            .find(|e| e.exchange_id == *exchange_id && !e.committed.is_empty())
        else {
            return;
        };
        if input.total_buckets == 0 || on.is_empty() || !input.skew_slices.is_empty() {
            return;
        }
        let rows = if input.is_broadcast {
            *total
        } else {
            total
                .saturating_mul(input.assigned_buckets.len() as u64)
                .div_ceil(u64::from(input.total_buckets))
        };
        let Ok(rows) = usize::try_from(rows) else {
            return;
        };
        if let Some(bytes) = crate::operators::hash_join::estimated_replay_join_bytes(
            rows,
            schema.nominal_row_bytes(),
        ) {
            peak = peak.max(bytes);
        }
    });
    peak
}

impl WorkerState {
    fn stage_limit(&self, requested: Option<u64>) -> usize {
        let requested = requested
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(usize::MAX);
        self.config
            .memory_limit_bytes
            .unwrap_or(usize::MAX)
            .min(requested)
    }

    fn stage_pool(&self, requested: Option<u64>) -> Arc<MemoryPool> {
        self.memory.child(self.stage_limit(requested))
    }

    /// Every pool below a job's stage, including each execution's and the shuffle
    /// decoders', arbitrates through the job's arbiter. A decoder refused memory can then
    /// spill aggregation or join state of any of the job's stages on this worker.
    fn job_stage_pool(&self, job_id: u64, requested: Option<u64>) -> Arc<MemoryPool> {
        let limit = self.stage_limit(requested);
        match self.inbox.job_spill_arbiter(job_id, limit) {
            Some(arbiter) => {
                self.retained.set_job_arbiter(job_id, arbiter.clone());
                self.memory.child_with_arbiter(limit, arbiter)
            }
            None => self.memory.child(limit),
        }
    }

    fn status_reply(&self, active: usize) -> WireMessage {
        WireMessage::Pong {
            instance_id: self.instance_id,
            cpu_cores: self.cpu_cores() as u32,
            slot_capacity: self.slots.capacity() as u32,
            active_tasks: u32::try_from(active).unwrap_or(u32::MAX),
        }
    }

    pub(crate) fn cpu_cores(&self) -> usize {
        self.cpu_pool.num_workers()
    }

    pub(crate) fn active_tasks(&self) -> usize {
        self.active_tasks.load(Ordering::Relaxed)
    }
}

impl WorkerNode {
    /// Number of persistent CPU workers available to execute this node's stages.
    pub fn cpu_cores(&self) -> usize {
        self.state.cpu_cores()
    }

    pub fn slot_capacity(&self) -> usize {
        self.state.slots.capacity()
    }

    /// Effective root, shuffle and default stage budgets, in bytes.
    pub fn memory_limits(&self) -> (usize, usize, usize) {
        (
            self.state.memory.limit_bytes(),
            self.state.retained.limit_bytes(),
            self.state.stage_pool(None).limit_bytes(),
        )
    }

    pub fn start(bind_addr: &str, config: ExecutionConfig) -> exn::Result<Self, DistributedError> {
        Self::start_inner(Some(bind_addr), config, None, None, None)
    }

    pub fn start_with_storage(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_with_storage_and_token(bind_addr, config, storage, None)
    }

    pub fn start_with_storage_and_token(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(Some(bind_addr), config, Some(storage), auth, None)
    }

    pub fn start_with_optional_observer(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(Some(bind_addr), config, Some(storage), auth, observer)
    }

    /// Starts a worker without binding any inbound TCP listener (control-plane tunnel only).
    pub fn start_tunnel_only(
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(None, config, Some(storage), auth, observer)
    }

    /// Creates a tunnel dispatcher bound to this worker's execution state.
    pub fn tunnel_dispatcher(&self, send_tx: TunnelSender) -> WorkerTunnelDispatcher {
        WorkerTunnelDispatcher::new(Arc::clone(&self.state), Arc::clone(&self.shutdown), send_tx)
    }

    fn start_inner(
        bind_addr: Option<&str>,
        config: ExecutionConfig,
        storage: Option<Arc<dyn WorkerStorageProvider>>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        let memory = MemoryPool::worker_root(
            super::super::slots::worker_memory_budget(config.memory_limit_bytes)
                .unwrap_or(usize::MAX),
        );
        let stage_shuffle_cap = config
            .memory_limit_bytes
            .map_or(usize::MAX, |limit| (limit / 2).max(1));
        let is_default_inbox = config.worker_inbox_limit_bytes
            == crate::config::default_worker_inbox_limit_bytes()
            || config.worker_inbox_limit_bytes == crate::config::DEFAULT_WORKER_INBOX_LIMIT_BYTES;
        let shuffle_limit = if is_default_inbox {
            if stage_shuffle_cap != usize::MAX {
                stage_shuffle_cap
            } else {
                config.worker_inbox_limit_bytes
            }
        } else {
            config.worker_inbox_limit_bytes.min(stage_shuffle_cap)
        };
        let shuffle_pool = memory.child(shuffle_limit);
        let listener = match bind_addr {
            Some(bind_addr) => {
                let listener = TcpListener::bind(bind_addr).map_err(|e| {
                    DistributedError::transport(format!("Worker bind error on {bind_addr}: {e}"))
                })?;
                let addr = listener
                    .local_addr()
                    .map_err(|e| DistributedError::transport(format!("local_addr error: {e}")))?;
                Some((listener, addr))
            }
            None => None,
        };
        let addr = listener.as_ref().map(|(_, addr)| *addr);
        let shutdown = Arc::new(AtomicBool::new(false));
        let cpu_workers = config.num_drivers.min(super::super::transport::host_cpus());
        let state = Arc::new(WorkerState {
            scan_credits: Mutex::default(),
            observer,
            retained: Arc::new(
                crate::distributed::retained::RetainedFrames::new_with_force_spill(
                    shuffle_pool.clone(),
                    config.shuffle_force_spill,
                ),
            ),
            slots: Arc::new(WorkerSlots::new(worker_capacity(
                config.num_drivers,
                config.memory_limit_bytes,
            ))),
            reads: Arc::new(super::exchange_stream::RemoteReads::for_cores(cpu_workers)),
            cpu_pool: Arc::new(MorselThreadPool::for_worker(cpu_workers)),
            instance_id: super::next_distributed_job_id(),
            auth: auth.clone(),
            storage,
            config,
            inbox: Arc::new(WorkerInbox::with_pool(shuffle_pool)),
            memory,
            active_tasks: AtomicUsize::new(0),
            accepting_stages: Mutex::new(true),
        });

        let handle = match listener {
            Some((listener, _)) => {
                let st = Arc::clone(&state);
                let sh = Arc::clone(&shutdown);
                let handle = start_stage_listener(
                    listener,
                    Arc::clone(&shutdown),
                    false,
                    auth,
                    Some(MuxServer::new(
                        state.inbox.clone(),
                        state.config.worker_inbox_limit_bytes,
                        state.config.exchange_credit_window_bytes,
                    )),
                    move |msg, socket| {
                        handle_stage_request(msg, &st, &sh, socket.map(ResultChannel::Tcp))
                    },
                )
                .map_err(|e| DistributedError::transport(format!("Worker listen error: {e}")))?;
                Some(handle)
            }
            None => None,
        };

        Ok(Self {
            addr,
            state,
            shutdown,
            handle,
        })
    }

    pub fn instance_id(&self) -> u64 {
        self.state.instance_id
    }

    pub fn direct_addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    pub fn addr(&self) -> String {
        self.addr.map_or_else(String::new, |addr| addr.to_string())
    }

    pub fn active_tasks(&self) -> usize {
        self.state.active_tasks.load(Ordering::Relaxed)
    }

    pub fn begin_drain(&self) {
        *self.state.accepting_stages.lock() = false;
    }

    pub fn stop(&mut self) {
        self.begin_drain();
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

impl Drop for WorkerNode {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
pub(crate) fn handle_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
) -> WireMessage {
    handle_stage_request(msg, state, shutdown, None)
}

pub(super) fn handle_stage_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<ResultChannel>,
) -> WireMessage {
    let finished = match (&state.observer, &msg) {
        (
            Some(observe),
            WireMessage::RunStage {
                job_id,
                stage_id,
                worker_id,
                outgoing,
                ..
            },
        ) => Some(observe(
            *job_id,
            *stage_id & !super::PREPARED_STAGE,
            *worker_id,
            outgoing.as_ref().and_then(|out| out.attempt),
        )),
        (
            Some(observe),
            WireMessage::RunSinkStage {
                job_id,
                stage_id,
                worker_id,
                ..
            },
        ) => Some(observe(
            *job_id,
            *stage_id & !super::PREPARED_STAGE,
            *worker_id,
            None,
        )),
        _ => None,
    };
    let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_worker_request(msg, state, shutdown, socket)
    }))
    .unwrap_or_else(|_| WireMessage::error(ErrorCode::Internal, "Worker request panicked"));
    if let Some(finish) = finished {
        finish(&reply);
    }
    reply
}

fn dispatch_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<ResultChannel>,
) -> WireMessage {
    let _auth = RpcAuthScope::enter(state.auth.as_ref());
    let _active_stage = if msg.is_blocking_stage_message() {
        let accepting = state.accepting_stages.lock();
        if !*accepting {
            return WireMessage::error(ErrorCode::Transport, "Worker is draining");
        }
        Some(ActiveTaskGuard::new(&state.active_tasks))
    } else {
        None
    };
    let _job_stage = match &msg {
        WireMessage::RunStage {
            job_id,
            stage_id,
            incoming_exchanges,
            ..
        }
        | WireMessage::RunSinkStage {
            job_id,
            stage_id,
            incoming_exchanges,
            ..
        } => {
            let live_inputs = if stage_id & super::PREPARED_STAGE != 0 {
                Some({
                    // A producer can read already committed or pushed predecessors.
                    if matches!(&msg, WireMessage::RunStage { outgoing: Some(out), .. } if out.stream_overlap)
                    {
                        &[][..]
                    } else {
                        incoming_exchanges.as_slice()
                    }
                })
            } else if incoming_exchanges
                .iter()
                .any(|input| input.producer_addrs.is_empty())
                || matches!(&msg, WireMessage::RunStage { outgoing: Some(out), .. } if out.attempt.is_none())
            {
                // A fresh worker at this address cannot own this job’s pushed inbox.
                Some(&[][..])
            } else {
                None
            };
            match state.inbox.enter_stage(*job_id, live_inputs) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        _ => None,
    };
    let _cpu = MorselThreadPool::enter_worker(Some(state.cpu_pool.clone()));
    let _stage_ticket = if let Some(work) = msg.stage_identity() {
        let cancelled = match &msg {
            WireMessage::RunStage { job_id, .. } | WireMessage::RunSinkStage { job_id, .. } => {
                match state.inbox.flag(*job_id) {
                    Ok(flag) => flag,
                    Err(e) => return WireMessage::error(e.code, e.message),
                }
            }
            _ => Arc::new(AtomicBool::new(false)),
        };
        let reserved = match state.inbox.take_pipeline_ticket(work.0, work.1) {
            Ok(None) if work.1 & super::PREPARED_STAGE != 0 => {
                return WireMessage::error(
                    ErrorCode::Transport,
                    "Prepared stage missing on worker",
                );
            }
            Ok(ticket) => ticket,
            Err(e) => return WireMessage::error(e.code, e.message),
        };
        match reserved.map_or_else(
            || {
                state
                    .slots
                    .demand(msg.stage_tenant(), work, cancelled, msg.stage_deadline())
                    .and_then(|demand| demand.acquire())
            },
            Ok,
        ) {
            Ok(ticket) => Some(ticket),
            Err(e) => return WireMessage::error(e.code, e.message),
        }
    } else {
        None
    };
    let _tenant = msg.stage_tenant().enter();
    let deadline = msg.stage_deadline();
    let _scope = deadline.enter();
    let scan_budget = match &msg {
        WireMessage::RunStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        }
        | WireMessage::RunSinkStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        } => state
            .inbox
            .static_progress(*job_id)
            .expect("active stage owns job")
            .with_stage_limit(msg.stage_scan_limit())
            .with_scan_shard(*job_id, *stage_id, *worker_id, *num_workers),
        _ => Default::default(),
    };
    let scan_budget = match msg.stage_identity() {
        Some((job, _)) => scan_budget.with_remote_charge(state.inbox.scan_charge(job)),
        None => scan_budget,
    };
    scan_budget.set_cpu_capacity(state.cpu_cores());
    let _query_cpu = scan_budget.enter_query_cpu();
    let _scan_scope = scan_budget.enter();
    if deadline.remaining_ms() == Some(0) {
        return WireMessage::error(ErrorCode::Cancelled, "Query deadline expired");
    }
    let wire_err = |e: DistributedError| WireMessage::from_distributed(e);
    let io_err = |e: Exn<IoError>| WireMessage::from_distributed(DistributedError::from_io_exn(&e));
    let require_storage = || -> exn::Result<&Arc<dyn WorkerStorageProvider>, IoError> {
        state.storage.as_ref().ok_or_else(|| {
            Exn::new(IoError::internal(
                "Worker has no WorkerStorageProvider configured",
            ))
        })
    };
    match msg {
        WireMessage::ReadStaticProgress { job_id } => {
            let budget = state.inbox.static_progress(job_id).unwrap_or_default();
            budget.set_cpu_capacity(state.cpu_cores());
            let mut sample = budget.worker_snapshot();
            let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
            sample.mem_bytes = mem_bytes;
            sample.live_disk_bytes = live_disk_bytes;
            WireMessage::StaticProgress { sample }
        }
        WireMessage::Shutdown => {
            *state.accepting_stages.lock() = false;
            shutdown.store(true, Ordering::Release);
            WireMessage::Ack
        }
        WireMessage::PreparePipelineStage {
            job_id,
            stage_id,
            reserve,
            tenant,
            deadline,
        } => {
            if !reserve {
                let _ = state.inbox.take_pipeline_ticket(job_id, stage_id);
                return WireMessage::Ack;
            }
            let flag = match state.inbox.pipeline_flag(job_id) {
                Ok(flag) => flag,
                Err(e) => return wire_err(e),
            };
            match state
                .slots
                .demand(
                    tenant,
                    (job_id, stage_id & !super::PREPARED_STAGE),
                    flag.clone(),
                    deadline,
                )
                .and_then(|demand| demand.request())
            {
                Ok(ticket) if ticket.granted() => {
                    match state
                        .inbox
                        .set_pipeline_ticket(job_id, stage_id, &flag, ticket, deadline)
                    {
                        Ok(()) if stage_id & super::PREPARED_STAGE != 0 => {
                            state.status_reply(state.active_tasks())
                        }
                        Ok(()) => WireMessage::Ack,
                        Err(e) => wire_err(e),
                    }
                }
                Ok(_) => WireMessage::PipelineBusy,
                Err(e) => WireMessage::error(e.code, e.message),
            }
        }
        WireMessage::ReadWorkerSlots { after } => WireMessage::WorkerSlots {
            instance_id: state.instance_id,
            snapshot: {
                let mut snapshot = state.slots.snapshot(after);
                snapshot.drivers = state.cpu_pool.worker_usage();
                (snapshot.remote_payload_bytes, snapshot.remote_read_ns) = state.reads.snapshot();
                snapshot
            },
        },
        WireMessage::Ping { version }
            if version != crate::distributed::protocol::PROTOCOL_VERSION =>
        {
            let error = crate::distributed::protocol::incompatible_version(version);
            WireMessage::error(error.code, error.message)
        }
        WireMessage::Ping { .. } if !*state.accepting_stages.lock() => {
            WireMessage::error(ErrorCode::Transport, "Worker is draining")
        }
        WireMessage::Ping { .. } => state.status_reply(state.active_tasks()),
        WireMessage::OpenJob {
            profile_shuffle,
            job_id,
            scan_credit: Some((worker, endpoint)),
            read_limits,
        } => {
            let spill = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            let lease = {
                let mut credits = state.scan_credits.lock();
                let lease = credits.entry(job_id).or_insert_with(|| {
                    Arc::new(WorkerScanCreditLease {
                        remaining: AtomicU64::new(0),
                        next_chunk: AtomicU64::new(4 << 20),
                        refill_lock: Mutex::new(()),
                        worker,
                        endpoint,
                        auth: state.auth.clone(),
                        job_id,
                    })
                });
                Arc::clone(lease)
            };
            let charge = Arc::new(move |bytes| lease.charge(bytes));
            state
                .inbox
                .open_with_read_limits(job_id, spill, Some(charge), read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::OpenJob {
            profile_shuffle,
            job_id,
            scan_credit: None,
            read_limits,
        } => {
            let spill_rt = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            state
                .inbox
                .open_with_read_limits(job_id, spill_rt, None, read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::ClearJob { job_id } | WireMessage::CancelJob { job_id } => {
            let profile = state.inbox.shuffle_profile(job_id);
            let drained = state.inbox.clear(job_id);
            state.retained.clear(job_id);
            state.reads.clear_job_targets(job_id);
            let lease = state.scan_credits.lock().remove(&job_id);
            if drained.is_ok()
                && matches!(msg, WireMessage::ClearJob { .. })
                && let Some(lease) = lease
            {
                lease.refund_remaining();
            }
            clear_credit_connections(job_id);
            drained.map_or_else(wire_err, |()| {
                if matches!(msg, WireMessage::ClearJob { .. }) {
                    // A different pipeline can own a reserved ticket before its stage starts.
                    let active = state
                        .active_tasks()
                        .max(usize::from(state.slots.has_demand()));
                    match profile {
                        Some(recorder) => WireMessage::ShuffleProfile {
                            instance_id: state.instance_id,
                            active_tasks: u32::try_from(active).unwrap_or(u32::MAX),
                            edges: recorder.snapshot(),
                        },
                        None => state.status_reply(active),
                    }
                } else {
                    WireMessage::Ack
                }
            })
        }
        WireMessage::PushShuffleChunk {
            job_id,
            exchange_id,
            bucket_id,
            chunk_bytes,
        } => push_remote(state, job_id, exchange_id, bucket_id, chunk_bytes),
        WireMessage::ReadCommittedChunk {
            route,
            job,
            attempt,
            bucket,
            seq,
            feedback,
        } => {
            if let (Some((exchange, _, receiver)), Some(fb)) = (route, feedback) {
                state
                    .reads
                    .record_outbound_feedback_for_route(job, exchange, receiver, fb);
            }
            let peer = route.and_then(|(exchange, sender, receiver)| {
                state.inbox.shuffle_profile(job).map(|recorder| {
                    recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                        exchange,
                        sender: Some(sender),
                        receiver: Some(receiver),
                    })
                })
            });
            match state
                .retained
                .read_profiled(job, (attempt, bucket, seq), peer.as_ref())
            {
                Ok(Some(mut bytes)) => {
                    bytes.send_profile = peer;
                    WireMessage::CommittedChunk { bytes }
                }
                Ok(None) => WireMessage::error(
                    ErrorCode::Transport,
                    "Committed producer output is unavailable",
                ),
                Err(e) => wire_err(e),
            }
        }
        WireMessage::ReadCommittedChunks {
            route,
            job,
            keys,
            feedback,
        } => {
            if let (Some((exchange, _, receiver)), Some(fb)) = (route, feedback) {
                state
                    .reads
                    .record_outbound_feedback_for_route(job, exchange, receiver, fb);
            }
            const MAX_REMOTE_BATCH_CHUNKS: usize = 64;
            const MAX_REMOTE_BATCH_BYTES: usize = 4 << 20;
            let peer = route.and_then(|(exchange, sender, receiver)| {
                state.inbox.shuffle_profile(job).map(|recorder| {
                    recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                        exchange,
                        sender: Some(sender),
                        receiver: Some(receiver),
                    })
                })
            });
            let capped_keys = &keys[..keys.len().min(MAX_REMOTE_BATCH_CHUNKS)];
            let max_bytes = MAX_REMOTE_BATCH_BYTES.min((state.retained.limit_bytes() / 8).max(1));
            match state
                .retained
                .read_batch_bounded(job, capped_keys, max_bytes, peer.as_ref())
            {
                Ok(chunks) if !chunks.is_empty() => WireMessage::CommittedChunks {
                    chunks,
                    send_profile: peer,
                },
                Ok(_) => WireMessage::error(
                    ErrorCode::Transport,
                    "Committed producer output is unavailable",
                ),
                Err(e) => wire_err(e),
            }
        }
        WireMessage::RestoreExchangeChunks {
            job_id,
            exchange_id,
            chunks,
        } => {
            for (index, (bucket, bytes)) in chunks.into_iter().enumerate() {
                match push_remote(state, job_id, exchange_id, bucket, bytes) {
                    WireMessage::PushShuffleAck => {}
                    WireMessage::PushShuffleBackpressure { .. } => {
                        return WireMessage::RestoredPrefix {
                            count: index as u32,
                        };
                    }
                    error => return error,
                }
            }
            WireMessage::PushShuffleAck
        }
        WireMessage::TakeExchangeChunks {
            job_id,
            exchange_id,
        } => match state.inbox.drain_exchange_wire_chunks_with_policy(
            job_id,
            exchange_id,
            state.config.shuffle_column_encoding,
        ) {
            Ok(chunks) => WireMessage::ExchangeChunks { chunks },
            Err(e) => wire_err(e),
        },
        WireMessage::OpenStreamExchange {
            job_id,
            exchange_id,
            expected_producers,
            credit_window_bytes,
        } => match state.inbox.open_stream_exchange(
            job_id,
            exchange_id,
            expected_producers,
            usize::try_from(credit_window_bytes).unwrap_or(usize::MAX),
        ) {
            Ok(()) => WireMessage::Ack,
            Err(e) => wire_err(e),
        },
        WireMessage::FinishShuffleStream {
            job_id,
            exchange_id,
            producer_id,
        } => match state
            .inbox
            .finish_stream_producer(job_id, exchange_id, producer_id)
        {
            Ok(()) => WireMessage::Ack,
            Err(e) => wire_err(e),
        },
        stage @ (WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. }) => {
            let origin = match &stage {
                WireMessage::RunStage {
                    job_id,
                    stage_id,
                    worker_id,
                    outgoing,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: outgoing.as_ref().and_then(|o| o.attempt),
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                WireMessage::RunSinkStage {
                    job_id,
                    stage_id,
                    worker_id,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: None,
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                _ => Default::default(),
            };
            execute_worker_stage(state, stage, socket)
                .unwrap_or_else(|e| WireMessage::from_distributed(e.with_context(origin)))
        }
        WireMessage::RunCompactionTask {
            job_id: _,
            task_json,
        } => match require_storage().and_then(|s| s.execute_compaction_task_json(&task_json)) {
            Ok(outcome_json) => WireMessage::CompactionTaskResult { outcome_json },
            Err(e) => io_err(e),
        },
        WireMessage::CoalesceShuffleSegments {
            job_id,
            exchange_id,
            output_attempt,
            output_fragment,
            num_buckets,
            bucket_owners,
            input_runs,
            object_store,
            memory_limit_bytes,
            deadline,
        } => {
            let _deadline_guard = deadline.enter();
            let run = || -> Result<WireMessage, DistributedError> {
                let cancelled = state.inbox.flag(job_id)?;
                let mut store = open_worker_shuffle_store(
                    state.storage.as_ref(),
                    &object_store,
                    cancelled.clone(),
                )?;
                if let Some(recorder) = state.inbox.shuffle_profile(job_id) {
                    let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                        exchange: exchange_id,
                        sender: None,
                        receiver: Some(output_fragment),
                    });
                    store = crate::metrics::shuffle::observe_store(&store, Some(peer));
                }
                let pool = state.job_stage_pool(job_id, memory_limit_bytes);
                let runs = crate::distributed::packed::coalesce_segments(
                    crate::distributed::packed::CoalesceRequest {
                        store: &store,
                        job: job_id,
                        input_runs: &input_runs,
                        output_attempt,
                        output_fragment,
                        num_buckets,
                        bucket_owners: &bucket_owners,
                        pool: &pool,
                        cancelled: &cancelled,
                    },
                )?;
                Ok(WireMessage::CoalescedShuffleResult { runs })
            };
            run().unwrap_or_else(WireMessage::from_distributed)
        }
        other => WireMessage::error(
            ErrorCode::Internal,
            format!("Unexpected message on worker: {other:?}"),
        ),
    }
}

/// The completion frame and its buckets share an attempt ID, allowing replay
/// to recover the original worker profile as well as its committed rows.
fn retain_completion(
    state: &WorkerState,
    job: u64,
    sealed: Option<crate::distributed::packed::SealedSegment>,
    output: &OutgoingExchange,
    response: &WireMessage,
) -> Result<(), DistributedError> {
    let Some(attempt) = output.attempt else {
        return Ok(());
    };
    let bucket = crate::distributed::protocol::COMPLETION_BUCKET;
    let bytes = response.encode();
    let flag = state.inbox.flag(job)?;
    if let Some(segment) = sealed {
        segment.publish(bytes)
    } else {
        let spill = open_worker_spill_runtime(state.storage.as_ref())?;
        state
            .retained
            .write(
                job,
                (attempt, bucket, 0),
                Arc::new(bytes),
                spill.as_ref(),
                &flag,
            )
            .map(|_| ())
    }
}

fn push_remote(
    state: &WorkerState,
    job_id: u64,
    exchange_id: u64,
    bucket_id: u16,
    chunk_bytes: Vec<u8>,
) -> WireMessage {
    match state.inbox.push_wire(
        job_id,
        exchange_id,
        bucket_id,
        chunk_bytes,
        state.config.worker_inbox_limit_bytes,
    ) {
        Ok(true) => WireMessage::PushShuffleAck,
        Ok(false) => WireMessage::PushShuffleBackpressure { retry_micros: 500 },
        Err(e) => WireMessage::error(e.code, e.message),
    }
}

struct WorkerRemoteStagingCleanup {
    runtime: Arc<dyn SinkRuntime>,
    target_path: String,
    staging_dir: std::path::PathBuf,
    worker_id: usize,
}

impl Drop for WorkerRemoteStagingCleanup {
    fn drop(&mut self) {
        self.runtime.cleanup_worker_remote_staging(
            &self.target_path,
            &self.staging_dir,
            self.worker_id,
        );
    }
}

fn decode_stage_scans_for_worker(
    stage_scans: &[EncodedStageScan],
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
    replay_off_owner: bool,
) -> Result<HashMap<String, Arc<dyn TableSource>>, DistributedError> {
    let mut stage_catalog = HashMap::with_capacity(stage_scans.len());
    for scan in stage_scans {
        let source: Arc<dyn TableSource> = match scan.kind_tag {
            STAGE_SOURCE_KIND_MEMORY => Arc::new(
                MemoryTableSource::decode_stage_source(
                    &scan.table_name,
                    scan.schema.clone(),
                    &scan.payload,
                )
                .map_err(|e| DistributedError::from_io_exn(&e))?,
            ),
            STAGE_SOURCE_KIND_IO => {
                let provider = storage.ok_or_else(|| {
                    DistributedError::internal("Worker has no WorkerStorageProvider configured")
                })?;
                provider
                    .decode_stage_source_for_attempt(
                        replay_off_owner,
                        &scan.table_name,
                        &scan.schema,
                        &scan.payload,
                        scan.credentials.clone(),
                    )
                    .map_err(|e| DistributedError::from_io_exn(&e))?
            }
            tag => {
                return Err(DistributedError::data_corruption(format!(
                    "Unknown stage scan kind tag {tag}"
                )));
            }
        };
        stage_catalog.insert(scan.table_name.clone(), source);
    }
    Ok(stage_catalog)
}

struct PreparedWorkerStageEnv {
    replay_spill_bytes: u64,
    shuffle_writer_store: Option<Arc<dyn ShuffleStore>>,
    cancelled: Arc<AtomicBool>,
    stream_override: ExchangeStreamOverride,
    pool: Arc<MemoryPool>,
    operator_pool: Arc<MemoryPool>,
    stage_catalog: HashMap<String, Arc<dyn TableSource>>,
    local_cfg: ExecutionConfig,
    stage_spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    virtual_bucket_assignment: Option<(usize, Arc<Vec<u16>>)>,
}

struct WorkerStageEnvParams<'a> {
    job_id: u64,
    worker_id: usize,
    num_workers: usize,
    plan: &'a mut PhysicalPlan,
    stage_scans: &'a [EncodedStageScan],
    incoming_shuffle: Option<&'a ObjectStoreShuffleSpec>,
    incoming_object_store_exchanges: &'a [u64],
    incoming_exchanges: &'a [IncomingExchangeSpec],
    stage_memory_limit_bytes: Option<u64>,
    outgoing: Option<&'a OutgoingExchange>,
    sink_stage: bool,
    replay_off_owner: bool,
    stage_ttff_ns: Option<Arc<std::sync::atomic::AtomicU64>>,
}

fn prepare_worker_stage_env(
    state: &WorkerState,
    params: WorkerStageEnvParams<'_>,
) -> Result<PreparedWorkerStageEnv, DistributedError> {
    let cancelled = state.inbox.flag(params.job_id)?;
    if params.num_workers == 0 || params.worker_id >= params.num_workers {
        return Err(DistributedError::internal(
            "Worker index is outside the stage worker count",
        ));
    }
    validate_worker_stage_sinks(params.plan, params.sink_stage)?;
    let stage_catalog = decode_stage_scans_for_worker(
        params.stage_scans,
        state.storage.as_ref(),
        params.replay_off_owner,
    )?;
    // Build direction is derived locally from decoded scan metadata and never
    // changes the versioned stage payload. Each stage binds it once before its drivers start.
    crate::planner::build_side::prepare(params.plan, &stage_catalog);
    let mut local_cfg = state
        .config
        .clone()
        .with_execution_mode(ExecutionMode::Local);
    local_cfg.scan_byte_budget = goose_vector::ScanByteBudget::current();
    local_cfg.query_deadline = goose_vector::QueryDeadline::current();
    let pool = state.job_stage_pool(params.job_id, params.stage_memory_limit_bytes);
    // Both incoming exchange decoders and outgoing shuffle encoders need space
    // in the stage pool when a stateful operator fills its budget and spills.
    let mut needs_exchange = false;
    params
        .plan
        .visit(&mut |p| needs_exchange |= matches!(p, PhysicalPlan::ExchangeSource { .. }));
    let mut shuffle_writer_store = params
        .outgoing
        .and_then(|out| out.object_store.as_ref())
        .map(|spec| open_worker_shuffle_store(state.storage.as_ref(), spec, cancelled.clone()))
        .transpose()?;
    if let (Some(store), Some(out), Some(recorder)) = (
        &shuffle_writer_store,
        params.outgoing,
        state.inbox.shuffle_profile(params.job_id),
    ) {
        let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
            exchange: out.exchange_id,
            sender: Some(params.worker_id as u32),
            receiver: None,
        });
        shuffle_writer_store = Some(crate::metrics::shuffle::observe_store(store, Some(peer)));
    }
    let limit = pool.limit_bytes();
    let mut headroom = 0;
    if limit != usize::MAX {
        if needs_exchange {
            headroom = crate::distributed::shuffle::decode_headroom(limit, local_cfg.num_drivers);
            if params.incoming_shuffle.is_some() {
                headroom += crate::distributed::packed::directory_budget(limit);
            }
        }
        if let Some(store) = &shuffle_writer_store {
            headroom += crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
            headroom = headroom.saturating_add(crate::distributed::packed::writer_workspace(
                store.segment_block_bytes(),
            ));
            // Tiny exchanges can still finish with only a fraction of a full part.
            headroom = headroom.min(limit - limit / 4);
        } else if !needs_exchange && params.outgoing.is_some() {
            headroom = crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
        }
    }
    // Only shuffle bytes that compete with this stage for the same capacity
    // reduce its operator budget. The parent still charges every sibling.
    let stage_spill = open_worker_spill_runtime(state.storage.as_ref())?;
    let mut replay_spill_bytes = 0;
    let root = state.memory.limit_bytes();
    let reserved = state.retained.pool_reserved_bytes();
    let mut retained_hot = shuffle_overlap(root, limit, headroom, reserved);
    let has_direct_inputs = params.incoming_shuffle.is_none()
        || (!params.incoming_object_store_exchanges.is_empty()
            && params.incoming_exchanges.iter().any(|s| {
                !params
                    .incoming_object_store_exchanges
                    .contains(&s.exchange_id)
            }));
    if retained_hot > 0
        && needs_exchange
        && has_direct_inputs
        && let Some(spill) = stage_spill.as_deref()
    {
        let required = join_working_set(params.plan, params.incoming_exchanges);
        let capacity = limit.saturating_sub(headroom);
        let target = replay_spill_target(root, limit, reserved, capacity, required);
        if required > capacity.saturating_sub(retained_hot) && target > 0 {
            let attempts = params
                .incoming_exchanges
                .iter()
                .filter(|input| {
                    params.incoming_shuffle.is_none()
                        || (!params.incoming_object_store_exchanges.is_empty()
                            && !params
                                .incoming_object_store_exchanges
                                .contains(&input.exchange_id))
                })
                .flat_map(|input| {
                    input
                        .committed
                        .iter()
                        .map(|run| (run.attempt, input.exchange_id))
                })
                .collect();
            replay_spill_bytes = state.retained.spill_committed(
                params.job_id,
                &attempts,
                target,
                spill,
                &cancelled,
                state.inbox.shuffle_profile(params.job_id).as_deref(),
            )?;
            // A reader can still hold an old payload. Recheck the pool rather
            // than crediting the bytes written, which can differ from capacity.
            retained_hot = shuffle_overlap(
                state.memory.limit_bytes(),
                limit,
                headroom,
                state.retained.pool_reserved_bytes(),
            );
        }
    }
    let operator_pool = if headroom > 0 || retained_hot > 0 {
        pool.child(limit.saturating_sub(headroom).saturating_sub(retained_hot))
    } else {
        pool.clone()
    };
    local_cfg.memory_limit_bytes = operator_pool
        .is_bounded()
        .then_some(operator_pool.limit_bytes());
    let stream_override = build_stage_exchange_stream_override(StageStreamParams {
        worker_id: params.worker_id as u32,
        reads: state.reads.clone(),
        pool: pool.clone(),
        storage: state.storage.as_ref(),
        inbox: &state.inbox,
        job_id: params.job_id,
        auth: state.auth.clone(),
        retained: state.retained.clone(),
        needs_exchange,
        cancelled: &cancelled,
        incoming_shuffle: params.incoming_shuffle,
        incoming_object_store_exchanges: params.incoming_object_store_exchanges,
        incoming_exchanges: params.incoming_exchanges,
        stage_ttff_ns: params.stage_ttff_ns,
    })?;

    state
        .inbox
        .register_stage_resources(params.job_id, &pool, stage_spill.as_ref());
    let virtual_bucket_assignment = virtual_bucket_assignment_for_stage(params.incoming_exchanges);
    Ok(PreparedWorkerStageEnv {
        replay_spill_bytes,
        shuffle_writer_store,
        cancelled,
        stream_override,
        pool,
        operator_pool,
        stage_catalog,
        local_cfg,
        stage_spill,
        virtual_bucket_assignment,
    })
}

fn execute_worker_stage(
    state: &WorkerState,
    mut message: WireMessage,
    socket: Option<ResultChannel>,
) -> Result<WireMessage, DistributedError> {
    let task_clock = message
        .stage_identity()
        .and_then(|(job, _)| state.inbox.shuffle_profile(job))
        .map(|_| {
            goose_ir::task_path::Attempt::begin(|| {
                static ORIGIN: std::sync::OnceLock<fastant::Instant> = std::sync::OnceLock::new();
                ORIGIN
                    .get_or_init(fastant::Instant::now)
                    .elapsed()
                    .as_nanos() as u64
            })
        });
    let stage_ttff_ns = task_clock
        .is_some()
        .then(|| Arc::new(std::sync::atomic::AtomicU64::new(0)));
    let setup_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::StageSetup);
    // Extract only the output-specific fields before destructuring the common stage envelope.
    let stream_results = matches!(
        &message,
        WireMessage::RunStage {
            stream_results: true,
            ..
        }
    );
    if stream_results && socket.is_none() {
        return Err(DistributedError::transport(
            "Missing root result connection",
        ));
    }
    let outgoing = match &mut message {
        WireMessage::RunStage { outgoing, .. } => outgoing.take(),
        _ => None,
    };
    if outgoing
        .as_ref()
        .is_some_and(|out| out.target_addrs.is_empty())
    {
        return Err(DistributedError::internal(
            "Outgoing exchange has no destination workers",
        ));
    }
    let sink = if let WireMessage::RunSinkStage {
        run_id,
        sink_credentials,
        ..
    } = &mut message
    {
        let storage = state.storage.as_ref().ok_or_else(|| {
            DistributedError::internal("Worker has no WorkerStorageProvider configured")
        })?;
        storage
            .validate_run_id(run_id)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        Some((
            storage,
            std::mem::take(run_id),
            std::mem::take(sink_credentials),
        ))
    } else {
        None
    };
    let (WireMessage::RunStage {
        job_id,
        worker_id,
        num_workers,
        mut plan,
        stage_scans,
        incoming_shuffle,
        incoming_object_store_exchanges,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        ..
    }
    | WireMessage::RunSinkStage {
        job_id,
        worker_id,
        num_workers,
        mut plan,
        stage_scans,
        incoming_shuffle,
        incoming_object_store_exchanges,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        ..
    }) = message
    else {
        unreachable!()
    };
    let env = prepare_worker_stage_env(
        state,
        WorkerStageEnvParams {
            job_id,
            worker_id,
            num_workers,
            plan: &mut plan,
            stage_scans: &stage_scans,
            incoming_shuffle: incoming_shuffle.as_ref(),
            incoming_object_store_exchanges: &incoming_object_store_exchanges,
            incoming_exchanges: &incoming_exchanges,
            stage_memory_limit_bytes: memory_limit_bytes,
            outgoing: outgoing.as_ref(),
            sink_stage: sink.is_some(),
            replay_off_owner: split_policy.as_ref().is_some_and(|p| p.replay_off_owner),
            stage_ttff_ns: stage_ttff_ns.clone(),
        },
    )?;
    let mut ctx = ExecutionContext::local(&env.local_cfg, &env.stage_catalog);
    ctx.cancelled = Some(&env.cancelled);
    ctx.shared_cancelled = Some(env.cancelled.clone());
    ctx.sink_runtime = state
        .storage
        .as_ref()
        .map(|s| s.clone() as Arc<dyn SinkRuntime>);
    ctx.memory_pool = Some(env.operator_pool.clone());
    ctx.spill_runtime = env.stage_spill.clone();
    ctx.worker_shard = Some((worker_id, num_workers));
    ctx.virtual_bucket_assignment = env.virtual_bucket_assignment.clone();
    if let [a, b] = incoming_exchanges.as_slice()
        && !a.is_broadcast
        && !b.is_broadcast
        && a.total_buckets == b.total_buckets
        && a.total_buckets > 0
        && a.assigned_buckets == b.assigned_buckets
        && a.skew_slices.is_empty()
        && b.skew_slices.is_empty()
        && !a.producer_addrs.is_empty()
        && !b.producer_addrs.is_empty()
    {
        ctx.paired_exchanges = Some([a.exchange_id, b.exchange_id]);
    }
    ctx.stage_split_policy = split_policy;
    ctx.stage_can_subdivide_scan_ranges = true;
    plan.visit(&mut |node| {
        if matches!(node, PhysicalPlan::HashJoin { .. }) {
            // One shard may spill or decline its local runtime filter while a
            // peer prunes and reslices the same storage group.
            ctx.stage_can_subdivide_scan_ranges = false;
        }
    });
    ctx.exchange_stream_override = Some(env.stream_override.clone());
    let cleanup = if let Some((storage, run_id, creds)) = sink {
        let runtime = storage
            .sink_runtime_with_credentials(creds)
            .map_err(|e| DistributedError::from_io_exn(&e))?
            .unwrap_or_else(|| storage.clone() as Arc<dyn SinkRuntime>);
        let PhysicalPlan::Sink { spec, .. } = &plan else {
            unreachable!("validated staged sink root")
        };
        let cleanup = WorkerRemoteStagingCleanup {
            staging_dir: runtime.staging_dir_for(&spec.target_path, &run_id),
            target_path: spec.target_path.clone(),
            runtime: runtime.clone(),
            worker_id,
        };
        ctx.sink_runtime = Some(runtime);
        ctx.staged_sink_run_id = Some(run_id);
        ctx.staged_sink_outcomes = Some(Default::default());
        Some(cleanup)
    } else {
        None
    };
    // A producer attempt that fails before its completion record is published can never be
    // selected by a consumer, so its retained frames are released when this guard drops.
    let mut uncommitted = UncommittedAttempt {
        retained: &state.retained,
        job: job_id,
        attempt: outgoing.as_ref().and_then(|out| out.attempt),
    };
    drop(setup_wait);
    let (batches, profile, peak_memory_bytes, bucket_stats, sealed) = if let Some(out) = &outgoing {
        let (profile, stats, sealed) =
            execute_worker_shuffle(state, job_id, worker_id, out, &plan, &ctx, &env)?;
        (
            Vec::new(),
            profile,
            env.pool.peak_bytes() as u64,
            stats,
            sealed,
        )
    } else {
        let (rows, profile) = if let Some(socket) = socket {
            let output = super::super::result_stream::sender(
                socket,
                env.cancelled.clone(),
                env.operator_pool.clone(),
                state.config.shuffle_column_encoding,
            );
            crate::engine::execute_to_output(&plan, &ctx, &output)
        } else {
            execute_physical_plan(&plan, &ctx)
        }
        .map_err(|e| DistributedError::from_exec_exn(&e))?;
        let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
        let root = profile
            .root
            .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
        (rows, root, peak, Vec::new(), None)
    };
    let mut profile = profile;
    if env.replay_spill_bytes > 0 {
        profile.metrics.spilled_bytes = profile
            .metrics
            .spilled_bytes
            .saturating_add(env.replay_spill_bytes);
        profile.metrics.spill_files = profile.metrics.spill_files.saturating_add(1);
    }
    let limit = env.pool.limit_bytes();
    let effective_memory_limit_bytes = (limit != usize::MAX).then_some(limit as u64);
    let mut progress = goose_vector::ScanByteBudget::current().worker_snapshot();
    let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
    progress.mem_bytes = mem_bytes;
    progress.live_disk_bytes = live_disk_bytes;
    let finish_task_path = |clock: Option<goose_ir::task_path::Attempt>| {
        clock.map(|c| {
            let mut sample = c.finish();
            if let Some(slot) = &stage_ttff_ns {
                let raw = slot.load(Ordering::Relaxed);
                if raw > 0 {
                    sample.first_frame_ns = Some(raw - 1);
                }
            }
            sample
        })
    };
    if let Some(cleanup) = cleanup {
        let outcomes = ctx.staged_sink_outcomes.expect("staged collector");
        let outcomes = std::mem::take(&mut *outcomes.lock());
        let outcomes_json = cleanup
            .runtime
            .encode_worker_outcomes(&outcomes)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        return Ok(WireMessage::SinkStageResult {
            task_path: finish_task_path(task_clock),
            progress,
            outcomes_json,
            effective_memory_limit_bytes,
            profile,
            peak_memory_bytes,
        });
    }
    let batches_bytes = if stream_results {
        Vec::new()
    } else {
        try_encode_row_vector_chunk_compressed(&batches)
            .map_err(|e| DistributedError::from_vector_exn(&e))?
    };
    let response = WireMessage::StageResult {
        task_path: finish_task_path(task_clock),
        progress,
        batches_bytes,
        effective_memory_limit_bytes,
        profile,
        peak_memory_bytes,
        bucket_stats,
    };
    if let Some(out) = outgoing {
        retain_completion(state, job_id, sealed, &out, &response)?;
    }
    uncommitted.attempt = None;
    Ok(response)
}

struct UncommittedAttempt<'a> {
    retained: &'a crate::distributed::retained::RetainedFrames,
    job: u64,
    attempt: Option<u64>,
}

impl Drop for UncommittedAttempt<'_> {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt {
            self.retained.discard_attempt(self.job, attempt);
        }
    }
}

fn execute_worker_shuffle(
    state: &WorkerState,
    job_id: u64,
    worker_id: usize,
    out: &OutgoingExchange,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    env: &PreparedWorkerStageEnv,
) -> Result<
    (
        ExecutionProfileNode,
        Vec<BucketStat>,
        Option<crate::distributed::packed::SealedSegment>,
    ),
    DistributedError,
> {
    let spilled = std::sync::atomic::AtomicU64::new(0);
    let files = std::sync::atomic::AtomicU64::new(0);
    let recorder = state.inbox.shuffle_profile(job_id);
    let force_spill = state.retained.force_spill() && ctx.spill_runtime.is_some();
    let num_spill_shards = if matches!(out.partitioning, goose_ir::Partitioning::Broadcast) {
        1
    } else {
        out.target_addrs.len().max(1)
    };
    let attempt_writer = out
        .attempt
        .filter(|_| env.shuffle_writer_store.is_none())
        .map(|attempt| {
            state.retained.begin_attempt(
                job_id,
                attempt,
                num_spill_shards,
                ctx.spill_runtime.clone(),
                &env.cancelled,
            )
        });
    let retain_local_cb =
        |bucket, seq: &std::sync::atomic::AtomicU64, batch: &goose_vector::RowVector| {
            let attempt = out
                .attempt
                .ok_or_else(|| DistributedError::internal("Missing shuffle attempt"))?;
            state
                .retained
                .try_write_local(job_id, attempt, bucket, seq, batch, &env.cancelled)
        };
    let retain_cb = |bucket, seq, bytes| {
        let outcome = if let Some(writer) = &attempt_writer {
            let shard = out
                .bucket_owners
                .get(usize::from(bucket))
                .map_or(0, |&owner| usize::from(owner));
            writer.write(bucket, shard, seq, bytes)?
        } else {
            let attempt = out
                .attempt
                .ok_or_else(|| DistributedError::internal("Missing shuffle attempt"))?;
            let n = state.retained.write(
                job_id,
                (attempt, bucket, seq),
                bytes,
                ctx.spill_runtime.as_ref(),
                &env.cancelled,
            )?;
            crate::distributed::retained::SpillWriteOutcome {
                spilled_bytes: n,
                created_file: n > 0,
            }
        };
        if outcome.spilled_bytes > 0 {
            if let Some(recorder) = &recorder {
                let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                    exchange: out.exchange_id,
                    sender: Some(worker_id as u32),
                    receiver: out.profile_receiver(usize::from(bucket)),
                });
                crate::metrics::shuffle::record(
                    &peer,
                    &[(
                        crate::metrics::shuffle::ShuffleMetric::RetainedSpillBytes,
                        outcome.spilled_bytes,
                    )],
                );
            }
            spilled.fetch_add(outcome.spilled_bytes, Ordering::Relaxed);
        }
        if outcome.created_file {
            files.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    };
    state
        .reads
        .register_exchange_targets(job_id, out.exchange_id, &out.target_addrs);
    let peer_compress = |addr: &str| state.reads.should_compress_peer(addr);
    let (mut profile, bucket_stats, sealed) = with_streaming_shuffle_with_transport(
        out,
        job_id,
        &env.cancelled,
        ShuffleTransport {
            profile: recorder.as_deref(),
            memory_only: ctx.spill_runtime.is_none(),
            mux_producers: Some(
                u16::try_from(ctx.worker_shard.expect("worker stage").1)
                    .map_err(|_| DistributedError::internal("Shuffle producer count overflow"))?,
            ),
            stage_limit: env.pool.limit_bytes(),
            pool: &env.pool,
            retain_local: (!force_spill).then_some(&retain_local_cb),
            retain: Some(&retain_cb),
            peer_compress: Some(&peer_compress),
            producer_worker_id: worker_id,
            shuffle_store: env.shuffle_writer_store.as_ref(),
        },
        |bucket_id, b| {
            state.inbox.push_local(
                job_id,
                out.exchange_id,
                bucket_id,
                vec![b],
                state.config.worker_inbox_limit_bytes,
            )
        },
        |stream| crate::engine::execute_streaming_stage(plan, ctx, stream),
    )?;
    let _finish_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::ExchangeFinish);
    if let Some(writer) = attempt_writer {
        writer.seal()?;
    }
    profile.metrics.spilled_bytes = profile
        .metrics
        .spilled_bytes
        .saturating_add(spilled.into_inner());
    profile.metrics.spill_files = profile
        .metrics
        .spill_files
        .saturating_add(files.into_inner());
    if out.stream_overlap {
        let producer_id = u16::try_from(worker_id).unwrap_or(u16::MAX);
        for (idx, addr) in out.target_addrs.iter().enumerate() {
            if Some(idx) == out.local_target_idx {
                state
                    .inbox
                    .finish_stream_producer(job_id, out.exchange_id, producer_id)?;
            } else if out.attempt.is_some() || out.object_store.is_some() {
                let ack = send_rpc_typed(
                    addr,
                    &WireMessage::FinishShuffleStream {
                        job_id,
                        exchange_id: out.exchange_id,
                        producer_id,
                    },
                )
                .map_err(|e| (*e).clone())?;
                if !matches!(ack, WireMessage::Ack) {
                    return Err(DistributedError::transport(format!(
                        "Unexpected FinishShuffleStream response: {ack:?}"
                    )));
                }
            }
        }
    }
    Ok((profile, bucket_stats, sealed))
}

fn validate_worker_stage_sinks(
    plan: &PhysicalPlan,
    sink_stage: bool,
) -> Result<(), DistributedError> {
    let mut sinks = 0;
    plan.visit(&mut |node| sinks += usize::from(matches!(node, PhysicalPlan::Sink { .. })));
    if sinks != usize::from(sink_stage)
        || (sink_stage && !matches!(plan, PhysicalPlan::Sink { .. }))
    {
        return Err(DistributedError::internal(
            "A worker sink is only allowed at the root of a sink stage",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod latency_proxy;
#[cfg(test)]
mod mux_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_stage_can_borrow_above_half_but_siblings_share_the_ceiling() {
        const MIB: usize = 1 << 20;
        let host = goose_ir::GlobalContext::isolated()
            .parallelism(8)
            .cgroup_memory_limit_bytes(Some(128 * MIB))
            .build();
        let _host = host.enter();
        let config = ExecutionConfig::default().with_memory_limit_bytes(Some(104 * MIB));
        let worker = WorkerNode::start("127.0.0.1:0", config).unwrap();
        assert_eq!(worker.memory_limits(), (104 * MIB, 52 * MIB, 104 * MIB));
        assert_eq!(worker_capacity(8, Some(104 * MIB)), 1);
        let first = worker.state.stage_pool(Some(200 * MIB as u64));
        let second = worker.state.stage_pool(Some(16 * MIB as u64));
        assert_eq!(first.limit_bytes(), 104 * MIB);
        assert_eq!(second.limit_bytes(), 16 * MIB);
        first.try_reserve(96 * MIB, "first").unwrap();
        assert!(second.try_reserve(9 * MIB, "second").is_err());
        drop(first);
        second.try_reserve(16 * MIB, "second").unwrap();
        drop(second);
        assert_eq!(worker.state.memory.reserved_bytes(), 0);
        let config = ExecutionConfig::default().with_memory_limit_bytes(Some(256 * MIB));
        let capped = WorkerNode::start("127.0.0.1:0", config).unwrap();
        assert_eq!(capped.memory_limits().0, 128 * MIB);
        assert_eq!(capped.memory_limits().2, 128 * MIB);
    }

    #[test]
    fn join_reclaim_uses_sealed_build_bucket_share() {
        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::JoinType;
        use goose_ir::Schema;
        use goose_ir::col;

        use crate::distributed::protocol::ChunkRun;
        let source = |id, name: &str, filtered| PhysicalPlan::ExchangeSource {
            exchange_id: id,
            estimated_base_rows: Some(1200),
            has_filter_or_reduction: filtered,
            schema: Schema::new(vec![Field::new(name, DataType::Int64, false)]),
        };
        let join = |filtered| {
            let left = source(1, "a", false);
            let right = source(2, "b", filtered);
            PhysicalPlan::HashJoin {
                schema: left.schema().merge(&right.schema()),
                left: Box::new(left),
                right: Box::new(right),
                join_type: JoinType::Inner,
                on: vec![(col("a"), col("b"))],
                build_side: crate::planner::BuildSide::Right,
                filter: None,
                null_equals_null: vec![],
                output_projection: None,
            }
        };
        let mut inputs = [IncomingExchangeSpec {
            exchange_id: 2,
            total_buckets: 4,
            assigned_buckets: vec![1],
            is_broadcast: false,
            skew_slices: vec![],
            producer_addrs: vec![],
            committed: vec![ChunkRun {
                attempt: 3,
                fragment: 0,
                bucket: 1,
                count: 1,
            }],
        }];
        let expected = |n| crate::operators::hash_join::estimated_replay_join_bytes(n, 8).unwrap();
        assert_eq!(join_working_set(&join(false), &inputs), expected(300));
        assert_eq!(join_working_set(&join(true), &inputs), 0);
        inputs[0].is_broadcast = true;
        assert_eq!(join_working_set(&join(false), &inputs), expected(1200));
        inputs[0].committed.clear();
        assert_eq!(join_working_set(&join(false), &inputs), 0);
    }

    #[test]
    fn shuffle_only_reduces_the_part_competing_with_operators() {
        assert_eq!(shuffle_overlap(128, 80, 16, 48), 0);
        assert_eq!(shuffle_overlap(128, 80, 16, 56), 8);
        assert_eq!(shuffle_overlap(80, 80, 16, 64), 32);
        assert_eq!(shuffle_overlap(80, 80, 80, 64), 0);
        // The deduction stops at 50 even though the shuffle holds 60.
        assert_eq!(shuffle_overlap(104, 104, 4, 60), 50);
        assert_eq!(replay_spill_target(104, 104, 60, 100, 70), 30);
        assert_eq!(replay_spill_target(112, 104, 60, 100, 70), 22);
        assert_eq!(replay_spill_target(140, 104, 60, 100, 70), 0);
        assert_eq!(replay_spill_target(104, 104, 60, 100, 101), 0);
    }

    #[test]
    fn idle_stages_borrow_capacity_and_siblings_share_one_worker_limit() {
        const MIB: usize = 1 << 20;
        let host = goose_ir::GlobalContext::isolated()
            .parallelism(8)
            .cgroup_memory_limit_bytes(Some(128 * MIB))
            .build();
        let _host = host.enter();
        let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
        let first = worker.state.stage_pool(None);
        let second = worker.state.stage_pool(Some((32 * MIB) as u64));
        assert_eq!(first.limit_bytes(), 64 * MIB);
        assert_eq!(second.limit_bytes(), 32 * MIB);
        first.try_reserve(48 * MIB, "first").unwrap();
        assert_eq!(second.available_bytes(), 16 * MIB);
        assert!(second.try_reserve(24 * MIB, "second").is_err());
        assert_eq!(second.reserved_bytes(), 0);
        assert_eq!(worker.state.memory.reserved_bytes(), 48 * MIB);
        drop(first);
        second.try_reserve(24 * MIB, "second").unwrap();
        assert!(second.try_reserve(9 * MIB, "second").is_err());
        drop(second);
        assert_eq!(worker.state.memory.reserved_bytes(), 0);
    }

    #[test]
    fn stages_of_one_job_share_a_spill_arbiter_down_to_each_execution() {
        let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
        worker.state.inbox.open(1);
        worker.state.inbox.open(2);
        let producer = worker.state.job_stage_pool(1, None);
        let consumer = worker.state.job_stage_pool(1, Some(1 << 20));
        let other = worker.state.job_stage_pool(2, None);
        let execution = MemoryPool::for_execution(Some(&consumer.child(1 << 19)), None);
        assert!(Arc::ptr_eq(
            &producer.spill_arbiter,
            &consumer.spill_arbiter
        ));
        assert!(Arc::ptr_eq(
            &execution.spill_arbiter,
            &producer.spill_arbiter
        ));
        assert!(!Arc::ptr_eq(&other.spill_arbiter, &producer.spill_arbiter));
        assert_eq!(execution.limit_bytes(), 1 << 19);
        worker.state.inbox.clear(1).unwrap();
        worker.state.inbox.open(1);
        let reopened = worker.state.job_stage_pool(1, None);
        assert!(!Arc::ptr_eq(
            &reopened.spill_arbiter,
            &producer.spill_arbiter
        ));
    }

    #[test]
    fn shuffle_pool_scales_with_stage_memory_limit_and_honors_explicit_inbox_limit() {
        const MIB: usize = 1 << 20;
        let host = goose_ir::GlobalContext::isolated()
            .parallelism(4)
            .cgroup_memory_limit_bytes(Some(16 * 1024 * MIB))
            .build();
        let _host = host.enter();
        // Shuffle pool scales to half the explicit stage memory limit (25% hot retention) while
        // keeping the worker root at the host budget so concurrent pipelined stages retain full
        // decode headroom.
        let cfg = ExecutionConfig::default().with_memory_limit_bytes(Some(6 * 1024 * MIB));
        let worker = WorkerNode::start("127.0.0.1:0", cfg).unwrap();
        let (root, shuffle, stage) = worker.memory_limits();
        assert_eq!(root, 8 * 1024 * MIB);
        assert_eq!(stage, 6 * 1024 * MIB);
        assert_eq!(shuffle, 3 * 1024 * MIB);
        let cancelled = AtomicBool::new(false);
        worker
            .state
            .retained
            .write(7, (1, 0, 0), Arc::new(vec![0u8; 4 * MIB]), None, &cancelled)
            .unwrap();
        assert_eq!(worker.state.retained.job_hot_bytes(7), 4 * MIB);
        worker.state.retained.clear(7);
        assert_eq!(worker.state.retained.job_hot_bytes(7), 0);

        // Explicit non-default worker_inbox_limit_bytes below half the stage limit is preserved.
        let mut custom = ExecutionConfig::default().with_memory_limit_bytes(Some(6 * 1024 * MIB));
        custom.worker_inbox_limit_bytes = 256 * MIB;
        let worker2 = WorkerNode::start("127.0.0.1:0", custom).unwrap();
        let (_, shuffle2, stage2) = worker2.memory_limits();
        assert_eq!(stage2, 6 * 1024 * MIB);
        assert_eq!(shuffle2, 256 * MIB);
    }
}
