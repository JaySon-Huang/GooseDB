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

//! Shuffle inbox queue entries, shared-slab memory ledger, and per-job state.

use super::*;

#[derive(Clone)]
pub(super) enum HotChunk {
    LocalBatch(RowVector),
    WireBytes(ReceivedChunk),
}

/// A raw one-frame chunk can be read directly into its final aligned storage.
#[derive(Clone)]
pub(in crate::distributed) enum ReceivedChunk {
    Bytes(Vec<u8>),
    Frame(goose_vector::AlignedSlab),
}

impl ReceivedChunk {
    pub(super) fn stored(&self) -> &[u8] {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Frame(slab) => slab.as_slice(),
        }
    }

    pub(in crate::distributed) fn wire_len(&self) -> usize {
        self.stored().len() + if matches!(self, Self::Frame(_)) { 8 } else { 0 }
    }

    pub(super) fn capacity(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.capacity(),
            Self::Frame(_) => self.wire_len(),
        }
    }

    pub(super) fn into_wire(self) -> Vec<u8> {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Frame(slab) => {
                let mut wire = Vec::with_capacity(slab.len() + 8);
                wire.extend(1u32.to_le_bytes());
                wire.extend((slab.len() as u32).to_le_bytes());
                wire.extend_from_slice(slab.as_slice());
                wire
            }
        }
    }

    pub(super) fn workspace(&self) -> exn::Result<usize, ExecError> {
        match self {
            Self::Bytes(bytes) => Ok(goose_vector::row_vector_chunk_decode_reservation(bytes)
                .map_err(ExecError::from_vector)?
                - bytes.len()),
            // The mounted views can share the ingress slab. Reserve their worst-case
            // normalization/metadata and then transfer the retained charge to ready rows.
            Self::Frame(slab) => Ok(slab
                .len()
                .saturating_mul(2)
                .saturating_add(size_of::<RowVector>())),
        }
    }

    #[cfg(test)]
    pub(super) fn mount(&self) -> exn::Result<Vec<RowVector>, ExecError> {
        self.mount_with_stats().map(|(batches, _)| batches)
    }

    pub(super) fn mount_with_stats(&self) -> exn::Result<(Vec<RowVector>, Option<u64>), ExecError> {
        match self {
            Self::Bytes(bytes) => decode_row_vector_chunk_with_stats(bytes)
                .map(|(batches, stats)| (batches, stats.column_decode_cpu_ns))
                .map_err(ExecError::from_vector),
            Self::Frame(slab) => goose_vector::GooseFrame::mount_slab_with_stats(slab.clone())
                .map(|(batch, stats)| (vec![batch], stats.column_decode_cpu_ns))
                .map_err(ExecError::from_vector),
        }
    }
}

// Snapshots and in-flight eviction keep the original charge until their last
// reference drops, even when ClearJob has already removed the bucket.
pub(super) struct HotCharge {
    pub(super) profile: Option<PeerCounters>,
    pub(super) chunk: Arc<HotChunk>,
    pub(super) ledger: Arc<Mutex<Ledger>>,
    pub(super) credit: usize,
    pub(super) exchange_bytes: Arc<AtomicUsize>,
    pub(super) wake_credit: Arc<InboxWake>,
    pub(super) _remote: Option<credit::CreditReturn>,
}
impl Drop for HotCharge {
    fn drop(&mut self) {
        self.ledger.lock().charge_hot(&self.chunk, false);
        // A dequeued frame can still be decoding, spilling, or shared by AQE.
        // Release its window only after the backing pool lease has been returned.
        self.exchange_bytes
            .fetch_sub(self.credit, Ordering::Release);
        self.wake_credit.notify_all();
    }
}

pub(super) type SpillSlot = Arc<OnceLock<Record>>;

#[derive(Clone)]
pub(super) enum Entry {
    Hot(Arc<HotCharge>),
    Cold(SpillSlot),
}

// A hot input's ledger lease follows the physical payload through decoding
// or AQE handoff. Cold inputs have no inbox lease.
pub(super) enum LoadedChunk {
    Hot(Arc<HotCharge>),
    Owned(HotChunk),
}

impl LoadedChunk {
    pub(super) fn chunk(&self) -> &HotChunk {
        match self {
            Self::Hot(hot) => &hot.chunk,
            Self::Owned(chunk) => chunk,
        }
    }

    pub(super) fn into_chunk(self) -> HotChunk {
        match self {
            Self::Hot(hot) => {
                let chunk = hot.chunk.clone();
                drop(hot);
                Arc::unwrap_or_clone(chunk)
            }
            Self::Owned(chunk) => chunk,
        }
    }
}

pub(super) enum ReadyBatch {
    HotLocal(Arc<HotCharge>),
    Stage {
        batch: RowVector,
        _charge: MemoryReservation,
    },
}

impl ReadyBatch {
    pub(super) fn into_batch(self) -> RowVector {
        match self {
            Self::HotLocal(hot) => match hot.chunk.as_ref() {
                HotChunk::LocalBatch(batch) => batch.clone(),
                HotChunk::WireBytes(_) => unreachable!("local batch"),
            },
            Self::Stage { batch, .. } => batch,
        }
    }
}

impl Entry {
    pub(super) fn ready(&self) -> bool {
        !matches!(self, Self::Cold(slot) if slot.get().is_none())
    }

    pub(super) fn read(
        self,
        charge: Option<(&mut MemoryReservation, CheckCancelled<'_>)>,
    ) -> Result<LoadedChunk, DistributedError> {
        match self {
            Self::Hot(hot) => Ok(LoadedChunk::Hot(hot)),
            Self::Cold(slot) => slot
                .get()
                .expect("published spill")
                .read(charge)
                .map(LoadedChunk::Owned),
        }
    }

    /// Every reservation that can grow the pool goes through the stage's spill arbiter,
    /// which may spill a stateful operator of this job instead of failing the query.
    /// The caller must not hold a stream or inbox lock.
    pub(super) fn decode(
        self,
        pool: &Arc<MemoryPool>,
        cancelled: &AtomicBool,
    ) -> exn::Result<VecDeque<ReadyBatch>, ExecError> {
        let check_cancelled = || {
            if cancelled.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                exn::bail!(ExecError::cancelled(
                    "Worker job cancelled while reserving shuffle decode memory"
                ));
            }
            Ok(())
        };
        let arbiter = &pool.spill_arbiter;
        let mut workspace = MemoryReservation::new(Some(pool.clone()), "ShuffleDecode");
        let peer = match &self {
            Self::Hot(hot) => hot.profile.clone(),
            Self::Cold(slot) => slot.get().and_then(|record| record.profile.clone()),
        };
        let input = self
            .read(Some((&mut workspace, &check_cancelled)))
            .map_err(ExecError::from)?;
        let mut ready = VecDeque::new();
        match input.chunk() {
            HotChunk::LocalBatch(batch) => {
                if batch.num_rows != 0 {
                    ready.push_back(match input {
                        LoadedChunk::Hot(hot) => ReadyBatch::HotLocal(hot),
                        LoadedChunk::Owned(HotChunk::LocalBatch(batch)) => {
                            let bytes = batch.approx_memory_bytes();
                            arbiter.retry(|| workspace.try_resize(bytes), check_cancelled)?;
                            ReadyBatch::Stage {
                                batch,
                                _charge: workspace,
                            }
                        }
                        LoadedChunk::Owned(HotChunk::WireBytes(_)) => unreachable!("local batch"),
                    });
                }
            }
            HotChunk::WireBytes(bytes) => {
                // The decoder's estimate includes its input length. Hot wire
                // capacity is already in the inbox ledger; cold capacity is
                // owned by this same stage workspace from the initial read.
                let decode = bytes.workspace()?;
                let wire = if matches!(input, LoadedChunk::Owned(_)) {
                    bytes.capacity()
                } else {
                    0
                };
                let reserve = decode.saturating_add(wire);
                arbiter.retry(|| workspace.try_resize(reserve), check_cancelled)?;
                let start = peer.as_ref().and_then(|_| shuffle::cpu_now());
                let (batches, column_decode_cpu_ns) = bytes.mount_with_stats()?;
                if let Some(peer) = &peer {
                    let mut counters = vec![shuffle::cpu_delta(M::DecodeCpuNs, start)];
                    if let Some(ns) = column_decode_cpu_ns {
                        counters.push((M::ColumnDecodeCpuNs, ns));
                    }
                    shuffle::record(peer, &counters);
                }
                drop(input);
                for batch in batches.into_iter().filter(|b| b.num_rows != 0) {
                    let mut held = MemoryReservation::new(Some(pool.clone()), "ShuffleReady");
                    // The transfer grows the pool when the batch outsizes the remaining workspace.
                    let charge = batch.approx_memory_bytes();
                    arbiter.retry(|| held.take_charge(&mut workspace, charge), check_cancelled)?;
                    ready.push_back(ReadyBatch::Stage {
                        batch,
                        _charge: held,
                    });
                }
            }
        }
        Ok(ready)
    }
}

pub(super) fn wire_chunk_cost(capacity: usize) -> usize {
    std::mem::size_of::<Vec<u8>>() + capacity
}

#[derive(Default)]
pub(super) struct BucketQueue {
    pub(super) entries: VecDeque<Entry>,
    pub(super) spool: Arc<BucketSpill>,
    // Wire retries arrive as separate RPCs for the same destination.
    pub(super) capacity_wait: Option<CapacityWait>,
    pub(super) pending_writes: usize,
    pub(super) spilled_bytes: u64,
    pub(super) spill_files: u64,
}

/// An admission retry has made progress only when more memory is available
/// for the frame. Unrelated wakeups must not restart the frame timeout.
pub(super) struct CapacityWait {
    pub(super) available: usize,
    pub(super) deadline: fastant::Instant,
}

impl BucketQueue {
    pub(super) fn stalled(&mut self, available: usize, now: fastant::Instant) -> bool {
        let wait = self.capacity_wait.get_or_insert_with(|| CapacityWait {
            available,
            deadline: now + crate::distributed::transport::FRAME_TIMEOUT,
        });
        if available > wait.available {
            wait.available = available;
            wait.deadline = now + crate::distributed::transport::FRAME_TIMEOUT;
        }
        now >= wait.deadline
    }

    pub(super) fn take_spill_stats(&mut self) -> (u64, u64) {
        let stats = (self.spilled_bytes, self.spill_files);
        self.spilled_bytes = 0;
        self.spill_files = 0;
        stats
    }
}

#[derive(Default)]
pub(super) struct ExchangeQueue {
    // Union of periods when a consumer wants input and no eligible bucket is ready.
    pub(super) input_peer: Option<PeerCounters>,
    pub(super) waiting_input: Option<(fastant::Instant, Option<Vec<u16>>)>,
    pub(super) buckets: BTreeMap<u16, BucketQueue>,
    pub(super) hot_bytes: Arc<AtomicUsize>,
    pub(super) streaming_open: bool,
    pub(super) expected_producers: u16,
    pub(super) finished_producers: BTreeSet<u16>,
    pub(super) credit_window_bytes: usize,
    pub(super) consumer_closed: bool,
}

impl ExchangeQueue {
    pub(super) fn available(&mut self, bucket: Option<u16>) {
        if let Some((start, filter)) = &self.waiting_input
            && bucket.is_none_or(|bucket| filter.as_ref().is_none_or(|ids| ids.contains(&bucket)))
        {
            if let Some(peer) = &self.input_peer {
                shuffle::record(peer, &[(M::InputWaitNs, start.elapsed().as_nanos() as u64)]);
            }
            self.waiting_input = None;
        }
    }

    pub(super) fn exceeds_credit_window(&self, cost: usize) -> bool {
        let hot_bytes = self.hot_bytes.load(Ordering::Acquire);
        self.streaming_open
            && hot_bytes > 0
            && hot_bytes.saturating_add(cost) > self.credit_window_bytes
    }

    pub(super) fn candidate_buckets(&self, filter: Option<&[u16]>) -> Vec<u16> {
        match filter {
            Some(ids) => ids.to_vec(),
            None => self.buckets.keys().copied().collect(),
        }
    }
}

pub(super) struct PipelineSeat {
    pub(super) expires: fastant::Instant,
    pub(super) ticket: Option<crate::distributed::slots::SlotTicket>,
}

pub(super) struct Job {
    pub(super) shuffle_profile: Option<Arc<crate::metrics::shuffle::ShuffleRecorder>>,
    pub(super) mux_producers: HashMap<u64, BTreeMap<u16, std::sync::Weak<credit::ReceiveWindow>>>,
    pub(super) pipeline_tickets: HashMap<u64, PipelineSeat>,
    pub(super) static_progress: goose_vector::ScanByteBudget,
    pub(super) scan_charge: Option<goose_vector::RemoteScanCharge>,
    pub(super) active_stages: usize,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) spill_runtime: Option<Arc<dyn SpillRuntime>>,
    // Shared by every stage of this job on the worker, including overlapped ones.
    pub(super) spill_arbiter: Option<Arc<SpillArbiter>>,
    pub(super) stage_pools: Vec<std::sync::Weak<crate::memory_pool::MemoryPool>>,
    pub(super) stage_spills: Vec<std::sync::Weak<dyn SpillRuntime>>,
    pub(super) exchanges: HashMap<u64, ExchangeQueue>,
}

impl Job {
    pub(super) fn new(spill_runtime: Option<Arc<dyn SpillRuntime>>) -> Self {
        let cancelled = Arc::<AtomicBool>::default();
        Self {
            shuffle_profile: None,
            mux_producers: HashMap::new(),
            pipeline_tickets: HashMap::new(),
            active_stages: 0,
            static_progress: goose_vector::ScanByteBudget::tracked_with_cancellation(
                None,
                Some(cancelled.clone()),
            ),
            scan_charge: None,
            cancelled,
            spill_runtime,
            spill_arbiter: None,
            stage_pools: Vec::new(),
            stage_spills: Vec::new(),
            exchanges: HashMap::new(),
        }
    }
}

pub(super) enum AdmissionRefusal {
    InboxLimit {
        attempted: usize,
    },
    Backing {
        attempted: usize,
        error: exn::Exn<ExecError>,
    },
}

impl AdmissionRefusal {
    pub(super) fn into_error(self, limit: usize) -> DistributedError {
        match self {
            Self::InboxLimit { attempted } => DistributedError::memory_limit(format!(
                "Worker shuffle inbox memory limit exceeded: {attempted} bytes, limit {limit}; pass --scratch-dir <DIR> to enable external disk spill"
            )),
            Self::Backing { attempted, error } => DistributedError::new(
                error.code,
                format!(
                    "Worker shuffle inbox backing reservation refused (inbox {attempted} bytes, limit {limit}): {}",
                    error.message
                ),
            ),
        }
    }
}

#[derive(Default)]
pub(super) struct Ledger {
    pub(super) pool: Option<Arc<crate::memory_pool::MemoryPool>>,
    pub(super) reservation: Option<crate::memory_pool::MemoryReservation>,
    pub(super) allocations: goose_ir::hash::TableMap<usize, usize>,
    pub(super) bytes: usize,
}

impl Ledger {
    /// Commit the payload and its physical reservation together or roll back both.
    pub(super) fn try_charge(
        &mut self,
        chunk: &HotChunk,
        limit: usize,
        donor: Option<&mut MemoryReservation>,
    ) -> Result<usize, AdmissionRefusal> {
        let added = self.charge_hot(chunk, true);
        let attempted = self.bytes;
        let failure = if attempted > limit {
            AdmissionRefusal::InboxLimit { attempted }
        } else {
            let result = match (&mut self.reservation, donor) {
                (Some(r), Some(donor)) => r.try_adopt(donor, attempted),
                (Some(r), None) => r.try_resize(attempted),
                (None, _) => Ok(()),
            };
            match result {
                Ok(()) => return Ok(added),
                Err(error) => AdmissionRefusal::Backing { attempted, error },
            }
        };
        self.charge_hot(chunk, false);
        Err(failure)
    }

    pub(super) fn release(&mut self) {
        if let Some(r) = &mut self.reservation {
            r.shrink(r.bytes().saturating_sub(self.bytes));
        }
    }

    pub(super) fn batch_cost_delta(&mut self, b: &RowVector, add: bool) -> usize {
        let before = self.bytes;
        let header =
            std::mem::size_of::<RowVector>() + b.columns.capacity() * std::mem::size_of::<usize>();
        if add {
            self.bytes += header;
        } else {
            self.bytes -= header;
        }
        b.visit_allocations(|id, size| {
            if add {
                let count = self.allocations.entry(id).or_default();
                if *count == 0 {
                    self.bytes += size;
                }
                *count += 1;
            } else {
                let count = self
                    .allocations
                    .get_mut(&id)
                    .expect("untracked shuffle allocation");
                *count -= 1;
                if *count == 0 {
                    self.allocations.remove(&id);
                    self.bytes -= size;
                }
            }
        });
        if add {
            self.bytes - before
        } else {
            self.release();
            before - self.bytes
        }
    }

    pub(super) fn charge_hot(&mut self, chunk: &HotChunk, add: bool) -> usize {
        match chunk {
            HotChunk::LocalBatch(b) => self.batch_cost_delta(b, add),
            HotChunk::WireBytes(buf) => {
                let cost = wire_chunk_cost(buf.capacity());
                if add {
                    self.bytes += cost;
                } else {
                    self.bytes -= cost;
                    self.release();
                }
                cost
            }
        }
    }
}

#[derive(Default)]
pub(super) struct InboxInner {
    pub(super) reaping_pipeline: bool,
    pub(super) jobs: HashMap<u64, Job>,
    pub(super) ledger: Arc<Mutex<Ledger>>,
}

impl InboxInner {
    pub(super) fn flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        let job = self
            .jobs
            .get(&job_id)
            .ok_or_else(|| DistributedError::cancelled("Worker job is closed"))?;
        if job.cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Worker job cancelled"));
        }
        Ok(Arc::clone(&job.cancelled))
    }

    pub(super) fn pipeline_flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        if !self.jobs.contains_key(&job_id) {
            return Err(DistributedError::transport(
                "Prepared job missing on worker",
            ));
        }
        self.flag(job_id)
    }

    /// Grants awaiting delivery, ingress frames and queued live inputs can all be
    /// released by another producer or consumer without clearing the job.
    pub(super) fn live_holders(
        &self,
    ) -> impl Iterator<Item = (u64, u64, usize, usize, usize)> + '_ {
        self.jobs.iter().flat_map(|(&job_id, job)| {
            job.exchanges.iter().filter_map(move |(&id, ex)| {
                if !ex.streaming_open {
                    return None;
                }
                let inbox = ex.hot_bytes.load(Ordering::Acquire);
                let (grants, remote) = job
                    .mux_producers
                    .get(&id)
                    .into_iter()
                    .flat_map(|streams| streams.values())
                    .filter_map(std::sync::Weak::upgrade)
                    .map(|window| window.funded_bytes())
                    .fold((0, 0), |(g, r), (grant, hot)| (g + grant, r + hot));
                (inbox != 0 || grants != 0 || remote != 0)
                    .then_some((job_id, id, inbox, grants, remote))
            })
        })
    }

    pub(super) fn stalled_error(
        &self,
        refusal: AdmissionRefusal,
        limit: usize,
    ) -> DistributedError {
        use std::fmt::Write;
        let mut error = refusal.into_error(limit);
        let mut holders: Vec<_> = self.live_holders().collect();
        holders.sort_unstable();
        let _ = write!(
            error.message,
            ". No additional capacity for {:?}. Live holders (bytes):",
            crate::distributed::transport::FRAME_TIMEOUT
        );
        for (job, exchange, inbox, grants, remote) in holders {
            // Published remote frames also appear in the inbox count.
            let _ = write!(
                error.message,
                " [job={job} exchange={exchange} inbox={inbox} grant={grants} remote={remote}]"
            );
        }
        error
    }

    pub(super) fn soft_limit(limit: usize) -> usize {
        (limit / 2).min(soft_hot_limit_cap())
    }

    pub(super) fn evict(&mut self, job_id: u64, target: usize) -> Option<SpillWork> {
        if self.ledger.lock().bytes <= target {
            return None;
        }
        for (&exchange, ex) in &mut self.jobs.get_mut(&job_id)?.exchanges {
            for (&bucket, queue) in &mut ex.buckets {
                if queue.pending_writes != 0 {
                    continue;
                }
                if let Some(entry) = queue
                    .entries
                    .iter_mut()
                    .find(|entry| matches!(entry, Entry::Hot(_)))
                {
                    let slot = SpillSlot::default();
                    let Entry::Hot(hot) = std::mem::replace(entry, Entry::Cold(slot.clone()))
                    else {
                        unreachable!()
                    };
                    queue.pending_writes += 1;
                    return Some(SpillWork {
                        profile: hot.profile.clone(),
                        exchange,
                        bucket,
                        chunk: hot.chunk.clone(),
                        slot,
                        spool: queue.spool.clone(),
                        evicted: Some(hot),
                    });
                }
            }
        }
        None
    }

    pub(super) fn clear(&mut self, job_id: u64) -> Option<Job> {
        let job = self.jobs.remove(&job_id)?;
        job.cancelled.store(true, Ordering::Release);
        Some(job)
    }
}

pub(super) struct SpillWork {
    pub(super) profile: Option<PeerCounters>,
    pub(super) exchange: u64,
    pub(super) bucket: u16,
    pub(super) chunk: Arc<HotChunk>,
    pub(super) slot: SpillSlot,
    pub(super) spool: Arc<BucketSpill>,
    pub(super) evicted: Option<Arc<HotCharge>>,
}

#[derive(Default)]
pub(super) struct InboxWake {
    pub(super) cv: Condvar,
    pub(super) drivers: Arc<crate::pool::DriverSignal>,
}
impl InboxWake {
    pub(super) fn notify_all(&self) {
        self.cv.notify_all();
        self.drivers.notify();
    }
}
impl std::ops::Deref for InboxWake {
    type Target = Condvar;
    fn deref(&self) -> &Condvar {
        &self.cv
    }
}
