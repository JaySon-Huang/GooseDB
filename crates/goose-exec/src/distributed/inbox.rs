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

//! Bounded-memory, bucket-indexed, lazy-mounted, and optionally spillable shuffle inbox.
//!
//! Incoming remote chunks stay as raw [`HotChunk::WireBytes`] buffers on the RPC thread so worker
//! RPC listeners never block mounting [`goose_vector::GooseFrame`]s; local-shortcut morsels stay
//! zero-copy as [`HotChunk::LocalBatch`] with shared-slab allocation deduplication. When a job has
//! a [`SpillRuntime`] configured (`--scratch-dir`), exceeding the soft hot-memory threshold spills
//! queued or incoming chunks into per-bucket runs. Remote frames retain their wire encoding,
//! and local batches use LZ4. This permits spilling instead of failing with
//! `MemoryLimitExceeded`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::decode_row_vector_chunk_with_stats;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::DistributedError;
use crate::engine::ExchangeBatchStream;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::shuffle::PeerCounters;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};
use crate::spill_arbiter::SpillArbiter;
use crate::spill_buffer::CheckCancelled;

pub(super) mod credit;
mod queue;
mod spill;
mod stream;
pub(in crate::distributed) use queue::ReceivedChunk;
use queue::*;
use spill::BucketSpill;
use spill::Record;
use stream::*;

fn soft_hot_limit_cap() -> usize {
    goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map(|bytes| (bytes / 8).clamp(64 << 20, 1024 << 20))
        .unwrap_or(256 << 20)
}

/// Thread-safe worker shuffle inbox with shared-allocation accounting, lazy wire frame mounting,
/// and opt-in `SpillRuntime` disk spilling.
#[derive(Default)]
pub(super) struct WorkerInbox {
    pipeline_changed: Condvar,
    inner: Mutex<InboxInner>,
    cv: Arc<InboxWake>,
}

pub(super) struct WorkerStageGuard<'a> {
    inbox: &'a WorkerInbox,
    job_id: u64,
}

impl Drop for WorkerStageGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.inbox.inner.lock();
        let job = inner.jobs.get_mut(&self.job_id).expect("active job");
        job.active_stages -= 1;
        if job.active_stages == 0 {
            if job.cancelled.load(Ordering::Acquire) {
                let removed = inner.clear(self.job_id);
                drop(inner);
                drop(removed);
            }
            self.inbox.cv.notify_all();
        }
    }
}

impl WorkerInbox {
    pub(super) fn with_pool(pool: Arc<crate::memory_pool::MemoryPool>) -> Self {
        let mut inbox = Self::default();
        let mut ledger = inbox.inner.get_mut().ledger.lock();
        ledger.reservation = Some(crate::memory_pool::MemoryReservation::new(
            Some(pool.clone()),
            "ShuffleInbox",
        ));
        ledger.pool = Some(pool);
        drop(ledger);
        inbox
    }

    pub(super) fn set_pipeline_ticket(
        self: &Arc<Self>,
        job: u64,
        stage: u64,
        generation: &Arc<AtomicBool>,
        ticket: super::slots::SlotTicket,
        deadline: goose_vector::QueryDeadline,
    ) -> Result<(), DistributedError> {
        let mut inner = self.inner.lock();
        let current = inner.pipeline_flag(job)?;
        if !Arc::ptr_eq(&current, generation) {
            return Err(DistributedError::transport(
                "Pipeline reservation job generation changed",
            ));
        }
        let tickets = &mut inner
            .jobs
            .get_mut(&job)
            .expect("active job")
            .pipeline_tickets;
        let std::collections::hash_map::Entry::Vacant(entry) = tickets.entry(stage) else {
            return Err(DistributedError::new(
                goose_ir::ErrorCode::CasConflict,
                "Stage already reserved",
            ));
        };
        // An admitted pair must start within one RPC window, even for unlimited queries.
        let expires = fastant::Instant::now() + deadline.cap(super::transport::FRAME_TIMEOUT);
        entry.insert(PipelineSeat {
            expires,
            ticket: Some(ticket),
        });
        if !inner.reaping_pipeline {
            let inbox = self.clone();
            if let Err(err) = std::thread::Builder::new()
                .name("goose-pipeline-leases".into())
                .spawn(move || inbox.expire_pipeline_tickets())
            {
                inner
                    .jobs
                    .get_mut(&job)
                    .expect("active job")
                    .pipeline_tickets
                    .remove(&stage);
                return Err(DistributedError::internal(format!(
                    "Cannot start pipeline lease timer: {err}"
                )));
            }
            inner.reaping_pipeline = true;
        }
        self.pipeline_changed.notify_one();
        Ok(())
    }

    fn expire_pipeline_tickets(&self) {
        let mut inner = self.inner.lock();
        loop {
            let now = fastant::Instant::now();
            let mut next = None;
            for seat in inner
                .jobs
                .values_mut()
                .flat_map(|job| job.pipeline_tickets.values_mut())
            {
                if seat.expires <= now {
                    seat.ticket = None;
                } else if seat.ticket.is_some() {
                    next = Some(
                        next.map_or(seat.expires, |old: fastant::Instant| old.min(seat.expires)),
                    );
                }
            }
            let Some(next) = next else {
                inner.reaping_pipeline = false;
                return;
            };
            self.pipeline_changed
                .wait_for(&mut inner, next.duration_since(now));
        }
    }

    pub(super) fn take_pipeline_ticket(
        &self,
        job: u64,
        stage: u64,
    ) -> Result<Option<super::slots::SlotTicket>, DistributedError> {
        let mut inner = self.inner.lock();
        let Some(seat) = inner
            .jobs
            .get_mut(&job)
            .and_then(|j| j.pipeline_tickets.remove(&stage))
        else {
            return Ok(None);
        };
        self.pipeline_changed.notify_one();
        seat.ticket
            .filter(|_| fastant::Instant::now() < seat.expires)
            .map(Some)
            .ok_or_else(|| DistributedError::transport("Pipeline stage reservation expired"))
    }

    pub fn scan_charge(&self, id: u64) -> Option<goose_vector::RemoteScanCharge> {
        self.inner
            .lock()
            .jobs
            .get(&id)
            .and_then(|j| j.scan_charge.clone())
    }

    pub(super) fn profile_consumer(&self, job: u64, exchange: u64, receiver: u32) {
        let mut inner = self.inner.lock();
        if let Some(job) = inner.jobs.get_mut(&job)
            && let Some(recorder) = &job.shuffle_profile
        {
            job.exchanges.entry(exchange).or_default().input_peer =
                Some(recorder.peer(shuffle::ShuffleEdge {
                    exchange,
                    sender: None,
                    receiver: Some(receiver),
                }));
        }
    }

    pub(super) fn shuffle_profile(
        &self,
        id: u64,
    ) -> Option<Arc<crate::metrics::shuffle::ShuffleRecorder>> {
        self.inner.lock().jobs.get(&id)?.shuffle_profile.clone()
    }

    pub fn static_progress(&self, id: u64) -> Option<goose_vector::ScanByteBudget> {
        self.inner
            .lock()
            .jobs
            .get(&id)
            .map(|j| j.static_progress.clone())
    }

    pub(crate) fn register_stage_resources(
        &self,
        job_id: u64,
        pool: &Arc<crate::memory_pool::MemoryPool>,
        spill: Option<&Arc<dyn SpillRuntime>>,
    ) {
        let mut inner = self.inner.lock();
        let Some(job) = inner.jobs.get_mut(&job_id) else {
            return;
        };
        job.stage_pools.retain(|p| p.strong_count() > 0);
        if !job.stage_pools.iter().any(|p| {
            p.upgrade()
                .is_some_and(|existing| Arc::ptr_eq(&existing, pool))
        }) {
            job.stage_pools.push(Arc::downgrade(pool));
        }
        job.stage_spills.retain(|s| s.strong_count() > 0);
        if let Some(spill) = spill
            && !job.stage_spills.iter().any(|s| {
                s.upgrade()
                    .is_some_and(|existing| Arc::ptr_eq(&existing, spill))
            })
        {
            job.stage_spills.push(Arc::downgrade(spill));
        }
    }

    /// Returns `(live_mem_bytes, live_disk_bytes)` across all active stage pools, inbox
    /// exchange buffers, and open spill files belonging to `job_id`.
    pub(crate) fn job_resource_bytes(&self, job_id: u64) -> (u64, u64) {
        let inner = self.inner.lock();
        let Some(job) = inner.jobs.get(&job_id) else {
            return (0, 0);
        };
        let mut mem_bytes = 0u64;
        for weak in &job.stage_pools {
            if let Some(pool) = weak.upgrade() {
                mem_bytes = mem_bytes.saturating_add(pool.reserved_bytes() as u64);
            }
        }
        for exchange in job.exchanges.values() {
            mem_bytes = mem_bytes.saturating_add(exchange.hot_bytes.load(Ordering::Relaxed) as u64);
        }
        let mut live_disk_bytes = job
            .spill_runtime
            .as_ref()
            .map_or(0, |spill| spill.live_bytes());
        for weak in &job.stage_spills {
            if let Some(spill) = weak.upgrade()
                && job
                    .spill_runtime
                    .as_ref()
                    .is_none_or(|inbox_spill| !Arc::ptr_eq(inbox_spill, &spill))
            {
                live_disk_bytes = live_disk_bytes.saturating_add(spill.live_bytes());
            }
        }
        (mem_bytes, live_disk_bytes)
    }

    pub fn enter_stage(
        &self,
        job_id: u64,
        live_inputs: Option<&[super::protocol::IncomingExchangeSpec]>,
    ) -> Result<WorkerStageGuard<'_>, DistributedError> {
        let mut inner = self.inner.lock();
        if let Some(inputs) = live_inputs {
            let job = inner
                .jobs
                .get(&job_id)
                .ok_or_else(|| DistributedError::transport("Prepared job missing on worker"))?;
            if !inputs.iter().all(|spec| {
                job.exchanges
                    .get(&spec.exchange_id)
                    .is_some_and(|exchange| exchange.streaming_open)
            }) {
                return Err(DistributedError::transport(
                    "Prepared input stream missing on worker",
                ));
            }
        }
        inner.flag(job_id)?;
        inner.jobs.get_mut(&job_id).expect("open job").active_stages += 1;
        Ok(WorkerStageGuard {
            inbox: self,
            job_id,
        })
    }

    #[cfg(test)]
    pub fn open(&self, job_id: u64) {
        self.open_with_spill(job_id, None);
    }

    #[cfg(test)]
    pub fn open_with_spill(&self, job_id: u64, spill_runtime: Option<Arc<dyn SpillRuntime>>) {
        self.open_with_read_limits(job_id, spill_runtime, None, Default::default(), false)
            .unwrap();
    }

    pub fn open_with_read_limits(
        &self,
        job_id: u64,
        spill_runtime: Option<Arc<dyn SpillRuntime>>,
        scan_charge: Option<goose_vector::RemoteScanCharge>,
        limits: goose_vector::ReadLimits,
        profile_shuffle: bool,
    ) -> exn::Result<(), goose_vector::IoError> {
        let mut guard = self.inner.lock();
        let job = guard
            .jobs
            .entry(job_id)
            .or_insert_with(|| Job::new(spill_runtime));
        job.static_progress.set_read_limits(limits)?;
        if profile_shuffle {
            job.shuffle_profile.get_or_insert_with(Default::default);
        }
        if scan_charge.is_some() {
            job.scan_charge = scan_charge;
        }
        Ok(())
    }

    pub fn flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        self.inner.lock().flag(job_id)
    }

    /// Returns the arbiter shared by all stages of an open job, so a shuffle decoder
    /// can spill aggregation or join state held by a sibling or overlapped stage. The
    /// first caller sets the forced-spill budget; a job opened after clearing starts afresh.
    pub(super) fn job_spill_arbiter(
        &self,
        job_id: u64,
        budget: usize,
    ) -> Option<Arc<SpillArbiter>> {
        let mut inner = self.inner.lock();
        let job = inner.jobs.get_mut(&job_id)?;
        Some(
            job.spill_arbiter
                .get_or_insert_with(|| Arc::new(SpillArbiter::new(budget)))
                .clone(),
        )
    }

    pub fn pipeline_flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        self.inner.lock().pipeline_flag(job_id)
    }

    pub fn open_stream_exchange(
        &self,
        job_id: u64,
        exchange_id: u64,
        expected_producers: u16,
        credit_window_bytes: usize,
    ) -> Result<(), DistributedError> {
        let mut guard = self.inner.lock();
        guard.pipeline_flag(job_id)?;
        let ex = guard
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .entry(exchange_id)
            .or_default();
        ex.streaming_open = true;
        ex.expected_producers = expected_producers;
        ex.credit_window_bytes = credit_window_bytes.max(1);
        self.cv.notify_all();
        Ok(())
    }

    pub fn finish_stream_producer(
        &self,
        job_id: u64,
        exchange_id: u64,
        producer_id: u16,
    ) -> Result<(), DistributedError> {
        self.finish_producer(job_id, exchange_id, producer_id, None)
    }

    pub(in crate::distributed) fn finish_producer(
        &self,
        job_id: u64,
        exchange_id: u64,
        producer_id: u16,
        generation: Option<&Arc<AtomicBool>>,
    ) -> Result<(), DistributedError> {
        let mut guard = self.inner.lock();
        let current = guard.pipeline_flag(job_id)?;
        if generation.is_some_and(|g| !Arc::ptr_eq(g, &current)) {
            return Err(DistributedError::transport(
                "Shuffle producer generation changed",
            ));
        }
        let ex = guard
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .entry(exchange_id)
            .or_default();
        ex.finished_producers.insert(producer_id);
        if ex.finished_producers.len() == usize::from(ex.expected_producers) {
            ex.available(None);
        }
        self.cv.notify_all();
        Ok(())
    }

    pub fn push_local(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        batches: Vec<RowVector>,
        limit: usize,
    ) -> Result<(), DistributedError> {
        let flag = self.flag(job_id)?;
        for batch in batches {
            if batch.num_rows > 0 {
                self.push_chunk(
                    job_id,
                    exchange_id,
                    bucket_id,
                    HotChunk::LocalBatch(batch),
                    limit,
                    &flag,
                )?;
            }
        }
        Ok(())
    }

    pub fn push_wire(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<bool, DistributedError> {
        if bytes.len() < 4 {
            return Err(DistributedError::data_corruption(
                "Truncated wire shuffle chunk header",
            ));
        }
        let flag = self.pipeline_flag(job_id)?;
        if bytes == [0, 0, 0, 0] {
            return Ok(true);
        }
        self.push_chunk(
            job_id,
            exchange_id,
            bucket_id,
            HotChunk::WireBytes(ReceivedChunk::Bytes(bytes)),
            limit,
            &flag,
        )
    }

    fn push_chunk(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        chunk: HotChunk,
        limit: usize,
        flag: &AtomicBool,
    ) -> Result<bool, DistributedError> {
        self.admit(job_id, exchange_id, bucket_id, chunk, limit, flag, None)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Prepaid frames already own an exchange window grant"
    )]
    fn admit(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        chunk: HotChunk,
        limit: usize,
        flag: &AtomicBool,
        mut remote: Option<credit::CreditReturn>,
    ) -> Result<bool, DistributedError> {
        let peer = remote.as_ref().and_then(|c| c.profile.clone());
        let cost = match &chunk {
            HotChunk::LocalBatch(batch) => batch.approx_memory_bytes(),
            HotChunk::WireBytes(buf) => wire_chunk_cost(buf.capacity()),
        };
        let wire = matches!(chunk, HotChunk::WireBytes(_));
        let chunk = Arc::new(chunk);
        let mut inner = self.inner.lock();
        let mut confirming_exhaustion = false;
        loop {
            if flag.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                return Err(DistributedError::cancelled("Shuffle admission cancelled"));
            }
            let InboxInner { jobs, ledger, .. } = &mut *inner;
            let job = jobs
                .get_mut(&job_id)
                .filter(|j| std::ptr::eq(j.cancelled.as_ref(), flag))
                .ok_or_else(|| DistributedError::cancelled("Worker job generation changed"))?;
            let runtime = job.spill_runtime.clone();
            let ex = job.exchanges.entry(exchange_id).or_default();
            if ex.consumer_closed {
                return Ok(true);
            }
            // HotCharge can return credit without holding the inbox lock.
            let observed = self.cv.drivers.generation();
            let streaming = ex.streaming_open;
            let throttled = remote.is_none() && runtime.is_none() && ex.exceeds_credit_window(cost);
            let queue = ex.buckets.entry(bucket_id).or_default();
            let target = if runtime.is_some() {
                InboxInner::soft_limit(limit)
            } else {
                limit
            };
            let mut stalled = false;
            // Legacy wire pushes can retry via backpressure. A mux reader already
            // owns its frame and must be able to publish behind a pending slot.
            if queue.pending_writes != 0 && wire && remote.is_none() {
                return Ok(false);
            }
            let refusal = if throttled {
                None
            } else {
                let mut accounts = ledger.lock();
                let admission = accounts.try_charge(
                    &chunk,
                    target,
                    remote.as_mut().and_then(|r| r.ingress.as_mut()),
                );
                match admission {
                    Ok(added) => {
                        drop(accounts);
                        queue.capacity_wait = None;
                        if let Some(c) = remote.as_mut() {
                            c.ingress.take();
                        }
                        ex.hot_bytes.fetch_add(added, Ordering::Relaxed);
                        queue.entries.push_back(Entry::Hot(Arc::new(HotCharge {
                            chunk,
                            ledger: ledger.clone(),
                            credit: added,
                            exchange_bytes: ex.hot_bytes.clone(),
                            wake_credit: self.cv.clone(),
                            profile: peer,
                            _remote: if streaming { remote.take() } else { None },
                        })));
                        ex.available(Some(bucket_id));
                        self.cv.notify_all();
                        return Ok(true);
                    }
                    Err(refusal) => {
                        if streaming && runtime.is_none() && remote.is_none() {
                            let logical = target.saturating_sub(accounts.bytes);
                            let available = accounts
                                .pool
                                .as_ref()
                                .map_or(logical, |pool| logical.min(pool.available_bytes()));
                            stalled = queue.stalled(available, fastant::Instant::now());
                        }
                        Some(refusal)
                    }
                }
            };
            if let Some(refusal) = refusal {
                if let Some(runtime) = runtime {
                    let work = if let Some(work) = inner.evict(job_id, target) {
                        work
                    } else {
                        let job = inner.jobs.get_mut(&job_id).expect("job open");
                        let queue = job
                            .exchanges
                            .entry(exchange_id)
                            .or_default()
                            .buckets
                            .entry(bucket_id)
                            .or_default();
                        let slot = SpillSlot::default();
                        let spool = if queue.pending_writes == 0 {
                            queue.spool.clone()
                        } else {
                            Arc::default()
                        };
                        queue.pending_writes += 1;
                        queue.entries.push_back(Entry::Cold(slot.clone()));
                        SpillWork {
                            profile: peer.clone(),
                            exchange: exchange_id,
                            bucket: bucket_id,
                            chunk: chunk.clone(),
                            slot,
                            spool,
                            evicted: None,
                        }
                    };
                    drop(inner);
                    let incoming = work.evicted.is_none();
                    self.write_spill(job_id, flag, runtime.as_ref(), work)?;
                    if incoming {
                        return Ok(true);
                    }
                    inner = self.inner.lock();
                    continue;
                }
                // Remote grants and local producers contend for the same backing pool.
                // A live consumer can release a queued frame or a funded transfer.
                let frame_limit = inner
                    .ledger
                    .lock()
                    .pool
                    .as_ref()
                    .map_or(limit, |pool| limit.min(pool.limit_bytes()));
                if remote.is_some() || !streaming || cost > frame_limit {
                    return Err(refusal.into_error(limit));
                }
                if stalled {
                    return Err(inner.stalled_error(refusal, limit));
                }
                if inner.live_holders().next().is_none() && observed == self.cv.drivers.generation()
                {
                    // The last holder may have released its lease between the failed
                    // reservation and this inspection. Retry the actual reservation
                    // once with no holder observed before reporting a permanent limit.
                    if confirming_exhaustion {
                        return Err(refusal.into_error(limit));
                    }
                    confirming_exhaustion = true;
                    continue;
                }
            }
            confirming_exhaustion = false;
            if wire && remote.is_none() {
                return Ok(false);
            }
            drop(inner);
            let ticket = crate::pool::DriverTicket::new(&self.cv.drivers, observed);
            let resumed = match crate::pool::credit::wait_for_credit(Some(ticket)) {
                crate::pool::credit::CreditWait::Resumed => true,
                crate::pool::credit::CreditWait::Blocking => false,
                crate::pool::credit::CreditWait::Stopped => {
                    return Err(DistributedError::cancelled("Shuffle driver stopped"));
                }
            };
            inner = self.inner.lock();
            if !resumed {
                self.cv
                    .wait_for(&mut inner, std::time::Duration::from_millis(2));
            }
        }
    }

    fn write_spill(
        &self,
        job_id: u64,
        flag: &AtomicBool,
        runtime: &dyn SpillRuntime,
        work: SpillWork,
    ) -> Result<(), DistributedError> {
        let tag = format!("inbox_j{job_id}_e{}_b{}", work.exchange, work.bucket);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            work.spool.append(runtime, &tag, &work.chunk)
        }))
        .unwrap_or_else(|_| Err(DistributedError::internal("Shuffle spill writer panicked")));
        let mut inner = self.inner.lock();
        if flag.load(Ordering::Acquire) {
            drop(inner);
            return Err(DistributedError::cancelled(
                "Worker job cancelled during shuffle spill",
            ));
        }
        let ex = inner
            .jobs
            .get_mut(&job_id)
            .and_then(|j| j.exchanges.get_mut(&work.exchange))
            .expect("pending exchange");
        let queue = ex.buckets.get_mut(&work.bucket).expect("pending bucket");
        queue.pending_writes -= 1;
        let status =
            match result {
                Ok((mut record, bytes, files)) => {
                    record.profile = work.profile;
                    if let Some(peer) = &record.profile {
                        shuffle::record(peer, &[(M::InboxSpillBytes, bytes)]);
                    }
                    queue.spilled_bytes += bytes;
                    queue.spill_files += files;
                    assert!(work.slot.set(record).is_ok(), "single spill writer");
                    Ok(())
                }
                Err(error) => {
                    // Readers cannot pass the pending entry. Restore the old hot
                    // chunk or discard the failed incoming admission in its place.
                    if let Some(i) = queue.entries.iter().position(
                        |entry| matches!(entry, Entry::Cold(s) if Arc::ptr_eq(s, &work.slot)),
                    ) {
                        if let Some(hot) = &work.evicted {
                            queue.entries[i] = Entry::Hot(hot.clone());
                        } else {
                            queue.entries.remove(i);
                        }
                    }
                    Err(error)
                }
            };
        let closed = if ex.consumer_closed && queue.pending_writes == 0 {
            ex.buckets.remove(&work.bucket)
        } else {
            None
        };
        if status.is_ok() {
            ex.available(Some(work.bucket));
        }
        self.cv.notify_all();
        drop(inner);
        drop(closed);
        status
    }

    pub fn clear(&self, job_id: u64) -> Result<(), DistributedError> {
        self.clear_with_timeout(job_id, std::time::Duration::from_secs(5))
    }

    fn clear_with_timeout(
        &self,
        job_id: u64,
        timeout: std::time::Duration,
    ) -> Result<(), DistributedError> {
        let mut inner = self.inner.lock();
        let Some(job) = inner.jobs.get(&job_id) else {
            return Ok(());
        };
        let cancelled = Arc::clone(&job.cancelled);
        cancelled.store(true, Ordering::Release);
        self.cv.notify_all();
        let started = fastant::Instant::now();
        while let Some(job) = inner.jobs.get(&job_id) {
            if !Arc::ptr_eq(&cancelled, &job.cancelled) {
                return Ok(());
            }
            if job.active_stages == 0 {
                break;
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(DistributedError::transport(
                    "Timed out draining worker stages",
                ));
            }
            self.cv.wait_for(&mut inner, remaining);
        }
        let removed = inner.clear(job_id);
        drop(inner);
        drop(removed);
        Ok(())
    }

    /// Drains all queued `(bucket_id, wire_chunk_bytes)` for `exchange_id` on `job_id`, releasing
    /// their memory charges from the inbox. Used by Coordinator AQE to broadcast tiny build outputs
    /// or rebalance virtual buckets onto fewer workers.
    #[cfg(test)]
    pub fn drain_exchange_wire_chunks(
        &self,
        job_id: u64,
        exchange_id: u64,
    ) -> Result<Vec<(u16, Vec<u8>)>, DistributedError> {
        self.drain_exchange_wire_chunks_with_policy(
            job_id,
            exchange_id,
            crate::ShuffleColumnEncoding::AUTO,
        )
    }

    /// Drains queued wire chunks using the configured column-encoding policy for repacked local
    /// batches.
    pub fn drain_exchange_wire_chunks_with_policy(
        &self,
        job_id: u64,
        exchange_id: u64,
        column_encoding_policy: crate::ShuffleColumnEncoding,
    ) -> Result<Vec<(u16, Vec<u8>)>, DistributedError> {
        let mut guard = self.ready_exchange(job_id, exchange_id, None)?;
        let cancelled = guard.flag(job_id)?;
        let Some(ex) = guard
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .remove(&exchange_id)
        else {
            return Ok(Vec::new());
        };
        let pool = guard.ledger.lock().pool.clone();
        drop(guard);
        self.cv.notify_all();
        // Spilled entries are read back from disk and local batches are repacked. Charge both to
        // the worker pool so draining a large spilled exchange fails with a memory error instead
        // of materializing outside the limit.
        let mut charge = MemoryReservation::new(pool, "ShuffleDrain");
        let mut out = Vec::new();
        let (allowed_encodings, forced_encoding) = column_encoding_policy.chunk_options(true);
        for (bid, queue) in ex.buckets {
            let mut encoder = goose_vector::RowVectorChunkEncoder::with_options(
                goose_vector::ChunkEncodeOptions {
                    allowed_encodings,
                    forced_encoding,
                    block_compress: true,
                    skip_chunk_lz4_when_covered: !allowed_encodings.is_empty(),
                },
            );
            let flush = |encoder: &mut goose_vector::RowVectorChunkEncoder, out: &mut Vec<_>| {
                if encoder.batch_count() != 0 {
                    let compress = encoder.should_compress_chunk(true);
                    let bytes = std::mem::take(encoder).finish_maybe_compressed(compress);
                    out.push((
                        bid,
                        LoadedChunk::Owned(HotChunk::WireBytes(ReceivedChunk::Bytes(bytes))),
                    ));
                }
            };
            for entry in queue.entries {
                if cancelled.load(Ordering::Acquire) {
                    return Err(DistributedError::cancelled("Worker job cancelled"));
                }
                let check = || {
                    if cancelled.load(Ordering::Acquire) {
                        exn::bail!(ExecError::cancelled("Worker job cancelled"));
                    }
                    Ok(())
                };
                let input = entry.read(Some((&mut charge, &check)))?;
                match input.chunk() {
                    HotChunk::LocalBatch(batch) => {
                        let before = encoder.capacity_bytes();
                        encoder
                            .try_push(batch)
                            .map_err(|e| DistributedError::from_vector_value(&e))?;
                        charge
                            .try_grow(encoder.capacity_bytes().saturating_sub(before))
                            .map_err(|e| DistributedError::from_exec_value(&e))?;
                    }
                    HotChunk::WireBytes(_) => {
                        flush(&mut encoder, &mut out);
                        out.push((bid, input));
                    }
                }
            }
            flush(&mut encoder, &mut out);
        }
        // AQE takes ownership of the complete wire response. Keep every raw
        // input charged while later buckets are still being read or encoded.
        let out = out
            .into_iter()
            .map(|(bucket, input)| {
                let HotChunk::WireBytes(bytes) = input.into_chunk() else {
                    unreachable!("wire response")
                };
                (bucket, bytes.into_wire())
            })
            .collect();
        Ok(out)
    }

    fn ready_exchange(
        &self,
        job_id: u64,
        exchange_id: u64,
        filter: Option<&[u16]>,
    ) -> Result<parking_lot::MutexGuard<'_, InboxInner>, DistributedError> {
        let mut inner = self.inner.lock();
        let flag = inner.pipeline_flag(job_id)?;
        loop {
            if flag.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                return Err(DistributedError::cancelled("Shuffle snapshot cancelled"));
            }
            if !inner.jobs[&job_id]
                .exchanges
                .get(&exchange_id)
                .is_some_and(|ex| {
                    ex.buckets.iter().any(|(id, bq)| {
                        bq.pending_writes != 0 && filter.is_none_or(|ids| ids.contains(id))
                    })
                })
            {
                return Ok(inner);
            }
            self.cv
                .wait_for(&mut inner, std::time::Duration::from_millis(10));
        }
    }

    #[cfg(test)]
    fn tracked_bytes(&self) -> usize {
        self.inner.lock().ledger.lock().bytes
    }

    #[cfg(test)]
    fn tracked_allocations_len(&self) -> usize {
        self.inner.lock().ledger.lock().allocations.len()
    }

    /// Opens an incremental [`ExchangeBatchStream`] over `bucket_ids` (`None` = all buckets
    /// currently queued for `exchange_id`).
    pub fn open_stream(
        self: &Arc<Self>,
        job_id: u64,
        exchange_id: u64,
        bucket_ids: Option<Vec<u16>>,
        shared: bool,
        pool: Arc<MemoryPool>,
    ) -> Result<Arc<dyn ExchangeBatchStream>, DistributedError> {
        if shared {
            return self.open_shared_stream(job_id, exchange_id, bucket_ids, pool);
        }
        let cancelled = self.flag(job_id)?;
        Ok(Arc::new(ConsumingInboxStream {
            inbox: Arc::clone(self),
            pool,
            cancelled,
            job_id,
            exchange_id,
            bucket_ids,
            ready: Mutex::new(VecDeque::new()),
            in_flight_decodes: AtomicUsize::new(0),
            finished_eof: AtomicBool::new(false),
            spilled_bytes: AtomicU64::new(0),
            spill_files: AtomicU64::new(0),
        }))
    }

    fn open_shared_stream(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_ids: Option<Vec<u16>>,
        pool: Arc<MemoryPool>,
    ) -> Result<Arc<dyn ExchangeBatchStream>, DistributedError> {
        let mut inner = self.ready_exchange(job_id, exchange_id, bucket_ids.as_deref())?;
        let cancelled = inner.flag(job_id)?;
        let mut entries = VecDeque::new();
        let mut bytes = 0;
        let mut files = 0;
        if let Some(ex) = inner
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .get_mut(&exchange_id)
        {
            for bid in ex.candidate_buckets(bucket_ids.as_deref()) {
                if let Some(queue) = ex.buckets.get_mut(&bid) {
                    let (b, f) = queue.take_spill_stats();
                    bytes += b;
                    files += f;
                    entries.extend(queue.entries.iter().cloned());
                }
            }
        }
        Ok(Arc::new(SharedInboxStream {
            pool,
            cancelled,
            state: Mutex::new(SharedCursor {
                entries,
                ready: VecDeque::new(),
                claimed: 0,
                published: 0,
                decoded: BTreeMap::new(),
            }),
            advanced: Condvar::new(),
            spilled_bytes: AtomicU64::new(bytes),
            spill_files: AtomicU64::new(files),
        }))
    }
}

#[test]
fn soft_hot_limit_scales_with_memory_capacity() {
    let cases: &[(Option<usize>, usize)] = &[
        (Some(256 << 20), 64 << 20),
        (Some(1 << 30), 128 << 20),
        #[cfg(target_pointer_width = "64")]
        (Some(4 << 30), 512 << 20),
        #[cfg(target_pointer_width = "64")]
        (Some(16 << 30), 1024 << 20),
        (None, 256 << 20),
    ];
    for &(capacity, cap) in cases {
        let _guard = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(capacity)
            .build()
            .enter();
        assert_eq!(InboxInner::soft_limit(usize::MAX), cap);
        assert_eq!(InboxInner::soft_limit(64 << 20), 32 << 20);
    }
}

#[cfg(test)]
mod spill_tests;
#[cfg(test)]
mod tests;
