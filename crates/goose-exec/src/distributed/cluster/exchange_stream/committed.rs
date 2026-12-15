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

//! Pull-based committed shuffle stream, coalesced object-store/TCP prefetching, and TTFF tracking.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;
use goose_vector::decode_row_vector_chunk_with_stats;
use parking_lot::Mutex;

use super::peer_feedback::RemoteReads;
use crate::distributed::packed;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::ChunkRun;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::engine::ExchangeBatchStream;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};

pub(super) const PREFETCH_MIN_POOL_BYTES: usize = 64 << 20;
pub(super) const PREFETCH_MIN_CHUNKS: u64 = 8;
const PREFETCH_MAX_CHUNKS: usize = 24;
const STORE_PREFETCH_MAX_CHUNKS: usize = 2048;
const LOCAL_COALESCE_CHUNKS: usize = 4;
const REMOTE_COALESCE_CHUNKS: usize = 16;

fn prefetch_workers() -> usize {
    (goose_ir::GlobalContext::current().available_parallelism() / 4).clamp(2, 8)
}

fn store_prefetch_workers() -> usize {
    (goose_vector::io_scheduler::HostIoScheduler::current().object_capacity() / 8).clamp(4, 32)
}

pub(super) fn segment_open_concurrency() -> usize {
    (goose_vector::io_scheduler::HostIoScheduler::current().object_capacity() / 2).clamp(8, 64)
}

fn store_prefetch_max_bytes(pool: &MemoryPool) -> usize {
    let cores = goose_ir::GlobalContext::current().available_parallelism();
    let core_bytes = cores.saturating_mul(8 << 20).clamp(16 << 20, 256 << 20);
    if pool.is_bounded() {
        core_bytes.min((pool.limit_bytes() / 8).max(1))
    } else {
        goose_ir::GlobalContext::current()
            .memory_capacity_bytes()
            .map_or(core_bytes, |mem| core_bytes.min((mem / 8).max(1)))
    }
}

pub(super) struct CommittedCursor {
    pub(super) chunks: std::iter::Peekable<Box<dyn Iterator<Item = (ChunkRun, u64)> + Send>>,
    pub(super) encoded: std::collections::VecDeque<(u32, ChunkPayload)>,
    pub(super) encoded_bytes: usize,
    pub(super) ready: std::collections::VecDeque<(RowVector, MemoryReservation)>,
    pub(super) in_flight: usize,
    pub(super) prefetch_in_flight: usize,
    pub(super) prefetch_in_flight_bytes: usize,
    pub(super) delivered: usize,
    pub(super) prefetch_started: bool,
    pub(super) prefetch_error: Option<ExecError>,
}

impl CommittedCursor {
    pub(super) fn new(chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send>) -> Self {
        Self {
            chunks: chunks.peekable(),
            encoded: Default::default(),
            encoded_bytes: 0,
            ready: Default::default(),
            in_flight: 0,
            prefetch_in_flight: 0,
            prefetch_in_flight_bytes: 0,
            delivered: 0,
            prefetch_started: false,
            prefetch_error: None,
        }
    }

    fn push_encoded(&mut self, fragment: u32, chunk: ChunkPayload) {
        self.encoded_bytes = self.encoded_bytes.saturating_add(chunk.len());
        self.encoded.push_back((fragment, chunk));
    }

    fn pop_encoded(&mut self) -> Option<(u32, ChunkPayload)> {
        let (fragment, chunk) = self.encoded.pop_front()?;
        self.encoded_bytes = self.encoded_bytes.saturating_sub(chunk.len());
        Some((fragment, chunk))
    }

    fn take_encoded(&mut self) -> std::collections::VecDeque<(u32, ChunkPayload)> {
        self.encoded_bytes = 0;
        std::mem::take(&mut self.encoded)
    }
}

/// AQE stripes an entire logical bucket. Continue its ordinal across producer runs.
#[cfg(test)]
pub(super) fn committed_chunks(
    spec: &IncomingExchangeSpec,
) -> Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> {
    committed_chunks_rotated(spec, 0)
}

/// Computes exact AQE skew slice offsets in canonical `spec.committed` order, then rotates
/// producer fragments by `worker_id` so each consumer reads its local producer first and spreads
/// remote fetches across distinct producers instead of causing N-to-1 incast on producer 0.
pub(super) fn committed_chunks_rotated(
    spec: &IncomingExchangeSpec,
    worker_id: u32,
) -> Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> {
    let mut offsets = HashMap::<u16, u64>::new();
    let mut ranges = Vec::with_capacity(spec.committed.len());
    for &run in &spec.committed {
        let start = offsets.entry(run.bucket).or_default();
        let (first, stride) =
            if let Some(slice) = spec.skew_slices.iter().find(|s| s.bucket_id == run.bucket) {
                let stride = u64::from(slice.chunk_stride);
                (
                    (u64::from(slice.chunk_offset) + stride - *start % stride) % stride,
                    stride as usize,
                )
            } else {
                (0, 1)
            };
        *start = start.saturating_add(run.count);
        ranges.push((run, first, stride));
    }
    let producers = spec.producer_addrs.len() as u32;
    if producers > 1 {
        let shift = worker_id % producers;
        ranges
            .sort_by_key(|(run, _, _)| (run.fragment % producers + producers - shift) % producers);
    }
    Box::new(ranges.into_iter().flat_map(|(run, first, stride)| {
        (first..run.count)
            .step_by(stride)
            .map(move |seq| (run, seq))
    }))
}

/// For unordered multi-producer object-store exchanges, sorts each inline segment's chunks by
/// physical file offset so contiguous consumer buckets coalesce into single range GETs.
pub(super) fn committed_chunks_for_store(
    spec: &IncomingExchangeSpec,
    worker_id: u32,
    segments: &HashMap<(u64, u32), crate::distributed::packed::Segment>,
) -> Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> {
    if spec.producer_addrs.len() <= 1 {
        return committed_chunks_rotated(spec, worker_id);
    }
    let mut items: Vec<(ChunkRun, u64)> = committed_chunks_rotated(spec, worker_id).collect();
    let mut i = 0;
    while i < items.len() {
        let key = (items[i].0.attempt, items[i].0.fragment);
        let mut end = i + 1;
        while end < items.len() && (items[end].0.attempt, items[end].0.fragment) == key {
            end += 1;
        }
        if end - i > 1
            && let Some(seg) = segments.get(&key).filter(|s| s.inline())
        {
            let mut keyed: Option<Vec<(u64, (ChunkRun, u64))>> = Some(Vec::with_capacity(end - i));
            for &item in &items[i..end] {
                match seg.extent(item.0, item.1) {
                    Ok(ext) => {
                        if let Some(v) = &mut keyed {
                            v.push((ext.start, item));
                        }
                    }
                    Err(_) => {
                        keyed = None;
                        break;
                    }
                }
            }
            if let Some(mut v) = keyed {
                v.sort_unstable_by_key(|(start, _)| *start);
                for (dst, (_, item)) in items[i..end].iter_mut().zip(v) {
                    *dst = item;
                }
            }
        }
        i = end;
    }
    Box::new(items.into_iter())
}

pub(super) enum ChunkSource {
    Store {
        segments: HashMap<(u64, u32), crate::distributed::packed::Segment>,
    },
    Worker {
        reads: Arc<RemoteReads>,
        addrs: Vec<String>,
        retained: Arc<crate::distributed::retained::RetainedFrames>,
        auth: Option<crate::distributed::transport::RpcAuthToken>,
    },
}

impl ChunkSource {
    fn read(
        &self,
        job: u64,
        route: Option<(u64, u32, u32)>,
        peer: Option<&shuffle::PeerCounters>,
        run: ChunkRun,
        seq: u64,
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<ChunkPayload, ExecError> {
        use crate::distributed::protocol::WireMessage;
        use crate::distributed::transport;
        match self {
            Self::Store { segments } => {
                let segment = &segments[&(run.attempt, run.fragment)];
                let extent = segment.extent(run, seq)?;
                Ok(segment.read(&[extent], pool)?.pop().expect("one frame"))
            }
            Self::Worker {
                reads,
                addrs,
                retained,
                auth,
            } => {
                if let Some(bytes) = retained
                    .read(job, (run.attempt, run.bucket, seq))
                    .map_err(ExecError::from)?
                {
                    return Ok(bytes);
                }
                let addr = addrs
                    .get(run.fragment as usize)
                    .ok_or_else(|| ExecError::internal("Missing committed fragment location"))?;
                let _auth = transport::RpcAuthScope::enter(auth.as_ref());
                let msg = WireMessage::ReadCommittedChunk {
                    route,
                    job,
                    attempt: run.attempt,
                    bucket: run.bucket,
                    seq,
                    feedback: reads.take_feedback(addr),
                };
                let _read = reads.begin();
                let clock = peer.and_then(|_| shuffle::cpu_now());
                let since = fastant::Instant::now();
                let (response, timing) = {
                    let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                    transport::send_rpc_typed_timed(addr, &msg)
                        .map_err(ExecError::from_distributed)?
                };
                let elapsed_ns = since.elapsed().as_nanos() as u64;
                match response {
                    WireMessage::CommittedChunk { bytes } => {
                        let payload_bytes = bytes.len() as u64;
                        let wire_bytes = payload_bytes + 9;
                        if let Some(peer) = peer {
                            shuffle::record(
                                peer,
                                &[
                                    (M::ReceivedFrames, 1),
                                    (M::ReceivedBytes, payload_bytes),
                                    (M::ReceivedWireBytes, wire_bytes),
                                    (M::PullReadNs, elapsed_ns),
                                    shuffle::cpu_delta(M::PullReceiveCpuNs, clock),
                                ],
                            );
                        }
                        reads.record_peer_transfer(addr, payload_bytes, wire_bytes, timing);
                        Ok(bytes)
                    }
                    _ => Err(ExecError::internal(format!(
                        "Worker {addr}: unexpected committed shuffle response"
                    ))
                    .into()),
                }
            }
        }
    }

    fn read_remote_batch(
        &self,
        job: u64,
        route: Option<(u64, u32, u32)>,
        peer: Option<&shuffle::PeerCounters>,
        fragment: u32,
        keys: &[(u64, u16, u64)],
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        use crate::distributed::protocol::WireMessage;
        use crate::distributed::transport;
        let Self::Worker {
            reads, addrs, auth, ..
        } = self
        else {
            unreachable!()
        };
        let addr = addrs
            .get(fragment as usize)
            .ok_or_else(|| ExecError::internal("Missing committed fragment location"))?;
        let _auth = transport::RpcAuthScope::enter(auth.as_ref());
        let mut out = Vec::with_capacity(keys.len());
        let mut offset = 0usize;
        while offset < keys.len() {
            let remaining = &keys[offset..];
            let msg = if remaining.len() == 1 {
                let (attempt, bucket, seq) = remaining[0];
                WireMessage::ReadCommittedChunk {
                    route,
                    job,
                    attempt,
                    bucket,
                    seq,
                    feedback: reads.take_feedback(addr),
                }
            } else {
                WireMessage::ReadCommittedChunks {
                    route,
                    job,
                    keys: remaining.to_vec(),
                    feedback: reads.take_feedback(addr),
                }
            };
            let _read = reads.begin();
            let clock = peer.and_then(|_| shuffle::cpu_now());
            let since = fastant::Instant::now();
            let (response, timing) = {
                let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                transport::send_rpc_typed_timed(addr, &msg).map_err(ExecError::from_distributed)?
            };
            let elapsed_ns = since.elapsed().as_nanos() as u64;
            match response {
                WireMessage::CommittedChunk { bytes } => {
                    let payload_bytes = bytes.len() as u64;
                    let wire_bytes = payload_bytes + 9;
                    if let Some(peer) = peer {
                        shuffle::record(
                            peer,
                            &[
                                (M::ReceivedFrames, 1),
                                (M::ReceivedBytes, payload_bytes),
                                (M::ReceivedWireBytes, wire_bytes),
                                (M::PullReadNs, elapsed_ns),
                                shuffle::cpu_delta(M::PullReceiveCpuNs, clock),
                            ],
                        );
                    }
                    reads.record_peer_transfer(addr, payload_bytes, wire_bytes, timing);
                    out.push(bytes);
                    offset += 1;
                }
                WireMessage::CommittedChunks { chunks, .. } => {
                    if chunks.is_empty() || chunks.len() > remaining.len() {
                        return Err(ExecError::internal(format!(
                            "Worker {addr}: invalid committed chunks batch size"
                        ))
                        .into());
                    }
                    let count = chunks.len();
                    let payload_bytes: u64 = chunks.iter().map(|c| c.len() as u64).sum();
                    let wire_bytes = 9 + (count as u64) * 4 + payload_bytes;
                    if let Some(peer) = peer {
                        shuffle::record(
                            peer,
                            &[
                                (M::ReceivedFrames, count as u64),
                                (M::ReceivedBytes, payload_bytes),
                                (M::ReceivedWireBytes, wire_bytes),
                                (M::PullReadNs, elapsed_ns),
                                shuffle::cpu_delta(M::PullReceiveCpuNs, clock),
                            ],
                        );
                    }
                    reads.record_peer_transfer(addr, payload_bytes, wire_bytes, timing);
                    out.extend(chunks);
                    offset += count;
                }
                _ => {
                    return Err(ExecError::internal(format!(
                        "Worker {addr}: unexpected committed shuffle response"
                    ))
                    .into());
                }
            }
        }
        Ok(out)
    }
}

pub(super) enum ReadRequest {
    Buffered(u32, ChunkPayload),
    Single(ChunkRun, u64),
    LocalBatch(u32, Vec<(u64, u16, u64)>),
    RemoteBatch(u32, Vec<(u64, u16, u64)>),
    Packed(ChunkRun, Vec<std::ops::Range<u64>>, MemoryReservation),
}

impl ChunkSource {
    pub(super) fn claim(
        &self,
        cursor: &mut CommittedCursor,
        pool: &Arc<MemoryPool>,
        job: u64,
        local_worker_id: u32,
    ) -> exn::Result<Option<ReadRequest>, ExecError> {
        if let Some((fragment, chunk)) = cursor.pop_encoded() {
            return Ok(Some(ReadRequest::Buffered(fragment, chunk)));
        }
        let Some(&(run, seq)) = cursor.chunks.peek() else {
            return Ok(None);
        };
        let Self::Store { .. } = self else {
            cursor.chunks.next();
            if let Self::Worker {
                retained, addrs, ..
            } = self
            {
                if run.fragment == local_worker_id
                    && retained.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                    && retained.has_spilled_frame(job, (run.attempt, run.bucket, seq))
                {
                    let mut keys = vec![(run.attempt, run.bucket, seq)];
                    while keys.len() < LOCAL_COALESCE_CHUNKS {
                        let Some(&(next_run, next_seq)) = cursor.chunks.peek() else {
                            break;
                        };
                        if next_run.attempt != run.attempt
                            || next_run.fragment != local_worker_id
                            || !retained.has_spilled_frame(
                                job,
                                (next_run.attempt, next_run.bucket, next_seq),
                            )
                        {
                            break;
                        }
                        keys.push((next_run.attempt, next_run.bucket, next_seq));
                        cursor.chunks.next();
                    }
                    if keys.len() > 1 {
                        return Ok(Some(ReadRequest::LocalBatch(run.fragment, keys)));
                    }
                } else if run.fragment != local_worker_id
                    && pool.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                    && (run.fragment as usize) < addrs.len()
                {
                    let mut keys = vec![(run.attempt, run.bucket, seq)];
                    while keys.len() < REMOTE_COALESCE_CHUNKS {
                        let Some(&(next_run, next_seq)) = cursor.chunks.peek() else {
                            break;
                        };
                        if next_run.fragment != run.fragment {
                            break;
                        }
                        keys.push((next_run.attempt, next_run.bucket, next_seq));
                        cursor.chunks.next();
                    }
                    if keys.len() > 1 {
                        return Ok(Some(ReadRequest::RemoteBatch(run.fragment, keys)));
                    }
                }
            }
            return Ok(Some(ReadRequest::Single(run, seq)));
        };
        self.claim_packed(cursor, pool)
    }

    fn claim_packed(
        &self,
        cursor: &mut CommittedCursor,
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Option<ReadRequest>, ExecError> {
        let Self::Store { segments } = self else {
            return Ok(None);
        };
        let Some(&(run, seq)) = cursor.chunks.peek() else {
            return Ok(None);
        };
        let segment = &segments[&(run.attempt, run.fragment)];
        let has_buffered_or_in_flight = cursor.in_flight > 0
            || cursor.prefetch_in_flight > 0
            || !cursor.encoded.is_empty()
            || !cursor.ready.is_empty();
        if !segment.inline() && (cursor.in_flight > 0 || cursor.prefetch_in_flight > 0) {
            return Ok(None);
        }
        let first = segment.extent(run, seq)?;
        let start = first.start;
        let mut end = first.end;
        let mut fetched = end - start;
        let mut ranges = vec![first];
        let mut charge = MemoryReservation::new(Some(pool.clone()), "Shuffle segment read");
        if let Err(error) = charge.try_grow(packed::read_workspace(fetched as usize)) {
            if has_buffered_or_in_flight {
                // Another driver or prefetch worker retries once buffered/in-flight chunks drain.
                return Ok(None);
            }
            return Err(error);
        }
        cursor.chunks.next();
        let budget = crate::distributed::packed::WINDOW.min(pool.available_bytes() / 8) as u64;
        let max_gap = segment.coalesce_gap_bytes();
        let amp_pct = segment.coalesce_max_amplification_pct();
        while let Some(&(next, seq)) = cursor.chunks.peek() {
            if (next.attempt, next.fragment) != (run.attempt, run.fragment)
                || ranges.len() >= 1024
                || !segment.inline()
            {
                break;
            }
            let range = segment.extent(next, seq)?;
            let useful = fetched + (range.end - range.start);
            let max_span = useful.saturating_mul(amp_pct) / 100;
            if range.start < end
                || range.start - end > max_gap
                || range.end - start > budget.min(max_span)
                || charge
                    .try_resize(packed::read_workspace((range.end - start) as usize))
                    .is_err()
            {
                break;
            }
            fetched = useful;
            end = range.end;
            ranges.push(range);
            cursor.chunks.next();
        }
        Ok(Some(ReadRequest::Packed(run, ranges, charge)))
    }
}

pub(super) struct CommittedInner {
    pub(super) peers: HashMap<u32, shuffle::PeerCounters>,
    pub(super) route: (u64, u32),
    pub(super) pool: Arc<MemoryPool>,
    pub(super) job: u64,
    pub(super) source: ChunkSource,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) cursor: Arc<Mutex<CommittedCursor>>,
    pub(super) cv: Arc<parking_lot::Condvar>,
    pub(super) enable_prefetch: bool,
    pub(super) prefetch_stopped: AtomicBool,
}

pub(super) struct PendingStoreRange {
    run: ChunkRun,
    ranges: Vec<std::ops::Range<u64>>,
    charge: MemoryReservation,
    count: usize,
    bytes: usize,
}

pub(super) struct AsyncStorePrefetch {
    pub(super) prefetcher: Box<dyn goose_vector::ShuffleRangePrefetcher>,
    pub(super) pending: Mutex<(u64, HashMap<u64, PendingStoreRange>)>,
}

#[derive(Default)]
pub(super) enum PrefetchRuntime {
    #[default]
    None,
    Threads(Vec<std::thread::JoinHandle<()>>),
    AsyncStore(Arc<AsyncStorePrefetch>),
}

pub(super) struct CommittedStream {
    pub(super) inner: Arc<CommittedInner>,
    pub(super) prefetch_handles: Mutex<PrefetchRuntime>,
}

impl Drop for CommittedStream {
    fn drop(&mut self) {
        self.inner.prefetch_stopped.store(true, Ordering::Release);
        let runtime = std::mem::take(&mut *self.prefetch_handles.lock());
        let async_pending = match &runtime {
            PrefetchRuntime::AsyncStore(s) => std::mem::take(&mut s.pending.lock().1),
            _ => HashMap::new(),
        };
        let (encoded, ready) = {
            let mut cur = self.inner.cursor.lock();
            if matches!(runtime, PrefetchRuntime::AsyncStore(_)) {
                cur.prefetch_in_flight = 0;
                cur.prefetch_in_flight_bytes = 0;
            }
            (cur.take_encoded(), std::mem::take(&mut cur.ready))
        };
        // Release buffered ReplayLease / ShuffleReady reservations before tearing down prefetch
        // workers so an early-stopped stream (e.g. LIMIT) immediately returns pool memory.
        drop((encoded, ready, async_pending));
        self.inner.cv.notify_all();
        match runtime {
            PrefetchRuntime::None => {}
            PrefetchRuntime::AsyncStore(s) => drop(s),
            PrefetchRuntime::Threads(handles) => {
                for handle in handles {
                    let _ = handle.join();
                }
            }
        }
    }
}

struct DecodeGuard<'a>(&'a CommittedInner);

impl Drop for DecodeGuard<'_> {
    fn drop(&mut self) {
        let mut cur = self.0.cursor.lock();
        cur.in_flight = cur.in_flight.saturating_sub(1);
        self.0.cv.notify_all();
    }
}

struct PrefetchGuard<'a> {
    inner: &'a CommittedInner,
    count: usize,
    bytes: usize,
}

impl Drop for PrefetchGuard<'_> {
    fn drop(&mut self) {
        let mut cur = self.inner.cursor.lock();
        cur.prefetch_in_flight = cur.prefetch_in_flight.saturating_sub(self.count);
        cur.prefetch_in_flight_bytes = cur.prefetch_in_flight_bytes.saturating_sub(self.bytes);
        self.inner.cv.notify_all();
    }
}

pub(super) fn run_prefetch_worker(inner: Arc<CommittedInner>) {
    let is_store = matches!(&inner.source, ChunkSource::Store { .. });
    let store_max_bytes = store_prefetch_max_bytes(&inner.pool);
    loop {
        let claimed = {
            let mut cur = inner.cursor.lock();
            loop {
                if inner.cancelled.load(Ordering::Acquire)
                    || inner.prefetch_stopped.load(Ordering::Acquire)
                    || cur.prefetch_error.is_some()
                {
                    return;
                }
                let saturated = if is_store {
                    let queued_bytes = cur
                        .encoded_bytes
                        .saturating_add(cur.prefetch_in_flight_bytes);
                    let low_headroom = queued_bytes > 0
                        && inner.pool.is_bounded()
                        && inner.pool.available_bytes() < inner.pool.limit_bytes() / 4;
                    queued_bytes >= store_max_bytes
                        || cur.encoded.len() >= STORE_PREFETCH_MAX_CHUNKS
                        || low_headroom
                } else {
                    // Like store prefetch, stop speculating while decoders and stateful
                    // operators need the remaining pool; on-demand reads still progress.
                    let low_headroom = (!cur.encoded.is_empty() || cur.prefetch_in_flight > 0)
                        && inner.pool.is_bounded()
                        && inner.pool.available_bytes() < inner.pool.limit_bytes() / 4;
                    cur.encoded.len() + cur.prefetch_in_flight >= PREFETCH_MAX_CHUNKS
                        || low_headroom
                };
                if saturated {
                    inner
                        .cv
                        .wait_for(&mut cur, std::time::Duration::from_millis(5));
                    continue;
                }
                if is_store {
                    if cur.chunks.peek().is_none() {
                        return;
                    }
                    match inner.source.claim_packed(&mut cur, &inner.pool) {
                        Ok(Some(ReadRequest::Packed(run, ranges, charge))) => {
                            let count = ranges.len();
                            let bytes = usize::try_from(
                                ranges.last().unwrap().end.saturating_sub(ranges[0].start),
                            )
                            .unwrap_or(usize::MAX);
                            cur.prefetch_in_flight += count;
                            cur.prefetch_in_flight_bytes =
                                cur.prefetch_in_flight_bytes.saturating_add(bytes);
                            break (count, bytes, ReadRequest::Packed(run, ranges, charge));
                        }
                        Ok(None) => {
                            if cur.in_flight > 0
                                || cur.prefetch_in_flight > 0
                                || !cur.encoded.is_empty()
                                || !cur.ready.is_empty()
                            {
                                inner
                                    .cv
                                    .wait_for(&mut cur, std::time::Duration::from_millis(5));
                                continue;
                            }
                            return;
                        }
                        Ok(Some(_)) => unreachable!(),
                        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                            // Speculative prefetch must never fail a query when downstream
                            // operators temporarily hold the memory pool; exit quietly and let
                            // the consumer drive on-demand reads once memory frees up.
                            return;
                        }
                        Err(err) => {
                            cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                            inner.cv.notify_all();
                            return;
                        }
                    }
                }
                let Some(&(run, seq)) = cur.chunks.peek() else {
                    return;
                };
                cur.chunks.next();
                if let ChunkSource::Worker {
                    retained, addrs, ..
                } = &inner.source
                {
                    if run.fragment == inner.route.1
                        && retained.has_spilled_frame(inner.job, (run.attempt, run.bucket, seq))
                    {
                        let mut keys = vec![(run.attempt, run.bucket, seq)];
                        while keys.len() < LOCAL_COALESCE_CHUNKS {
                            let Some(&(next_run, next_seq)) = cur.chunks.peek() else {
                                break;
                            };
                            if next_run.attempt != run.attempt
                                || next_run.fragment != inner.route.1
                                || !retained.has_spilled_frame(
                                    inner.job,
                                    (next_run.attempt, next_run.bucket, next_seq),
                                )
                            {
                                break;
                            }
                            keys.push((next_run.attempt, next_run.bucket, next_seq));
                            cur.chunks.next();
                        }
                        let count = keys.len();
                        cur.prefetch_in_flight += count;
                        break (count, 0, ReadRequest::LocalBatch(run.fragment, keys));
                    } else if run.fragment != inner.route.1 && (run.fragment as usize) < addrs.len()
                    {
                        let mut keys = vec![(run.attempt, run.bucket, seq)];
                        while keys.len() < REMOTE_COALESCE_CHUNKS {
                            let Some(&(next_run, next_seq)) = cur.chunks.peek() else {
                                break;
                            };
                            if next_run.fragment != run.fragment {
                                break;
                            }
                            keys.push((next_run.attempt, next_run.bucket, next_seq));
                            cur.chunks.next();
                        }
                        if keys.len() > 1 {
                            let count = keys.len();
                            cur.prefetch_in_flight += count;
                            break (count, 0, ReadRequest::RemoteBatch(run.fragment, keys));
                        }
                    }
                }
                cur.prefetch_in_flight += 1;
                break (1, 0, ReadRequest::Single(run, seq));
            }
        };
        let (count, bytes, request) = claimed;
        let _guard = PrefetchGuard {
            inner: &inner,
            count,
            bytes,
        };
        match request {
            ReadRequest::LocalBatch(fragment, keys) => {
                let ChunkSource::Worker { retained, .. } = &inner.source else {
                    unreachable!()
                };
                match retained
                    .read_batch(inner.job, &keys)
                    .map_err(ExecError::from)
                {
                    Ok(items) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        for (idx, item) in items.into_iter().enumerate() {
                            if let Some(chunk) = item {
                                cur.push_encoded(fragment, chunk);
                            } else {
                                // Missing local chunk falls back to error on consumer.
                                let _ = idx;
                                cur.prefetch_error.get_or_insert_with(|| {
                                    ExecError::new(
                                        goose_ir::ErrorCode::Transport,
                                        "Committed local producer output is unavailable",
                                    )
                                });
                                break;
                            }
                        }
                    }
                    Err(err) => {
                        inner.cursor.lock().prefetch_error.get_or_insert(err);
                        return;
                    }
                }
            }
            ReadRequest::RemoteBatch(fragment, keys) => {
                let peer = inner.peers.get(&fragment);
                match inner.source.read_remote_batch(
                    inner.job,
                    Some((inner.route.0, fragment, inner.route.1)),
                    peer,
                    fragment,
                    &keys,
                ) {
                    Ok(chunks) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        for chunk in chunks {
                            cur.push_encoded(fragment, chunk);
                        }
                    }
                    Err(err) => {
                        inner
                            .cursor
                            .lock()
                            .prefetch_error
                            .get_or_insert_with(|| (*err).clone());
                        return;
                    }
                }
            }
            ReadRequest::Single(run, seq) => {
                if let ChunkSource::Worker { retained, .. } = &inner.source
                    && let Some(batch) =
                        retained.local_batch(inner.job, (run.attempt, run.bucket, seq))
                {
                    let mut cur = inner.cursor.lock();
                    if inner.prefetch_stopped.load(Ordering::Acquire) {
                        drop(cur);
                        return;
                    }
                    cur.ready
                        .push_back((batch, MemoryReservation::new(None, "LocalRetained")));
                    continue;
                }
                let peer = inner.peers.get(&run.fragment);
                match inner.source.read(
                    inner.job,
                    Some((inner.route.0, run.fragment, inner.route.1)),
                    peer,
                    run,
                    seq,
                    &inner.pool,
                ) {
                    Ok(chunk) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        cur.push_encoded(run.fragment, chunk);
                    }
                    Err(err) => {
                        inner
                            .cursor
                            .lock()
                            .prefetch_error
                            .get_or_insert_with(|| (*err).clone());
                        return;
                    }
                }
            }
            ReadRequest::Packed(run, ranges, charge) => {
                let ChunkSource::Store { segments } = &inner.source else {
                    unreachable!()
                };
                let peer = inner.peers.get(&run.fragment);
                let start = peer.map(|_| fastant::Instant::now());
                let res = segments[&(run.attempt, run.fragment)].read_charged(&ranges, charge);
                if let (Some(peer), Some(start)) = (peer, start) {
                    shuffle::record(
                        peer,
                        &[(M::ObjectReadWaitNs, start.elapsed().as_nanos() as u64)],
                    );
                }
                match res {
                    Ok(chunks) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        for chunk in chunks {
                            cur.push_encoded(run.fragment, chunk);
                        }
                    }
                    Err(err) => {
                        inner
                            .cursor
                            .lock()
                            .prefetch_error
                            .get_or_insert_with(|| (*err).clone());
                        return;
                    }
                }
            }
            ReadRequest::Buffered(..) => unreachable!(),
        }
    }
}

impl CommittedStream {
    fn async_store_prefetch(&self) -> Option<Arc<AsyncStorePrefetch>> {
        match &*self.prefetch_handles.lock() {
            PrefetchRuntime::AsyncStore(s) => Some(Arc::clone(s)),
            _ => None,
        }
    }

    fn drive_async_store_prefetch(
        inner: &CommittedInner,
        cur: &mut CommittedCursor,
        async_store: &AsyncStorePrefetch,
    ) {
        let ChunkSource::Store { segments } = &inner.source else {
            return;
        };
        while let Some(res) = async_store.prefetcher.try_recv() {
            let Some(pending) = async_store.pending.lock().1.remove(&res.tag) else {
                continue;
            };
            cur.prefetch_in_flight = cur.prefetch_in_flight.saturating_sub(pending.count);
            cur.prefetch_in_flight_bytes =
                cur.prefetch_in_flight_bytes.saturating_sub(pending.bytes);
            if let Some(peer) = inner.peers.get(&pending.run.fragment) {
                shuffle::record(peer, &[(M::ObjectReadWaitNs, res.elapsed_ns)]);
            }
            if inner.prefetch_stopped.load(Ordering::Acquire) {
                continue;
            }
            match res.bytes.map_err(ExecError::from_io).and_then(|bytes| {
                segments[&(pending.run.attempt, pending.run.fragment)].finish_prefetched_read(
                    &pending.ranges,
                    bytes,
                    pending.charge,
                )
            }) {
                Ok(chunks) => {
                    for chunk in chunks {
                        cur.push_encoded(pending.run.fragment, chunk);
                    }
                }
                Err(err) => {
                    cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                }
            }
        }
        if cur.prefetch_in_flight > 0 && async_store.prefetcher.is_disconnected() {
            async_store.pending.lock().1.clear();
            cur.prefetch_in_flight = 0;
            cur.prefetch_in_flight_bytes = 0;
            if !inner.prefetch_stopped.load(Ordering::Acquire) {
                cur.prefetch_error.get_or_insert_with(|| {
                    ExecError::internal("Async shuffle range prefetcher terminated unexpectedly")
                });
            }
        }

        if inner.cancelled.load(Ordering::Acquire)
            || inner.prefetch_stopped.load(Ordering::Acquire)
            || cur.prefetch_error.is_some()
        {
            return;
        }

        let store_max_bytes = store_prefetch_max_bytes(&inner.pool);
        let max_store_pending = store_prefetch_workers();

        loop {
            if async_store.pending.lock().1.len() >= max_store_pending {
                break;
            }
            let queued_bytes = cur
                .encoded_bytes
                .saturating_add(cur.prefetch_in_flight_bytes);
            let low_headroom = queued_bytes > 0
                && inner.pool.is_bounded()
                && inner.pool.available_bytes() < inner.pool.limit_bytes() / 4;
            if queued_bytes >= store_max_bytes
                || cur.encoded.len() >= STORE_PREFETCH_MAX_CHUNKS
                || low_headroom
            {
                break;
            }
            let Some(&(peek_run, _)) = cur.chunks.peek() else {
                break;
            };
            let peek_seg = &segments[&(peek_run.attempt, peek_run.fragment)];
            if !peek_seg.inline() {
                break;
            }
            match inner.source.claim_packed(cur, &inner.pool) {
                Ok(Some(ReadRequest::Packed(run, ranges, charge))) => {
                    let seg = &segments[&(run.attempt, run.fragment)];
                    let start = ranges[0].start;
                    let end = ranges.last().unwrap().end;
                    let len = usize::try_from(end.saturating_sub(start)).unwrap_or(usize::MAX);
                    let count = ranges.len();
                    let tag = {
                        let mut guard = async_store.pending.lock();
                        let t = guard.0;
                        guard.0 = guard.0.wrapping_add(1);
                        guard.1.insert(
                            t,
                            PendingStoreRange {
                                run,
                                ranges,
                                charge,
                                count,
                                bytes: len,
                            },
                        );
                        t
                    };
                    if async_store
                        .prefetcher
                        .submit(goose_vector::ShuffleRangeRequest {
                            tag,
                            id: seg.id(),
                            start,
                            len,
                            coalesced_extra: count.saturating_sub(1),
                            observer: seg.request_observer(),
                        })
                    {
                        cur.prefetch_in_flight += count;
                        cur.prefetch_in_flight_bytes =
                            cur.prefetch_in_flight_bytes.saturating_add(len);
                    } else {
                        async_store.pending.lock().1.remove(&tag);
                        if !inner.prefetch_stopped.load(Ordering::Acquire) {
                            cur.prefetch_error.get_or_insert_with(|| {
                                ExecError::internal(
                                    "Async shuffle range prefetcher terminated unexpectedly",
                                )
                            });
                        }
                        break;
                    }
                }
                Ok(None) => break,
                Ok(Some(_)) => unreachable!(),
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => break,
                Err(err) => {
                    cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                    break;
                }
            }
        }
    }

    fn maybe_start_prefetch(&self) {
        if !self.inner.enable_prefetch {
            return;
        }
        let is_store = matches!(&self.inner.source, ChunkSource::Store { .. });
        let should_start = {
            let mut cur = self.inner.cursor.lock();
            if (is_store || cur.delivered >= 2)
                && !cur.prefetch_started
                && cur.chunks.peek().is_some()
            {
                cur.prefetch_started = true;
                true
            } else {
                false
            }
        };
        if !should_start {
            return;
        }
        let mut runtime = self.prefetch_handles.lock();
        if !matches!(*runtime, PrefetchRuntime::None)
            || self.inner.prefetch_stopped.load(Ordering::Acquire)
        {
            return;
        }
        if let ChunkSource::Store { segments } = &self.inner.source
            && let Some(first_seg) = segments.values().next()
        {
            // Hold Weak refs only to cursor/cv so a late notify callback on goose-io
            // never extends CommittedInner (or its Segment pool reservations) past Drop.
            let weak_cursor = Arc::downgrade(&self.inner.cursor);
            let weak_cv = Arc::downgrade(&self.inner.cv);
            let notify: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                if let (Some(cursor), Some(cv)) = (weak_cursor.upgrade(), weak_cv.upgrade()) {
                    let _guard = cursor.lock();
                    cv.notify_all();
                }
            });
            if let Some(prefetcher) = first_seg
                .store()
                .open_range_prefetcher(store_prefetch_workers(), notify)
            {
                *runtime = PrefetchRuntime::AsyncStore(Arc::new(AsyncStorePrefetch {
                    prefetcher,
                    pending: Mutex::new((0, HashMap::new())),
                }));
                return;
            }
        }
        let num_workers = if is_store {
            store_prefetch_workers()
        } else {
            prefetch_workers()
        };
        let host = goose_ir::GlobalContext::current();
        let deadline = goose_vector::QueryDeadline::current();
        let mut handles = Vec::with_capacity(num_workers);
        for _ in 0..num_workers {
            let inner = Arc::clone(&self.inner);
            let host = host.clone();
            if let Ok(handle) = std::thread::Builder::new()
                .name("goose-shuffle-prefetch".into())
                .spawn(move || {
                    let _host = host.enter();
                    let _deadline = deadline.enter();
                    run_prefetch_worker(inner);
                })
            {
                handles.push(handle);
            }
        }
        *runtime = PrefetchRuntime::Threads(handles);
    }
}

impl ExchangeBatchStream for CommittedStream {
    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let inner = &self.inner;
        loop {
            if inner.cancelled.load(Ordering::Acquire) {
                return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
            }
            self.maybe_start_prefetch();
            let async_store = self.async_store_prefetch();
            let request = {
                let mut cur = inner.cursor.lock();
                loop {
                    if inner.cancelled.load(Ordering::Acquire) {
                        return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
                    }
                    if let Some(ref async_store) = async_store {
                        Self::drive_async_store_prefetch(inner, &mut cur, async_store);
                    }
                    if let Some((b, _queued)) = cur.ready.pop_front() {
                        cur.delivered += 1;
                        return Ok(Some(b));
                    }
                    if let Some(err) = cur.prefetch_error.clone()
                        && cur.encoded.is_empty()
                    {
                        return Err(exn::Exn::new(err));
                    }
                    // A driver must drain ready frames before starting another decode.
                    // Small query pools share one decode window across consumer drivers.
                    // When async store range fetches are already in flight and `encoded` is
                    // temporarily empty, wait for the in-flight async fetch to notify `cv`
                    // rather than issuing an extra synchronous demand read.
                    let windows =
                        crate::distributed::shuffle::decode_windows(inner.pool.limit_bytes());
                    let wait_for_async_store = async_store.is_some()
                        && cur.encoded.is_empty()
                        && cur.prefetch_in_flight > 0;
                    if cur.in_flight < windows && !wait_for_async_store {
                        match inner
                            .source
                            .claim(&mut cur, &inner.pool, inner.job, inner.route.1)
                        {
                            Ok(Some(uri)) => {
                                cur.in_flight += 1;
                                if matches!(uri, ReadRequest::Buffered(..)) {
                                    inner.cv.notify_all();
                                }
                                break uri;
                            }
                            Ok(None) => {}
                            Err(err) => {
                                cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                                inner.cv.notify_all();
                                return Err(err);
                            }
                        }
                    }
                    if cur.in_flight > 0 || cur.prefetch_in_flight > 0 {
                        let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                        inner
                            .cv
                            .wait_for(&mut cur, std::time::Duration::from_millis(5));
                        continue;
                    }
                    if let Some(err) = cur.prefetch_error.clone() {
                        return Err(exn::Exn::new(err));
                    }
                    return Ok(None);
                }
            };
            let decode_guard = DecodeGuard(inner);
            match execute_claimed_request(inner, request) {
                Ok(Some(first)) => {
                    drop(decode_guard);
                    return Ok(Some(first));
                }
                Ok(None) => {}
                Err(err) => {
                    // Latch fatal consumer read/decode failure so sibling drivers sharing this
                    // committed stream cannot observe a silent Ok(None) EOF.
                    let mut cur = inner.cursor.lock();
                    cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                    inner.cv.notify_all();
                    drop(cur);
                    drop(decode_guard);
                    return Err(err);
                }
            }
        }
    }
}

fn execute_claimed_request(
    inner: &CommittedInner,
    request: ReadRequest,
) -> exn::Result<Option<RowVector>, ExecError> {
    let fragment = match &request {
        ReadRequest::Buffered(fragment, _)
        | ReadRequest::LocalBatch(fragment, _)
        | ReadRequest::RemoteBatch(fragment, _) => *fragment,
        ReadRequest::Single(run, _) | ReadRequest::Packed(run, ..) => run.fragment,
    };
    let peer = inner.peers.get(&fragment);
    let chunk = match request {
        ReadRequest::Buffered(_, chunk) => chunk,
        ReadRequest::LocalBatch(fragment, keys) => {
            let ChunkSource::Worker { retained, .. } = &inner.source else {
                unreachable!()
            };
            let mut items = retained
                .read_batch(inner.job, &keys)
                .map_err(ExecError::from)?
                .into_iter();
            let first = items.next().flatten().ok_or_else(|| {
                ExecError::new(
                    goose_ir::ErrorCode::Transport,
                    "Committed local producer output is unavailable",
                )
            })?;
            let mut cur = inner.cursor.lock();
            for item in items {
                let chunk = item.ok_or_else(|| {
                    ExecError::new(
                        goose_ir::ErrorCode::Transport,
                        "Committed local producer output is unavailable",
                    )
                })?;
                cur.push_encoded(fragment, chunk);
            }
            first
        }
        ReadRequest::RemoteBatch(fragment, keys) => {
            let mut items = inner
                .source
                .read_remote_batch(
                    inner.job,
                    Some((inner.route.0, fragment, inner.route.1)),
                    peer,
                    fragment,
                    &keys,
                )?
                .into_iter();
            let first = items.next().ok_or_else(|| {
                ExecError::new(
                    goose_ir::ErrorCode::Transport,
                    "Committed remote producer output is unavailable",
                )
            })?;
            let mut cur = inner.cursor.lock();
            for chunk in items {
                cur.push_encoded(fragment, chunk);
            }
            first
        }
        ReadRequest::Single(run, seq) => {
            if let ChunkSource::Worker { retained, .. } = &inner.source
                && let Some(batch) = retained.local_batch(inner.job, (run.attempt, run.bucket, seq))
            {
                inner.cursor.lock().delivered += 1;
                return Ok(Some(batch));
            }
            inner.source.read(
                inner.job,
                Some((inner.route.0, fragment, inner.route.1)),
                peer,
                run,
                seq,
                &inner.pool,
            )?
        }
        ReadRequest::Packed(run, ranges, charge) => {
            let ChunkSource::Store { segments, .. } = &inner.source else {
                unreachable!()
            };
            let start = peer.map(|_| fastant::Instant::now());
            let chunks = {
                let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                segments[&(run.attempt, run.fragment)].read_charged(&ranges, charge)
            };
            if let (Some(peer), Some(start)) = (peer, start) {
                shuffle::record(
                    peer,
                    &[(M::ObjectReadWaitNs, start.elapsed().as_nanos() as u64)],
                );
            }
            let mut chunks = chunks?.into_iter();
            let first = chunks.next().expect("nonempty extent window");
            let mut cur = inner.cursor.lock();
            for chunk in chunks {
                cur.push_encoded(fragment, chunk);
            }
            first
        }
    };
    // No cursor lock is held here, so a refused reservation can spill stateful
    // operators of this job through the stage pool's arbiter instead of failing.
    let check_cancelled = || {
        if inner.cancelled.load(Ordering::Acquire)
            || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        {
            exn::bail!(ExecError::cancelled(
                "Worker job cancelled while reserving shuffle decode memory"
            ));
        }
        Ok(())
    };
    let arbiter = &inner.pool.spill_arbiter;
    let mut charge = MemoryReservation::new(Some(inner.pool.clone()), "ShuffleDecode");
    let decode_bytes = goose_vector::row_vector_chunk_decode_reservation(&chunk)
        .map_err(ExecError::from_vector)?;
    arbiter.retry(|| charge.try_grow(decode_bytes), check_cancelled)?;
    let clock = peer.and_then(|_| shuffle::cpu_now());
    let (mut decoded, decode_stats) =
        decode_row_vector_chunk_with_stats(&chunk).map_err(ExecError::from_vector)?;
    if let Some(peer) = peer {
        let mut counters = vec![shuffle::cpu_delta(M::DecodeCpuNs, clock)];
        if let Some(ns) = decode_stats.column_decode_cpu_ns {
            counters.push((M::ColumnDecodeCpuNs, ns));
        }
        shuffle::record(peer, &counters);
    }
    drop(chunk);
    decoded.retain(|b| b.num_rows > 0);
    let mut iter = decoded.into_iter();
    if let Some(first) = iter.next() {
        if iter.len() > 0 {
            let mut pending = Vec::with_capacity(iter.len());
            for batch in iter {
                let mut retained = MemoryReservation::new(Some(inner.pool.clone()), "ShuffleReady");
                // The transfer grows the pool when the batch outsizes the remaining workspace.
                let bytes = batch.approx_memory_bytes();
                arbiter.retry(|| retained.take_charge(&mut charge, bytes), check_cancelled)?;
                pending.push((batch, retained));
            }
            let mut cur = inner.cursor.lock();
            cur.ready.extend(pending);
            cur.delivered += 1;
        } else {
            inner.cursor.lock().delivered += 1;
        }
        // Release workspace before waking the next decoder on this cursor.
        drop(charge);
        return Ok(Some(first));
    }
    Ok(None)
}

pub(super) struct TtffExchangeStream {
    inner: Arc<dyn crate::engine::ExchangeBatchStream>,
    stage_ttff_ns: Arc<AtomicU64>,
    first_poll: std::sync::OnceLock<fastant::Instant>,
    recorded: AtomicBool,
}

impl TtffExchangeStream {
    pub(super) fn wrap(
        inner: Arc<dyn crate::engine::ExchangeBatchStream>,
        stage_ttff_ns: Option<&Arc<AtomicU64>>,
    ) -> Arc<dyn crate::engine::ExchangeBatchStream> {
        let Some(slot) = stage_ttff_ns else {
            return inner;
        };
        Arc::new(Self {
            inner,
            stage_ttff_ns: Arc::clone(slot),
            first_poll: std::sync::OnceLock::new(),
            recorded: AtomicBool::new(false),
        })
    }

    #[inline]
    fn finish_ttff(&self, start: &fastant::Instant) {
        if self
            .recorded
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            let elapsed = start.elapsed().as_nanos().min(u128::from(u64::MAX - 1)) as u64;
            self.stage_ttff_ns
                .fetch_max(elapsed.saturating_add(1), Ordering::Relaxed);
        }
    }
}

impl crate::engine::ExchangeBatchStream for TtffExchangeStream {
    fn input_signal(&self) -> Option<&Arc<crate::pool::DriverSignal>> {
        self.inner.input_signal()
    }

    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let start = (!self.recorded.load(Ordering::Acquire))
            .then(|| self.first_poll.get_or_init(fastant::Instant::now));
        let res = self.inner.next_batch();
        if let (Some(start), Ok(_)) = (start, &res) {
            self.finish_ttff(start);
        }
        res
    }

    fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
        let start = (!self.recorded.load(Ordering::Acquire))
            .then(|| self.first_poll.get_or_init(fastant::Instant::now));
        let res = self.inner.poll_batch();
        if let (Some(start), Ok(std::task::Poll::Ready(_))) = (start, &res) {
            self.finish_ttff(start);
        }
        res
    }

    fn take_spill_stats(&self) -> (u64, u64) {
        self.inner.take_spill_stats()
    }
}
