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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::Partitioning;
use goose_vector::ChunkEncodeOptions;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use parking_lot::Mutex;
use parking_lot::RwLock;
use parking_lot::RwLockWriteGuard;

use super::DistributedError;
use super::protocol::BucketStat;
use super::protocol::KeyRange;
use super::protocol::OutgoingExchange;
use super::transport::push_chunk_vectored;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};

mod outbox;
mod writer;
use outbox::Outbox;
use writer::check_shuffle;
use writer::wait_for_shuffle_credit;

const COMMITTED_CHUNK_TARGET_BYTES: usize = 512 * 1024;
/// A membership above 128 KiB is one Bloom shared by every driver of a producer.
/// Smaller ones stay per-driver exact rings that can still prune range gaps.
pub(crate) const DIRECT_BLOOM_MIN_WORDS: usize = 16_384;
/// A shared Bloom whose producer observed at most this many key values (apart
/// from consecutive repeats) is rebuilt as an exact ring when their span fits,
/// so a build that turns out tiny stays exact.
pub(crate) const EXACT_REPLAY_KEYS: usize = 1_024;
// Wire input, inflated frames and mounted rows coexist during decoding.
const DECODE_WINDOW_BYTES: usize = 5 * COMMITTED_CHUNK_TARGET_BYTES;

pub(super) fn decode_headroom(limit: usize, drivers: usize) -> usize {
    (limit / 4).min(DECODE_WINDOW_BYTES.saturating_mul(drivers.max(1)))
}

pub(super) fn encode_headroom(limit: usize, drivers: usize) -> usize {
    (limit / 6).min(COMMITTED_CHUNK_TARGET_BYTES.saturating_mul(drivers.max(1).saturating_mul(2)))
}

pub(super) fn decode_windows(limit: usize) -> usize {
    (limit / 4 / DECODE_WINDOW_BYTES).max(1)
}

struct Chunk {
    encoder: RowVectorChunkEncoder,
    rows: usize,
    options: ChunkEncodeOptions,
}

impl Default for Chunk {
    fn default() -> Self {
        Self::new(ChunkEncodeOptions::default())
    }
}

impl Chunk {
    fn new(options: ChunkEncodeOptions) -> Self {
        Self {
            encoder: RowVectorChunkEncoder::with_options(options),
            rows: 0,
            options,
        }
    }

    fn reset(&mut self) {
        self.encoder = RowVectorChunkEncoder::with_options(self.options);
        self.rows = 0;
    }
}

#[derive(Clone)]
pub(super) struct Frame {
    pub(super) bucket: u16,
    sequence: u64,
    pub(super) bytes: Arc<Vec<u8>>,
    _charge: Arc<MemoryReservation>,
}

#[cfg(test)]
impl Frame {
    pub(in crate::distributed) fn for_test(
        bucket: u16,
        bytes: Vec<u8>,
        pool: &Arc<MemoryPool>,
    ) -> Self {
        let mut charge = MemoryReservation::new(Some(pool.clone()), "Test shuffle frame");
        charge.try_grow(bytes.capacity()).unwrap();
        Self {
            bucket,
            sequence: 0,
            bytes: Arc::new(bytes),
            _charge: Arc::new(charge),
        }
    }
}

pub(crate) struct StreamingShuffle<'a> {
    encoding: Vec<shuffle::PeerCounters>,
    codec_workspace: Option<RwLock<()>>,
    retain_local: Option<&'a RetainLocal<'a>>,
    inline_retained: Option<&'a RetainFrame<'a>>,
    peer_compress: Option<&'a PeerCompress<'a>>,
    chunk_seq: &'a [AtomicU64],
    key_ranges: Mutex<Vec<(u32, KeyRange)>>,
    membership_words: Vec<usize>,
    /// One Bloom per large filter key, written concurrently by every driver.
    shared_blooms: Vec<&'a [AtomicU64]>,
    /// Keys observed for each shared Bloom until they exceed `EXACT_REPLAY_KEYS`.
    observed_keys: Mutex<Vec<Option<Vec<i64>>>>,
    exchange: &'a OutgoingExchange,
    producer_worker_id: usize,
    num_buckets: usize,
    decode_budget: Option<usize>,
    chunk_max_rows: usize,
    chunk_max_bytes: usize,
    has_shuffle_store: bool,
    scatter_pool: Arc<MemoryPool>,
    mux: &'a [Option<super::transport::mux_client::MuxStream>],
    outbox: &'a Outbox,
    pool: &'a Arc<MemoryPool>,
    remote: Vec<usize>,
    round_robin: AtomicUsize,
    bucket_digest: Vec<AtomicU64>,
    bucket_rows: Vec<AtomicU64>,
    bucket_bytes: Vec<AtomicU64>,
    cancelled: &'a AtomicBool,
    failed: &'a AtomicBool,
    error: &'a Mutex<Option<DistributedError>>,
    deposit: &'a (dyn Fn(u16, RowVector) -> Result<(), DistributedError> + Sync),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScatterColSharing {
    None,
    SharedDict,
    SharedConst,
}

pub(crate) struct DriverShuffleWriter<'a> {
    pending: Vec<RowVector>,
    pending_rows: usize,
    scatter_charge: MemoryReservation,
    scatter_slabs: SharedSlabs,
    scatter_private: usize,
    scatter_col_decoded: Vec<usize>,
    scatter_col_sharing: Vec<ScatterColSharing>,
    key_ranges: Vec<KeyRange>,
    observed_keys: Vec<Option<Vec<i64>>>,
    _key_charge: MemoryReservation,
    shuffle: &'a StreamingShuffle<'a>,
    chunks: Vec<Chunk>,
    hash_scratch: Option<Box<[u64; 2048]>>,
    charge: MemoryReservation,
}

type RetainLocal<'a> =
    dyn Fn(u16, &AtomicU64, &RowVector) -> Result<bool, DistributedError> + Sync + 'a;

type RetainFrame<'a> = dyn Fn(u16, u64, Arc<Vec<u8>>) -> Result<(), DistributedError> + Sync + 'a;

type PeerCompress<'a> = dyn Fn(&str) -> bool + Sync + 'a;

pub(super) struct ShuffleTransport<'a> {
    pub(super) profile: Option<&'a shuffle::ShuffleRecorder>,
    pub(super) memory_only: bool,
    pub(super) mux_producers: Option<u16>,
    pub(super) retain_local: Option<&'a RetainLocal<'a>>,
    pub(super) stage_limit: usize,
    pub(super) pool: &'a Arc<MemoryPool>,
    pub(super) retain: Option<&'a RetainFrame<'a>>,
    pub(super) peer_compress: Option<&'a PeerCompress<'a>>,
    pub(super) producer_worker_id: usize,
    pub(super) shuffle_store: Option<&'a Arc<dyn goose_vector::ShuffleStore>>,
}

impl ShuffleTransport<'_> {
    fn send(
        &self,
        exchange: &OutgoingExchange,
        job: u64,
        target: usize,
        frame: Frame,
        segment: Option<&Mutex<super::packed::Publisher<'_>>>,
    ) -> Result<Option<(Frame, Duration)>, DistributedError> {
        let exchange_id = exchange.exchange_id;
        let bucket = frame.bucket;
        Ok(if let Some(segment) = segment {
            segment
                .lock()
                .append(bucket, frame.sequence, Arc::unwrap_or_clone(frame.bytes))?;
            None
        } else if let (Some(_), Some(retain)) = (exchange.attempt, self.retain) {
            retain(bucket, frame.sequence, frame.bytes)?;
            None
        } else {
            let addr = &exchange.target_addrs[target];
            let outcome = push_chunk_vectored(addr, job, exchange_id, bucket, &frame.bytes)
                .map_err(|e| (*e).clone())?;
            outcome.retry_delay().map(|delay| (frame, delay))
        })
    }
}

#[cfg(test)]
pub(super) fn with_streaming_shuffle<T>(
    exchange: &OutgoingExchange,
    job: u64,
    cancelled: &AtomicBool,
    deposit: impl Fn(u16, RowVector) -> Result<(), DistributedError> + Sync,
    produce: impl FnOnce(&StreamingShuffle<'_>) -> exn::Result<T, ExecError>,
) -> Result<(T, Vec<BucketStat>), DistributedError> {
    with_streaming_shuffle_with_transport(
        exchange,
        job,
        cancelled,
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &MemoryPool::unbounded(),
            retain_local: None,
            retain: None,
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        deposit,
        produce,
    )
    .map(|(value, stats, _)| (value, stats))
}

pub(super) fn with_streaming_shuffle_with_transport<T>(
    exchange: &OutgoingExchange,
    job: u64,
    cancelled: &AtomicBool,
    transport: ShuffleTransport<'_>,
    deposit: impl Fn(u16, RowVector) -> Result<(), DistributedError> + Sync,
    produce: impl FnOnce(&StreamingShuffle<'_>) -> exn::Result<T, ExecError>,
) -> Result<(T, Vec<BucketStat>, Option<super::packed::SealedSegment>), DistributedError> {
    let stage_limit = transport.stage_limit;
    let producer_worker_id = transport.producer_worker_id;
    let n = exchange.target_addrs.len();
    if n == 0 {
        return Err(DistributedError::internal("Shuffle needs a destination"));
    }
    let num_buckets = if matches!(exchange.partitioning, Partitioning::Broadcast) {
        1usize
    } else {
        usize::from(exchange.num_buckets.max(1))
    };
    if !matches!(exchange.partitioning, Partitioning::Broadcast)
        && exchange.bucket_owners.len() != num_buckets
    {
        return Err(DistributedError::internal(
            "OutgoingExchange bucket_owners length does not match num_buckets",
        ));
    }

    let segment = if let Some(store) = transport.shuffle_store {
        let attempt = exchange
            .attempt
            .ok_or_else(|| DistributedError::internal("Missing object shuffle attempt"))?;
        // Every target reads the single broadcast bucket, so one owner groups it.
        let bucket_owners: &[u16] = if matches!(exchange.partitioning, Partitioning::Broadcast) {
            &[0]
        } else {
            &exchange.bucket_owners
        };
        Some(Mutex::new(super::packed::Publisher::open_with_owners(
            store,
            job,
            attempt,
            producer_worker_id,
            bucket_owners,
            transport.pool,
        )?))
    } else {
        None
    };
    let has_shuffle_store = transport.shuffle_store.is_some() || exchange.attempt.is_some();
    let remote: Vec<_> = if has_shuffle_store {
        (0..num_buckets).collect()
    } else {
        (0..n)
            .filter(|i| Some(*i) != exchange.local_target_idx)
            .collect()
    };
    let mut mux = Vec::new();
    if let Some(producers) = transport.mux_producers.filter(|_| !has_shuffle_store) {
        let signal = Arc::default();
        let stream = super::protocol::ShuffleStreamId {
            job,
            exchange: exchange.exchange_id,
            producer: u16::try_from(producer_worker_id)
                .map_err(|_| DistributedError::internal("Shuffle producer ID overflow"))?,
        };
        for (idx, addr) in exchange.target_addrs.iter().enumerate() {
            let endpoint = (Some(idx) != exchange.local_target_idx)
                .then(|| {
                    super::transport::mux_client::MuxStream::open_profiled(
                        addr,
                        stream,
                        producers,
                        idx as u32,
                        transport.profile.map(|profile| {
                            profile.peer(shuffle::ShuffleEdge {
                                exchange: exchange.exchange_id,
                                sender: Some(producer_worker_id as u32),
                                receiver: Some(idx as u32),
                            })
                        }),
                        (transport.pool.limit_bytes() / n.max(1) / 8).clamp(64 << 10, 4 << 20),
                        Arc::clone(&signal),
                    )
                })
                .transpose()?;
            mux.push(endpoint);
        }
    }
    // Memory publication is a bounded map insert. Only storage-backed writes
    // need a sender to perform blocking I/O independently of the compute driver.
    let inline_retained = transport.retain.filter(|_| {
        transport.memory_only && exchange.attempt.is_some() && transport.shuffle_store.is_none()
    });
    let count = if mux.is_empty() && inline_retained.is_none() {
        remote.len().clamp(usize::from(has_shuffle_store), 8)
    } else {
        0
    };
    let failed = AtomicBool::new(false);
    let error: Mutex<Option<DistributedError>> = Mutex::new(None);
    let chunk_seq: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();
    let (chunk_max_rows, mut chunk_max_bytes) = if has_shuffle_store {
        (16_384, COMMITTED_CHUNK_TARGET_BYTES)
    } else if exchange.stream_overlap {
        (4_096, 64 * 1024)
    } else if num_buckets > 8 {
        (16_384, 256 * 1024)
    } else {
        (16_384, 512 * 1024)
    };
    if transport.pool.is_bounded() {
        chunk_max_bytes = chunk_max_bytes
            .min((transport.pool.limit_bytes() / num_buckets.max(1) / 2).max(4 * 1024));
    }
    let bucket_rows: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();
    let bucket_bytes: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();

    let outbox = Outbox::new(
        if has_shuffle_store { num_buckets } else { n },
        num_buckets,
        transport.pool.limit_bytes(),
    );
    // Charged once per key: the merged ring, or the Bloom all drivers share. A
    // declined key still reports its range and residue mask without words.
    let mut summary_charge =
        MemoryReservation::new(Some(transport.pool.clone()), "Shuffle key summary");
    let granted: Vec<usize> = exchange
        .filter_keys
        .iter()
        .map(|&(_, words)| {
            let w = words as usize;
            if w > 0 && summary_charge.try_grow(w * 8).is_ok() {
                w
            } else {
                0
            }
        })
        .collect();
    let mut shared_words: Vec<Vec<u64>> = granted
        .iter()
        .map(|&w| {
            if w > DIRECT_BLOOM_MIN_WORDS {
                vec![0; w]
            } else {
                Vec::new()
            }
        })
        .collect();
    let membership_words: Vec<usize> = granted
        .iter()
        .map(|&w| if w > DIRECT_BLOOM_MIN_WORDS { 0 } else { w })
        .collect();
    let observed_keys: Vec<Option<Vec<i64>>> = shared_words
        .iter()
        .map(|words| {
            (!words.is_empty() && summary_charge.try_grow(EXACT_REPLAY_KEYS * 8).is_ok())
                .then(Vec::new)
        })
        .collect();
    let initial_ranges: Vec<(u32, KeyRange)> = exchange
        .filter_keys
        .iter()
        .map(|&(slot, _)| (slot, KeyRange::default()))
        .collect();
    let mut _finish_wait = None;
    let result = std::thread::scope(|scope| {
        let failed = &failed;
        let error = &error;
        let shuffle = StreamingShuffle {
            encoding: transport
                .profile
                .map(|profile| {
                    (0..num_buckets)
                        .map(|bucket| {
                            profile.peer(shuffle::ShuffleEdge {
                                exchange: exchange.exchange_id,
                                sender: Some(producer_worker_id as u32),
                                receiver: exchange.profile_receiver(bucket),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default(),
            codec_workspace: transport.pool.is_bounded().then(RwLock::default),
            retain_local: transport.retain_local,
            inline_retained,
            peer_compress: transport.peer_compress,
            chunk_seq: &chunk_seq,
            key_ranges: Mutex::new(initial_ranges),
            membership_words,
            shared_blooms: shared_words
                .iter_mut()
                .map(|words| AtomicU64::from_mut_slice(words) as &[AtomicU64])
                .collect(),
            observed_keys: Mutex::new(observed_keys),
            exchange,
            producer_worker_id,
            num_buckets,
            decode_budget: (stage_limit / 4 <= DECODE_WINDOW_BYTES).then_some(stage_limit / 4),
            chunk_max_rows,
            chunk_max_bytes,
            has_shuffle_store,
            // All drivers share the staging allowance, leaving room for encoders and inboxes.
            scatter_pool: transport.pool.child(transport.pool.available_bytes() / 8),
            remote,
            mux: &mux,
            outbox: &outbox,
            pool: transport.pool,
            cancelled,
            failed,
            error,
            round_robin: 0.into(),
            bucket_digest: (0..num_buckets).map(|_| AtomicU64::new(0)).collect(),
            bucket_rows,
            bucket_bytes,
            deposit: &deposit,
        };
        for _ in 0..count {
            super::transport::spawn_rpc(scope, || {
                let run = || -> Result<(), DistributedError> {
                    while let Some((target, frame)) =
                        outbox.next(|| check_shuffle(cancelled, failed))?
                    {
                        let retry =
                            transport.send(exchange, job, target, frame, segment.as_ref())?;
                        outbox.complete(target, retry);
                    }
                    Ok(())
                };
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => record_shuffle_error(error, failed, &outbox, err),
                    Err(panic) => {
                        record_shuffle_error(
                            error,
                            failed,
                            &outbox,
                            DistributedError::internal("Shuffle sender panicked"),
                        );
                        std::panic::resume_unwind(panic);
                    }
                }
            });
        }
        let r = produce(&shuffle);
        _finish_wait = Some(goose_ir::task_path::wait(
            goose_ir::task_path::Wait::ExchangeFinish,
        ));
        if let Err(e) = &r {
            record_shuffle_error(error, failed, &outbox, DistributedError::from_exec_value(e));
        }
        let mut stats: Vec<BucketStat> = (0..num_buckets)
            .filter_map(|b| {
                let rows = shuffle.bucket_rows[b].load(Ordering::Relaxed);
                let bytes = shuffle.bucket_bytes[b].load(Ordering::Relaxed);
                (rows > 0 || bytes > 0).then_some(BucketStat {
                    bucket_id: b as u16,
                    output: None,
                    key_ranges: Vec::new(),
                    digest: shuffle.bucket_digest[b].load(Ordering::Relaxed),
                    rows,
                    bytes,
                })
            })
            .collect();
        if let Some(stat) = stats
            .first_mut()
            .filter(|_| !exchange.filter_keys.is_empty())
        {
            stat.key_ranges = std::mem::take(&mut *shuffle.key_ranges.lock());
        }
        let observed = std::mem::take(&mut *shuffle.observed_keys.lock());
        r.map(|val| (val, stats, observed))
    });
    if let Some(e) = error.into_inner() {
        return Err(e);
    }
    if cancelled.load(Ordering::Acquire) {
        return Err(DistributedError::cancelled("Worker job cancelled"));
    }
    let (value, mut stats, observed) = result.map_err(|e| DistributedError::from_exec_value(&e))?;
    if let Some(stat) = stats.iter_mut().find(|stat| !stat.key_ranges.is_empty()) {
        for (((_, range), words), keys) in
            stat.key_ranges.iter_mut().zip(shared_words).zip(observed)
        {
            if !words.is_empty() && range.mask != 0 {
                *range = KeyRange::from_shared(range.min, range.max, range.mask, words, keys);
            }
        }
    }
    let sealed = segment
        .map(|segment| segment.into_inner().finish())
        .transpose()?;
    for stream in mux.iter().flatten() {
        stream.finish()?;
    }
    for stream in mux.iter().flatten() {
        stream.wait_finished(cancelled)?;
    }
    if let Some(attempt) = exchange.attempt {
        for stat in &mut stats {
            stat.output = Some(super::protocol::ChunkRun {
                attempt,
                fragment: producer_worker_id as u32,
                bucket: stat.bucket_id,
                count: chunk_seq[usize::from(stat.bucket_id)].load(Ordering::Relaxed),
            });
        }
    }
    Ok((value, stats, sealed))
}

fn record_shuffle_error(
    slot: &Mutex<Option<DistributedError>>,
    failed: &AtomicBool,
    outbox: &Outbox,
    err: DistributedError,
) {
    slot.lock().get_or_insert(err);
    if !failed.swap(true, Ordering::AcqRel) {
        // A failed sender will never return its credit. Wake producers and idle senders.
        outbox.close();
    }
}

impl StreamingShuffle<'_> {
    pub(crate) fn needs_reproducible_output(&self) -> bool {
        self.exchange.attempt.is_some() && self.exchange.object_store.is_none()
    }

    /// Committed hash buckets replay by row multiset. Keep order-dependent
    /// partitioners and live exchanges on their existing single writer.
    pub(crate) fn concurrent_writers(&self) -> bool {
        self.needs_reproducible_output()
            && !self.exchange.stream_overlap
            && matches!(self.exchange.partitioning, Partitioning::Hash(..))
    }

    pub(crate) fn writer_capacity(&self) -> usize {
        // Allow a chunk per bucket plus staging and encoding space. Actual
        // allocations are still subject to the shared pool's reservations.
        let keys = self.membership_words.iter().fold(0usize, |n, &words| {
            n.saturating_add(words.saturating_mul(8))
        });
        let bytes = self
            .chunk_max_bytes
            .saturating_mul(self.num_buckets.saturating_add(2))
            .saturating_add(keys)
            .saturating_add(
                self.shared_blooms
                    .iter()
                    .filter(|b| !b.is_empty())
                    .count()
                    .saturating_mul(EXACT_REPLAY_KEYS * 8),
            );
        self.pool.available_bytes() / bytes.max(1)
    }

    pub(super) fn chunk_encode_options(&self, bucket: usize) -> ChunkEncodeOptions {
        let (allowed_encodings, forced_encoding) = self
            .exchange
            .shuffle_column_encoding
            .chunk_options(self.should_compress_bucket(bucket));
        ChunkEncodeOptions {
            allowed_encodings,
            forced_encoding,
            block_compress: false,
            skip_chunk_lz4_when_covered: !allowed_encodings.is_empty(),
        }
    }

    fn should_compress_bucket(&self, bucket: usize) -> bool {
        match self.exchange.wire_compression {
            crate::ShuffleWireCompression::Always => true,
            crate::ShuffleWireCompression::Never => false,
            crate::ShuffleWireCompression::Auto => {
                let Some(peer_compress) = self.peer_compress else {
                    return false;
                };
                if matches!(self.exchange.partitioning, Partitioning::Broadcast) {
                    self.exchange
                        .target_addrs
                        .iter()
                        .enumerate()
                        .any(|(idx, addr)| {
                            Some(idx) != self.exchange.local_target_idx && peer_compress(addr)
                        })
                } else {
                    let owner = self.exchange.bucket_owners[bucket] as usize;
                    Some(owner) != self.exchange.local_target_idx
                        && self
                            .exchange
                            .target_addrs
                            .get(owner)
                            .is_some_and(|addr| peer_compress(addr))
                }
            }
        }
    }

    pub(crate) fn writer(&self) -> DriverShuffleWriter<'_> {
        let mut key_charge =
            MemoryReservation::new(Some(self.pool.clone()), "Shuffle key membership");
        let key_ranges: Vec<KeyRange> = self
            .membership_words
            .iter()
            .map(|&words| {
                let mut range = KeyRange::default();
                if words > 0 && key_charge.try_grow(words * 8).is_ok() {
                    range.words = vec![0; words];
                }
                range
            })
            .collect();
        let observed_keys = self
            .shared_blooms
            .iter()
            .map(|words| {
                (!words.is_empty() && key_charge.try_grow(EXACT_REPLAY_KEYS * 8).is_ok())
                    .then(Vec::new)
            })
            .collect();
        DriverShuffleWriter {
            pending: Vec::new(),
            pending_rows: 0,
            scatter_charge: MemoryReservation::new(
                Some(self.scatter_pool.clone()),
                "Shuffle scatter",
            ),
            scatter_slabs: SharedSlabs::default(),
            scatter_private: 0,
            scatter_col_decoded: Vec::new(),
            scatter_col_sharing: Vec::new(),
            key_ranges,
            observed_keys,
            _key_charge: key_charge,
            shuffle: self,
            hash_scratch: None,
            chunks: (0..self.num_buckets)
                .map(|bucket| Chunk::new(self.chunk_encode_options(bucket)))
                .collect(),
            charge: MemoryReservation::new(Some(self.pool.clone()), "Shuffle writer"),
        }
    }

    fn credit_signal(&self, target: usize) -> &Arc<crate::pool::DriverSignal> {
        self.mux
            .get(target)
            .and_then(Option::as_ref)
            .map_or(&self.outbox.credit, |stream| stream.credit_signal())
    }

    fn offer(&self, target: usize, frame: &Frame) -> Result<bool, DistributedError> {
        if let Some(Some(stream)) = self.mux.get(target) {
            stream.offer(frame)
        } else {
            Ok(self.outbox.offer(target, frame.clone()).is_ok())
        }
    }

    fn send_frame(&self, target: usize, frame: Frame) -> Result<(), DistributedError> {
        loop {
            let signal = self.credit_signal(target);
            let observed = signal.generation();
            check_shuffle(self.cancelled, self.failed)?;
            if self.offer(target, &frame)? {
                return Ok(());
            }
            wait_for_shuffle_credit(Some(crate::pool::DriverTicket::new(signal, observed)))?;
        }
    }
}

impl Drop for StreamingShuffle<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.failed.store(true, Ordering::Release);
        }
        self.outbox.close();
    }
}

#[cfg(test)]
mod outbox_tests;
#[cfg(test)]
mod tests;
