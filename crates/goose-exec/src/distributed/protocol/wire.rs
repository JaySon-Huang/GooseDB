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

use std::ops::Deref;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::ErrorContext;
use goose_ir::ErrorFrame;
use goose_ir::ErrorReport;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::error::MAX_ERROR_CAUSE_FRAMES;

use super::buf::BufReader;
use super::buf::BufWriter;
use super::plan_codec::decode_partitioning;
use super::plan_codec::decode_physical_plan;
use super::plan_codec::decode_profile_node;
use super::plan_codec::decode_schema;
use super::plan_codec::encode_partitioning;
use super::plan_codec::encode_physical_plan;
use super::plan_codec::encode_profile_node;
use super::plan_codec::encode_schema;
use crate::MemoryPool;
use crate::config::StageSplitPolicy;
use crate::distributed::DistributedError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;
use crate::pool::DriverUsage;

/// Shared committed frame whose backing owner may hold a memory reservation.
/// An incoming encoded RPC frame can expose its body without copying it.
#[derive(Clone)]
pub struct ChunkPayload {
    pub(in crate::distributed) send_profile: Option<crate::metrics::shuffle::PeerCounters>,
    owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
    offset: usize,
    len: usize,
}

impl ChunkPayload {
    pub(in crate::distributed) fn from_owner(
        owner: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> Self {
        let len = owner.as_ref().len();
        Self {
            owner: Arc::new(owner),
            send_profile: None,
            offset: 0,
            len,
        }
    }

    fn from_arc_slice(
        owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
        offset: usize,
        len: usize,
    ) -> Self {
        Self {
            owner,
            send_profile: None,
            offset,
            len,
        }
    }
}

impl From<Vec<u8>> for ChunkPayload {
    fn from(bytes: Vec<u8>) -> Self {
        Self::from_owner(bytes)
    }
}

impl Deref for ChunkPayload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.owner.as_ref().as_ref()[self.offset..self.offset + self.len]
    }
}

impl std::fmt::Debug for ChunkPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkPayload")
            .field("len", &self.len())
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct ObjectStoreShuffleSpec {
    pub shuffle_uri: String,
    pub credentials: Vec<goose_vector::WireGrantEntry>,
}

/// Per-bucket shuffle volume reported by a producer worker in `StageResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketStat {
    pub key_ranges: Vec<(u32, KeyRange)>,
    pub bucket_id: u16,
    pub rows: u64,
    pub bytes: u64,
    pub digest: u64,
    pub output: Option<ChunkRun>,
}

/// Mergeable statistics for an ordinary signed integer equality key. The fixed mask
/// is an exact set when the total range spans at most 64 values. The words hold an
/// exact ring while the observed range fits it, and a blocked Bloom once `is_bloom`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub min: i64,
    pub max: i64,
    pub mask: u64,
    pub(crate) is_bloom: bool,
    pub(crate) words: Vec<u64>,
}

impl Default for KeyRange {
    fn default() -> Self {
        Self {
            min: i64::MAX,
            max: i64::MIN,
            mask: 0,
            is_bloom: false,
            words: Vec::new(),
        }
    }
}

impl KeyRange {
    /// Maximum number of cross-stage filter columns summarized per exchange.
    pub(crate) const MAX_FILTER_KEYS: usize = 8;
    /// A producer and its consumers agree on one bounded power-of-two word count.
    /// 16M 64-bit words (128 MiB, 1G bits) keep a Bloom over ~268M distinct keys at
    /// 4 bits per key, below the saturation cutoff, and fit one 256 MiB frame.
    /// Smaller builds still size proportionally via `capacity()`.
    pub(crate) const MAX_WORDS: usize = 1 << 24;
    /// Power-of-two word count for `rows` distinct keys, at most `MAX_WORDS`.
    pub(crate) fn capacity(rows: Option<f64>) -> usize {
        rows.map_or(4096, |n| {
            let keys = (n.max(0.).ceil() as usize).min(Self::MAX_WORDS * 4);
            (goose_vector::BloomFilter::estimated_bytes(keys) / 8).min(Self::MAX_WORDS)
        })
    }

    fn wide(&self, min: i64, max: i64) -> bool {
        max.div_euclid(64).abs_diff(min.div_euclid(64)) >= self.words.len() as u64
    }

    fn hash_value(words: &mut [u64], value: i64) {
        goose_vector::BloomFilter::insert_block_hash(words, goose_ir::hash::hash_u64(value as u64));
    }

    /// Concurrent `hash_value` into a Bloom ring shared by a producer's drivers.
    pub(crate) fn insert_shared(words: &[std::sync::atomic::AtomicU64], value: i64) {
        goose_vector::BloomFilter::insert_block_hash_atomic(
            words,
            goose_ir::hash::hash_u64(value as u64),
        );
    }

    /// Summary of keys a producer inserted with `insert_shared`. When it also kept
    /// every observed key and their span fits the ring, they replay exactly.
    pub(crate) fn from_shared(
        min: i64,
        max: i64,
        mask: u64,
        mut words: Vec<u64>,
        observed: Option<Vec<i64>>,
    ) -> Self {
        if let Some(keys) = observed.filter(|_| Self::word_count(min, max) <= words.len() as u64) {
            words.fill(0);
            let mut exact = Self {
                words,
                ..Self::default()
            };
            // Every key lies in `min..=max`, so the ring never needs conversion.
            keys.into_iter().for_each(|key| exact.insert(key, None));
            debug_assert_eq!((exact.min, exact.max, exact.mask), (min, max, mask));
            return exact;
        }
        Self {
            min,
            max,
            mask,
            is_bloom: true,
            words,
        }
    }

    // Convert once, while the exact ring still uniquely identifies every key.
    fn promote(&mut self, pool: Option<&std::sync::Arc<MemoryPool>>) {
        if self.is_bloom || self.mask == 0 || self.words.is_empty() {
            return;
        }
        if self.wide(self.min, self.max) {
            // An exact ring is never wider than its capacity. Treat it as already hashed.
            self.is_bloom = true;
            return;
        }
        let capacity = self.words.len();
        let mut scratch = MemoryReservation::new(pool.cloned(), "Shuffle key conversion");
        if scratch.try_grow(capacity * 8).is_err() {
            self.words = Vec::new();
            return;
        }
        let old = std::mem::replace(&mut self.words, vec![0; capacity]);
        for word in self.min.div_euclid(64)..=self.max.div_euclid(64) {
            let mut bits = old[word as usize & (capacity - 1)];
            while bits != 0 {
                Self::hash_value(
                    &mut self.words,
                    word * 64 + i64::from(bits.trailing_zeros()),
                );
                bits &= bits - 1;
            }
        }
        self.is_bloom = true;
    }

    pub(crate) fn insert(&mut self, value: i64, pool: Option<&std::sync::Arc<MemoryPool>>) {
        if value < self.min || value > self.max {
            let (min, max) = (self.min.min(value), self.max.max(value));
            if self.wide(min, max) {
                self.promote(pool);
            }
            self.min = min;
            self.max = max;
        }
        self.mask |= 1 << (value as u64 & 63);
        let capacity = self.words.len();
        if capacity != 0 {
            if self.is_bloom || self.wide(self.min, self.max) {
                Self::hash_value(&mut self.words, value);
            } else {
                self.words[(value as u64 as usize / 64) & (capacity - 1)] |=
                    1 << (value as u64 & 63);
            }
        }
    }

    pub(super) fn word_count(min: i64, max: i64) -> u64 {
        max.div_euclid(64).abs_diff(min.div_euclid(64)) + 1
    }

    // An exact ring only uses the words between its extrema, including wraparound.
    // Bloom uses the full ring in its original order, independent of the observed minimum.
    fn wire_span(min: i64, max: i64, mask: u64, capacity: usize, is_bloom: bool) -> (usize, usize) {
        if capacity == 0 || mask == 0 {
            return (0, 0);
        }
        let span = Self::word_count(min, max);
        if is_bloom || span > capacity as u64 {
            (0, capacity)
        } else {
            (min.div_euclid(64) as usize & (capacity - 1), span as usize)
        }
    }

    pub(crate) fn merge(&mut self, mut other: Self, pool: Option<&std::sync::Arc<MemoryPool>>) {
        if other.mask == 0 {
            return;
        }
        if self.mask == 0 {
            *self = other;
            return;
        }
        let (min, max) = (self.min.min(other.min), self.max.max(other.max));
        if self.words.len() != other.words.len() {
            // A participant may decline the allocation. Never consume a partial set.
            self.words = Vec::new();
            other.words = Vec::new();
        }
        if !self.words.is_empty() && (self.is_bloom || other.is_bloom || self.wide(min, max)) {
            self.promote(pool);
            other.promote(pool);
        }
        self.min = min;
        self.max = max;
        self.mask |= other.mask;
        if !self.words.is_empty() && !other.words.is_empty() {
            for (a, b) in self.words.iter_mut().zip(other.words) {
                *a |= b;
            }
            self.is_bloom |= other.is_bloom;
        } else {
            self.words = Vec::new();
        }
    }

    pub(crate) fn into_scan_set(mut self, slot: usize) -> Option<goose_ir::ScanKeySet> {
        if self.words.is_empty() || self.max.abs_diff(self.min) < 64 {
            return None;
        }
        let base = self.min & !63;
        let capacity = self.words.len();
        let bloom = self.is_bloom || self.wide(self.min, self.max);
        // A Bloom ring is addressed by hash, so every word stays in place.
        let len = if bloom {
            capacity
        } else {
            Self::word_count(base, self.max).min(capacity as u64) as usize
        };
        if !bloom {
            self.words
                .rotate_left((base as u64 as usize / 64) & (capacity - 1));
            self.words.truncate(len);
            self.words.shrink_to_fit();
        }
        // A near-dense membership adds per-row work with little rejection.
        (if bloom {
            // The three probes share a block. Estimate false positives per
            // block before averaging, so a skewed fill cannot hide full blocks.
            let sum: u64 = self
                .words
                .iter()
                .map(|word| u64::from(word.count_ones()).pow(3))
                .sum();
            sum * 4 <= len as u64 * 64u64.pow(3) * 3
        } else {
            let distinct: u64 = self.words.iter().map(|w| u64::from(w.count_ones())).sum();
            distinct * 2 <= self.max.abs_diff(self.min).saturating_add(1)
        })
        .then(|| goose_ir::ScanKeySet {
            base,
            max: self.max,
            slot,
            is_bloom: bloom,
            words: std::sync::Arc::new(self.words),
        })
    }
}

/// Immutable contiguous chunks of one completed producer attempt in one virtual bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkRun {
    pub attempt: u64,
    pub fragment: u32,
    pub bucket: u16,
    pub count: u64,
}

/// Bucket IDs are strictly below num_buckets (u16). The final value names the
/// completion record written only after every data chunk has been acknowledged.
pub const COMPLETION_BUCKET: u16 = u16::MAX;

/// Sub-bucket chunk range `(bucket_id, chunk_offset, chunk_stride)` used by AQE skew-split to
/// partition a hot probe bucket's committed frames disjointly across `chunk_stride` workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkewChunkSlice {
    pub bucket_id: u16,
    pub chunk_offset: u16,
    pub chunk_stride: u16,
}

/// Assigned virtual buckets and optional skew slices for one incoming `ExchangeSource` on a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingExchangeSpec {
    pub exchange_id: u64,
    pub total_buckets: u16,
    pub is_broadcast: bool,
    pub assigned_buckets: Vec<u16>,
    pub skew_slices: Vec<SkewChunkSlice>,
    pub committed: Vec<ChunkRun>,
    pub producer_addrs: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct OutgoingExchange {
    /// Columns to summarize during shuffle: `(column_slot, membership_words)`.
    /// `membership_words == 0` tracks only `min`/`max`/presence for range bounds.
    pub filter_keys: Vec<(u32, u32)>,
    pub attempt: Option<u64>,
    pub local_target_idx: Option<usize>,
    pub exchange_id: u64,
    pub partitioning: Partitioning,
    pub target_addrs: Vec<String>,
    pub num_buckets: u16,
    pub bucket_owners: Vec<u16>,
    pub wire_compression: crate::ShuffleWireCompression,
    pub shuffle_column_encoding: crate::ShuffleColumnEncoding,
    pub stream_overlap: bool,
    pub object_store: Option<ObjectStoreShuffleSpec>,
}

impl OutgoingExchange {
    pub(in crate::distributed) fn profile_receiver(&self, bucket: usize) -> Option<u32> {
        if matches!(self.partitioning, Partitioning::Broadcast) {
            None
        } else {
            self.bucket_owners.get(bucket).copied().map(u32::from)
        }
    }
    pub fn for_targets(
        exchange_id: u64,
        partitioning: Partitioning,
        target_addrs: Vec<String>,
        hash_buckets: usize,
        object_store: Option<ObjectStoreShuffleSpec>,
        wire_compression: crate::ShuffleWireCompression,
    ) -> Self {
        let num_targets = target_addrs.len().max(1);
        let num_buckets = match &partitioning {
            Partitioning::Single | Partitioning::Broadcast => 1u16,
            Partitioning::RoundRobin(n) => (*n).min(num_targets).clamp(1, u16::MAX as usize) as u16,
            Partitioning::Hash(_, _) => hash_buckets.clamp(1, u16::MAX as usize) as u16,
        };
        let bucket_owners: Vec<u16> =
            if object_store.is_some() && usize::from(num_buckets) > num_targets {
                // Assign contiguous bucket blocks per consumer so producer flushes emit each
                // consumer's frames back-to-back inside the packed segment for range coalescing.
                let nb = usize::from(num_buckets).max(1);
                (0..num_buckets)
                    .map(|b| ((usize::from(b) * num_targets) / nb) as u16)
                    .collect()
            } else {
                (0..num_buckets)
                    .map(|b| (b as usize % num_targets) as u16)
                    .collect()
            };
        Self {
            filter_keys: Vec::new(),
            attempt: None,
            local_target_idx: None,
            exchange_id,
            partitioning,
            target_addrs,
            num_buckets,
            bucket_owners,
            wire_compression,
            shuffle_column_encoding: crate::ShuffleColumnEncoding::Off,
            stream_overlap: false,
            object_store,
        }
    }

    pub fn with_shuffle_column_encoding(mut self, policy: crate::ShuffleColumnEncoding) -> Self {
        self.shuffle_column_encoding = policy;
        self
    }
}

#[derive(Debug, Clone)]
pub struct ScanCreditEndpoint {
    pub addr: String,
    pub instance: u64,
}

#[derive(Debug, Clone)]
pub struct EncodedStageScan {
    pub table_name: String,
    pub schema: Schema,
    pub kind_tag: u8,
    pub payload: Vec<u8>,
    pub credentials: Vec<goose_vector::WireGrantEntry>,
}

/// A producer owns a single ordered window to each receiving worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ShuffleStreamId {
    pub job: u64,
    pub exchange: u64,
    pub producer: u16,
}

impl ShuffleStreamId {
    fn write(self, w: &mut BufWriter) {
        w.u64(self.job);
        w.u64(self.exchange);
        w.u16(self.producer);
    }

    fn read(r: &mut BufReader<'_>) -> exn::Result<Self, DistributedError> {
        Ok(Self {
            job: r.u64()?,
            exchange: r.u64()?,
            producer: r.u16()?,
        })
    }
}

/// Consumer-observed link measurement piggybacked on committed-chunk pulls so the producer
/// decides outbound compression from true `producer -> consumer` delivery throughput (immune
/// to kernel `SO_SNDBUF` buffering) rather than reverse-direction pulls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerLinkFeedback {
    /// Baseline per-peer RTT observed by the consumer in nanoseconds (`0` if unknown).
    pub min_rtt_ns: u64,
    /// Actual wire bytes of the last un-reported bulk pull (`0` for RTT-only feedback).
    pub wire_bytes: u64,
    /// RTT-adjusted wire transfer duration in nanoseconds.
    pub xfer_ns: u64,
    /// Monotonic time elapsed on the consumer since that bulk pull finished.
    pub age_ns: u64,
    /// Consumer-side incast-adjusted ingress rate (B/s) when saturated (`0` if not incast).
    pub consumer_incast_bps: u64,
}

impl PeerLinkFeedback {
    fn write(self, w: &mut BufWriter) {
        w.u64(self.min_rtt_ns);
        w.u64(self.wire_bytes);
        w.u64(self.xfer_ns);
        w.u64(self.age_ns);
        w.u64(self.consumer_incast_bps);
    }

    fn read(r: &mut BufReader<'_>) -> exn::Result<Self, DistributedError> {
        Ok(Self {
            min_rtt_ns: r.u64()?,
            wire_bytes: r.u64()?,
            xfer_ns: r.u64()?,
            age_ns: r.u64()?,
            consumer_incast_bps: r.u64()?,
        })
    }
}

#[derive(Debug, Clone)]
pub enum WireMessage {
    Authenticate {
        token: crate::distributed::transport::RpcAuthToken,
    },

    OpenShuffleMux,
    OpenShuffleMuxAck,
    MuxStreamOpen {
        receiver: u32,
        stream: ShuffleStreamId,
        producers: u16,
    },
    MuxShuffleChunk {
        stream: ShuffleStreamId,
        sequence: u64,
        bucket: u16,
        bytes: Vec<u8>,
    },
    MuxStreamFinish {
        stream: ShuffleStreamId,
        sequence: u64,
    },
    MuxStreamAbort {
        stream: ShuffleStreamId,
    },
    /// Receiver grants bytes and acknowledges prior frames; in the reverse direction the
    /// producer reports total queued bytes and first-frame bytes, respectively.
    MuxGrantCredit {
        stream: ShuffleStreamId,
        credit_bytes: u64,
        acked_seq: u64,
    },
    MuxStreamFinishAck {
        stream: ShuffleStreamId,
    },
    MuxStreamReset {
        stream: ShuffleStreamId,
        code: goose_ir::ErrorCode,
    },
    MuxPing,
    MuxPong,
    PushShuffleChunk {
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        chunk_bytes: Vec<u8>,
    },
    ChargeScanBytes {
        job_id: u64,
        worker: String,
        bytes: u64,
        desired_bytes: u64,
        refund_bytes: u64,
    },
    ScanCreditGranted {
        granted_bytes: u64,
    },
    ShuffleProfile {
        instance_id: u64,
        active_tasks: u32,
        edges: crate::metrics::shuffle::ShuffleProfile,
    },
    OpenJob {
        profile_shuffle: bool,
        job_id: u64,
        scan_credit: Option<(String, ScanCreditEndpoint)>,
        read_limits: goose_vector::ReadLimits,
    },
    CancelJob {
        job_id: u64,
    },
    PushShuffleAck,
    StageResultBatch {
        bytes: ChunkPayload,
    },
    ResultCredit,
    StopResultStream,
    RunStage {
        stream_results: bool,
        job_id: u64,
        stage_id: u64,
        worker_id: usize,
        num_workers: usize,
        plan: PhysicalPlan,
        stage_scans: Vec<EncodedStageScan>,
        outgoing: Option<OutgoingExchange>,
        incoming_shuffle: Option<ObjectStoreShuffleSpec>,
        /// When non-empty alongside `incoming_shuffle: Some(..)`, restricts object-store reads to
        /// the listed exchange IDs so a stage can mix offloaded and direct-TCP inputs.
        incoming_object_store_exchanges: Vec<u64>,
        incoming_exchanges: Vec<IncomingExchangeSpec>,
        split_policy: Option<StageSplitPolicy>,
        memory_limit_bytes: Option<u64>,
        deadline: goose_vector::QueryDeadline,
        max_scan_bytes: Option<u64>,
        tenant: goose_ir::TenantTag,
    },
    StageResult {
        task_path: Option<goose_ir::task_path::Sample>,
        progress: goose_vector::WorkerScanSnapshot,
        batches_bytes: Vec<u8>,
        profile: ExecutionProfileNode,
        peak_memory_bytes: u64,
        effective_memory_limit_bytes: Option<u64>,
        bucket_stats: Vec<BucketStat>,
    },
    ReadStaticProgress {
        job_id: u64,
    },
    StaticProgress {
        sample: goose_vector::WorkerScanSnapshot,
    },
    ClearJob {
        job_id: u64,
    },
    Ack,
    Error {
        code: ErrorCode,
        message: String,
        report: Option<Box<ErrorReport>>,
    },
    Shutdown,
    Ping {
        version: u32,
    },
    ReadCommittedChunk {
        route: Option<(u64, u32, u32)>,
        job: u64,
        attempt: u64,
        bucket: u16,
        seq: u64,
        feedback: Option<PeerLinkFeedback>,
    },
    CommittedChunk {
        bytes: ChunkPayload,
    },
    ReadCommittedChunks {
        route: Option<(u64, u32, u32)>,
        job: u64,
        keys: Vec<(u64, u16, u64)>,
        feedback: Option<PeerLinkFeedback>,
    },
    CommittedChunks {
        chunks: Vec<ChunkPayload>,
        send_profile: Option<crate::metrics::shuffle::PeerCounters>,
    },
    PreparePipelineStage {
        job_id: u64,
        stage_id: u64,
        reserve: bool,
        tenant: goose_ir::TenantTag,
        deadline: goose_vector::QueryDeadline,
    },
    PipelineBusy,
    ReadWorkerSlots {
        after: u64,
    },
    WorkerSlots {
        instance_id: u64,
        snapshot: crate::distributed::slots::SlotSnapshot,
    },
    Pong {
        instance_id: u64,
        cpu_cores: u32,
        slot_capacity: u32,
        active_tasks: u32,
    },
    RunSinkStage {
        job_id: u64,
        stage_id: u64,
        worker_id: usize,
        num_workers: usize,
        run_id: String,
        plan: PhysicalPlan,
        stage_scans: Vec<EncodedStageScan>,
        sink_credentials: Vec<goose_vector::WireGrantEntry>,
        incoming_shuffle: Option<ObjectStoreShuffleSpec>,
        /// When non-empty alongside `incoming_shuffle: Some(..)`, restricts object-store reads to
        /// the listed exchange IDs so a sink stage can mix offloaded and direct-TCP inputs.
        incoming_object_store_exchanges: Vec<u64>,
        incoming_exchanges: Vec<IncomingExchangeSpec>,
        split_policy: Option<StageSplitPolicy>,
        memory_limit_bytes: Option<u64>,
        deadline: goose_vector::QueryDeadline,
        max_scan_bytes: Option<u64>,
        tenant: goose_ir::TenantTag,
    },
    SinkStageResult {
        task_path: Option<goose_ir::task_path::Sample>,
        progress: goose_vector::WorkerScanSnapshot,
        outcomes_json: Vec<u8>,
        profile: ExecutionProfileNode,
        peak_memory_bytes: u64,
        effective_memory_limit_bytes: Option<u64>,
    },
    RunCompactionTask {
        job_id: u64,
        task_json: Vec<u8>,
    },
    CompactionTaskResult {
        outcome_json: Vec<u8>,
    },
    /// Coordinator leaf RPC draining queued `(bucket_id, wire_chunk_bytes)` for a small exchange
    /// when AQE flips a join to Broadcast or coalesces virtual buckets onto fewer workers.
    TakeExchangeChunks {
        job_id: u64,
        exchange_id: u64,
    },
    /// Restore a bounded group of drained chunks in their original sequence.
    RestoreExchangeChunks {
        job_id: u64,
        exchange_id: u64,
        chunks: Vec<(u16, Vec<u8>)>,
    },
    /// The remaining suffix was not admitted to the inbox.
    RestoredPrefix {
        count: u32,
    },
    ExchangeChunks {
        chunks: Vec<(u16, Vec<u8>)>,
    },
    /// Coordinator notice opening a consumer inbox exchange for credit-windowed concurrent stage
    /// overlap prior to launching producer and consumer stages.
    OpenStreamExchange {
        job_id: u64,
        exchange_id: u64,
        expected_producers: u16,
        credit_window_bytes: u64,
    },
    /// Producer end-of-stream marker sent to each consumer inbox after flushing all shuffle
    /// chunks.
    FinishShuffleStream {
        job_id: u64,
        exchange_id: u64,
        producer_id: u16,
    },
    /// Non-blocking backpressure hint returned instead of `PushShuffleAck` when a consumer's
    /// credit window is saturated, freeing RPC worker threads while producers yield and retry.
    PushShuffleBackpressure {
        retry_micros: u32,
    },
    /// Tier-1 object-store shuffle coalescing task merging a group of committed producer
    /// segments into one coalesced segment without decoding row payloads.
    CoalesceShuffleSegments {
        job_id: u64,
        exchange_id: u64,
        output_attempt: u64,
        output_fragment: u32,
        num_buckets: u16,
        bucket_owners: Vec<u16>,
        input_runs: Vec<ChunkRun>,
        object_store: ObjectStoreShuffleSpec,
        memory_limit_bytes: Option<u64>,
        deadline: goose_vector::QueryDeadline,
    },
    /// Committed chunk runs produced by one Tier-1 object-store shuffle coalescing task.
    CoalescedShuffleResult {
        runs: Vec<ChunkRun>,
    },
}

fn write_stage_scans(w: &mut BufWriter, scans: &[EncodedStageScan]) {
    w.write_slice(scans, |w, scan| {
        w.str(&scan.table_name);
        encode_schema(w, &scan.schema);
        w.u8(scan.kind_tag);
        w.bytes(&scan.payload);
        write_storage_credentials(w, &scan.credentials);
    });
}

fn read_stage_scans(r: &mut BufReader<'_>) -> exn::Result<Vec<EncodedStageScan>, DistributedError> {
    r.read_vec(|r| {
        Ok(EncodedStageScan {
            table_name: r.str()?,
            schema: decode_schema(r)?,
            kind_tag: r.u8()?,
            payload: r.bytes()?,
            credentials: read_storage_credentials(r)?,
        })
    })
}

fn write_storage_credentials(w: &mut BufWriter, entries: &[goose_vector::WireGrantEntry]) {
    w.write_slice(entries, |w, (prefix, pairs, exp)| {
        w.str(prefix);
        w.write_opt(*exp, BufWriter::i64);
        w.write_slice(pairs, |w, (k, v)| {
            w.str(k);
            w.str(v);
        });
    });
}

fn read_storage_credentials(
    r: &mut BufReader<'_>,
) -> exn::Result<Vec<goose_vector::WireGrantEntry>, DistributedError> {
    r.read_vec(|r| {
        let prefix = r.str()?;
        let exp = r.read_opt(BufReader::i64)?;
        let pairs = r.read_vec(|r| Ok((r.str()?, r.str()?)))?;
        Ok((prefix, pairs, exp))
    })
}

fn write_object_store_shuffle(w: &mut BufWriter, spec: &Option<ObjectStoreShuffleSpec>) {
    w.write_opt(spec.as_ref(), |w, s| {
        w.str(&s.shuffle_uri);
        write_storage_credentials(w, &s.credentials);
    });
}

fn read_object_store_shuffle(
    r: &mut BufReader<'_>,
) -> exn::Result<Option<ObjectStoreShuffleSpec>, DistributedError> {
    r.read_opt(|r| {
        Ok(ObjectStoreShuffleSpec {
            shuffle_uri: r.str()?,
            credentials: read_storage_credentials(r)?,
        })
    })
}

fn write_run(w: &mut BufWriter, run: &ChunkRun) {
    w.u64(run.attempt);
    w.u32(run.fragment);
    w.u16(run.bucket);
    w.u64(run.count);
}

fn read_run(r: &mut BufReader<'_>) -> exn::Result<ChunkRun, DistributedError> {
    Ok(ChunkRun {
        attempt: r.u64()?,
        fragment: r.u32()?,
        bucket: r.u16()?,
        count: r.u64()?,
    })
}

fn write_incoming_exchanges(w: &mut BufWriter, specs: &[IncomingExchangeSpec]) {
    w.write_slice(specs, |w, s| {
        w.u64(s.exchange_id);
        w.write_slice(&s.committed, write_run);
        w.write_slice(&s.producer_addrs, |w, s| w.str(s));
        w.u16(s.total_buckets);
        w.bool(s.is_broadcast);
        w.write_slice(&s.assigned_buckets, |w, &b| w.u16(b));
        w.write_slice(&s.skew_slices, |w, sl| {
            w.u16(sl.bucket_id);
            w.u16(sl.chunk_offset);
            w.u16(sl.chunk_stride);
        });
    });
}

fn read_incoming_exchanges(
    r: &mut BufReader<'_>,
) -> exn::Result<Vec<IncomingExchangeSpec>, DistributedError> {
    r.read_vec(|r| {
        let exchange_id = r.u64()?;
        let committed = r.read_vec(read_run)?;
        let producer_addrs = r.read_vec(BufReader::str)?;
        let total_buckets = r.u16()?;
        let is_broadcast = r.bool()?;
        let assigned_buckets = r.read_vec(BufReader::u16)?;
        let skew_slices = r.read_vec(|r| {
            let bucket_id = r.u16()?;
            let chunk_offset = r.u16()?;
            let chunk_stride = r.u16()?;
            if chunk_stride == 0 {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Invalid zero skew slice stride",
                )));
            }
            Ok(SkewChunkSlice {
                bucket_id,
                chunk_offset,
                chunk_stride,
            })
        })?;
        Ok(IncomingExchangeSpec {
            producer_addrs,
            committed,
            exchange_id,
            total_buckets,
            is_broadcast,
            assigned_buckets,
            skew_slices,
        })
    })
}

fn write_task_path(w: &mut BufWriter, sample: goose_ir::task_path::Sample) {
    for ns in sample.phases {
        w.u64(ns);
    }
    w.u64(sample.driver_tail_ns);
    w.write_opt(sample.skew, |w, skew| {
        w.u64(skew.span_ns);
        w.u64(skew.last_driver);
    });
    w.u64(sample.worker_wall_ns);
    w.u64(sample.breakdown.stage_setup_ns);
    w.u64(sample.breakdown.scan_io_ns);
    w.u64(sample.breakdown.pool_queue_wait_ns);
    w.u64(sample.breakdown.os_off_cpu_ns);
    w.u64(sample.breakdown.exchange_finish_ns);
    w.write_opt(sample.first_frame_ns, |w, ttff| w.u64(ttff));
}

fn read_task_path(
    r: &mut BufReader<'_>,
) -> exn::Result<goose_ir::task_path::Sample, DistributedError> {
    Ok(goose_ir::task_path::Sample {
        phases: [r.u64()?, r.u64()?, r.u64()?, r.u64()?],
        driver_tail_ns: r.u64()?,
        skew: r.read_opt(|r| {
            Ok(goose_ir::task_path::DriverSkew {
                span_ns: r.u64()?,
                last_driver: r.u64()?,
            })
        })?,
        worker_wall_ns: r.u64()?,
        breakdown: goose_ir::task_path::RestBreakdown {
            rpc_overhead_ns: 0,
            stage_setup_ns: r.u64()?,
            scan_io_ns: r.u64()?,
            pool_queue_wait_ns: r.u64()?,
            os_off_cpu_ns: r.u64()?,
            exchange_finish_ns: r.u64()?,
            residual_ns: 0,
        },
        first_frame_ns: r.read_opt(|r| r.u64())?,
    })
}

fn write_bucket_stats(w: &mut BufWriter, stats: &[BucketStat]) {
    w.write_slice(stats, |w, st| {
        w.write_opt(st.output.as_ref(), write_run);
        w.write_slice(&st.key_ranges, |w, (slot, key)| {
            w.u32(*slot);
            w.i64(key.min);
            w.i64(key.max);
            w.u64(key.mask);
            w.bool(key.is_bloom);
            // An empty range carries no membership words; its ring is never consulted.
            let capacity = if key.mask == 0 { 0 } else { key.words.len() };
            w.u32(capacity as u32);
            let (start, count) =
                KeyRange::wire_span(key.min, key.max, key.mask, capacity, key.is_bloom);
            for i in 0..count {
                w.u64(key.words[(start + i) & (capacity - 1)]);
            }
        });
        w.u16(st.bucket_id);
        w.u64(st.digest);
        w.u64(st.rows);
        w.u64(st.bytes);
    });
}

/// Membership words may exceed the generic collection item limit, up to `MAX_WORDS`,
/// but never the encoded input that remains.
pub(super) fn read_key_words(r: &mut BufReader<'_>) -> exn::Result<Vec<u64>, DistributedError> {
    let n = r.u32()? as usize;
    if n > KeyRange::MAX_WORDS || n > r.remaining() / 8 {
        return Err(DistributedError::data_corruption("Invalid integer membership length").into());
    }
    (0..n).map(|_| r.u64()).collect()
}

fn read_bucket_stats(r: &mut BufReader<'_>) -> exn::Result<Vec<BucketStat>, DistributedError> {
    // Each producer summarizes its stage once across all virtual buckets.
    let mut have_summary = false;
    r.read_vec(|r| {
        let output = r.read_opt(read_run)?;
        let n_ranges = r.collection_len()?;
        if n_ranges > KeyRange::MAX_FILTER_KEYS || (n_ranges > 0 && have_summary) {
            return Err(
                DistributedError::data_corruption("Invalid integer membership range").into(),
            );
        }
        let mut key_ranges = Vec::with_capacity(n_ranges);
        let mut total_capacity = 0usize;
        if n_ranges > 0 {
            have_summary = true;
        }
        for _ in 0..n_ranges {
            let slot = r.u32()?;
            if key_ranges.iter().any(|(seen, _)| *seen == slot) {
                return Err(
                    DistributedError::data_corruption("Duplicate integer membership key").into(),
                );
            }
            let min = r.i64()?;
            let max = r.i64()?;
            let mask = r.u64()?;
            let is_bloom = r.bool()?;
            let capacity = r.u32()? as usize;
            if (mask != 0 && min > max)
                || capacity > KeyRange::MAX_WORDS
                || (capacity != 0 && !capacity.is_power_of_two())
            {
                return Err(
                    DistributedError::data_corruption("Invalid integer membership range").into(),
                );
            }
            if mask == 0 {
                // An empty range sends no words and is never merged or converted into a
                // scan filter, so it must not reserve a ring from a claimed capacity.
                key_ranges.push((
                    slot,
                    KeyRange {
                        min,
                        max,
                        mask,
                        is_bloom,
                        words: Vec::new(),
                    },
                ));
                continue;
            }
            total_capacity = total_capacity.saturating_add(capacity);
            if total_capacity > KeyRange::MAX_WORDS {
                return Err(DistributedError::data_corruption(
                    "Excessive integer membership range",
                )
                .into());
            }
            let (start, count) = KeyRange::wire_span(min, max, mask, capacity, is_bloom);
            if count > r.remaining() / 8 {
                return Err(
                    DistributedError::data_corruption("Truncated integer membership").into(),
                );
            }
            let mut words = vec![0; capacity];
            for i in 0..count {
                words[(start + i) & (capacity - 1)] = r.u64()?;
            }
            key_ranges.push((
                slot,
                KeyRange {
                    min,
                    max,
                    mask,
                    is_bloom,
                    words,
                },
            ));
        }
        Ok(BucketStat {
            output,
            key_ranges,
            bucket_id: r.u16()?,
            digest: r.u64()?,
            rows: r.u64()?,
            bytes: r.u64()?,
        })
    })
}

fn write_outgoing_exchange(w: &mut BufWriter, outgoing: &Option<OutgoingExchange>) {
    w.write_opt(outgoing.as_ref(), |w, out| {
        w.u32(out.local_target_idx.map_or(u32::MAX, |i| i as u32));
        w.u64(out.exchange_id);
        w.write_opt(out.attempt, |w, id| w.u64(id));
        w.write_slice(&out.filter_keys, |w, &(slot, words)| {
            w.u32(slot);
            w.u32(words);
        });
        encode_partitioning(w, &out.partitioning);
        w.write_slice(&out.target_addrs, |w, a| w.str(a));
        w.u16(out.num_buckets);
        w.write_slice(&out.bucket_owners, |w, &owner| w.u16(owner));
        w.u8(match out.wire_compression {
            crate::ShuffleWireCompression::Never => 0,
            crate::ShuffleWireCompression::Always => 1,
            crate::ShuffleWireCompression::Auto => 2,
        });
        w.u8(match out.shuffle_column_encoding {
            crate::ShuffleColumnEncoding::Off => 0,
            crate::ShuffleColumnEncoding::Auto => 1,
            crate::ShuffleColumnEncoding::ForceForBitPack => 2,
            crate::ShuffleColumnEncoding::ForceDeltaBitPack => 3,
            crate::ShuffleColumnEncoding::ForcePforFastLanes1024 => 4,
        });
        w.bool(out.stream_overlap);
        write_object_store_shuffle(w, &out.object_store);
    });
}

fn read_outgoing_exchange(
    r: &mut BufReader<'_>,
) -> exn::Result<Option<OutgoingExchange>, DistributedError> {
    r.read_opt(|r| {
        let local_idx = r.u32()?;
        let exchange_id = r.u64()?;
        let attempt = r.read_opt(BufReader::u64)?;
        let n_keys = r.collection_len()?;
        if n_keys > KeyRange::MAX_FILTER_KEYS {
            return Err(DistributedError::data_corruption("Too many exchange filter keys").into());
        }
        let mut filter_keys = Vec::with_capacity(n_keys);
        let mut total_words = 0usize;
        for _ in 0..n_keys {
            let slot = r.u32()?;
            let words = r.u32()?;
            if filter_keys.iter().any(|&(seen, _)| seen == slot) {
                return Err(
                    DistributedError::data_corruption("Duplicate exchange filter key").into(),
                );
            }
            if words != 0 && (!words.is_power_of_two() || words as usize > KeyRange::MAX_WORDS) {
                return Err(
                    DistributedError::data_corruption("Invalid exchange filter capacity").into(),
                );
            }
            total_words = total_words.saturating_add(words as usize);
            if total_words > KeyRange::MAX_WORDS {
                return Err(DistributedError::data_corruption(
                    "Excessive exchange filter capacity",
                )
                .into());
            }
            filter_keys.push((slot, words));
        }
        let partitioning = decode_partitioning(r)?;
        let target_addrs = r.read_vec(BufReader::str)?;
        let n = target_addrs.len();
        if local_idx != u32::MAX && local_idx as usize >= n {
            return Err(exn::Exn::new(DistributedError::data_corruption(
                "Invalid local exchange destination",
            )));
        }
        let num_buckets = r.u16()?;
        let owners_len = r.collection_len()?;
        if num_buckets == 0 || owners_len != num_buckets as usize {
            return Err(exn::Exn::new(DistributedError::data_corruption(
                "Invalid outgoing virtual bucket owner table length",
            )));
        }
        let mut bucket_owners = Vec::with_capacity(owners_len);
        for _ in 0..owners_len {
            let owner = r.u16()?;
            if n > 0 && owner as usize >= n {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Virtual bucket owner index out of target bounds",
                )));
            }
            bucket_owners.push(owner);
        }
        let wire_compression = match r.u8()? {
            0 => crate::ShuffleWireCompression::Never,
            1 => crate::ShuffleWireCompression::Always,
            2 => crate::ShuffleWireCompression::Auto,
            _ => {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Invalid outgoing exchange wire compression tag",
                )));
            }
        };
        let shuffle_column_encoding = match r.u8()? {
            0 => crate::ShuffleColumnEncoding::Off,
            1 => crate::ShuffleColumnEncoding::Auto,
            2 => crate::ShuffleColumnEncoding::ForceForBitPack,
            3 => crate::ShuffleColumnEncoding::ForceDeltaBitPack,
            4 => crate::ShuffleColumnEncoding::ForcePforFastLanes1024,
            _ => {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Invalid outgoing exchange column encoding tag",
                )));
            }
        };
        let stream_overlap = r.bool()?;
        let object_store = read_object_store_shuffle(r)?;
        Ok(OutgoingExchange {
            filter_keys,
            attempt,
            local_target_idx: (local_idx != u32::MAX).then_some(local_idx as usize),
            exchange_id,
            partitioning,
            target_addrs,
            num_buckets,
            bucket_owners,
            wire_compression,
            shuffle_column_encoding,
            stream_overlap,
            object_store,
        })
    })
}

fn write_read_limits(w: &mut BufWriter, limits: &goose_vector::ReadLimits) {
    w.u32(limits.max_inflight.map_or(0, |n| n.get()));
    w.u32(limits.stores.len() as u32);
    for (store, cap) in &limits.stores {
        w.str(store);
        w.u32(cap.get());
    }
}

fn read_limits(r: &mut BufReader<'_>) -> exn::Result<goose_vector::ReadLimits, DistributedError> {
    use std::num::NonZeroU32;
    let max_inflight = NonZeroU32::new(r.u32()?);
    let pairs = r.read_vec(|r| {
        let name = r.str()?;
        let cap = NonZeroU32::new(r.u32()?)
            .ok_or_else(|| DistributedError::data_corruption("Invalid zero store limit"))?;
        Ok((name, cap))
    })?;
    let count = pairs.len();
    let limits = goose_vector::ReadLimits {
        max_inflight,
        stores: pairs.into_iter().collect(),
    };
    if limits.is_empty() || count != limits.stores.len() {
        exn::bail!(DistributedError::data_corruption(
            "Invalid query read limits"
        ));
    }
    Ok(limits)
}

fn write_credit_endpoint(w: &mut BufWriter, endpoint: &ScanCreditEndpoint) {
    w.str(&endpoint.addr);
    w.u64(endpoint.instance);
}

fn read_credit_endpoint(
    r: &mut BufReader<'_>,
) -> exn::Result<ScanCreditEndpoint, DistributedError> {
    Ok(ScanCreditEndpoint {
        addr: r.str()?,
        instance: r.u64()?,
    })
}

fn write_stage_tail(
    w: &mut BufWriter,
    split_policy: Option<&StageSplitPolicy>,
    memory_limit_bytes: Option<u64>,
    deadline: goose_vector::QueryDeadline,
    max_scan_bytes: Option<u64>,
    tenant: &goose_ir::TenantTag,
) {
    w.split_policy(split_policy);
    w.opt_u64(memory_limit_bytes);
    let remaining = deadline.remaining_ms();
    if remaining.is_some() || max_scan_bytes.is_some() || !tenant.is_default() {
        w.opt_u64(remaining);
    }
    if max_scan_bytes.is_some() || !tenant.is_default() {
        w.opt_u64(max_scan_bytes);
    }
    if !tenant.is_default() {
        w.str(tenant.id());
        w.u32(tenant.weight());
    }
}

struct StageTail {
    split_policy: Option<StageSplitPolicy>,
    memory_limit_bytes: Option<u64>,
    deadline: goose_vector::QueryDeadline,
    max_scan_bytes: Option<u64>,
    tenant: goose_ir::TenantTag,
}

fn read_stage_tail(r: &mut BufReader<'_>) -> exn::Result<StageTail, DistributedError> {
    let split_policy = r.split_policy()?;
    let memory_limit_bytes = r.opt_u64()?;
    let optional_tail = |r: &mut BufReader<'_>| -> exn::Result<Option<u64>, DistributedError> {
        if r.remaining() == 0 {
            return Ok(None);
        }
        let value = r.opt_u64()?;
        if value.is_none() && r.remaining() == 0 {
            exn::bail!(DistributedError::data_corruption(
                "Truncated optional stage tail"
            ));
        }
        Ok(value)
    };
    let timeout_ms = optional_tail(r)?;
    let max_scan_bytes = optional_tail(r)?;
    let tenant = if r.remaining() == 0 {
        goose_ir::TenantTag::default()
    } else {
        let len = r.u32()? as usize;
        if len > goose_ir::tenant::MAX_TENANT_ID_LEN {
            exn::bail!(DistributedError::data_corruption(
                "Tenant ID exceeds 128 bytes"
            ));
        }
        let id = std::str::from_utf8(r.take(len)?)
            .map_err(|_| DistributedError::data_corruption("Invalid UTF-8 in tenant ID"))?;
        goose_ir::TenantTag::new(id, r.u32()?)
            .map_err(|e| DistributedError::data_corruption(e.to_string()))?
    };
    Ok(StageTail {
        tenant,
        split_policy,
        memory_limit_bytes,
        deadline: goose_vector::QueryDeadline::after_ms(timeout_ms),
        max_scan_bytes,
    })
}

/// Current worker RPC envelope version.
pub const PROTOCOL_VERSION: u32 = 1;

fn write_shuffle_counters(w: &mut BufWriter, counters: &crate::metrics::shuffle::ShuffleCounters) {
    w.u32(counters.len() as u32);
    for (metric, value) in counters {
        w.u8(*metric as u8);
        w.u64(*value);
    }
}

fn read_shuffle_counters(
    r: &mut BufReader,
) -> exn::Result<crate::metrics::shuffle::ShuffleCounters, DistributedError> {
    use crate::metrics::shuffle::ShuffleCounters;
    use crate::metrics::shuffle::ShuffleMetric;
    let mut counters = ShuffleCounters::new();
    let count = r.collection_len()?;
    if count > ShuffleMetric::ALL.len() {
        exn::bail!(DistributedError::data_corruption(
            "Too many shuffle metrics"
        ));
    }
    for _ in 0..count {
        let metric = *ShuffleMetric::ALL
            .get(usize::from(r.u8()?))
            .ok_or_else(|| DistributedError::data_corruption("Unknown shuffle metric"))?;
        if counters.insert(metric, r.u64()?).is_some() {
            exn::bail!(DistributedError::data_corruption(
                "Duplicate shuffle metric"
            ));
        }
    }
    Ok(counters)
}

/// Pre-release v1 peers must agree on exchange-key hashing and the CTE profile layout.
/// X3MB adds scan credit leases and refunds.
/// X3MC adds per-exchange object-store routing and two-tier shuffle segment coalescing RPCs.
/// X3MD carries the completeness of file pruning counts in worker profiles.
/// X3ME adds the outgoing exchange column-encoding policy and column-encoded wire frames.
const WORKER_LAYOUT: u32 = u32::from_le_bytes(*b"X3ME");

pub(crate) fn incompatible_version(peer: u32) -> DistributedError {
    DistributedError::data_corruption(format!(
        "Incompatible distributed protocol version {peer}, expected {PROTOCOL_VERSION}"
    ))
}

fn write_stage_snapshot(w: &mut BufWriter, snapshot: &goose_vector::WorkerScanSnapshot) {
    w.opt_u64(snapshot.cpu.map(|v| v.0));
    if let Some((_, capacity)) = snapshot.cpu {
        w.u64(capacity);
    }
    for value in snapshot.counters {
        w.u64(value);
    }
    w.write_slice(&snapshot.shards, |w, sample| {
        w.u64(sample.stage);
        w.u64(sample.shard);
        w.u64(sample.width);
        w.u64(sample.plan.scans);
        w.opt_u64(sample.plan.bytes);
        w.u64(sample.completed);
    });
    w.u64(snapshot.mem_bytes);
    w.u64(snapshot.live_disk_bytes);
    w.u64(snapshot.s3_bytes_read);
    w.u64(snapshot.prefetch_bytes);
}

fn read_stage_snapshot(
    r: &mut BufReader<'_>,
) -> exn::Result<goose_vector::WorkerScanSnapshot, DistributedError> {
    Ok(goose_vector::WorkerScanSnapshot {
        cpu: match r.opt_u64()? {
            Some(n) => Some((n, r.u64()?)),
            None => None,
        },
        counters: [r.u64()?, r.u64()?, r.u64()?, r.u64()?, r.u64()?],
        shards: r.read_vec(|r| {
            Ok(goose_vector::ShardSnapshot {
                stage: r.u64()?,
                shard: r.u64()?,
                width: r.u64()?,
                plan: goose_vector::ScanInventory {
                    scans: r.u64()?,
                    bytes: r.opt_u64()?,
                },
                completed: r.u64()?,
            })
        })?,
        mem_bytes: r.u64()?,
        live_disk_bytes: r.u64()?,
        s3_bytes_read: r.u64()?,
        prefetch_bytes: r.u64()?,
    })
}

impl WireMessage {
    fn carries_layout(&self) -> bool {
        matches!(
            self,
            Self::Ping { .. } | Self::Pong { .. } | Self::OpenJob { .. }
        )
    }

    pub fn ping() -> Self {
        Self::Ping {
            version: PROTOCOL_VERSION,
        }
    }

    pub fn stage_tenant(&self) -> goose_ir::TenantTag {
        match self {
            Self::RunStage { tenant, .. } | Self::RunSinkStage { tenant, .. } => tenant.clone(),
            _ => goose_ir::TenantTag::default(),
        }
    }
    pub(crate) fn stage_scan_limit(&self) -> Option<u64> {
        match self {
            Self::RunStage { max_scan_bytes, .. } | Self::RunSinkStage { max_scan_bytes, .. } => {
                *max_scan_bytes
            }
            _ => None,
        }
    }

    pub(in crate::distributed) fn stage_deadline(&self) -> goose_vector::QueryDeadline {
        match self {
            Self::PreparePipelineStage { deadline, .. }
            | Self::RunStage { deadline, .. }
            | Self::RunSinkStage { deadline, .. } => *deadline,
            _ => Default::default(),
        }
    }

    /// These leaf handlers can wait for a bulk transfer.
    pub(in crate::distributed) fn transfers_shuffle(&self) -> bool {
        matches!(
            self,
            Self::ReadCommittedChunk { .. } | Self::ReadCommittedChunks { .. }
        )
    }
    pub(in crate::distributed) fn drains_job(&self) -> bool {
        matches!(self, Self::CancelJob { .. } | Self::ClearJob { .. })
    }

    pub(in crate::distributed) fn stage_identity(&self) -> Option<(u64, u64)> {
        match self {
            Self::RunCompactionTask { job_id, .. }
            | Self::CoalesceShuffleSegments { job_id, .. } => Some((*job_id, 0)),
            Self::RunStage {
                job_id, stage_id, ..
            }
            | Self::RunSinkStage {
                job_id, stage_id, ..
            } => Some((*job_id, *stage_id)),
            _ => None,
        }
    }

    pub(in crate::distributed) fn is_blocking_stage_message(&self) -> bool {
        self.stage_identity().is_some()
    }

    pub fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Error {
            code,
            message: message.into(),
            report: None,
        }
    }

    pub fn from_distributed(err: DistributedError) -> Self {
        Self::Error {
            code: err.code,
            message: err.message,
            report: err.report,
        }
    }

    /// Send retained bytes directly while their owner holds its reservation.
    pub(crate) fn payload_parts(&self) -> (Vec<u8>, &[u8]) {
        if let Self::CommittedChunk { bytes } | Self::StageResultBatch { bytes } = self {
            let mut header = BufWriter::new();
            header.u8(if matches!(self, Self::StageResultBatch { .. }) {
                Self::RESULT_BATCH_TAG
            } else {
                Self::COMMITTED_CHUNK_TAG
            });
            header.u32(bytes.len() as u32);
            return (header.buf, bytes);
        }
        (self.encode(), &[])
    }

    // The first byte identifies the v1 message on every transport, including direct payload writes.
    const PUSH_SHUFFLE_ACK_TAG: u8 = 2;
    const STAGE_RESULT_TAG: u8 = 4;
    const CLEAR_JOB_TAG: u8 = 5;
    const ACK_TAG: u8 = 6;
    const ERROR_TAG: u8 = 7;
    const SHUTDOWN_TAG: u8 = 8;
    const PING_TAG: u8 = 9;
    const PONG_TAG: u8 = 10;
    const SINK_STAGE_RESULT_TAG: u8 = 19;
    const RUN_COMPACTION_TASK_TAG: u8 = 20;
    const COMPACTION_TASK_RESULT_TAG: u8 = 21;
    pub(crate) const PUSH_SHUFFLE_CHUNK_TAG: u8 = 22;
    const CANCEL_JOB_TAG: u8 = 23;
    const SHUFFLE_PROFILE_TAG: u8 = 80;
    const OPEN_JOB_TAG: u8 = 24;
    pub(crate) const MAX_RESTORE_BYTES: usize = 1024 * 1024;
    pub(crate) const MAX_RESTORE_CHUNKS: usize = 256;
    pub(crate) const RESTORE_EXCHANGE_CHUNKS_TAG: u8 = 81;
    const RESTORED_PREFIX_TAG: u8 = 82;
    const TAKE_EXCHANGE_CHUNKS_TAG: u8 = 44;
    const EXCHANGE_CHUNKS_TAG: u8 = 45;
    const OPEN_STREAM_EXCHANGE_TAG: u8 = 46;
    const FINISH_SHUFFLE_STREAM_TAG: u8 = 47;
    const PUSH_SHUFFLE_BACKPRESSURE_TAG: u8 = 48;
    const RUN_STAGE_TAG: u8 = 49;
    const RUN_SINK_STAGE_TAG: u8 = 51;
    const AUTHENTICATE_TAG: u8 = 53;
    const STATIC_PROGRESS_TAG: u8 = 55;
    const READ_STATIC_PROGRESS_TAG: u8 = 56;
    const READ_WORKER_SLOTS_TAG: u8 = 57;
    const WORKER_SLOTS_TAG: u8 = 58;
    const READ_COMMITTED_CHUNK_TAG: u8 = 59;
    pub(crate) const COMMITTED_CHUNK_TAG: u8 = 60;
    const READ_COMMITTED_CHUNKS_TAG: u8 = 83;
    pub(crate) const COMMITTED_CHUNKS_TAG: u8 = 84;
    const PREPARE_PIPELINE_STAGE_TAG: u8 = 61;
    const PIPELINE_BUSY_TAG: u8 = 62;
    const CHARGE_SCAN_BYTES_TAG: u8 = 64;
    const SCAN_CREDIT_GRANTED_TAG: u8 = 85;
    const OPEN_SHUFFLE_MUX_TAG: u8 = 65;
    const OPEN_SHUFFLE_MUX_ACK_TAG: u8 = 66;
    const MUX_STREAM_OPEN_TAG: u8 = 67;
    pub(crate) const CREDITED_CHUNK_TAG: u8 = 68;
    const MUX_STREAM_FINISH_TAG: u8 = 69;
    const MUX_STREAM_ABORT_TAG: u8 = 70;
    const MUX_GRANT_CREDIT_TAG: u8 = 71;
    const MUX_STREAM_FINISH_ACK_TAG: u8 = 72;
    const MUX_STREAM_RESET_TAG: u8 = 73;
    const MUX_PING_TAG: u8 = 74;
    const MUX_PONG_TAG: u8 = 75;
    pub(crate) const RESULT_BATCH_TAG: u8 = 76;
    const RESULT_CREDIT_TAG: u8 = 77;
    const STOP_RESULT_STREAM_TAG: u8 = 78;
    const COALESCE_SHUFFLE_SEGMENTS_TAG: u8 = 86;
    const COALESCED_SHUFFLE_RESULT_TAG: u8 = 87;

    pub(crate) fn decode_owned(
        owner: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> exn::Result<Self, DistributedError> {
        let payload = owner.as_ref();
        let tag = payload.first().copied();
        if tag == Some(Self::COMMITTED_CHUNKS_TAG) {
            if payload.len() < 5 {
                exn::bail!(DistributedError::data_corruption(
                    "Truncated committed chunks batch header"
                ));
            }
            let count = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
            let mut pos = 5usize;
            if count > (payload.len() - pos) / 4 {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid committed chunks batch count"
                ));
            }
            let mut spans = Vec::with_capacity(count);
            for _ in 0..count {
                if payload.len().saturating_sub(pos) < 4 {
                    exn::bail!(DistributedError::data_corruption(
                        "Truncated committed chunks item length"
                    ));
                }
                let len = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                if payload.len().saturating_sub(pos) < len {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid committed chunks batch length"
                    ));
                }
                spans.push((pos, len));
                pos += len;
            }
            if pos != payload.len() {
                exn::bail!(DistributedError::data_corruption(
                    "Trailing bytes in committed chunks batch"
                ));
            }
            let owner: Arc<dyn AsRef<[u8]> + Send + Sync> = Arc::new(owner);
            let chunks = spans
                .into_iter()
                .map(|(offset, len)| ChunkPayload::from_arc_slice(Arc::clone(&owner), offset, len))
                .collect();
            return Ok(Self::CommittedChunks {
                chunks,
                send_profile: None,
            });
        }
        if !matches!(
            tag,
            Some(Self::COMMITTED_CHUNK_TAG | Self::RESULT_BATCH_TAG)
        ) {
            return Self::decode(payload);
        }
        let mut header = BufReader::new(&payload[1..]);
        let len = header.u32()? as usize;
        if len != header.remaining() {
            exn::bail!(DistributedError::data_corruption(
                "Invalid committed chunk length"
            ));
        }
        let bytes = ChunkPayload::from_arc_slice(Arc::new(owner), 5, len);
        Ok(if tag == Some(Self::RESULT_BATCH_TAG) {
            Self::StageResultBatch { bytes }
        } else {
            Self::CommittedChunk { bytes }
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = BufWriter::new();
        match self {
            WireMessage::PreparePipelineStage {
                job_id,
                stage_id,
                reserve,
                tenant,
                deadline,
            } => {
                w.u8(Self::PREPARE_PIPELINE_STAGE_TAG);
                w.u64(*job_id);
                w.u64(*stage_id);
                w.u8(u8::from(*reserve));
                write_stage_tail(&mut w, None, None, *deadline, None, tenant);
            }
            WireMessage::PipelineBusy => w.u8(Self::PIPELINE_BUSY_TAG),
            WireMessage::Authenticate { token } => {
                w.u8(Self::AUTHENTICATE_TAG);
                w.str(token.value());
            }
            Self::OpenShuffleMux => {
                w.u8(Self::OPEN_SHUFFLE_MUX_TAG);
            }
            Self::OpenShuffleMuxAck => {
                w.u8(Self::OPEN_SHUFFLE_MUX_ACK_TAG);
            }
            Self::MuxStreamOpen {
                stream,
                producers,
                receiver,
            } => {
                w.u8(Self::MUX_STREAM_OPEN_TAG);
                stream.write(&mut w);
                w.u16(*producers);
                w.u32(*receiver);
            }
            Self::MuxShuffleChunk {
                stream,
                sequence,
                bucket,
                bytes,
            } => {
                w.u8(Self::CREDITED_CHUNK_TAG);
                stream.write(&mut w);
                w.u64(*sequence);
                w.u16(*bucket);
                w.bytes(bytes);
            }
            Self::MuxStreamFinish { stream, sequence } => {
                w.u8(Self::MUX_STREAM_FINISH_TAG);
                stream.write(&mut w);
                w.u64(*sequence);
            }
            Self::MuxStreamAbort { stream } => {
                w.u8(Self::MUX_STREAM_ABORT_TAG);
                stream.write(&mut w);
            }
            Self::MuxGrantCredit {
                stream,
                credit_bytes,
                acked_seq,
            } => {
                w.u8(Self::MUX_GRANT_CREDIT_TAG);
                stream.write(&mut w);
                w.u64(*credit_bytes);
                w.u64(*acked_seq);
            }
            Self::MuxStreamFinishAck { stream } => {
                w.u8(Self::MUX_STREAM_FINISH_ACK_TAG);
                stream.write(&mut w);
            }
            Self::MuxStreamReset { stream, code } => {
                w.u8(Self::MUX_STREAM_RESET_TAG);
                stream.write(&mut w);
                w.u8(code.as_u8());
            }
            Self::MuxPing => {
                w.u8(Self::MUX_PING_TAG);
            }
            Self::MuxPong => {
                w.u8(Self::MUX_PONG_TAG);
            }
            WireMessage::PushShuffleChunk {
                job_id,
                exchange_id,
                bucket_id,
                chunk_bytes,
            } => {
                w.u8(Self::PUSH_SHUFFLE_CHUNK_TAG);
                w.u64(*job_id);
                w.u64(*exchange_id);
                w.u16(*bucket_id);
                w.bytes(chunk_bytes);
            }
            WireMessage::ChargeScanBytes {
                job_id,
                worker,
                bytes,
                desired_bytes,
                refund_bytes,
            } => {
                w.u8(Self::CHARGE_SCAN_BYTES_TAG);
                w.u64(*job_id);
                w.str(worker);
                w.u64(*bytes);
                w.u64(*desired_bytes);
                w.u64(*refund_bytes);
            }
            WireMessage::ScanCreditGranted { granted_bytes } => {
                w.u8(Self::SCAN_CREDIT_GRANTED_TAG);
                w.u64(*granted_bytes);
            }
            WireMessage::ShuffleProfile {
                instance_id,
                active_tasks,
                edges,
            } => {
                w.u8(Self::SHUFFLE_PROFILE_TAG);
                w.u64(*instance_id);
                w.u32(*active_tasks);
                w.u32(edges.edges.len() as u32);
                for (edge, counters) in &edges.edges {
                    w.u64(edge.exchange);
                    w.write_opt(edge.sender, BufWriter::u32);
                    w.write_opt(edge.receiver, BufWriter::u32);
                    write_shuffle_counters(&mut w, counters);
                }
                write_shuffle_counters(&mut w, &edges.omitted);
                w.bool(edges.omitted_edges.approximate);
                w.u32(edges.omitted_edges.smallest.len() as u32);
                for &hash in &edges.omitted_edges.smallest {
                    w.u64(hash);
                }
            }
            WireMessage::OpenJob {
                profile_shuffle,
                job_id,
                scan_credit,
                read_limits,
            } => {
                w.u8(Self::OPEN_JOB_TAG);
                w.bool(*profile_shuffle);
                w.u64(*job_id);
                w.write_opt(scan_credit.as_ref(), |w, (worker, endpoint)| {
                    w.str(worker);
                    write_credit_endpoint(w, endpoint);
                });
                w.write_opt(
                    (!read_limits.is_empty()).then_some(read_limits),
                    write_read_limits,
                );
            }
            WireMessage::CancelJob { job_id } => {
                w.u8(Self::CANCEL_JOB_TAG);
                w.u64(*job_id);
            }
            WireMessage::PushShuffleAck => w.u8(Self::PUSH_SHUFFLE_ACK_TAG),
            WireMessage::StageResultBatch { bytes } => {
                w.u8(Self::RESULT_BATCH_TAG);
                w.bytes(bytes);
            }
            WireMessage::ResultCredit => w.u8(Self::RESULT_CREDIT_TAG),
            WireMessage::StopResultStream => w.u8(Self::STOP_RESULT_STREAM_TAG),
            WireMessage::RunStage {
                stream_results,
                job_id,
                stage_id,
                worker_id,
                num_workers,
                plan,
                stage_scans,
                outgoing,
                incoming_shuffle,
                incoming_object_store_exchanges,
                incoming_exchanges,
                split_policy,
                memory_limit_bytes,
                deadline,
                max_scan_bytes,
                tenant,
            } => {
                w.u8(Self::RUN_STAGE_TAG);
                w.u64(*job_id);
                w.u64(*stage_id);
                w.u32(*worker_id as u32);
                w.u32(*num_workers as u32);
                encode_physical_plan(&mut w, plan);
                write_stage_scans(&mut w, stage_scans);
                write_outgoing_exchange(&mut w, outgoing);
                write_object_store_shuffle(&mut w, incoming_shuffle);
                w.write_slice(incoming_object_store_exchanges, |w, &eid| w.u64(eid));
                write_incoming_exchanges(&mut w, incoming_exchanges);
                w.bool(*stream_results);
                write_stage_tail(
                    &mut w,
                    split_policy.as_ref(),
                    *memory_limit_bytes,
                    *deadline,
                    *max_scan_bytes,
                    tenant,
                );
            }
            WireMessage::StageResult {
                task_path,
                progress,
                batches_bytes,
                profile,
                peak_memory_bytes,
                effective_memory_limit_bytes,
                bucket_stats,
            } => {
                w.u8(Self::STAGE_RESULT_TAG);
                w.bytes(batches_bytes);
                encode_profile_node(&mut w, profile);
                w.u64(*peak_memory_bytes);
                w.opt_u64(*effective_memory_limit_bytes);
                write_bucket_stats(&mut w, bucket_stats);
                write_stage_snapshot(&mut w, progress);
                w.write_opt(*task_path, write_task_path);
            }
            WireMessage::ReadStaticProgress { job_id } => {
                w.u8(Self::READ_STATIC_PROGRESS_TAG);
                w.u64(*job_id);
            }
            WireMessage::StaticProgress { sample } => {
                w.u8(Self::STATIC_PROGRESS_TAG);
                write_stage_snapshot(&mut w, sample);
            }
            WireMessage::ClearJob { job_id } => {
                w.u8(Self::CLEAR_JOB_TAG);
                w.u64(*job_id);
            }
            WireMessage::Ack => w.u8(Self::ACK_TAG),
            WireMessage::Error {
                code,
                message,
                report,
            } => {
                w.u8(Self::ERROR_TAG);
                w.u8(code.as_u8());
                w.str(message);
                if let Some(report) = report {
                    encode_error_report(&mut w, report);
                }
            }
            WireMessage::Shutdown => w.u8(Self::SHUTDOWN_TAG),
            WireMessage::ReadCommittedChunk {
                route,
                job,
                attempt,
                bucket,
                seq,
                feedback,
            } => {
                w.u8(Self::READ_COMMITTED_CHUNK_TAG);
                w.write_opt(*route, |w, (e, s, d)| {
                    w.u64(e);
                    w.u32(s);
                    w.u32(d);
                });
                w.u64(*job);
                w.u64(*attempt);
                w.u16(*bucket);
                w.u64(*seq);
                w.write_opt(*feedback, |w, fb| fb.write(w));
            }
            WireMessage::CommittedChunk { bytes } => {
                w.u8(Self::COMMITTED_CHUNK_TAG);
                w.bytes(bytes);
            }
            WireMessage::ReadCommittedChunks {
                route,
                job,
                keys,
                feedback,
            } => {
                w.u8(Self::READ_COMMITTED_CHUNKS_TAG);
                w.write_opt(*route, |w, (e, s, d)| {
                    w.u64(e);
                    w.u32(s);
                    w.u32(d);
                });
                w.u64(*job);
                w.u32(keys.len() as u32);
                for &(attempt, bucket, seq) in keys {
                    w.u64(attempt);
                    w.u16(bucket);
                    w.u64(seq);
                }
                w.write_opt(*feedback, |w, fb| fb.write(w));
            }
            WireMessage::CommittedChunks { chunks, .. } => {
                w.u8(Self::COMMITTED_CHUNKS_TAG);
                w.u32(chunks.len() as u32);
                for chunk in chunks {
                    w.bytes(chunk);
                }
            }
            WireMessage::ReadWorkerSlots { after } => {
                w.u8(Self::READ_WORKER_SLOTS_TAG);
                w.u64(*after);
            }
            WireMessage::WorkerSlots {
                instance_id,
                snapshot,
            } => {
                w.u8(Self::WORKER_SLOTS_TAG);
                w.u64(*instance_id);
                w.u64(snapshot.elapsed_ns);
                w.u32(snapshot.capacity as u32);
                w.u32(snapshot.occupied as u32);
                w.u32(snapshot.pending as u32);
                w.u32(snapshot.peak as u32);
                w.u64(snapshot.conflicts);
                w.u64(snapshot.remote_payload_bytes);
                w.u64(snapshot.remote_read_ns);
                w.u8(u8::from(snapshot.thread_cpu_clock));
                w.u32(snapshot.drivers.len() as u32);
                for usage in &snapshot.drivers {
                    w.str(&usage.tenant);
                    w.u32(usage.weight);
                    w.u64(usage.service_ns);
                    w.u32(usage.runnable as u32);
                }
                w.u32(snapshot.events.len() as u32);
                for e in &snapshot.events {
                    w.u64(e.sequence);
                    w.u64(e.elapsed_ns);
                    w.u64(e.ticket);
                    w.u64(e.job);
                    w.u64(e.stage);
                    w.str(&e.tenant);
                    w.u8(e.action as u8);
                    w.u32(e.occupied as u32);
                    w.u32(e.pending as u32);
                }
            }
            WireMessage::Ping { version } => {
                w.u8(Self::PING_TAG);
                w.u32(*version);
            }
            WireMessage::Pong {
                instance_id,
                cpu_cores,
                slot_capacity,
                active_tasks,
            } => {
                w.u8(Self::PONG_TAG);
                w.u32(PROTOCOL_VERSION);
                w.u64(*instance_id);
                w.u32(*cpu_cores);
                w.u32(*active_tasks);
                w.u32(*slot_capacity);
            }
            WireMessage::RunSinkStage {
                job_id,
                stage_id,
                worker_id,
                num_workers,
                run_id,
                plan,
                stage_scans,
                sink_credentials,
                incoming_shuffle,
                incoming_object_store_exchanges,
                incoming_exchanges,
                split_policy,
                memory_limit_bytes,
                deadline,
                max_scan_bytes,
                tenant,
            } => {
                w.u8(Self::RUN_SINK_STAGE_TAG);
                w.u64(*job_id);
                w.u64(*stage_id);
                w.u32(*worker_id as u32);
                w.u32(*num_workers as u32);
                w.str(run_id);
                encode_physical_plan(&mut w, plan);
                write_stage_scans(&mut w, stage_scans);
                write_storage_credentials(&mut w, sink_credentials);
                write_object_store_shuffle(&mut w, incoming_shuffle);
                w.write_slice(incoming_object_store_exchanges, |w, &eid| w.u64(eid));
                write_incoming_exchanges(&mut w, incoming_exchanges);
                write_stage_tail(
                    &mut w,
                    split_policy.as_ref(),
                    *memory_limit_bytes,
                    *deadline,
                    *max_scan_bytes,
                    tenant,
                );
            }
            WireMessage::SinkStageResult {
                task_path,
                progress,
                outcomes_json,
                profile,
                peak_memory_bytes,
                effective_memory_limit_bytes,
            } => {
                w.u8(Self::SINK_STAGE_RESULT_TAG);
                w.bytes(outcomes_json);
                encode_profile_node(&mut w, profile);
                w.u64(*peak_memory_bytes);
                w.opt_u64(*effective_memory_limit_bytes);
                write_stage_snapshot(&mut w, progress);
                w.write_opt(*task_path, write_task_path);
            }
            WireMessage::RunCompactionTask { job_id, task_json } => {
                w.u8(Self::RUN_COMPACTION_TASK_TAG);
                w.u64(*job_id);
                w.bytes(task_json);
            }
            WireMessage::CompactionTaskResult { outcome_json } => {
                w.u8(Self::COMPACTION_TASK_RESULT_TAG);
                w.bytes(outcome_json);
            }
            WireMessage::TakeExchangeChunks {
                job_id,
                exchange_id,
            } => {
                w.u8(Self::TAKE_EXCHANGE_CHUNKS_TAG);
                w.u64(*job_id);
                w.u64(*exchange_id);
            }
            WireMessage::RestoreExchangeChunks {
                job_id,
                exchange_id,
                chunks,
            } => {
                w.u8(Self::RESTORE_EXCHANGE_CHUNKS_TAG);
                w.u64(*job_id);
                w.u64(*exchange_id);
                w.write_slice(chunks, |w, (bucket, bytes)| {
                    w.u16(*bucket);
                    w.bytes(bytes);
                });
            }
            WireMessage::RestoredPrefix { count } => {
                w.u8(Self::RESTORED_PREFIX_TAG);
                w.u32(*count);
            }
            WireMessage::ExchangeChunks { chunks } => {
                w.u8(Self::EXCHANGE_CHUNKS_TAG);
                w.write_slice(chunks, |w, (bid, data)| {
                    w.u16(*bid);
                    w.bytes(data);
                });
            }
            WireMessage::OpenStreamExchange {
                job_id,
                exchange_id,
                expected_producers,
                credit_window_bytes,
            } => {
                w.u8(Self::OPEN_STREAM_EXCHANGE_TAG);
                w.u64(*job_id);
                w.u64(*exchange_id);
                w.u16(*expected_producers);
                w.u64(*credit_window_bytes);
            }
            WireMessage::FinishShuffleStream {
                job_id,
                exchange_id,
                producer_id,
            } => {
                w.u8(Self::FINISH_SHUFFLE_STREAM_TAG);
                w.u64(*job_id);
                w.u64(*exchange_id);
                w.u16(*producer_id);
            }
            WireMessage::PushShuffleBackpressure { retry_micros } => {
                w.u8(Self::PUSH_SHUFFLE_BACKPRESSURE_TAG);
                w.u32(*retry_micros);
            }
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
                w.u8(Self::COALESCE_SHUFFLE_SEGMENTS_TAG);
                w.u64(*job_id);
                w.u64(*exchange_id);
                w.u64(*output_attempt);
                w.u32(*output_fragment);
                w.u16(*num_buckets);
                w.write_slice(bucket_owners, |w, &o| w.u16(o));
                w.write_slice(input_runs, write_run);
                w.str(&object_store.shuffle_uri);
                write_storage_credentials(&mut w, &object_store.credentials);
                w.opt_u64(*memory_limit_bytes);
                w.opt_u64(deadline.remaining_ms());
            }
            WireMessage::CoalescedShuffleResult { runs } => {
                w.u8(Self::COALESCED_SHUFFLE_RESULT_TAG);
                w.write_slice(runs, write_run);
            }
        }
        if self.carries_layout() {
            w.u32(WORKER_LAYOUT);
        }
        w.buf
    }

    pub fn decode(data: &[u8]) -> exn::Result<Self, DistributedError> {
        let mut r = BufReader::new(data);
        let message = match r.u8()? {
            Self::OPEN_SHUFFLE_MUX_TAG => Ok(Self::OpenShuffleMux),
            Self::OPEN_SHUFFLE_MUX_ACK_TAG => Ok(Self::OpenShuffleMuxAck),
            Self::MUX_STREAM_OPEN_TAG => Ok(Self::MuxStreamOpen {
                stream: ShuffleStreamId::read(&mut r)?,
                producers: r.u16()?,
                receiver: r.u32()?,
            }),
            Self::CREDITED_CHUNK_TAG => Ok(Self::MuxShuffleChunk {
                stream: ShuffleStreamId::read(&mut r)?,
                sequence: r.u64()?,
                bucket: r.u16()?,
                bytes: r.bytes()?,
            }),
            Self::MUX_STREAM_FINISH_TAG => Ok(Self::MuxStreamFinish {
                stream: ShuffleStreamId::read(&mut r)?,
                sequence: r.u64()?,
            }),
            Self::MUX_STREAM_ABORT_TAG => Ok(Self::MuxStreamAbort {
                stream: ShuffleStreamId::read(&mut r)?,
            }),
            Self::MUX_GRANT_CREDIT_TAG => Ok(Self::MuxGrantCredit {
                stream: ShuffleStreamId::read(&mut r)?,
                credit_bytes: r.u64()?,
                acked_seq: r.u64()?,
            }),
            Self::MUX_STREAM_FINISH_ACK_TAG => Ok(Self::MuxStreamFinishAck {
                stream: ShuffleStreamId::read(&mut r)?,
            }),
            Self::MUX_STREAM_RESET_TAG => Ok(Self::MuxStreamReset {
                stream: ShuffleStreamId::read(&mut r)?,
                code: ErrorCode::from_u8(r.u8()?).ok_or_else(|| {
                    DistributedError::data_corruption("Unknown shuffle reset code")
                })?,
            }),
            Self::MUX_PING_TAG => Ok(Self::MuxPing),
            Self::MUX_PONG_TAG => Ok(Self::MuxPong),
            Self::PUSH_SHUFFLE_CHUNK_TAG => Ok(WireMessage::PushShuffleChunk {
                job_id: r.u64()?,
                exchange_id: r.u64()?,
                bucket_id: r.u16()?,
                chunk_bytes: r.bytes()?,
            }),
            Self::SHUFFLE_PROFILE_TAG => {
                use crate::metrics::shuffle::HASH_SAMPLE;
                use crate::metrics::shuffle::MAX_PEERS;
                use crate::metrics::shuffle::ShuffleEdge;
                use crate::metrics::shuffle::ShuffleProfile;
                let instance_id = r.u64()?;
                let active_tasks = r.u32()?;
                let mut edges = ShuffleProfile::default();
                let count = r.collection_len()?;
                if count > MAX_PEERS {
                    exn::bail!(DistributedError::data_corruption("Too many shuffle edges"));
                }
                for _ in 0..count {
                    let edge = ShuffleEdge {
                        exchange: r.u64()?,
                        sender: r.read_opt(BufReader::u32)?,
                        receiver: r.read_opt(BufReader::u32)?,
                    };
                    if edges
                        .edges
                        .insert(edge, read_shuffle_counters(&mut r)?)
                        .is_some()
                    {
                        exn::bail!(DistributedError::data_corruption("Duplicate shuffle edge"));
                    }
                }
                edges.omitted = read_shuffle_counters(&mut r)?;
                edges.omitted_edges.approximate = r.bool()?;
                let count = r.collection_len()?;
                if count > HASH_SAMPLE || edges.omitted_edges.approximate && count != HASH_SAMPLE {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid omitted-edge sample"
                    ));
                }
                for _ in 0..count {
                    edges.omitted_edges.insert(r.u64()?);
                }
                Ok(Self::ShuffleProfile {
                    instance_id,
                    active_tasks,
                    edges,
                })
            }
            // Reject older admissions before interpreting the version-specific fields.
            Self::OPEN_JOB_TAG if !data.ends_with(&WORKER_LAYOUT.to_le_bytes()) => {
                Err(DistributedError::data_corruption("Incompatible worker layout").into())
            }
            Self::OPEN_JOB_TAG => Ok(WireMessage::OpenJob {
                profile_shuffle: r.bool()?,
                job_id: r.u64()?,
                scan_credit: r.read_opt(|r| Ok((r.str()?, read_credit_endpoint(r)?)))?,
                read_limits: r.read_opt(read_limits)?.unwrap_or_default(),
            }),
            Self::CANCEL_JOB_TAG => Ok(WireMessage::CancelJob { job_id: r.u64()? }),
            Self::PUSH_SHUFFLE_ACK_TAG => Ok(WireMessage::PushShuffleAck),
            Self::RESULT_BATCH_TAG => Ok(Self::StageResultBatch {
                bytes: r.bytes()?.into(),
            }),
            Self::RESULT_CREDIT_TAG => Ok(Self::ResultCredit),
            Self::STOP_RESULT_STREAM_TAG => Ok(Self::StopResultStream),
            Self::RUN_STAGE_TAG => {
                let job_id = r.u64()?;
                let stage_id = r.u64()?;
                let worker_id = r.u32()? as usize;
                let num_workers = r.u32()? as usize;
                let plan = decode_physical_plan(&mut r)?;
                let stage_scans = read_stage_scans(&mut r)?;
                let outgoing = read_outgoing_exchange(&mut r)?;
                let incoming_shuffle = read_object_store_shuffle(&mut r)?;
                let incoming_object_store_exchanges = r.read_vec(BufReader::u64)?;
                let incoming_exchanges = read_incoming_exchanges(&mut r)?;
                let stream_results = match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => exn::bail!(DistributedError::data_corruption(
                        "Invalid result stream flag"
                    )),
                };
                let tail = read_stage_tail(&mut r)?;
                if stream_results && outgoing.is_some() {
                    exn::bail!(DistributedError::data_corruption(
                        "An exchange producer cannot also stream root results"
                    ));
                }
                Ok(WireMessage::RunStage {
                    stream_results,
                    job_id,
                    stage_id,
                    worker_id,
                    num_workers,
                    plan,
                    stage_scans,
                    outgoing,
                    incoming_shuffle,
                    incoming_object_store_exchanges,
                    incoming_exchanges,
                    split_policy: tail.split_policy,
                    memory_limit_bytes: tail.memory_limit_bytes,
                    deadline: tail.deadline,
                    max_scan_bytes: tail.max_scan_bytes,
                    tenant: tail.tenant,
                })
            }
            Self::CHARGE_SCAN_BYTES_TAG => Ok(WireMessage::ChargeScanBytes {
                job_id: r.u64()?,
                worker: r.str()?,
                bytes: r.u64()?,
                desired_bytes: r.u64()?,
                refund_bytes: r.u64()?,
            }),
            Self::SCAN_CREDIT_GRANTED_TAG => Ok(WireMessage::ScanCreditGranted {
                granted_bytes: r.u64()?,
            }),
            Self::STAGE_RESULT_TAG => Ok(WireMessage::StageResult {
                batches_bytes: r.bytes()?,
                profile: decode_profile_node(&mut r)?,
                peak_memory_bytes: r.u64()?,
                effective_memory_limit_bytes: r.opt_u64()?,
                bucket_stats: read_bucket_stats(&mut r)?,
                progress: read_stage_snapshot(&mut r)?,
                task_path: r.read_opt(read_task_path)?,
            }),
            Self::READ_STATIC_PROGRESS_TAG => {
                Ok(WireMessage::ReadStaticProgress { job_id: r.u64()? })
            }
            Self::STATIC_PROGRESS_TAG => Ok(WireMessage::StaticProgress {
                sample: read_stage_snapshot(&mut r)?,
            }),
            Self::CLEAR_JOB_TAG => Ok(WireMessage::ClearJob { job_id: r.u64()? }),
            Self::ACK_TAG => Ok(WireMessage::Ack),
            Self::ERROR_TAG => {
                let code = ErrorCode::from_u8(r.u8()?).ok_or_else(|| {
                    DistributedError::data_corruption("Unknown wire ErrorCode tag")
                })?;
                let message = r.str()?;
                let report = if r.remaining() > 0 {
                    Some(Box::new(decode_error_report(&mut r, code, &message)?))
                } else {
                    None
                };
                Ok(WireMessage::Error {
                    code,
                    message,
                    report,
                })
            }
            Self::SHUTDOWN_TAG => Ok(WireMessage::Shutdown),
            Self::PREPARE_PIPELINE_STAGE_TAG => {
                let job_id = r.u64()?;
                let stage_id = r.u64()?;
                let reserve = r.u8()? != 0;
                let tail = read_stage_tail(&mut r)?;
                Ok(WireMessage::PreparePipelineStage {
                    job_id,
                    stage_id,
                    reserve,
                    tenant: tail.tenant,
                    deadline: tail.deadline,
                })
            }
            Self::PIPELINE_BUSY_TAG => Ok(WireMessage::PipelineBusy),
            Self::READ_COMMITTED_CHUNK_TAG => Ok(WireMessage::ReadCommittedChunk {
                route: r.read_opt(|r| Ok((r.u64()?, r.u32()?, r.u32()?)))?,
                job: r.u64()?,
                attempt: r.u64()?,
                bucket: r.u16()?,
                seq: r.u64()?,
                feedback: r.read_opt(PeerLinkFeedback::read)?,
            }),
            Self::COMMITTED_CHUNK_TAG => Ok(WireMessage::CommittedChunk {
                bytes: r.bytes()?.into(),
            }),
            Self::READ_COMMITTED_CHUNKS_TAG => {
                let route = r.read_opt(|r| Ok((r.u64()?, r.u32()?, r.u32()?)))?;
                let job = r.u64()?;
                // Each key is a u64 attempt, a u16 bucket and a u64 chunk index.
                let count = r.collection_len_of(18)?;
                let mut keys = Vec::with_capacity(r.initial_capacity::<(u64, u16, u64)>(count));
                for _ in 0..count {
                    keys.push((r.u64()?, r.u16()?, r.u64()?));
                }
                let feedback = r.read_opt(PeerLinkFeedback::read)?;
                Ok(WireMessage::ReadCommittedChunks {
                    route,
                    job,
                    keys,
                    feedback,
                })
            }
            Self::COMMITTED_CHUNKS_TAG => {
                // Each chunk carries at least its u32 length prefix.
                let count = r.collection_len_of(size_of::<u32>())?;
                let mut chunks = Vec::with_capacity(r.initial_capacity::<ChunkPayload>(count));
                for _ in 0..count {
                    chunks.push(r.bytes()?.into());
                }
                Ok(WireMessage::CommittedChunks {
                    chunks,
                    send_profile: None,
                })
            }
            Self::READ_WORKER_SLOTS_TAG => Ok(WireMessage::ReadWorkerSlots { after: r.u64()? }),
            Self::WORKER_SLOTS_TAG => {
                use crate::distributed::slots::SlotEvent;
                use crate::distributed::slots::SlotSnapshot;
                let instance_id = r.u64()?;
                let elapsed_ns = r.u64()?;
                let capacity = r.u32()? as usize;
                let occupied = r.u32()? as usize;
                let pending = r.u32()? as usize;
                let peak = r.u32()? as usize;
                let conflicts = r.u64()?;
                let remote_payload_bytes = r.u64()?;
                let remote_read_ns = r.u64()?;
                let thread_cpu_clock = r.u8()? != 0;
                let count = r.collection_len()?;
                let mut drivers = Vec::new();
                for _ in 0..count {
                    drivers.push(DriverUsage {
                        tenant: r.str()?,
                        weight: r.u32()?,
                        service_ns: r.u64()?,
                        runnable: r.u32()? as usize,
                    });
                }
                let count = r.collection_len()?;
                if count > crate::distributed::slots::EVENT_HISTORY {
                    exn::bail!(DistributedError::data_corruption(
                        "Worker slot history exceeds the event limit"
                    ));
                }
                let mut events = Vec::with_capacity(count);
                for _ in 0..count {
                    events.push(SlotEvent {
                        sequence: r.u64()?,
                        elapsed_ns: r.u64()?,
                        ticket: r.u64()?,
                        job: r.u64()?,
                        stage: r.u64()?,
                        tenant: r.str()?,
                        action: crate::distributed::SlotAction::decode(r.u8()?).ok_or_else(
                            || DistributedError::data_corruption("Unknown worker slot action"),
                        )?,
                        occupied: r.u32()? as usize,
                        pending: r.u32()? as usize,
                    });
                }
                Ok(WireMessage::WorkerSlots {
                    instance_id,
                    snapshot: SlotSnapshot {
                        occupied,
                        pending,
                        elapsed_ns,
                        capacity,
                        peak,
                        conflicts,
                        remote_payload_bytes,
                        remote_read_ns,
                        thread_cpu_clock,
                        drivers,
                        events,
                    },
                })
            }
            Self::PING_TAG => Ok(WireMessage::Ping { version: r.u32()? }),
            Self::PONG_TAG => {
                let version = r.u32()?;
                if version != PROTOCOL_VERSION {
                    return Err(incompatible_version(version).into());
                }
                Ok(WireMessage::Pong {
                    instance_id: r.u64()?,
                    cpu_cores: r.u32()?,
                    active_tasks: r.u32()?,
                    slot_capacity: r.u32()?,
                })
            }
            // Earlier layouts carried worker-side catalog registration or omitted self-contained
            // stage scans / sink credentials / stage split policy / object-store shuffle specs.
            3
            | 11
            | 12
            | 13
            | 14
            | 15
            | 17
            | 18
            | 25
            | 26
            | 28
            | 29
            | 30
            | 31
            | 32
            | 33
            | 34
            | 35
            | 36
            | 40..=43 => Err(exn::Exn::new(DistributedError::data_corruption(
                "Distributed wire protocol changed; use matching worker and coordinator versions",
            ))),
            Self::RUN_SINK_STAGE_TAG => {
                let job_id = r.u64()?;
                let stage_id = r.u64()?;
                let worker_id = r.u32()? as usize;
                let num_workers = r.u32()? as usize;
                let run_id = r.str()?;
                let plan = decode_physical_plan(&mut r)?;
                let stage_scans = read_stage_scans(&mut r)?;
                let sink_credentials = read_storage_credentials(&mut r)?;
                let incoming_shuffle = read_object_store_shuffle(&mut r)?;
                let incoming_object_store_exchanges = r.read_vec(BufReader::u64)?;
                let incoming_exchanges = read_incoming_exchanges(&mut r)?;
                let tail = read_stage_tail(&mut r)?;
                Ok(WireMessage::RunSinkStage {
                    job_id,
                    stage_id,
                    worker_id,
                    num_workers,
                    run_id,
                    plan,
                    stage_scans,
                    sink_credentials,
                    incoming_shuffle,
                    incoming_object_store_exchanges,
                    incoming_exchanges,
                    split_policy: tail.split_policy,
                    memory_limit_bytes: tail.memory_limit_bytes,
                    deadline: tail.deadline,
                    max_scan_bytes: tail.max_scan_bytes,
                    tenant: tail.tenant,
                })
            }
            Self::AUTHENTICATE_TAG => Ok(WireMessage::Authenticate {
                token: crate::distributed::transport::RpcAuthToken::new(r.str()?),
            }),
            Self::SINK_STAGE_RESULT_TAG => Ok(WireMessage::SinkStageResult {
                outcomes_json: r.bytes()?,
                profile: decode_profile_node(&mut r)?,
                peak_memory_bytes: r.u64()?,
                effective_memory_limit_bytes: r.opt_u64()?,
                progress: read_stage_snapshot(&mut r)?,
                task_path: r.read_opt(read_task_path)?,
            }),
            Self::RUN_COMPACTION_TASK_TAG => Ok(WireMessage::RunCompactionTask {
                job_id: r.u64()?,
                task_json: r.bytes()?,
            }),
            Self::COMPACTION_TASK_RESULT_TAG => Ok(WireMessage::CompactionTaskResult {
                outcome_json: r.bytes()?,
            }),
            Self::TAKE_EXCHANGE_CHUNKS_TAG => Ok(WireMessage::TakeExchangeChunks {
                job_id: r.u64()?,
                exchange_id: r.u64()?,
            }),
            Self::RESTORE_EXCHANGE_CHUNKS_TAG => {
                let job_id = r.u64()?;
                let exchange_id = r.u64()?;
                let count = r.collection_len()?;
                if data.len() > Self::MAX_RESTORE_BYTES || count > Self::MAX_RESTORE_CHUNKS {
                    exn::bail!(DistributedError::data_corruption(
                        "Oversized exchange restore batch"
                    ));
                }
                let chunks = (0..count)
                    .map(|_| Ok((r.u16()?, r.bytes()?)))
                    .collect::<exn::Result<Vec<_>, DistributedError>>()?;
                Ok(Self::RestoreExchangeChunks {
                    job_id,
                    exchange_id,
                    chunks,
                })
            }
            Self::RESTORED_PREFIX_TAG => Ok(WireMessage::RestoredPrefix { count: r.u32()? }),
            Self::EXCHANGE_CHUNKS_TAG => Ok(WireMessage::ExchangeChunks {
                chunks: r.read_vec(|r| Ok((r.u16()?, r.bytes()?)))?,
            }),
            Self::OPEN_STREAM_EXCHANGE_TAG => Ok(WireMessage::OpenStreamExchange {
                job_id: r.u64()?,
                exchange_id: r.u64()?,
                expected_producers: r.u16()?,
                credit_window_bytes: r.u64()?,
            }),
            Self::FINISH_SHUFFLE_STREAM_TAG => Ok(WireMessage::FinishShuffleStream {
                job_id: r.u64()?,
                exchange_id: r.u64()?,
                producer_id: r.u16()?,
            }),
            Self::PUSH_SHUFFLE_BACKPRESSURE_TAG => Ok(WireMessage::PushShuffleBackpressure {
                retry_micros: r.u32()?,
            }),
            Self::COALESCE_SHUFFLE_SEGMENTS_TAG => {
                let job_id = r.u64()?;
                let exchange_id = r.u64()?;
                let output_attempt = r.u64()?;
                let output_fragment = r.u32()?;
                let num_buckets = r.u16()?;
                let bucket_owners = r.read_vec(BufReader::u16)?;
                let input_runs = r.read_vec(read_run)?;
                let shuffle_uri = r.str()?;
                let credentials = read_storage_credentials(&mut r)?;
                let memory_limit_bytes = r.opt_u64()?;
                let deadline = goose_vector::QueryDeadline::after_ms(r.opt_u64()?);
                Ok(WireMessage::CoalesceShuffleSegments {
                    job_id,
                    exchange_id,
                    output_attempt,
                    output_fragment,
                    num_buckets,
                    bucket_owners,
                    input_runs,
                    object_store: ObjectStoreShuffleSpec {
                        shuffle_uri,
                        credentials,
                    },
                    memory_limit_bytes,
                    deadline,
                })
            }
            Self::COALESCED_SHUFFLE_RESULT_TAG => Ok(WireMessage::CoalescedShuffleResult {
                runs: r.read_vec(read_run)?,
            }),
            t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
                "Unknown WireMessage tag {t}"
            )))),
        }?;
        if message.carries_layout()
            && (r.remaining() < size_of::<u32>() || r.u32()? != WORKER_LAYOUT)
        {
            exn::bail!(DistributedError::data_corruption(
                "Incompatible worker layout"
            ));
        }
        if r.remaining() != 0 {
            return Err(exn::Exn::new(DistributedError::data_corruption(
                "Unexpected bytes after the wire message",
            )));
        }
        Ok(message)
    }
}

const ERROR_REPORT_WIRE_VERSION: u8 = 1;

fn encode_error_report(w: &mut BufWriter, report: &ErrorReport) {
    let mut bounded = report.clone();
    bounded.enforce_bounds();
    w.u8(ERROR_REPORT_WIRE_VERSION);
    w.bool(bounded.truncated);
    w.write_opt(bounded.context.query_id.as_deref(), BufWriter::str);
    w.opt_u64(bounded.context.stage_id);
    w.opt_u64(bounded.context.attempt);
    w.write_opt(bounded.context.worker_id.as_deref(), BufWriter::str);
    w.write_opt(bounded.context.operator.as_deref(), BufWriter::str);
    w.u8(bounded.causes.len() as u8);
    for frame in &bounded.causes {
        w.u8(frame.code.as_u8());
        w.str(&frame.message);
        w.write_opt(frame.location.as_deref(), BufWriter::str);
    }
}

fn decode_error_report(
    r: &mut BufReader<'_>,
    code: ErrorCode,
    message: &str,
) -> exn::Result<ErrorReport, DistributedError> {
    let version = r.u8()?;
    if version != ERROR_REPORT_WIRE_VERSION {
        exn::bail!(DistributedError::data_corruption(format!(
            "Unsupported wire ErrorReport version {version}"
        )));
    }
    let truncated = r.bool()?;
    let context = ErrorContext {
        query_id: r.read_opt(BufReader::str)?,
        stage_id: r.opt_u64()?,
        attempt: r.opt_u64()?,
        worker_id: r.read_opt(BufReader::str)?,
        operator: r.read_opt(BufReader::str)?,
    };
    let count = usize::from(r.u8()?);
    if count > MAX_ERROR_CAUSE_FRAMES {
        exn::bail!(DistributedError::data_corruption(format!(
            "Wire ErrorReport cause count {count} exceeds limit {MAX_ERROR_CAUSE_FRAMES}"
        )));
    }
    let mut causes = Vec::with_capacity(count);
    for _ in 0..count {
        let frame_code = ErrorCode::from_u8(r.u8()?)
            .ok_or_else(|| DistributedError::data_corruption("Unknown wire ErrorFrame code"))?;
        let frame_msg = r.str()?;
        let location = r.read_opt(BufReader::str)?;
        causes.push(ErrorFrame {
            code: frame_code,
            message: frame_msg,
            location,
        });
    }
    let mut report = ErrorReport {
        code,
        category: code.category(),
        retryable: code.is_retryable(),
        message: message.to_owned(),
        context,
        causes,
        truncated,
    };
    report.enforce_bounds();
    Ok(report)
}

#[cfg(test)]
mod flow_wire_tests {
    use super::*;

    #[test]
    fn scan_credit_grant_has_a_distinct_tag() {
        let bytes = [85, 1, 0, 0, 0, 0, 0, 0, 0];
        let msg = WireMessage::decode(&bytes).unwrap();
        assert!(matches!(
            msg,
            WireMessage::ScanCreditGranted { granted_bytes: 1 }
        ));
        assert_eq!(msg.encode(), bytes);
    }

    #[test]
    fn static_progress_roundtrips_worker_resource_bytes() {
        let sample = goose_vector::WorkerScanSnapshot {
            cpu: Some((123_456_789, 8)),
            counters: [10, 20, 30, 40, 50],
            shards: Vec::new(),
            mem_bytes: 64 << 20,
            live_disk_bytes: 12 << 20,
            s3_bytes_read: 99 << 20,
            prefetch_bytes: 8 << 20,
        };
        let encoded = WireMessage::StaticProgress {
            sample: sample.clone(),
        }
        .encode();
        let WireMessage::StaticProgress { sample: decoded } =
            WireMessage::decode(&encoded).unwrap()
        else {
            panic!("expected StaticProgress");
        };
        assert_eq!(decoded.cpu, sample.cpu);
        assert_eq!(decoded.counters, sample.counters);
        assert_eq!(decoded.mem_bytes, sample.mem_bytes);
        assert_eq!(decoded.live_disk_bytes, sample.live_disk_bytes);
        assert_eq!(decoded.s3_bytes_read, sample.s3_bytes_read);
        assert_eq!(decoded.prefetch_bytes, sample.prefetch_bytes);
    }
}
