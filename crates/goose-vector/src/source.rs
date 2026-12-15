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

//! Pure I/O-agnostic scan source, extensible morsel, and sink/storage provider traits.
//!
//! Keeping these traits in `goose-vector` (which depends only on `goose-ir`, `exn`, and
//! `macroweave`) decouples `goose-exec` from `goose-io` so the execution engine remains
//! synchronous and completely free of `tokio`, `serde`, `arrow-*`, `parquet`, `opendal`, and
//! `cache2`.

use std::any::Any;
use std::fmt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;

use exn::Exn;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;

use crate::batch::RowVector;
use crate::bitmap::Bitmap;
use crate::error::VectorError;
use crate::runtime_filter::RuntimeFilter;
use crate::vector::FlatVector;
use crate::vector::Vector;

/// Structured storage, scan, sink, and cache error carrying a typed [`ErrorCode`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoError {
    pub code: ErrorCode,
    pub message: String,
}

#[derive(Debug)]
struct PublishedSinkOutput;

impl std::fmt::Display for PublishedSinkOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("New sink files have been published")
    }
}
impl std::error::Error for PublishedSinkOutput {}

impl IoError {
    /// Keep published output when removal of superseded files failed.
    pub fn after_sink_publication(error: exn::Exn<Self>) -> exn::Exn<Self> {
        let report = Self::new(
            error.code,
            format!(
                "New sink files published; old file cleanup incomplete: {}",
                error.message
            ),
        );
        error.raise(PublishedSinkOutput).raise(report)
    }

    pub fn sink_output_published(error: &exn::Exn<Self>) -> bool {
        fn published(frame: &exn::Frame) -> bool {
            frame.error().is::<PublishedSinkOutput>() || frame.children().iter().any(published)
        }
        published(error.frame())
    }

    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DataCorruption, message)
    }

    pub fn table_not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TableNotFound, message)
    }

    pub fn cas_conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::CasConflict, message)
    }

    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AccessDenied, message)
    }

    pub fn auth_required(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AuthRequired, message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidSql, message)
    }

    pub fn type_mismatch(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TypeMismatch, message)
    }

    pub fn overflow(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Overflow, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn from_vector(err: Exn<VectorError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }
}

impl From<IrError> for IoError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for IoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IoError {}

/// Wire tag for `EncodedStageScan` carrying a native [`MemoryTableSource`] payload.
pub const STAGE_SOURCE_KIND_MEMORY: u8 = 1;
/// Wire tag for `EncodedStageScan` carrying a [`WorkerStorageProvider`]-decoded I/O payload.
pub const STAGE_SOURCE_KIND_IO: u8 = 2;

/// Serde-free wire representation of a single scoped storage credential grant:
/// `(location_prefix, sorted_key_value_pairs, optional_expiry_epoch_ms)`.
pub type WireGrantEntry = (String, Vec<(String, String)>, Option<i64>);

/// Exact data file counts from static scan predicates, before runtime filters or split planning.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlannedFilePruning {
    pub pruned_files: usize,
    pub total_files: usize,
}

#[derive(Debug, Clone, Default)]
pub struct ScanPlanStats {
    pub total_files: usize,
    pub pruned_files: usize,
    /// Both file counters are lower bounds when a skipped manifest has no live data count.
    pub file_counts_incomplete: bool,
    pub total_row_groups: usize,
    pub pruned_row_groups: usize,
    pub bytes_scanned: u64,
}

/// Replace a source output with its exclusively observed literal member path.
#[derive(Clone, Debug)]
pub struct VariantLeaf {
    pub output: usize,
    pub path: Arc<[String]>,
    pub text: bool,
}

impl VariantLeaf {
    /// The first leaf replaces its exclusively used root. More leaves from the
    /// same root follow all original fields, preserving every other binding.
    pub fn projected_schema(leaves: &[Self], mut schema: Schema) -> Option<(Schema, Vec<usize>)> {
        if leaves.is_empty() {
            return Some((schema, Vec::new()));
        }
        let mut seen = vec![false; schema.len()];
        let mut slots = Vec::with_capacity(leaves.len());
        for leaf in leaves {
            let slot = if std::mem::replace(seen.get_mut(leaf.output)?, true) {
                let slot = schema.len();
                let mut name = format!("__goose_variant_leaf_{slot}");
                while schema.index_of(&name).is_some() {
                    name.push('_');
                }
                schema
                    .fields
                    .push(goose_ir::Field::new(name, leaf.data_type(), true));
                slot
            } else {
                let field = &mut schema.fields[leaf.output];
                field.data_type = leaf.data_type();
                field.nullable = true;
                leaf.output
            };
            slots.push(slot);
        }
        Some((schema, slots))
    }

    pub fn data_type(&self) -> goose_ir::DataType {
        if self.text {
            goose_ir::DataType::Utf8
        } else {
            goose_ir::DataType::Variant
        }
    }
}

/// Waker callback registered by the executor thread pool on an asynchronous I/O signal.
pub trait IoSignalWaker: Send + Sync {
    fn wake(&self);
}

/// Generation-counted asynchronous I/O readiness signal implemented by storage backends
/// (`goose-io`) and subscribed to by executor pools (`goose-exec`) without coupling
/// `goose-vector` to `parking_lot` or `tokio`.
pub trait IoWakeSignal: Send + Sync {
    fn generation(&self) -> u64;
    /// Subscribes `waker` if `self.generation() == observed`, returning `true` if parked
    /// and `false` if the generation already advanced before subscription completed.
    fn subscribe(&self, waker: Arc<dyn IoSignalWaker>, observed: u64) -> bool;
}

/// Single-probe readiness state of a scheduled [`IoMorsel`].
pub enum MorselIoState {
    Ready,
    Pending(Option<(Arc<dyn IoWakeSignal>, u64)>),
}

/// Non-blocking step outcome of a cooperative [`MorselBatchCursor`] state machine.
pub enum MorselPoll {
    /// Emitted one decoded batch; call `poll_next_batch` again for subsequent batches.
    Batch(RowVector),
    /// Waiting on an in-flight asynchronous I/O operation (e.g. Phase-1 column prefetch
    /// or Phase-2 late-materialization projection column fetch). Never blocks the caller
    /// OS thread; `signal` fires as soon as the bytes land in memory.
    PendingIo {
        signal: Arc<dyn IoWakeSignal>,
        observed: u64,
    },
    /// Morsel exhausted cleanly.
    Done,
}

/// Resumable cooperative state-machine cursor streaming one [`RowVector`] batch per step
/// from a scan split without blocking physical executor threads on asynchronous I/O.
pub trait MorselBatchCursor: Send {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError>;
}

/// Extension seam allowing storage backends (`goose-io` Parquet/Iceberg, or custom third-party
/// connectors) to pass backend-specific scan splits through `goose-exec` without coupling the
/// execution engine to any concrete file format crate.
pub trait CustomMorsel: Any + fmt::Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    /// Hints which exact keys can be observed in each Variant object column of the scan
    /// output. Other columns and unlisted roots must be read in full.
    fn project_variant_fields(&mut self, _fields: &[(usize, Arc<[String]>)]) {}

    /// Exact nested object-member paths observable in each output column.
    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        let keys = fields
            .iter()
            .filter_map(|(col, paths)| {
                if paths.iter().any(Vec::is_empty) {
                    return None;
                }
                let keys = paths
                    .iter()
                    .filter_map(|p| p.first().cloned())
                    .collect::<Vec<_>>();
                Some((*col, Arc::from(keys)))
            })
            .collect::<Vec<_>>();
        self.project_variant_fields(&keys);
    }

    /// Accepts distinct leaf requests for one source column using the layout in
    /// `VariantLeaf::projected_schema`.
    fn supports_sibling_variant_leaves(&self) -> bool {
        false
    }

    fn with_variant_leaves(&self, _leaves: &[VariantLeaf]) -> Option<Arc<dyn CustomMorsel>> {
        None
    }

    /// A claimed split may already have an asynchronous read in flight. Returning true
    /// lets a scheduled driver yield its CPU slot until that input can be consumed.
    fn waiting_for_io(&self) -> bool {
        self.pending_io_signal().is_some()
    }

    /// If an asynchronous I/O read for this split is currently in flight, returns the
    /// readiness signal and generation observed prior to checking completion so the
    /// executor pool can wake event-driven instead of timer-polling.
    fn pending_io_signal(&self) -> Option<(Arc<dyn IoWakeSignal>, u64)> {
        None
    }

    /// Combined single-probe readiness state supporting both event-driven [`IoWakeSignal`]
    /// notifications and custom unnotified [`Self::waiting_for_io`] splits.
    fn io_state(&self) -> MorselIoState {
        if let Some(sig) = self.pending_io_signal() {
            MorselIoState::Pending(Some(sig))
        } else if self.waiting_for_io() {
            MorselIoState::Pending(None)
        } else {
            MorselIoState::Ready
        }
    }

    fn estimated_rows(&self) -> usize {
        0
    }
    /// Projected storage bytes attributed to completing this row range.
    fn planned_scan_bytes(&self) -> Option<u64> {
        None
    }

    /// Reservation hint for a local lookahead read, including physical read padding.
    /// Separate from the logical scan progress charged for this split.
    fn local_prefetch_bytes(&self) -> Option<u64> {
        self.planned_scan_bytes()
    }

    /// Estimated storage bytes for this split, from resident range metadata.
    fn estimated_storage_bytes(&self) -> Option<u64> {
        None
    }

    /// Optional stable key identifying the underlying file/object for locality-aware split
    /// scheduling (e.g., Rendezvous hashing across workers).
    fn locality_key(&self) -> Option<&str> {
        None
    }
    /// Offset within the storage unit, for a stage with fewer units than workers.
    fn locality_offset(&self) -> u64 {
        0
    }
    /// Optional sub-unit index within `locality_key` (e.g., Parquet row group index).
    fn locality_sub_id(&self) -> u64 {
        0
    }

    /// Requests that projected `Decimal(p <= 18, s)` output slots in `output_slots` be emitted
    /// directly as 64-bit `FlatVector::Int64` (or `Vector::Dictionary`) without widening to
    /// 16-byte `FlatVector::Decimal128` when consumed by narrow-aware operators.
    fn with_narrow_decimal_outputs(
        &self,
        _output_slots: &[usize],
    ) -> Option<Arc<dyn CustomMorsel>> {
        None
    }

    /// Fuses ungrouped fixed-width / narrow-decimal `COUNT / SUM / MIN / MAX` aggregations
    /// directly into the morsel cursor so each morsel emits a 1-row partial-state `RowVector`
    /// matching `partial_schema` from compressed pages and page-index metadata.
    fn with_pushed_aggregates(
        &self,
        _aggs: &[ScanAggSpec],
        _partial_schema: Arc<Schema>,
    ) -> Option<Arc<dyn CustomMorsel>> {
        None
    }
}

/// Literal adjustment applied to the right operand of a fused scan product `SUM(a * (k ± b))`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanAggAdjOp {
    Add,
    ConstSub,
    SubConst,
}

/// Logical aggregate operation pushed into a storage morsel cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanAggOp {
    CountStar,
    CountCol {
        output_slot: usize,
    },
    SumCol {
        output_slot: usize,
    },
    MinCol {
        output_slot: usize,
    },
    MaxCol {
        output_slot: usize,
    },
    /// `SUM(left * right)` or `SUM(left * (k ± right))` over 64-bit integer / narrow decimal
    /// inputs.
    SumAdjustedProduct {
        left_slot: usize,
        right_slot: usize,
        right_adj: Option<(ScanAggAdjOp, i64)>,
    },
}

/// Partial-state column encoding emitted by a pushed scan aggregate to feed `HashAggMode::Final`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanAggStateKind {
    /// Single non-null `Int64` count column.
    CountI64,
    /// Two nullable `Int64` columns `(lo, hi)` representing a signed `i128` partial sum.
    SignedIntSum2,
    /// Single nullable `Decimal128(precision, scale)` partial sum column.
    DecimalSum1 { precision: u8, scale: i8 },
    /// Three non-null columns `(count: Int64, low: Decimal(38, scale), high: Decimal(38, 0))`
    /// matching `WideDecimal::parts` (`RADIX = 10^19`).
    WideDecimalSum3 { scale: i8 },
    /// Single nullable scalar extremum column of `output_type`.
    MinMaxScalar { output_type: goose_ir::DataType },
}

/// One aggregate expression pushed into a storage scan morsel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanAggSpec {
    pub op: ScanAggOp,
    pub state_kind: ScanAggStateKind,
}

#[derive(Debug, Clone)]
pub struct MemoryMorsel {
    pub batches: Arc<Vec<RowVector>>,
    pub batch_idx: usize,
    pub offset: usize,
    pub len: usize,
    pub projection: Option<Vec<usize>>,
    pub full_schema: Schema,
}

#[derive(Debug, Clone)]
pub enum IoMorsel {
    Memory(MemoryMorsel),
    Custom(Arc<dyn CustomMorsel>),
}

impl IoMorsel {
    pub fn custom<T: CustomMorsel + 'static>(morsel: T) -> Self {
        Self::Custom(Arc::new(morsel))
    }

    pub fn downcast_custom<T: CustomMorsel + 'static>(&self) -> Option<&T> {
        match self {
            Self::Custom(m) => m.as_any().downcast_ref::<T>(),
            Self::Memory(_) => None,
        }
    }

    pub fn waiting_for_io(&self) -> bool {
        matches!(self, Self::Custom(morsel) if morsel.waiting_for_io())
    }

    pub fn pending_io_signal(&self) -> Option<(Arc<dyn IoWakeSignal>, u64)> {
        match self {
            Self::Custom(morsel) => morsel.pending_io_signal(),
            Self::Memory(_) => None,
        }
    }

    pub fn io_state(&self) -> MorselIoState {
        match self {
            Self::Custom(morsel) => morsel.io_state(),
            Self::Memory(_) => MorselIoState::Ready,
        }
    }

    /// Physical storage work for this range, if the source exposes it.
    pub fn planned_scan_bytes(&self) -> Option<u64> {
        match self {
            Self::Custom(split) => split.planned_scan_bytes(),
            Self::Memory(_) => None,
        }
    }

    /// Estimated local lookahead buffer space, before the driver applies its cap.
    pub fn local_prefetch_bytes(&self) -> Option<u64> {
        match self {
            Self::Custom(split) => split.local_prefetch_bytes(),
            Self::Memory(_) => None,
        }
    }

    pub fn estimated_rows(&self) -> usize {
        match self {
            Self::Memory(m) => m.len,
            Self::Custom(m) => m.estimated_rows(),
        }
    }

    pub fn locality_key(&self) -> Option<(&str, u64)> {
        match self {
            Self::Memory(_) => None,
            Self::Custom(m) => m.locality_key().map(|k| (k, m.locality_sub_id())),
        }
    }

    pub fn with_narrow_decimal_outputs(&self, output_slots: &[usize]) -> Option<Self> {
        match self {
            Self::Custom(m) => m
                .with_narrow_decimal_outputs(output_slots)
                .map(Self::Custom),
            Self::Memory(_) => None,
        }
    }

    pub fn with_pushed_aggregates(
        &self,
        aggs: &[ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Option<Self> {
        match self {
            Self::Custom(m) => m
                .with_pushed_aggregates(aggs, partial_schema)
                .map(Self::Custom),
            Self::Memory(_) => None,
        }
    }
}

/// A query-local source that discovers independent morsels while consuming its input.
pub trait MorselCursor: Send + Sync {
    fn project_variant_paths(&mut self, _fields: &[(usize, Arc<[Vec<String>]>)]) {}

    /// Accepts distinct leaf requests for one source column using the layout in
    /// `VariantLeaf::projected_schema`.
    fn supports_sibling_variant_leaves(&self) -> bool {
        false
    }

    /// Applies a schema-changing projection to all future splits, or declines it atomically.
    fn project_variant_leaves(&mut self, _leaves: &[VariantLeaf]) -> bool {
        false
    }

    fn estimated_splits(&self) -> usize;

    /// A claim transfers one morsel and its buffered byte count. Driver zero alone visits source
    /// order.
    fn next(
        &self,
        driver: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError>;
}

pub enum ScanMorsels {
    Fixed(Vec<IoMorsel>),
    Deferred(Box<dyn MorselCursor>),
}

/// Chooses a distributed worker's files from a stage's listing of `(name, stored bytes)`
/// pairs: whether the worker owns each one, or `None` to decline the listing.
pub type FileOwners<'a> = dyn FnMut(&[(&str, u64)]) -> Option<Vec<bool>> + 'a;

pub trait TableSource: Send + Sync {
    /// An unbounded scan can be repeated within a query with identical logical
    /// rows, in any order. One-shot and mutable sources must keep the default.
    fn supports_stable_rescan(&self) -> bool {
        false
    }

    /// Splits expose stable immutable storage ranges shared by all stage participants.
    fn prefers_cache_affinity(&self) -> bool {
        false
    }

    /// Local file ranges can use the same kernel page cache on a shared host.
    fn host_page_cache(&self) -> bool {
        false
    }

    /// Row count of a seekable fixed scan, or zero for an indivisible range. Ordered
    /// scans and sources without disjoint, seekable ranges retain one owner.
    fn scan_tail_rows(&self, _split: &IoMorsel) -> usize {
        0
    }

    /// Divide only unread work. Children must cover the input once with no shared
    /// reader cursor, speculative I/O, or repeated input column pages.
    fn split_scan_tail(
        &self,
        _split: &IoMorsel,
        _grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        Ok(None)
    }

    /// Downcast handle so catalog layers can inspect concrete source metadata without maintaining
    /// shadow maps.
    fn as_any(&self) -> &dyn Any;

    /// Optional wire-serializable storage credentials for forwarding to remote workers.
    fn storage_credentials_wire(&self) -> Vec<WireGrantEntry> {
        Vec::new()
    }

    /// Encodes a compact, self-contained, pre-pruned stage scan payload for shipping directly
    /// inside `WireMessage::RunStage*` / `RunSinkStage*` so remote workers need zero catalog
    /// state, zero manifest reads, and zero REST catalog calls.
    ///
    /// Returning `Ok(None)` indicates the source cannot be serialized for distributed execution.
    fn encode_stage_source(&self, _filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        Ok(None)
    }

    fn name(&self) -> &str;
    fn schema(&self) -> &Schema;
    /// Physical and virtual columns addressable by an explicit scan projection.
    fn scan_schema(&self) -> &Schema {
        self.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64>;

    /// Optional EXPLAIN detail for a selected scan. Only bounded metadata reads are permitted.
    /// Return None when the complete counts cannot be established without opening data files.
    fn planned_file_pruning(
        &self,
        _filters: &[Expr],
    ) -> exn::Result<Option<PlannedFilePruning>, IoError> {
        Ok(None)
    }

    /// Source bytes for the requested input columns in surviving storage units, when known
    /// from resident metadata. The projection includes columns used only by predicates.
    fn estimated_scan_input_bytes(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
    ) -> Option<u64> {
        None
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        None
    }

    /// Inclusive bounds for a non-null signed integer output column of this exact split.
    /// Implement only for replayable, immutable input. Local grouping validates the observed
    /// keys and replays the ordinary scan if a certificate is contradicted.
    fn replayable_integer_bounds(&self, _morsel: &IoMorsel, _output: usize) -> Option<(i64, i64)> {
        None
    }

    /// A known upper bound before filtering, obtained without extra reads.
    fn row_count_upper_bound(&self) -> Option<u64> {
        None
    }

    /// Prepare optional statistics for the bound query before the optimizer looks them up.
    fn prepare_statistics(&self) -> exn::Result<(), IoError> {
        Ok(())
    }

    /// Reasons why a prepared snapshot could not use some of its optional statistics.
    fn ignored_statistics(&self) -> &[&'static str] {
        &[]
    }

    /// Inclusive non-NULL integer bounds certified for the complete bound source.
    fn integer_bounds(&self, _column: &str) -> Option<(i128, i128)> {
        None
    }

    /// Marginal statistics from resident metadata. Planning must never open a file here.
    fn column_stats(&self, _column: &str) -> Option<goose_ir::ColumnStatistics> {
        None
    }

    /// Estimated matching rows for an equality, using only resident split statistics.
    fn estimated_equality_rows(
        &self,
        _column: &str,
        _value: &goose_ir::ScalarValue,
    ) -> Option<f64> {
        None
    }

    /// Estimated decoded bytes for a projected column before filtering. Compressed or
    /// dictionary-encoded storage size is not a substitute for decoded payload size.
    fn estimated_decoded_column_bytes(&self, _index: usize) -> Option<u64> {
        None
    }

    fn distinct_estimate(&self, column: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        self.column_stats(column)
            .and_then(|s| s.distinct_count)
            .or_else(|| {
                self.estimated_distinct_count(column).map(|value| {
                    goose_ir::stats::Estimate::Point {
                        value,
                        source: goose_ir::stats::Provenance::Unspecified,
                    }
                })
            })
    }

    /// Domain of a key in an ordinary equality join, excluding NULL when known.
    fn equi_join_distinct_estimate(&self, column: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        self.distinct_estimate(column)
    }

    /// Estimated number of different values, when the source has column statistics.
    fn estimated_distinct_count(&self, column: &str) -> Option<u64> {
        self.column_stats(column)?
            .distinct_count
            .map(goose_ir::stats::Estimate::costing_value)
    }

    /// Returns `true` when this `TableSource` can be serialized into a distributed stage scan
    /// payload (`encode_stage_source`) and executed across remote workers.
    fn supports_distributed_scan(&self) -> bool {
        false
    }

    /// Returns true if this `TableSource` guarantees exact evaluation of `expr` inside
    /// `read_morsel` (both native and fallback paths), even when filter-only columns are
    /// omitted from `projection`.
    fn supports_exact_filter(&self, _expr: &Expr) -> bool {
        false
    }

    /// Returns true if this `TableSource` guarantees exact evaluation of an exact
    /// `RuntimeFilter` inside `read_morsel`, even when the filtered column is omitted
    /// from `projection`.
    fn supports_exact_runtime_filter(&self, _rf: &RuntimeFilter) -> bool {
        false
    }

    /// Returns true if `read_morsel` can evaluate `filters` / `runtime_filters` against
    /// columns not present in `projection`, avoiding materializing filter-only columns.
    fn supports_unprojected_filters(&self) -> bool {
        false
    }

    /// Returns true when distributed split scans should charge `bytes_scanned` from each
    /// shard's retained `IoMorsel::planned_scan_bytes()` rather than keeping the source-level
    /// total on shard 0. Sources whose range weights exclude file overhead (such as text
    /// headers) or are partially unpopulated keep the default `false`.
    fn split_scan_bytes_from_ranges(&self) -> bool {
        false
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError>;

    /// An admission hint. Streaming sources can estimate without reading records.
    fn estimated_split_count(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<usize, IoError> {
        self.plan_morsels(projection, filters, morsel_size)
            .map(|(splits, _)| splits.len())
    }

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        if runtime_filters.is_empty() {
            return self.plan_morsels(projection, filters, morsel_size);
        }
        let mut combined = filters.to_vec();
        for rf in runtime_filters {
            combined.push(rf.to_zone_map_expr_for_schema(self.schema()));
        }
        self.plan_morsels(projection, &combined, morsel_size)
    }

    /// A source with splittable row groups may combine nearby morsels once enough
    /// independent groups survive pruning to feed the available drivers.
    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        _drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_with_runtime_filters(projection, filters, runtime_filters, morsel_size)
    }

    /// Local execution can discover splits on demand. Distributed dispatch needs stable indices.
    fn plan_local_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(ScanMorsels, ScanPlanStats), IoError> {
        let (splits, stats) = self.plan_morsels_for_drivers(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            drivers,
        )?;
        Ok((ScanMorsels::Fixed(splits), stats))
    }

    /// Plans a distributed worker's share of a scan whose owners are chosen per whole file,
    /// before any file is opened.
    ///
    /// The source lists each file that a scan under `filters` and the first `shared_filters`
    /// of `runtime_filters`, which every worker of the stage holds, may read. Each entry is
    /// a `(name, stored bytes)` pair that every worker derives identically. `assign` returns
    /// whether this worker owns each listed file, or `None` to decline. The source then
    /// opens and plans only the owned files, under all `runtime_filters`. Each worker reports
    /// its own pruning, row groups and bytes. Only the owner of the first listed file reports
    /// files excluded from the shared listing. Returns `None` when the source cannot list whole
    /// files before opening them or `assign` declines, and the caller plans and places the
    /// splits itself.
    #[expect(
        clippy::too_many_arguments,
        reason = "extends `plan_morsels_for_drivers` with the stage's shared filters and file owners"
    )]
    fn plan_worker_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        shared_filters: usize,
        morsel_size: usize,
        drivers: usize,
        assign: &mut FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let _ = (
            projection,
            filters,
            runtime_filters,
            shared_filters,
            morsel_size,
            drivers,
            assign,
        );
        Ok(None)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError>;

    /// Emits decoded batches until the consumer stops or the morsel is exhausted.
    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        _max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        for batch in self.read_morsel(morsel, batch_size)? {
            if !on_batch(batch)? {
                break;
            }
        }
        Ok(())
    }

    /// Opens a resumable batch-by-batch cooperative state-machine cursor for `morsel`,
    /// enabling mid-morsel elapsed-time quantum yielding and non-blocking multi-phase I/O.
    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        let _ = (morsel, batch_size, max_window_bytes);
        Ok(None)
    }

    /// Start lookahead for the retained splits after worker ownership is known.
    fn arm_morsels(&self, _morsels: &[IoMorsel]) {}

    /// Optional hint allowing the source to release prefetched data associated with a morsel
    /// (for example when a query hits `LIMIT` early or is cancelled).
    fn release_morsel(&self, _morsel: &IoMorsel) {}

    /// Creates up to `num_drivers` driver-local asynchronous scan prefetchers (for example backed
    /// by Linux `io_uring`), each owned exclusively by one scan driver across quanta.
    ///
    /// Probing once per scan allows the source to share per-file cold/warm decisions across all
    /// drivers without repeating non-blocking page-cache probes per driver.
    /// Returns an empty `Vec` when local prefetching is disabled or unsupported.
    fn create_local_prefetchers(&self, _num_drivers: usize) -> Vec<Box<dyn LocalScanPrefetcher>> {
        Vec::new()
    }
}

/// Driver-local asynchronous I/O prefetch context owned exclusively by a single scan driver.
///
/// Implementations must be `Send` so drivers can yield and resume across worker threads in
/// quantum-scheduled execution without sharing an underlying ring across threads.
pub trait LocalScanPrefetcher: Send {
    /// Submits non-blocking asynchronous reads for `morsel` up to `budget_bytes` and returns an
    /// opaque handle for [`Self::read_morsel_streaming`], or `None` if lookahead is skipped.
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>>;

    /// Streams decoded batches for `morsel`, consuming any prefetched bytes from `handle` and
    /// optionally batching remaining on-demand reads on the same driver-local ring.
    fn read_morsel_streaming(
        &mut self,
        source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError>;

    /// Opens a resumable cooperative batch cursor consuming any prefetched `handle`.
    /// Leaves `handle` untouched when returning `Ok(None)`.
    fn open_morsel_cursor(
        &mut self,
        source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        let _ = (source, morsel, handle, batch_size, max_window_bytes);
        Ok(None)
    }

    /// Cancels and drains any in-flight reads tied to `handle` when a prefetched morsel will not
    /// be consumed (for example due to `LIMIT`, cancellation, or an error in an earlier morsel).
    fn discard(&mut self, handle: Box<dyn Any + Send>);
}

/// Pure in-memory [`TableSource`] usable directly by `goose-exec` without `goose-io`.
pub struct MemoryTableSource {
    name: String,
    schema: Schema,
    batches: Arc<Vec<RowVector>>,
    decoded_column_bytes: Vec<u64>,
    integer_bounds: Vec<OnceLock<Option<(i128, i128)>>>,
    distributed_scan: bool,
}

impl MemoryTableSource {
    pub fn new(name: impl Into<String>, schema: Schema, batches: Vec<RowVector>) -> Self {
        let compacted: Vec<RowVector> = batches
            .into_iter()
            .map(|b| b.compact())
            .filter(|b| b.num_rows > 0)
            .collect();
        let mut decoded_column_bytes = vec![0u64; schema.len()];
        for batch in &compacted {
            for (bytes, column) in decoded_column_bytes.iter_mut().zip(&batch.columns) {
                *bytes = bytes.saturating_add(column.decoded_bytes() as u64);
            }
        }
        Self {
            name: name.into(),
            integer_bounds: vec![OnceLock::new(); schema.len()],
            schema,
            batches: Arc::new(compacted),
            decoded_column_bytes,
            distributed_scan: false,
        }
    }

    /// Allow shipping these batches to workers only when the whole table fits
    /// the caller's remaining per-worker budget. No second encoded copy is kept.
    pub fn with_stage_budget(mut self, remaining: &mut usize) -> Self {
        // Uncompressed row vector chunks have a u32 count and a u32 length per frame.
        let mut bytes = size_of::<u32>();
        for batch in self.batches.iter() {
            bytes = bytes
                .saturating_add(size_of::<u32>())
                .saturating_add(crate::GooseFrame::encoded_size_bound(batch));
            if bytes > *remaining {
                return self;
            }
        }
        if let Some(rest) = remaining.checked_sub(bytes) {
            *remaining = rest;
            self.distributed_scan = true;
        }
        self
    }

    /// The compacted batches retained by this in-memory table.
    pub fn batches(&self) -> &[RowVector] {
        &self.batches
    }

    /// Decodes a [`MemoryTableSource`] previously serialized by
    /// [`TableSource::encode_stage_source`].
    pub fn decode_stage_source(
        name: impl Into<String>,
        schema: Schema,
        payload: &[u8],
    ) -> exn::Result<Self, IoError> {
        let batches =
            crate::serialize::decode_row_vector_chunk(payload).map_err(IoError::from_vector)?;
        Ok(Self::new(name, schema, batches))
    }
}

impl TableSource for MemoryTableSource {
    fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
        let index = self.schema.index_of(column)?;
        if !self.schema.field(index).data_type.is_integer() {
            return None;
        }
        *self.integer_bounds[index].get_or_init(|| {
            self.batches
                .iter()
                .flat_map(|batch| {
                    let values = &batch.columns[index];
                    (0..batch.num_rows).filter_map(move |row| values.get_scalar(row).as_integer())
                })
                .map(|n| (n, n))
                .reduce(|(lo, hi), (a, b)| (lo.min(a), hi.max(b)))
        })
    }

    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn supports_distributed_scan(&self) -> bool {
        self.distributed_scan
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        match split {
            IoMorsel::Memory(m)
                if m.projection
                    .as_ref()
                    .map_or_else(|| !m.full_schema.is_empty(), |p| !p.is_empty()) =>
            {
                m.len
            }
            _ => 0,
        }
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let IoMorsel::Memory(m) = split else {
            return Ok(None);
        };
        let half = m.len / 2;
        if half < grain.max(1) || self.scan_tail_rows(split) == 0 {
            return Ok(None);
        }
        let (mut head, mut tail) = (m.clone(), m.clone());
        head.len = half;
        tail.offset += half;
        tail.len -= half;
        Ok(Some((IoMorsel::Memory(head), IoMorsel::Memory(tail))))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn encode_stage_source(&self, _filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        Ok(Some(crate::serialize::encode_row_vector_chunk(
            &self.batches,
        )))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.decoded_column_bytes.get(index).copied()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        let total: usize = self.batches.iter().map(|b| b.approx_memory_bytes()).sum();
        Some(total as u64)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        let total: usize = self.batches.iter().map(|b| b.num_rows).sum();
        Some(goose_ir::stats::Estimate::Exact {
            value: total as u64,
            source: goose_ir::stats::Provenance::MemoryBatches,
        })
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        self.estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value)
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let m_size = morsel_size.max(1);
        let proj_opt = projection.map(|p| p.to_vec());
        let mut morsels = Vec::new();
        for (batch_idx, batch) in self.batches.iter().enumerate() {
            let mut offset = 0usize;
            while offset < batch.num_rows {
                let len = (batch.num_rows - offset).min(m_size);
                morsels.push(IoMorsel::Memory(MemoryMorsel {
                    batches: Arc::clone(&self.batches),
                    batch_idx,
                    offset,
                    len,
                    projection: proj_opt.clone(),
                    full_schema: self.schema.clone(),
                }));
                offset += len;
            }
        }
        let stats = ScanPlanStats {
            total_files: 1,
            total_row_groups: self.batches.len(),
            bytes_scanned: self.estimated_size_bytes().unwrap_or(0),
            ..Default::default()
        };
        Ok((morsels, stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let IoMorsel::Memory(mm) = morsel else {
            exn::bail!(IoError::internal(
                "MemoryTableSource received non-Memory morsel"
            ));
        };
        let b_size = batch_size.max(1);
        let src = &mm.batches[mm.batch_idx];
        let proj_schema = match &mm.projection {
            Some(idxs) => Arc::new(mm.full_schema.project(idxs).map_err(IoError::from)?),
            None => Arc::new(mm.full_schema.clone()),
        };

        let mut out = Vec::new();
        let mut pos = mm.offset;
        let end = mm.offset + mm.len;
        while pos < end {
            let len = (end - pos).min(b_size);
            let slice = src.slice(pos, len);
            let cols = match &mm.projection {
                Some(idxs) => idxs
                    .iter()
                    .map(|&i| Arc::clone(&slice.columns[i]))
                    .collect(),
                None => slice.columns,
            };
            out.push(
                RowVector::new_with_rows(Arc::clone(&proj_schema), cols, len)
                    .map_err(IoError::from_vector)?,
            );
            pos += len;
        }
        Ok(out)
    }
}

/// Serde-free summary produced by a [`SinkRuntime`] commit and propagated through `goose-exec`.
///
/// Storage backends can attach their rich format-specific summary (such as `goose_io`'s
/// `SinkCommitSummary` with `ParquetEncodeReport`s) via `payload` for zero-copy retrieval by
/// higher layers without pulling `serde` into `goose-exec`.
#[derive(Clone)]
pub struct SinkCommitInfo {
    pub target_path: String,
    pub format: SinkFormat,
    pub write_mode: SinkWriteMode,
    pub rows_written: u64,
    pub files_written: u64,
    pub bytes_written: u64,
    pub output_files: Vec<String>,
    pub snapshot_id: Option<i64>,
    pub format_version: Option<u8>,
    pub detail_summary: Option<String>,
    pub payload: Option<Arc<dyn Any + Send + Sync>>,
}

impl fmt::Debug for SinkCommitInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SinkCommitInfo")
            .field("target_path", &self.target_path)
            .field("format", &self.format)
            .field("write_mode", &self.write_mode)
            .field("rows_written", &self.rows_written)
            .field("files_written", &self.files_written)
            .field("bytes_written", &self.bytes_written)
            .field("output_files", &self.output_files)
            .field("snapshot_id", &self.snapshot_id)
            .field("format_version", &self.format_version)
            .finish()
    }
}

impl SinkCommitInfo {
    pub fn payload_as<T: 'static>(&self) -> Option<&T> {
        self.payload.as_ref().and_then(|p| p.downcast_ref::<T>())
    }
}

/// Deferred encoding performed after releasing the shared sink lock.
pub type SinkEncodeTask = Box<dyn FnOnce() -> exn::Result<(), IoError> + Send>;

/// Makes one independently releasable query-pool charge per staged sink part.
pub struct SinkMemoryReservations {
    pub create: Arc<dyn Fn() -> SinkMemoryReservation + Send + Sync>,
    /// Soft row-group working target lets concurrent producers, readers and writers share the
    /// pool.
    pub target_work_bytes: usize,
}

/// Resizes an absolute byte reservation. Dropping the callback releases its charge.
pub type SinkMemoryReservation = Box<dyn FnMut(usize) -> exn::Result<(), IoError> + Send>;

/// Streaming per-driver sink writer handle injected into `goose-exec` by a [`SinkRuntime`].
pub trait SinkDriverWriter: Send {
    fn set_memory_reservations(&mut self, _reservations: SinkMemoryReservations) {}

    /// Accepts a batch in arrival order. Expensive deferred encoding runs on the calling
    /// pipeline driver after releasing the shared single-file writer.
    fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<SinkEncodeTask>, IoError> {
        self.write_batch(batch)?;
        Ok(None)
    }

    /// Supplies the worker's cancellation flag to writers that publish staged objects.
    fn set_cancelled(&mut self, _cancelled: Option<Arc<AtomicBool>>) {}

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError>;
    /// Finalizes the driver's staged files and returns an opaque serialized driver outcome.
    fn finish(self: Box<Self>) -> exn::Result<Vec<u8>, IoError>;
}

/// Pluggable block codec for compressing and decompressing wire [`crate::RowVectorChunkEncoder`]
/// payloads without adding compression crate dependencies to `goose-vector` or `goose-exec`.
pub trait WireChunkCompression: Send + Sync {
    /// Compresses `raw` into a codec block payload, or returns `None` when compression should be
    /// skipped.
    fn compress(&self, raw: &[u8]) -> Option<Vec<u8>>;

    /// Decompresses `src` into an exact byte buffer of length `uncompressed_len`.
    fn decompress(&self, src: &[u8], uncompressed_len: usize) -> exn::Result<Vec<u8>, VectorError>;

    /// Decompresses `src` directly into `dst`, avoiding per-frame allocation and zero-fill.
    fn decompress_into(&self, src: &[u8], dst: &mut [u8]) -> exn::Result<(), VectorError> {
        let bytes = self.decompress(src, dst.len())?;
        if bytes.len() != dst.len() {
            exn::bail!(VectorError::data_corruption(format!(
                "Decompressed wire chunk length {} does not match expected {}",
                bytes.len(),
                dst.len()
            )));
        }
        dst.copy_from_slice(&bytes);
        Ok(())
    }
}

struct WireCodec(Arc<dyn WireChunkCompression>);

/// Installs the codec in the current context and supplies a process default.
pub fn install_wire_chunk_compression(codec: Arc<dyn WireChunkCompression>) {
    let current = goose_ir::GlobalContext::current();
    current.extension_or_init(|_| WireCodec(codec.clone()));
    goose_ir::GlobalContext::global().extension_or_init(|_| WireCodec(codec));
}

/// Returns the active context's codec or the process default.
pub fn wire_chunk_compression() -> Option<Arc<dyn WireChunkCompression>> {
    let current = goose_ir::GlobalContext::current();
    current
        .extension::<WireCodec>()
        .or_else(|| goose_ir::GlobalContext::global().extension::<WireCodec>())
        .map(|codec| codec.0.clone())
}

/// Per-column encoding tags carried in `GooseFrame` column metadata.
///
/// Tags 0–3 stay reserved for the frame's built-in `NULL`/`FLAT`/`CONSTANT`/`DICTIONARY`
/// encodings; these tags are additive to `GSF1` and are rejected by readers that do not know them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireColumnEncoding {
    ForBitPack,
    DeltaBitPack,
    PforFastLanes1024,
    Lz4,
}

impl WireColumnEncoding {
    pub const fn tag(self) -> u8 {
        match self {
            Self::ForBitPack => 4,
            Self::DeltaBitPack => 5,
            Self::PforFastLanes1024 => 6,
            Self::Lz4 => 7,
        }
    }

    pub const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            4 => Some(Self::ForBitPack),
            5 => Some(Self::DeltaBitPack),
            6 => Some(Self::PforFastLanes1024),
            7 => Some(Self::Lz4),
            _ => None,
        }
    }
}

/// Set of wire column encodings allowed by the exchange policy.
///
/// The set is deliberately a compact bitmask so it can travel in protocol metadata and be
/// checked by both the frame layer and the injected codec implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct WireColumnEncodingSet(u16);

impl WireColumnEncodingSet {
    pub const NONE: Self = Self(0);
    pub const FOR_BITPACK: Self = Self(1 << 0);
    pub const DELTA_BITPACK: Self = Self(1 << 1);
    pub const PFOR_FASTLANES_1024: Self = Self(1 << 2);
    pub const LZ4: Self = Self(1 << 3);
    pub const ALL_INTEGER: Self =
        Self(Self::FOR_BITPACK.0 | Self::DELTA_BITPACK.0 | Self::PFOR_FASTLANES_1024.0);
    pub const ALL: Self = Self(Self::ALL_INTEGER.0 | Self::LZ4.0);

    pub const fn bits(self) -> u16 {
        self.0
    }

    pub const fn from_bits(bits: u16) -> Option<Self> {
        if bits & !Self::ALL.0 == 0 {
            Some(Self(bits))
        } else {
            None
        }
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn contains(self, encoding: WireColumnEncoding) -> bool {
        let bit = match encoding {
            WireColumnEncoding::ForBitPack => Self::FOR_BITPACK.0,
            WireColumnEncoding::DeltaBitPack => Self::DELTA_BITPACK.0,
            WireColumnEncoding::PforFastLanes1024 => Self::PFOR_FASTLANES_1024.0,
            WireColumnEncoding::Lz4 => Self::LZ4.0,
        };
        self.0 & bit != 0
    }

    pub const fn insert(self, encoding: WireColumnEncoding) -> Self {
        let bit = match encoding {
            WireColumnEncoding::ForBitPack => Self::FOR_BITPACK.0,
            WireColumnEncoding::DeltaBitPack => Self::DELTA_BITPACK.0,
            WireColumnEncoding::PforFastLanes1024 => Self::PFOR_FASTLANES_1024.0,
            WireColumnEncoding::Lz4 => Self::LZ4.0,
        };
        Self(self.0 | bit)
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// Pluggable per-column codec for exchange [`crate::GooseFrame`] payloads.
///
/// The trait lives in `goose-vector` so the frame layer can encode and decode columns
/// without depending on storage crate implementations. The implementation is injected from
/// `goose-io` and shared with the `.goose` storage page codecs.
pub trait WireColumnCodec: Send + Sync {
    /// Selects an allowed encoding for `column`, or `None` to keep the flat representation.
    fn choose(
        &self,
        data_type: &DataType,
        column: &FlatVector,
        allowed: WireColumnEncodingSet,
    ) -> Option<WireColumnEncoding>;

    /// Writes the encoding body for `column` into `out`. The body excludes any null header;
    /// nulls are carried by the frame metadata. Returns an error when `encoding` does not apply
    /// to `data_type` or the column cannot be represented losslessly.
    fn encode(
        &self,
        encoding: WireColumnEncoding,
        data_type: &DataType,
        column: &FlatVector,
        out: &mut Vec<u8>,
    ) -> exn::Result<(), VectorError>;

    /// Upper bound on memory needed to decode `body` back into a vector with the supplied
    /// validity bitmap. Called before allocation so the frame can enforce chunk decode hints
    /// and frame limits for variable-width encodings.
    fn decoded_column_bytes(
        &self,
        encoding: WireColumnEncoding,
        data_type: &DataType,
        body: &[u8],
        num_rows: usize,
        nulls: Option<&Bitmap>,
    ) -> exn::Result<usize, VectorError>;

    /// Decodes `body` into a vector with `num_rows` rows and the supplied validity bitmap.
    fn decode(
        &self,
        encoding: WireColumnEncoding,
        data_type: &DataType,
        body: &[u8],
        num_rows: usize,
        nulls: Option<Bitmap>,
    ) -> exn::Result<Vector, VectorError>;
}

struct ColumnCodec(Arc<dyn WireColumnCodec>);

/// Installs the column codec in the current context and supplies a process default.
pub fn install_wire_column_codec(codec: Arc<dyn WireColumnCodec>) {
    let current = goose_ir::GlobalContext::current();
    current.extension_or_init(|_| ColumnCodec(codec.clone()));
    goose_ir::GlobalContext::global().extension_or_init(|_| ColumnCodec(codec));
}

/// Returns the active context's column codec or the process default.
pub fn wire_column_codec() -> Option<Arc<dyn WireColumnCodec>> {
    let current = goose_ir::GlobalContext::current();
    current
        .extension::<ColumnCodec>()
        .or_else(|| goose_ir::GlobalContext::global().extension::<ColumnCodec>())
        .map(|codec| codec.0.clone())
}

/// Serde-free object-store shuffle backend injected from `goose-io` into `goose-exec` without
/// coupling the execution engine to `opendal` or `tokio`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ShuffleSegmentId {
    pub job: u64,
    pub attempt: u64,
    pub fragment: u32,
}

/// An attempt is published only after finish has sealed both data and index.
pub trait ShuffleSegmentWriter: Send {
    fn append(&mut self, data: Vec<u8>) -> exn::Result<(), IoError>;
    fn finish(&mut self) -> exn::Result<(), IoError>;
}

/// Observes each GET or PUT sent by the HTTP transport, including retries.
/// GET bytes are consumed response bytes. PUT bytes are submitted request-body bytes.
pub type ShuffleRequestObserver = Arc<dyn Fn(bool, u64, std::time::Duration, bool) + Send + Sync>;

/// One coalesced segment byte-range fetch submitted to an async [`ShuffleRangePrefetcher`].
pub struct ShuffleRangeRequest {
    pub tag: u64,
    pub id: ShuffleSegmentId,
    pub start: u64,
    pub len: usize,
    pub coalesced_extra: usize,
    pub observer: Option<ShuffleRequestObserver>,
}

/// Completed segment byte-range fetch delivered from an async [`ShuffleRangePrefetcher`].
pub struct ShuffleRangeResult {
    pub tag: u64,
    pub elapsed_ns: u64,
    pub bytes: exn::Result<Vec<u8>, IoError>,
}

/// Async-producer -> bounded-channel -> sync-consumer range prefetcher for object-store shuffle.
/// Dropping this handle immediately aborts all in-flight async range fetches without blocking.
pub trait ShuffleRangePrefetcher: Send + Sync {
    /// Submits a range fetch to the async runtime (`false` if the channel is closed).
    fn submit(&self, req: ShuffleRangeRequest) -> bool;
    /// Non-blocking poll for completed range fetches.
    fn try_recv(&self) -> Option<ShuffleRangeResult>;
    /// Returns `true` when the async prefetcher has closed and no further results can arrive.
    fn is_disconnected(&self) -> bool {
        false
    }
}

pub trait ShuffleStore: Send + Sync {
    /// Bind an observer to a view of this store while sharing the original cache,
    /// credentials, admission budgets, and cancellation state.
    fn with_request_observer(
        &self,
        _observer: ShuffleRequestObserver,
    ) -> Option<Arc<dyn ShuffleStore>> {
        None
    }
    /// Returns the currently bound request observer, if any.
    fn request_observer(&self) -> Option<ShuffleRequestObserver> {
        None
    }
    /// Maximum size of each upload block. At most `concurrency + 1` blocks coexist during a write.
    fn segment_block_bytes(&self) -> usize;
    /// Preferred concurrent multipart upload parts for this store (`1` for local filesystems).
    fn segment_upload_concurrency(&self) -> usize {
        1
    }
    /// Preferred bucket-sorted write staging buffer in bytes before flushing a segment run
    /// (`0` disables staging for local filesystems).
    fn segment_stage_bytes(&self) -> usize {
        0
    }
    fn segment_writer(
        &self,
        id: ShuffleSegmentId,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError>;
    /// Opens a segment writer with up to `concurrency` in-flight upload parts.
    fn segment_writer_concurrent(
        &self,
        id: ShuffleSegmentId,
        _concurrency: usize,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError> {
        self.segment_writer(id)
    }
    /// Publishes the durable index and completion together after data is sealed.
    fn publish(
        &self,
        id: ShuffleSegmentId,
        index: Vec<u8>,
        completion: Vec<u8>,
    ) -> exn::Result<(), IoError>;
    fn completion(&self, id: ShuffleSegmentId, max_bytes: usize) -> exn::Result<Vec<u8>, IoError>;
    fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, IoError>;
    /// Speculatively reads the 8-byte index length header plus up to `prefix_bytes` of index
    /// bytes in a single request when supported by the backend.
    fn segment_index_prefix(
        &self,
        id: ShuffleSegmentId,
        prefix_bytes: usize,
    ) -> exn::Result<(u64, Vec<u8>), IoError> {
        let index_len = self.segment_index_len(id)?;
        let want = usize::try_from(index_len)
            .unwrap_or(usize::MAX)
            .min(prefix_bytes);
        let bytes = if want > 0 {
            self.segment_range(id, true, 0, want)?
        } else {
            Vec::new()
        };
        Ok((index_len, bytes))
    }
    /// Fetches `(index_len, prefix_bytes)` for a batch of segments concurrently
    /// (up to `concurrency` in flight) on an async backend without spawning OS threads.
    fn segment_index_prefixes(
        &self,
        requests: &[(ShuffleSegmentId, usize, Option<ShuffleRequestObserver>)],
        _concurrency: usize,
    ) -> exn::Result<Vec<(u64, Vec<u8>)>, IoError> {
        requests
            .iter()
            .map(|(id, prefix_bytes, observer)| {
                if let Some(obs) = observer.clone()
                    && let Some(observed) = self.with_request_observer(obs)
                {
                    return observed.segment_index_prefix(*id, *prefix_bytes);
                }
                self.segment_index_prefix(*id, *prefix_bytes)
            })
            .collect()
    }
    /// Opens an async-producer -> bounded-channel range prefetcher backed by the I/O runtime.
    /// Calls `notify` whenever a range fetch completes so waiting consumers wake immediately.
    fn open_range_prefetcher(
        &self,
        _concurrency: usize,
        _notify: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Box<dyn ShuffleRangePrefetcher>> {
        None
    }
    fn segment_range(
        &self,
        id: ShuffleSegmentId,
        index: bool,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, IoError>;
    /// Maximum inter-frame byte gap to bridge when coalescing segment range reads.
    fn segment_coalesce_gap_bytes(&self) -> usize {
        64 << 10
    }
    /// Maximum total-span / useful-bytes ratio (percent, e.g. `125` = 1.25x) for range coalescing.
    fn segment_coalesce_max_amplification_pct(&self) -> u64 {
        125
    }
    /// Counts additional frames served by the same segment range read.
    fn record_coalesced_ranges(&self, _additional: usize) {}

    /// The coordinator records attempted outputs before dispatch, including attempts
    /// whose worker later disappears without returning a manifest.
    fn register_attempt(&self, _id: ShuffleSegmentId) {}

    /// Best-effort deletion of all shuffle objects under `job_<job_id>/`.
    fn cleanup_job(&self, job_id: u64) -> exn::Result<(), IoError>;
}

/// Pluggable sink execution and atomic commit runtime injected into `goose-exec`.
pub trait SinkRuntime: Send + Sync {
    fn is_single_file_target(&self, spec: &SinkSpec) -> bool {
        spec.is_single_file_target()
    }

    /// Opens an optional object-store [`ShuffleStore`] rooted at `shuffle_uri` using `credentials`.
    fn open_shuffle_store(
        &self,
        _shuffle_uri: &str,
        _credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Option<Arc<dyn ShuffleStore>>, IoError> {
        Ok(None)
    }

    /// Opens a query-owned shuffle store. Providers with blocking remote operations
    /// can use the job flag to interrupt queued and in-flight transfers.
    fn open_query_shuffle_store(
        &self,
        shuffle_uri: &str,
        credentials: Vec<WireGrantEntry>,
        _cancelled: Option<Arc<AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn ShuffleStore>>, IoError> {
        self.open_shuffle_store(shuffle_uri, credentials)
    }

    /// Creates a fresh per-query [`SpillRuntime`] rooted under the configured scratch directory,
    /// or returns `Ok(None)` when local disk spill is disabled (`--scratch-dir` unset).
    fn open_spill_runtime(&self) -> exn::Result<Option<Arc<dyn SpillRuntime>>, IoError> {
        Ok(None)
    }
    fn new_run_id(&self) -> String;
    fn validate_run_id(&self, run_id: &str) -> exn::Result<(), IoError>;
    fn staging_dir_for(&self, target_location: &str, run_id: &str) -> PathBuf;
    fn cleanup_staging_dir(&self, staging_dir: &Path);
    /// Returns scoped wire credentials to ship to distributed sink workers for `spec`.
    fn sink_credentials_wire(&self, _spec: &SinkSpec) -> Vec<WireGrantEntry> {
        Vec::new()
    }
    /// Resolves the worker's grant before dispatch; an invalid grant aborts the stage.
    fn try_sink_credentials_wire(
        &self,
        spec: &SinkSpec,
    ) -> exn::Result<Vec<WireGrantEntry>, IoError> {
        Ok(self.sink_credentials_wire(spec))
    }
    /// Pre-validates remote sink preconditions (such as `ErrorIfExists` or `Append` schema
    /// compatibility) on the Coordinator before dispatching remote workers.
    fn prepare_remote_sink(&self, _spec: &SinkSpec, _schema: &Schema) -> exn::Result<(), IoError> {
        Ok(())
    }
    /// Best-effort cleanup of uncommitted remote objects written for `run_id` when a distributed
    /// sink stage fails or is cancelled before commit.
    fn cleanup_aborted_remote_sink(&self, _spec: &SinkSpec, _run_id: &str) {}
    /// Best-effort cleanup of worker-local staging files for remote sink targets (local targets
    /// keep their staging directory intact until Coordinator commit).
    fn cleanup_worker_remote_staging(
        &self,
        _target_location: &str,
        _staging_dir: &Path,
        _worker_id: usize,
    ) {
    }
    fn open_driver_writer(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        staging_dir: &Path,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError>;
    /// Packs one worker's driver outcomes into an opaque wire payload for `SinkStageResult`.
    fn encode_worker_outcomes(&self, driver_outcomes: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError>;
    /// Commits driver outcomes produced in a single-node local sink execution.
    fn commit_sink_local(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError>;
    /// Validates worker staging ownership and commits outcomes from distributed sink workers.
    fn commit_sink_distributed(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        expected_staging_dir: &Path,
        worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError>;
}

/// Streaming writer for one operator spill file (external sort run, radix agg partition, or
/// Grace hash-join partition).
pub trait SpillFileWriter: Send {
    /// Bytes held between writes by the output buffer, encoder scratch and frame index.
    /// Used on a forced spill to discount retained memory from the amount released.
    fn retained_bytes(&self) -> usize;

    /// Encodes, compresses, and appends `batch` to this spill file, returning compressed on-disk
    /// bytes written for this batch.
    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError>;

    /// Appends the rows in order. A sequential consumer may receive several
    /// smaller batches when encoding a single frame would exceed the budget.
    fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.write_batch(batch)
    }

    /// Stores an opaque shuffle chunk as one indexed record. Row-only spill
    /// implementations can carry it as a binary value without mounting it.
    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "frame",
            goose_ir::DataType::Binary,
            false,
        )]));
        let column = crate::Vector::new_constant(goose_ir::ScalarValue::Binary(bytes.to_vec()), 1);
        let batch = RowVector::new(schema, vec![Arc::new(column)]).map_err(IoError::from_vector)?;
        self.write_batch(&batch)
    }

    /// Flushes and seals this spill file, returning a thread-safe random/sequential reader.
    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError>;
}

/// Thread-safe random/sequential reader over a finalized operator spill file.
/// Coalesced span of one or more wire chunks read in a single positional I/O call.
pub struct WireChunkSpan {
    pub bytes: Vec<u8>,
    pub ranges: Vec<std::ops::Range<usize>>,
}

pub trait SpillFileReader: Send + Sync {
    fn num_batches(&self) -> usize;
    /// Exact number of rows in the decoded batch, when indexed.
    fn batch_rows(&self, _idx: usize) -> Option<usize> {
        None
    }
    /// Uncompressed frame length from the file index, if available without reading its data.
    fn decoded_batch_bytes(&self, _idx: usize) -> Option<usize> {
        None
    }
    /// Peak frame and decoder buffer bytes, when the reader can determine them in advance.
    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        self.decoded_batch_bytes(idx)
            .map(|size| size.saturating_mul(2))
    }
    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError>;

    /// Reads an opaque record written by `write_wire_chunk`.
    fn read_wire_chunk(&self, idx: usize) -> exn::Result<Vec<u8>, IoError> {
        let batch = self.read_batch(idx)?;
        if batch.num_rows == 1
            && batch.columns.len() == 1
            && let goose_ir::ScalarValue::Binary(bytes) = batch.column(0).get_scalar(0)
        {
            return Ok(bytes);
        }
        exn::bail!(IoError::data_corruption("Invalid spilled wire chunk"))
    }

    /// Reads multiple opaque records written by `write_wire_chunk`, coalescing contiguous
    /// or nearby on-disk ranges into zero-copy spans when supported by the backing reader.
    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        let mut out = Vec::with_capacity(indices.len());
        for &idx in indices {
            let bytes = self.read_wire_chunk(idx)?;
            let len = bytes.len();
            out.push(WireChunkSpan {
                bytes,
                ranges: std::iter::once(0..len).collect(),
            });
        }
        Ok(out)
    }
}

/// Per-query operator spill runtime with RAII directory cleanup on `Drop`.
pub trait SpillRuntime: Send + Sync {
    fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError>;
    fn bytes_spilled(&self) -> u64;
    fn files_created(&self) -> u64;
    /// Current live bytes resident on disk across open spill files (decremented on `Drop`).
    fn live_bytes(&self) -> u64 {
        0
    }
}

/// Pluggable worker-side storage provider for decoding self-contained stage scan descriptors,
/// running sinks, and executing compaction tasks without coupling `goose-exec` to `goose-io`.
pub trait WorkerStorageProvider: SinkRuntime {
    fn decode_stage_source(
        &self,
        name: &str,
        schema: &Schema,
        payload: &[u8],
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError>;

    /// A replay can reuse immutable data while protecting the receiving worker's resident scans.
    fn decode_stage_source_for_attempt(
        &self,
        _replay_off_owner: bool,
        name: &str,
        schema: &Schema,
        payload: &[u8],
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        self.decode_stage_source(name, schema, payload, credentials)
    }

    /// Builds a stage-scoped [`SinkRuntime`] parameterized with the Coordinator-supplied sink
    /// credentials for a distributed sink stage.
    fn sink_runtime_with_credentials(
        &self,
        _credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Option<Arc<dyn SinkRuntime>>, IoError> {
        Ok(None)
    }

    fn execute_compaction_task_json(&self, task_json: &[u8]) -> exn::Result<Vec<u8>, IoError>;
}

#[test]
fn memory_bounds_ignore_nulls_and_cover_all_batches() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;

    use crate::Vector;

    for ty in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ] {
        let schema = Schema::new(vec![Field::new("x", ty.clone(), true)]);
        let batch = |n| {
            let values = [
                ScalarValue::Null(ty.clone()),
                ScalarValue::from_integer(n, &ty).unwrap(),
            ];
            RowVector::new(
                Arc::new(schema.clone()),
                vec![Arc::new(Vector::from_scalars(&ty, &values).unwrap())],
            )
            .unwrap()
        };
        let lo = if ty.is_signed_integer() { -7 } else { 1 };
        let hi = if ty == DataType::UInt64 {
            i128::from(u64::MAX)
        } else {
            99
        };
        let table = MemoryTableSource::new("t", schema.clone(), vec![batch(hi), batch(lo)]);
        assert_eq!(table.integer_bounds("x"), Some((lo, hi)));
        assert_eq!(table.integer_bounds("other"), None);
        let nulls = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(Vector::new_null(ty, 2))],
        )
        .unwrap();
        assert_eq!(
            MemoryTableSource::new("t", schema, vec![nulls]).integer_bounds("x"),
            None
        );
    }
}
