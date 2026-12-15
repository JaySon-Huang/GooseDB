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

pub use goose_ir::StageExecutionMode;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionMode {
    Local,
    DistributedInProcess { num_workers: usize },
    DistributedTcp { worker_addrs: Vec<String> },
}

/// Strategy used to transfer intermediate exchange chunks between distributed workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShuffleMode {
    /// Uses direct worker-to-worker TCP.
    #[default]
    Auto,
    /// Direct worker-to-worker P2P TCP shuffle (`write_vectored`).
    DirectTcp,
    /// Object-store shuffle via `ShuffleStore` (`<shuffle_uri>/job_<id>/...`).
    ObjectStore,
}

/// Wire-frame compression policy for inter-worker TCP shuffle exchanges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShuffleWireCompression {
    /// Compress remote TCP exchanges and object-store shuffle; skip loopback
    /// and same-host endpoints.
    #[default]
    Auto,
    /// Always compress multi-worker TCP and object-store shuffle frames.
    Always,
    /// Skip LZ4 wire compression for direct/retained TCP shuffle frames on
    /// high-bandwidth or same-AZ links; object-store shuffle remains compressed.
    Never,
}

/// Per-column encoding allowlist for exchange frames.
///
/// The compact configuration string supports `auto`, `off`, and explicit per-type allowlists:
/// `integer=for,delta,pfor;string=lz4`. Unspecified categories are disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShuffleColumnEncoding {
    allowed: goose_vector::WireColumnEncodingSet,
}

impl Default for ShuffleColumnEncoding {
    fn default() -> Self {
        Self::AUTO
    }
}

impl ShuffleColumnEncoding {
    /// No column encoding; existing chunk-level compression behavior is preserved.
    pub const OFF: Self = Self {
        allowed: goose_vector::WireColumnEncodingSet::NONE,
    };
    /// Default allowlist: all integer encodings and string LZ4.
    pub const AUTO: Self = Self {
        allowed: goose_vector::WireColumnEncodingSet::ALL,
    };

    pub const fn allowed(self) -> goose_vector::WireColumnEncodingSet {
        self.allowed
    }

    pub const fn bits(self) -> u16 {
        self.allowed.bits()
    }

    pub const fn from_bits(bits: u16) -> Option<Self> {
        match goose_vector::WireColumnEncodingSet::from_bits(bits) {
            Some(allowed) => Some(Self { allowed }),
            None => None,
        }
    }

    /// Resolves this policy for a chunk whose wire-compression gate is `gate`.
    pub fn chunk_options(
        self,
        gate: bool,
    ) -> (
        goose_vector::WireColumnEncodingSet,
        Option<goose_vector::WireColumnEncoding>,
    ) {
        if !gate {
            return (goose_vector::WireColumnEncodingSet::NONE, None);
        }
        (self.allowed, None)
    }

    /// Whether a covered chunk may skip whole-chunk LZ4 when this policy is active.
    pub const fn skips_covered_chunk_lz4(self) -> bool {
        !self.allowed.is_empty()
    }
}

impl std::fmt::Display for ShuffleColumnEncoding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use goose_vector::WireColumnEncodingSet as Set;
        let allowed = self.allowed;
        if allowed == Set::ALL {
            return f.write_str("auto");
        }
        if allowed.is_empty() {
            return f.write_str("off");
        }
        let mut integer = Vec::new();
        if allowed.contains(goose_vector::WireColumnEncoding::ForBitPack) {
            integer.push("for");
        }
        if allowed.contains(goose_vector::WireColumnEncoding::DeltaBitPack) {
            integer.push("delta");
        }
        if allowed.contains(goose_vector::WireColumnEncoding::PforFastLanes1024) {
            integer.push("pfor");
        }
        let mut string = Vec::new();
        if allowed.contains(goose_vector::WireColumnEncoding::Lz4) {
            string.push("lz4");
        }
        let integer_text = if integer.is_empty() {
            "none".to_string()
        } else {
            integer.join(",")
        };
        let string_text = if string.is_empty() {
            "none".to_string()
        } else {
            string.join(",")
        };
        write!(f, "integer={integer_text};string={string_text}")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShuffleColumnEncodingParseError(String);

impl std::fmt::Display for ShuffleColumnEncodingParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ShuffleColumnEncodingParseError {}

impl std::str::FromStr for ShuffleColumnEncoding {
    type Err = ShuffleColumnEncodingParseError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        use goose_vector::WireColumnEncoding;
        use goose_vector::WireColumnEncodingSet as Set;
        let err = |message: String| ShuffleColumnEncodingParseError(message);
        let text = raw.trim();
        if text.is_empty() {
            return Err(err("empty shuffle_column_encoding value".to_string()));
        }
        match text.to_ascii_lowercase().as_str() {
            "auto" => return Ok(Self::AUTO),
            "off" | "none" => return Ok(Self::OFF),
            _ => {}
        }
        let mut integer_seen = false;
        let mut string_seen = false;
        let mut allowed = Set::NONE;
        for segment in text.split(';') {
            let segment = segment.trim();
            if segment.is_empty() {
                return Err(err("empty segment in shuffle_column_encoding".to_string()));
            }
            let Some((key, value)) = segment.split_once('=') else {
                return Err(err(format!(
                    "invalid shuffle_column_encoding segment {segment:?}; expected key=allowlist"
                )));
            };
            let key = key.trim().to_ascii_lowercase();
            let value = value.trim();
            if value.is_empty() {
                return Err(err(format!(
                    "empty allowlist for shuffle_column_encoding key {key:?}; use none"
                )));
            }
            let tokens: Vec<String> = value
                .split(',')
                .map(|token| token.trim().to_ascii_lowercase())
                .collect();
            if tokens.iter().any(|token| token.is_empty()) {
                return Err(err(format!(
                    "empty token in shuffle_column_encoding key {key:?}"
                )));
            }
            if tokens.len() > 1 && tokens.iter().any(|token| token == "none") {
                return Err(err(format!(
                    "none cannot be combined with other values for shuffle_column_encoding key {key:?}"
                )));
            }
            match key.as_str() {
                "integer" => {
                    if integer_seen {
                        return Err(err(
                            "duplicate integer key in shuffle_column_encoding".to_string()
                        ));
                    }
                    integer_seen = true;
                    if tokens.len() == 1 && tokens[0] == "none" {
                        continue;
                    }
                    for token in &tokens {
                        let encoding = match token.as_str() {
                            "for" | "for-bitpack" => WireColumnEncoding::ForBitPack,
                            "delta" | "delta-bitpack" => WireColumnEncoding::DeltaBitPack,
                            "pfor" | "pfor-fastlanes-1024" => WireColumnEncoding::PforFastLanes1024,
                            other => {
                                return Err(err(format!(
                                    "unknown integer column encoding {other:?}; expected for, delta, pfor, or none"
                                )));
                            }
                        };
                        if allowed.contains(encoding) {
                            return Err(err(
                                "duplicate integer column encoding token in shuffle_column_encoding"
                                    .to_string(),
                            ));
                        }
                        allowed = allowed.insert(encoding);
                    }
                }
                "string" => {
                    if string_seen {
                        return Err(err(
                            "duplicate string key in shuffle_column_encoding".to_string()
                        ));
                    }
                    string_seen = true;
                    if tokens.len() == 1 && tokens[0] == "none" {
                        continue;
                    }
                    for token in &tokens {
                        if token != "lz4" {
                            return Err(err(format!(
                                "unknown string column encoding {token:?}; expected lz4 or none"
                            )));
                        }
                        if allowed.contains(WireColumnEncoding::Lz4) {
                            return Err(err(
                                "duplicate string column encoding token lz4".to_string()
                            ));
                        }
                        allowed = allowed.insert(WireColumnEncoding::Lz4);
                    }
                }
                other => {
                    return Err(err(format!(
                        "unknown shuffle_column_encoding key {other:?}; expected integer or string"
                    )));
                }
            }
        }
        Ok(Self { allowed })
    }
}

/// Coordinator-selected inputs to split enumeration, shared by every stage participant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageSplitPolicy {
    /// Healthy physical identities in logical shard order, frozen across fragment replay.
    pub worker_ring: std::sync::Arc<[u64]>,
    /// A replay on a different physical cache may hit existing pages but must not displace its
    /// owner's data.
    pub replay_off_owner: bool,
    pub all_loopback: bool,
    pub base_morsel_size: usize,
    pub target_morsel_bytes: usize,
    pub target_drivers: usize,
}

/// Coordinator events emitted only at distributed execution and fragment boundaries.
#[derive(Debug)]
pub enum DispatchEvent<'a> {
    Started,
    LayoutRepair {
        exchange: u64,
        operator: &'static str,
        required: &'a goose_ir::Partitioning,
    },
    Restart {
        reason: &'static str,
        error: goose_ir::ErrorCode,
        remaining_workers: usize,
    },
    Fragment {
        stage: u64,
        shard: usize,
        attempt: Option<u64>,
        address: &'a str,
        replay: bool,
    },
}

#[derive(Clone, Debug)]
pub struct DispatchObserver {
    pub job: std::sync::Arc<str>,
    pub emit: fn(&str, u64, DispatchEvent<'_>),
}

#[derive(Debug, Clone)]
pub struct ExecutionConfig {
    /// Correlate an external job with each distributed execution, including restarts.
    pub dispatch_observer: Option<DispatchObserver>,
    pub num_drivers: usize,
    pub morsel_size: usize,
    pub batch_size: usize,
    pub hash_partitions: usize,
    pub compaction_threshold: f64,
    pub worker_inbox_limit_bytes: usize,
    /// When true and a scratch directory is configured, force retained batch shuffle output to
    /// spill directly to disk rather than staying hot in the worker shuffle pool.
    pub shuffle_force_spill: bool,
    pub broadcast_threshold_bytes: u64,
    pub aqe_enabled: bool,
    pub aqe_broadcast_join_threshold_bytes: u64,
    pub aqe_target_stage_bytes_per_worker: u64,
    pub aqe_skew_bucket_min_bytes: u64,
    pub aqe_skew_factor: u64,
    /// Swap the build and probe inputs of a distributed hash join whose inputs are both
    /// committed hash exchanges when the observed build bytes are at least this multiple of
    /// the probe bytes. Zero disables the swap.
    pub aqe_swap_build_ratio: u64,
    /// Smallest observed build exchange, in bytes, that the swap considers.
    pub aqe_swap_build_min_bytes: u64,
    pub virtual_shuffle_buckets: usize,
    pub pipeline_overlap_enabled: bool,
    pub exchange_credit_window_bytes: usize,
    /// Optional per-query memory limit enforced across stateful operators (`HashAgg`, `HashJoin`,
    /// `Sort`, `TopN`, `Window`). `None` leaves execution unbounded.
    pub memory_limit_bytes: Option<usize>,
    /// Explicit job or session ceiling for each remote stage. Workers also enforce their local
    /// budget.
    pub remote_stage_memory_limit_bytes: Option<usize>,
    pub query_deadline: goose_vector::QueryDeadline,
    pub scan_byte_budget: goose_vector::ScanByteBudget,
    pub execution_mode: ExecutionMode,
    pub stage_execution_mode: StageExecutionMode,
    pub shuffle_mode: ShuffleMode,
    pub shuffle_wire_compression: ShuffleWireCompression,
    pub shuffle_column_encoding: ShuffleColumnEncoding,
    pub shuffle_uri: Option<String>,
    pub shuffle_credentials: Vec<goose_vector::WireGrantEntry>,
    /// Minimum number of object-store shuffle producer segments required before running
    /// two-tier segment coalescing (`N` segments -> `ceil(sqrt(N))` coalesced segments) to
    /// reduce `O(N^2)` consumer GET fanout. Zero disables two-tier coalescing.
    pub object_store_coalesce_min_producers: usize,
    /// Upper bound on average `(producer, consumer)` cell size in bytes for two-tier
    /// object-store shuffle coalescing. Larger cells already issue multi-megabyte range GETs
    /// directly without paying an extra read/write pass.
    pub object_store_coalesce_max_cell_bytes: u64,
    /// Optional hex hash of the query SQL text (used in execution flow sampling headers without
    /// embedding raw query text or user literals).
    pub query_hash: Option<String>,
    /// Optional minimum CPU core count of the workers selected for this distributed query.
    /// When unset, distributed stage scheduling falls back to `num_drivers`.
    pub distributed_worker_cores: Option<usize>,
    /// Optional git commit identifier emitted in execution flow sampling headers.
    pub build_commit: Option<String>,
}

// Overpartition each driver so skewed hash buckets can be scheduled independently.
const HASH_PARTITIONS_PER_DRIVER: usize = 4;
// Bound the default partition directories on very small and very large hosts.
const MIN_DEFAULT_HASH_PARTITIONS: usize = 16;
const MAX_DEFAULT_HASH_PARTITIONS: usize = 256;
// Planning and adaptive join selection start with the same broadcast byte budget.
const DEFAULT_BROADCAST_BYTES: u64 = 32 * 1024 * 1024;
/// Fallback worker shuffle inbox/retention pool ceiling when neither an explicit stage memory
/// limit nor host/container memory capacity is available.
pub const DEFAULT_WORKER_INBOX_LIMIT_BYTES: usize = 2 * 1024 * 1024 * 1024;
const MAX_DEFAULT_WORKER_INBOX_LIMIT_BYTES: usize = 16 * 1024 * 1024 * 1024;
const MAX_DEFAULT_EXCHANGE_CREDIT_WINDOW_BYTES: usize = 128 * 1024 * 1024;

/// Derives the default worker shuffle inbox ceiling from host/container memory capacity (`15%`,
/// bounded by [`MAX_DEFAULT_WORKER_INBOX_LIMIT_BYTES`]), falling back to
/// [`DEFAULT_WORKER_INBOX_LIMIT_BYTES`] when memory capacity is unknown.
pub(crate) fn default_worker_inbox_limit_bytes() -> usize {
    match goose_ir::GlobalContext::current().memory_capacity_bytes() {
        Some(bytes) => {
            let pct = bytes / 100 * 15 + bytes % 100 * 15 / 100;
            pct.clamp(1, MAX_DEFAULT_WORKER_INBOX_LIMIT_BYTES)
        }
        None => DEFAULT_WORKER_INBOX_LIMIT_BYTES,
    }
}

fn default_exchange_credit_window_bytes(worker_inbox_limit_bytes: usize) -> usize {
    (worker_inbox_limit_bytes / 64)
        .clamp(1, MAX_DEFAULT_EXCHANGE_CREDIT_WINDOW_BYTES)
        .min((worker_inbox_limit_bytes / 2).max(1))
}

/// Observed build-to-probe byte ratio at which the opt-in build swap reverses a join.
pub const DEFAULT_AQE_SWAP_BUILD_RATIO: u64 = 3;

/// Experiment switches read once per default configuration: `GOOSE_AQE_DISABLE=1` turns off
/// adaptive stage planning and `GOOSE_AQE_SWAP_BUILD=1` enables the committed-input build swap.
fn env_flag(name: &str) -> bool {
    goose_ir::GlobalContext::current().env_var(name).as_deref() == Some("1")
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        let cpus = goose_ir::GlobalContext::current().available_parallelism();
        let worker_inbox_limit_bytes = default_worker_inbox_limit_bytes();
        let exchange_credit_window_bytes =
            default_exchange_credit_window_bytes(worker_inbox_limit_bytes);
        Self {
            dispatch_observer: None,
            num_drivers: cpus,
            morsel_size: 65_536,
            batch_size: 4_096,
            hash_partitions: cpus
                .saturating_mul(HASH_PARTITIONS_PER_DRIVER)
                .next_power_of_two()
                .clamp(MIN_DEFAULT_HASH_PARTITIONS, MAX_DEFAULT_HASH_PARTITIONS),
            compaction_threshold: 0.25,
            worker_inbox_limit_bytes,
            shuffle_force_spill: false,
            broadcast_threshold_bytes: DEFAULT_BROADCAST_BYTES,
            aqe_enabled: !env_flag("GOOSE_AQE_DISABLE"),
            aqe_broadcast_join_threshold_bytes: DEFAULT_BROADCAST_BYTES,
            aqe_target_stage_bytes_per_worker: 64 * 1024 * 1024,
            aqe_skew_bucket_min_bytes: 64 * 1024 * 1024,
            aqe_skew_factor: 8,
            aqe_swap_build_ratio: if env_flag("GOOSE_AQE_SWAP_BUILD") {
                DEFAULT_AQE_SWAP_BUILD_RATIO
            } else {
                0
            },
            aqe_swap_build_min_bytes: 1024 * 1024,
            virtual_shuffle_buckets: 64,
            pipeline_overlap_enabled: true,
            exchange_credit_window_bytes,
            memory_limit_bytes: None,
            remote_stage_memory_limit_bytes: None,
            query_deadline: Default::default(),
            scan_byte_budget: Default::default(),
            execution_mode: ExecutionMode::Local,
            stage_execution_mode: StageExecutionMode::Auto,
            shuffle_mode: ShuffleMode::Auto,
            shuffle_wire_compression: ShuffleWireCompression::Auto,
            shuffle_column_encoding: ShuffleColumnEncoding::default(),
            shuffle_uri: None,
            shuffle_credentials: Vec::new(),
            object_store_coalesce_min_producers: 16,
            object_store_coalesce_max_cell_bytes: 4 * 1024 * 1024,
            query_hash: None,
            distributed_worker_cores: None,
            build_commit: None,
        }
    }
}

impl ExecutionConfig {
    pub(crate) fn aggregate_partitions(&self) -> usize {
        // Exchange partition counts are independent of local accumulator tables.
        let cap = self.hash_partitions.max(1);
        let desired = self
            .num_drivers
            .max(1)
            .saturating_mul(HASH_PARTITIONS_PER_DRIVER)
            .min(cap);
        let power = desired.checked_next_power_of_two().unwrap_or(usize::MAX);
        if power <= cap {
            power
        } else {
            1usize << cap.ilog2()
        }
    }

    pub(crate) fn target_morsel_bytes(&self) -> usize {
        // Reserve headroom for decoded inputs and operator state on each driver.
        const PER_DRIVER_BUDGET_DIVISOR: usize = 8;
        const PER_DRIVER_HOST_DIVISOR: usize = 16;
        const MIN_TARGET_MORSEL_BYTES: usize = 4 * 1024 * 1024;
        const DEFAULT_TARGET_MORSEL_BYTES: usize = 32 * 1024 * 1024;
        match self.memory_limit_bytes.filter(|&l| l < usize::MAX) {
            Some(limit) => (limit
                / self
                    .num_drivers
                    .max(1)
                    .saturating_mul(PER_DRIVER_BUDGET_DIVISOR))
            .clamp(MIN_TARGET_MORSEL_BYTES, DEFAULT_TARGET_MORSEL_BYTES),
            None => match goose_ir::GlobalContext::current().memory_capacity_bytes() {
                Some(capacity) => (capacity
                    / self
                        .num_drivers
                        .max(1)
                        .saturating_mul(PER_DRIVER_HOST_DIVISOR))
                .clamp(MIN_TARGET_MORSEL_BYTES, DEFAULT_TARGET_MORSEL_BYTES),
                None => DEFAULT_TARGET_MORSEL_BYTES,
            },
        }
    }

    pub fn stage_split_policy(&self, num_participants: usize) -> StageSplitPolicy {
        // Canonicalize to the wire widths before either local or remote workers see the policy.
        StageSplitPolicy {
            worker_ring: Default::default(),
            replay_off_owner: false,
            all_loopback: false,
            base_morsel_size: self.morsel_size.clamp(1, u32::MAX as usize),
            target_morsel_bytes: self.target_morsel_bytes(),
            target_drivers: num_participants
                .max(1)
                .saturating_mul(self.num_drivers.max(1))
                .min(u32::MAX as usize),
        }
    }

    /// Scales `morsel_size` down automatically for wide unfiltered schemas so each morsel stays
    /// within a bounded per-driver memory budget while preserving whole-row-group Parquet scans
    /// on normal analytical widths and late-materialized filtered scans.
    pub(crate) fn effective_morsel_size(
        &self,
        schema: &goose_ir::Schema,
        projection: Option<&[usize]>,
        has_filters: bool,
    ) -> usize {
        Self::morsel_size_for_policy(&self.stage_split_policy(1), schema, projection, has_filters)
    }

    pub fn morsel_size_for_policy(
        policy: &StageSplitPolicy,
        schema: &goose_ir::Schema,
        projection: Option<&[usize]>,
        has_filters: bool,
    ) -> usize {
        let base = policy.base_morsel_size.max(1);
        if has_filters {
            // Filtered scans use late materialization (decoding only filter columns across the
            // morsel and emitting output in `batch_size` slices), so keeping `base` preserves
            // whole-row-group Parquet scanning without re-seeking/re-decompressing pages.
            return base;
        }
        let row_bytes = schema.projected_nominal_row_bytes(projection);
        let target_rows = (policy.target_morsel_bytes / row_bytes).max(4_096);
        target_rows.min(base)
    }

    pub fn with_num_drivers(mut self, num_drivers: usize) -> Self {
        self.num_drivers = num_drivers.max(1);
        self
    }

    pub fn with_morsel_size(mut self, morsel_size: usize) -> Self {
        self.morsel_size = morsel_size.max(1);
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn with_hash_partitions(mut self, hash_partitions: usize) -> Self {
        self.hash_partitions = hash_partitions.max(1).next_power_of_two();
        self
    }

    /// Effective pool size, including workers requested from the provisioner.
    pub fn planning_workers(&self, target_workers: usize) -> usize {
        match &self.execution_mode {
            ExecutionMode::Local => 1,
            ExecutionMode::DistributedInProcess { num_workers } => (*num_workers).max(1),
            ExecutionMode::DistributedTcp { worker_addrs } => {
                worker_addrs.len().max(target_workers).max(1)
            }
        }
    }

    pub fn with_execution_mode(mut self, mode: ExecutionMode) -> Self {
        self.execution_mode = mode;
        self
    }

    pub fn with_memory_limit_bytes(mut self, limit: Option<usize>) -> Self {
        self.memory_limit_bytes = limit;
        self
    }

    /// Dynamic broadcast threshold capped by the configured stage/query memory
    /// pool and cluster worker width.
    pub fn effective_broadcast_threshold_bytes(&self, workers: usize) -> u64 {
        let mem_limit = self
            .remote_stage_memory_limit_bytes
            .or(self.memory_limit_bytes)
            .filter(|&limit| limit < usize::MAX)
            .map(|limit| limit as u64);
        goose_ir::stats::effective_broadcast_threshold(
            self.broadcast_threshold_bytes,
            mem_limit,
            workers,
        )
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;

    use super::*;

    #[test]
    fn effective_morsel_size_adapts_to_projected_width_and_caps_at_configured_size() {
        let cfg = ExecutionConfig::default();
        let narrow = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int64, false),
        ]);
        assert_eq!(
            cfg.effective_morsel_size(&narrow, None, false),
            cfg.morsel_size
        );

        // 50 wide Utf8 columns (~1,200 B/row) scale down below 65,536 when unfiltered.
        let wide = Schema::new(
            (0..50)
                .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
                .collect(),
        );
        let wide_morsel = cfg.effective_morsel_size(&wide, None, false);
        assert!(wide_morsel < cfg.morsel_size && wide_morsel >= 4_096);
        // Late-materialized filtered scans keep full morsel size to preserve whole-RG Parquet
        // scans.
        assert_eq!(
            cfg.effective_morsel_size(&wide, None, true),
            cfg.morsel_size
        );
        // Projecting just 2 columns keeps full morsel size.
        assert_eq!(
            cfg.effective_morsel_size(&wide, Some(&[0, 1]), false),
            cfg.morsel_size
        );
        // Tight memory limit further scales down unfiltered wide morsels.
        let tight = cfg
            .clone()
            .with_num_drivers(8)
            .with_memory_limit_bytes(Some(128 * 1024 * 1024));
        assert!(tight.effective_morsel_size(&wide, None, false) <= wide_morsel);
        // Explicitly small configured morsel_size is never increased.
        let small = cfg.clone().with_morsel_size(1_024);
        assert_eq!(small.effective_morsel_size(&wide, None, false), 1_024);
    }

    #[test]
    fn execution_config_defaults_scale_with_host_memory_capacity() {
        const MIB: usize = 1 << 20;
        const GIB: usize = 1 << 30;

        let unknown = goose_ir::GlobalContext::isolated().parallelism(4).build();
        {
            let _guard = unknown.enter();
            let cfg = ExecutionConfig::default();
            assert_eq!(
                cfg.worker_inbox_limit_bytes,
                DEFAULT_WORKER_INBOX_LIMIT_BYTES
            );
            assert_eq!(cfg.exchange_credit_window_bytes, 32 * MIB);
            assert_eq!(cfg.target_morsel_bytes(), 32 * MIB);
        }

        let small_host = goose_ir::GlobalContext::isolated()
            .parallelism(4)
            .cgroup_memory_limit_bytes(Some(512 * MIB))
            .build();
        {
            let _guard = small_host.enter();
            let cfg = ExecutionConfig::default();
            assert_eq!(
                cfg.worker_inbox_limit_bytes,
                512 * MIB / 100 * 15 + (512 * MIB % 100) * 15 / 100
            );
            assert!(cfg.exchange_credit_window_bytes < 4 * MIB);
            assert_eq!(cfg.target_morsel_bytes(), 8 * MIB);
        }

        let large_host = goose_ir::GlobalContext::isolated()
            .parallelism(32)
            .cgroup_memory_limit_bytes(Some(256 * GIB))
            .build();
        {
            let _guard = large_host.enter();
            let cfg = ExecutionConfig::default();
            assert_eq!(cfg.worker_inbox_limit_bytes, 16 * GIB);
            assert_eq!(cfg.exchange_credit_window_bytes, 128 * MIB);
            assert_eq!(cfg.target_morsel_bytes(), 32 * MIB);
        }
    }
    #[test]
    fn shuffle_column_encoding_allowlist_parses_displays_and_serializes_bits() {
        use goose_vector::WireColumnEncoding;
        use goose_vector::WireColumnEncodingSet as Set;

        let auto: ShuffleColumnEncoding = "auto".parse().unwrap();
        assert_eq!(auto, ShuffleColumnEncoding::AUTO);
        assert_eq!(auto.allowed(), Set::ALL);
        assert_eq!(auto.to_string(), "auto");
        let off: ShuffleColumnEncoding = " OFF ".parse().unwrap();
        assert_eq!(off, ShuffleColumnEncoding::OFF);
        assert_eq!(off.allowed(), Set::NONE);
        assert_eq!(off.to_string(), "off");

        let explicit: ShuffleColumnEncoding = "integer=for,delta,pfor;string=lz4".parse().unwrap();
        assert_eq!(explicit, ShuffleColumnEncoding::AUTO);
        let mixed: ShuffleColumnEncoding = "integer=for;string=lz4".parse().unwrap();
        assert_eq!(mixed.allowed(), Set::FOR_BITPACK.union(Set::LZ4));
        assert_eq!(mixed.to_string(), "integer=for;string=lz4");
        assert_eq!(
            "integer=none;string=lz4"
                .parse::<ShuffleColumnEncoding>()
                .unwrap()
                .allowed(),
            Set::LZ4
        );
        assert_eq!(
            "string=lz4"
                .parse::<ShuffleColumnEncoding>()
                .unwrap()
                .allowed(),
            Set::LZ4
        );
        assert_eq!(
            "integer=for"
                .parse::<ShuffleColumnEncoding>()
                .unwrap()
                .allowed(),
            Set::FOR_BITPACK
        );
        assert_eq!(
            ShuffleColumnEncoding::from_bits(Set::ALL.bits()).unwrap(),
            auto
        );
        assert!(ShuffleColumnEncoding::from_bits(0x8000).is_none());
        assert_eq!(auto.chunk_options(false), (Set::NONE, None));
        assert_eq!(auto.chunk_options(true), (Set::ALL, None));
        assert!(auto.skips_covered_chunk_lz4());
        assert!(!off.skips_covered_chunk_lz4());

        for raw in [
            "",
            "for",
            "lz4",
            "integer=for,bogus",
            "integer=for,,delta",
            "integer=none,for",
            "integer=for;integer=delta",
            "unknown=lz4",
            "integer=",
            "string=dict",
        ] {
            assert!(raw.parse::<ShuffleColumnEncoding>().is_err(), "{raw:?}");
        }
        assert_eq!(WireColumnEncoding::Lz4.tag(), 7);
    }
}
