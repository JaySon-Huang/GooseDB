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

//! Synchronous morsel-driven vectorized execution engine, per-query `MemoryPool` with external
//! operator spill (`Sort`, radix `HashAgg`, Grace `HashJoin`), cost-based physical planner, and
//! catalog-free distributed worker/shuffle execution (with zero dependency on `goose-io` or Tokio).

pub mod config;
pub mod distributed;
pub mod engine;
pub mod error;
pub mod expr_compile;
pub(crate) mod expr_eval;
pub mod flow;
mod global;
pub mod memory_pool;
pub mod metrics;
pub(crate) mod morsel;
pub(crate) mod operators;
pub mod planner;
pub mod pool;
#[cfg(test)]
pub(crate) mod testing {
    pub(crate) mod layout_gen;
}
mod spill_arbiter;
pub(crate) mod spill_buffer;
pub use config::ExecutionConfig;
pub use config::ExecutionMode;
pub use config::ShuffleColumnEncoding;
pub use config::ShuffleColumnEncodingParseError;
pub use config::ShuffleMode;
pub use config::ShuffleWireCompression;
pub use config::StageExecutionMode;
pub use distributed::Coordinator;
pub use distributed::DistributedError;
pub use distributed::WorkerNode;
pub use distributed::WorkerTunnelDispatcher;
pub use engine::ExchangeBatchStream;
pub use engine::ExchangeStreamOverride;
pub use engine::ExecutionContext;
pub use engine::LocalStreamContext;
pub use engine::PhysicalPlanStream;
pub use engine::StreamCancelHandle;
pub use engine::execute_physical_plan;
pub use engine::execute_physical_plan_stream;
pub use engine::execute_sink_plan;
pub use engine::sink_summary_to_batch;
pub use engine::split_batches_for_output;
pub use error::ExecError;
pub use global::ExecGlobalContext;
pub use memory_pool::MemoryPool;
pub use memory_pool::MemoryReservation;
pub use metrics::CardinalityProfile;
pub use metrics::ExecutionProfile;
pub use metrics::ExecutionProfileNode;
pub use metrics::MetricsSnapshot;
pub use metrics::OperatorMetrics;
pub use metrics::ProfileHashAggMode;
pub use metrics::ProfileOperatorKind;
pub use metrics::ProfileRuntimeFilterMeta;
pub use metrics::RemoteStageMemory;
pub use metrics::ScanTiming;
pub use metrics::StageExecutionSummary;
pub use metrics::WorkerStageSample;
pub use operators::hash_agg::HashAggMode;
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
pub use operators::hash_agg::bench_support;
pub use planner::PhysicalPlan;
pub use planner::PhysicalPlanner;
