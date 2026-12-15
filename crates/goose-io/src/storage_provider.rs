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

//! Default [`SinkRuntime`] and [`WorkerStorageProvider`] implementation backed by `goose-io`.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::VectorError;
use goose_vector::WireChunkCompression;
use goose_vector::WireColumnCodec;
use goose_vector::WireColumnEncoding;
use goose_vector::WireGrantEntry;
use goose_vector::WorkerStorageProvider;
use goose_vector::install_wire_chunk_compression;
use goose_vector::install_wire_column_codec;

use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::format_spi::FormatRegistry;
use crate::iceberg::compact::execute_compaction_group_location;
use crate::iceberg::decode_compaction_task_json;
use crate::iceberg::encode_compaction_outcome_json;
use crate::sink::DriverSinkOutcome;
use crate::sink::DriverSinkWriter;
use crate::sink::SinkConfig;
use crate::sink::cleanup_aborted_remote_sink;
use crate::sink::cleanup_staging_dir;
use crate::sink::commit_sink;
use crate::sink::decode_driver_outcomes_json;
use crate::sink::encode_driver_outcomes_json;
use crate::sink::new_run_id;
use crate::sink::prepare_remote_sink;
use crate::sink::sink_spec_to_config;
use crate::sink::staging_dir_for_location;
use crate::sink::validate_sink_run_id;

impl SinkDriverWriter for DriverSinkWriter {
    fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations) {
        DriverSinkWriter::set_memory_reservations(self, reservations);
    }

    fn set_cancelled(&mut self, cancelled: Option<Arc<std::sync::atomic::AtomicBool>>) {
        DriverSinkWriter::set_cancelled(self, cancelled);
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        DriverSinkWriter::write_batch(self, batch)
    }

    fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<goose_vector::SinkEncodeTask>, IoError> {
        DriverSinkWriter::prepare_shared_batch(self, batch)
    }

    fn finish(self: Box<Self>) -> exn::Result<Vec<u8>, IoError> {
        let outcome = DriverSinkWriter::finish(*self)?;
        serde_json::to_vec(&outcome).map_err(|e| {
            exn::Exn::new(IoError::internal(format!(
                "Failed to encode sink outcome: {e}"
            )))
        })
    }
}

/// Upper bound (`256 MiB`) on decompressed wire chunk size to reject corrupt or malicious headers.
pub const MAX_DECOMPRESSED_CHUNK_BYTES: usize = 256 * 1024 * 1024;

/// `lz4_flex`-backed [`WireChunkCompression`] codec isolated inside `goose-io`.
#[derive(Debug, Default)]
pub struct Lz4WireChunkCompression;

impl WireChunkCompression for Lz4WireChunkCompression {
    fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
        if raw.is_empty() || raw.len() > MAX_DECOMPRESSED_CHUNK_BYTES {
            return None;
        }
        Some(lz4_flex::block::compress(raw))
    }

    fn decompress(&self, src: &[u8], uncompressed_len: usize) -> exn::Result<Vec<u8>, VectorError> {
        if uncompressed_len > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(format!(
                "Compressed wire chunk uncompressed length {uncompressed_len} exceeds {MAX_DECOMPRESSED_CHUNK_BYTES} bytes"
            )));
        }
        let mut out = vec![0u8; uncompressed_len];
        self.decompress_into(src, &mut out)?;
        Ok(out)
    }

    fn decompress_into(&self, src: &[u8], dst: &mut [u8]) -> exn::Result<(), VectorError> {
        let uncompressed_len = dst.len();
        if uncompressed_len > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(format!(
                "Compressed wire chunk uncompressed length {uncompressed_len} exceeds {MAX_DECOMPRESSED_CHUNK_BYTES} bytes"
            )));
        }
        let written = lz4_flex::block::decompress_into(src, dst).map_err(|e| {
            exn::Exn::new(VectorError::data_corruption(format!(
                "LZ4 wire chunk decompression failed: {e}"
            )))
        })?;
        if written != uncompressed_len {
            exn::bail!(VectorError::data_corruption(format!(
                "LZ4 wire chunk decompressed {written} bytes, expected {uncompressed_len}"
            )));
        }
        Ok(())
    }
}

/// `goose-format`-backed [`WireColumnCodec`] for exchange integer column encodings.
#[derive(Debug, Default)]
pub struct FormatWireColumnCodec;

impl WireColumnCodec for FormatWireColumnCodec {
    fn choose(
        &self,
        data_type: &DataType,
        column: &FlatVector,
        allowed: goose_vector::WireColumnEncodingSet,
    ) -> Option<WireColumnEncoding> {
        goose_format::exchange::choose_encoding(data_type, column, allowed)
    }

    fn encode(
        &self,
        encoding: WireColumnEncoding,
        data_type: &DataType,
        column: &FlatVector,
        out: &mut Vec<u8>,
    ) -> exn::Result<(), VectorError> {
        goose_format::exchange::encode_column(encoding, data_type, column, out)
    }

    fn decoded_column_bytes(
        &self,
        encoding: WireColumnEncoding,
        data_type: &DataType,
        body: &[u8],
        num_rows: usize,
        nulls: Option<&Bitmap>,
    ) -> exn::Result<usize, VectorError> {
        goose_format::exchange::decoded_column_bytes(encoding, data_type, body, num_rows, nulls)
    }

    fn decode(
        &self,
        encoding: WireColumnEncoding,
        data_type: &DataType,
        body: &[u8],
        num_rows: usize,
        nulls: Option<Bitmap>,
    ) -> exn::Result<Vector, VectorError> {
        goose_format::exchange::decode_column(encoding, data_type, body, num_rows, nulls)
    }
}

/// Installs the shared block and column codecs when no wire codec is configured.
pub fn ensure_wire_codecs() {
    if goose_vector::wire_chunk_compression().is_none() {
        install_wire_chunk_compression(Arc::new(Lz4WireChunkCompression));
    }
    if goose_vector::wire_column_codec().is_none() {
        install_wire_column_codec(Arc::new(FormatWireColumnCodec));
    }
}

/// Installs the shared wire codecs. Kept as a compatibility alias for `ensure_wire_codecs`.
pub fn ensure_wire_chunk_compression() {
    ensure_wire_codecs();
}

/// Publishes validated staged output on behalf of the coordinator.
pub trait SinkCommitter: std::fmt::Debug + Send + Sync {
    fn commit(
        &self,
        config: &SinkConfig,
        schema: &Schema,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<crate::sink::SinkCommitSummary, IoError>;
}

/// Concrete storage and sink runtime backed by `goose-io` Parquet/Iceberg readers, writers,
/// and compaction handlers.
#[derive(Debug, Default, Clone)]
pub struct IoStorageProvider {
    credentials: StorageCredentials,
    spill_dir: Option<PathBuf>,
    format_registry: Option<Arc<FormatRegistry>>,
    committer: Option<Arc<dyn SinkCommitter>>,
    goose_aliases: Option<Arc<[String]>>,
}

impl IoStorageProvider {
    pub fn with_credentials(credentials: StorageCredentials) -> Self {
        ensure_wire_codecs();
        Self {
            credentials,
            ..Self::default()
        }
    }

    /// Resolves custom stage sources against this registry before checking the host registry.
    pub fn with_format_registry(mut self, registry: Arc<FormatRegistry>) -> Self {
        self.format_registry = Some(registry);
        self
    }

    /// Restrict anonymous native writes to the sole table matching this destination.
    pub fn with_goose_aliases(mut self, aliases: Vec<String>) -> Self {
        self.goose_aliases = Some(aliases.into());
        self
    }

    /// Couples atomic storage publication to an enclosing catalog transaction.
    pub fn with_committer(mut self, committer: Arc<dyn SinkCommitter>) -> Self {
        self.committer = Some(committer);
        self
    }

    fn commit(
        &self,
        config: &SinkConfig,
        schema: &Schema,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<SinkCommitInfo, IoError> {
        let summary = match &self.committer {
            Some(committer) => committer.commit(config, schema, outcomes)?,
            None => commit_sink(config, schema, outcomes)?,
        };
        Ok(summary.to_commit_info())
    }

    fn worker_credentials(
        &self,
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<StorageCredentials, IoError> {
        Ok(if credentials.is_empty() {
            self.credentials.clone()
        } else {
            StorageCredentials::from_wire_entries(credentials)?
                .with_location_policy(self.credentials.location_policy().clone())
        })
    }

    fn sink_config(&self, spec: &SinkSpec) -> SinkConfig {
        let mut config = sink_spec_to_config(spec).with_credentials(self.credentials.clone());
        config.format_registry.clone_from(&self.format_registry);
        config.goose_aliases.clone_from(&self.goose_aliases);
        config
    }

    pub fn with_spill_dir(mut self, spill_dir: Option<PathBuf>) -> Self {
        ensure_wire_codecs();
        self.spill_dir = spill_dir;
        self
    }
}

fn decode_driver_parts(
    driver_outcomes: &[Vec<u8>],
) -> exn::Result<Vec<DriverSinkOutcome>, IoError> {
    let mut decoded = Vec::with_capacity(driver_outcomes.len());
    for raw in driver_outcomes {
        let outcome: DriverSinkOutcome = serde_json::from_slice(raw).map_err(|e| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Failed to decode driver sink outcome: {e}"
            )))
        })?;
        decoded.push(outcome);
    }
    Ok(decoded)
}

impl SinkRuntime for IoStorageProvider {
    fn is_single_file_target(&self, spec: &SinkSpec) -> bool {
        if spec.format.custom_driver().is_some() {
            return self.sink_config(spec).is_single_file_target();
        }
        spec.is_single_file_target()
    }

    fn open_shuffle_store(
        &self,
        shuffle_uri: &str,
        credentials: Vec<goose_vector::WireGrantEntry>,
    ) -> exn::Result<Option<Arc<dyn goose_vector::ShuffleStore>>, IoError> {
        self.open_query_shuffle_store(shuffle_uri, credentials, None)
    }

    fn open_query_shuffle_store(
        &self,
        shuffle_uri: &str,
        credentials: Vec<goose_vector::WireGrantEntry>,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn goose_vector::ShuffleStore>>, IoError> {
        let creds = self.worker_credentials(credentials)?;
        let store = crate::shuffle_store::OpenDalShuffleStore::open(shuffle_uri, creds)?;
        Ok(Some(Arc::new(store.with_cancellation(cancelled))))
    }

    fn open_spill_runtime(&self) -> exn::Result<Option<Arc<dyn SpillRuntime>>, IoError> {
        Ok(self
            .spill_dir
            .as_ref()
            .map(|dir| Arc::new(crate::spill::DiskSpillRuntime::new(dir)) as Arc<dyn SpillRuntime>))
    }

    fn new_run_id(&self) -> String {
        new_run_id()
    }

    fn validate_run_id(&self, run_id: &str) -> exn::Result<(), IoError> {
        validate_sink_run_id(run_id)
    }

    fn staging_dir_for(&self, target_location: &str, run_id: &str) -> PathBuf {
        staging_dir_for_location(target_location, run_id)
    }

    fn cleanup_staging_dir(&self, staging_dir: &Path) {
        cleanup_staging_dir(staging_dir);
    }

    fn sink_credentials_wire(&self, spec: &SinkSpec) -> Vec<WireGrantEntry> {
        self.try_sink_credentials_wire(spec).unwrap_or_default()
    }

    fn try_sink_credentials_wire(
        &self,
        spec: &SinkSpec,
    ) -> exn::Result<Vec<WireGrantEntry>, IoError> {
        if spec.options.iceberg_catalog.is_some() {
            if !crate::is_remote_uri(&spec.target_path) {
                return Ok(Vec::new());
            }
            return self.credentials.wire_entries_for_root(&spec.target_path);
        }
        Ok(self.credentials.to_wire_entries())
    }

    fn prepare_remote_sink(&self, spec: &SinkSpec, schema: &Schema) -> exn::Result<(), IoError> {
        let cfg = self.sink_config(spec);
        prepare_remote_sink(&cfg, schema)
    }

    fn cleanup_aborted_remote_sink(&self, spec: &SinkSpec, run_id: &str) {
        let cfg = self.sink_config(spec);
        cleanup_aborted_remote_sink(&cfg, run_id);
    }

    fn cleanup_worker_remote_staging(
        &self,
        _target_location: &str,
        _staging_dir: &Path,
        _worker_id: usize,
    ) {
        // Remote sinks encode 100% in memory; no worker-local staging files exist on disk.
    }

    fn open_driver_writer(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        staging_dir: &Path,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError> {
        let cfg = self.sink_config(spec);
        let writer = DriverSinkWriter::new(cfg, schema.clone(), staging_dir, worker_id, driver_id)?;
        Ok(Box::new(writer))
    }

    fn encode_worker_outcomes(&self, driver_outcomes: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError> {
        let decoded = decode_driver_parts(driver_outcomes)?;
        encode_driver_outcomes_json(&decoded)
    }

    fn commit_sink_local(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        let cfg = self.sink_config(spec);
        let decoded = decode_driver_parts(driver_outcomes)?;
        self.commit(&cfg, schema, decoded)
    }

    fn commit_sink_distributed(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        expected_staging_dir: &Path,
        worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        let cfg = self.sink_config(spec);
        let mut all_outcomes = Vec::new();
        for (wid, payload) in worker_outcomes {
            let outcomes = decode_driver_outcomes_json(payload)?;
            if outcomes
                .iter()
                .any(|o| o.staging_dir != expected_staging_dir || o.worker_id != *wid)
            {
                exn::bail!(IoError::internal(
                    "Worker returned an outcome for the wrong sink stage"
                ));
            }
            all_outcomes.extend(outcomes);
        }
        self.commit(&cfg, schema, all_outcomes)
    }
}

impl WorkerStorageProvider for IoStorageProvider {
    fn decode_stage_source(
        &self,
        name: &str,
        schema: &Schema,
        payload: &[u8],
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        crate::stage_scan::decode_stage_source_with_registry(
            name,
            schema,
            payload,
            credentials,
            self.format_registry.as_deref(),
            &self.credentials,
        )
    }

    fn decode_stage_source_for_attempt(
        &self,
        replay_off_owner: bool,
        name: &str,
        schema: &Schema,
        payload: &[u8],
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let decode = || self.decode_stage_source(name, schema, payload, credentials);
        if replay_off_owner {
            crate::caching::REPLAY_SOURCE.sync_scope((), decode)
        } else {
            decode()
        }
    }

    fn sink_runtime_with_credentials(
        &self,
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Option<Arc<dyn SinkRuntime>>, IoError> {
        let creds = self.worker_credentials(credentials)?;
        Ok(Some(Arc::new(Self {
            credentials: creds,
            ..self.clone()
        })))
    }

    fn execute_compaction_task_json(&self, task_json: &[u8]) -> exn::Result<Vec<u8>, IoError> {
        let task = decode_compaction_task_json(task_json)?;
        let location = task.location();
        let outcome = if crate::is_remote_uri(&location) {
            execute_compaction_group_location(&task, &self.credentials)?
        } else {
            self.credentials
                .location_policy()
                .check_write_path(&location)?;
            self.credentials
                .location_policy()
                .check_write_path(&task.staging_dir.to_string_lossy())?;
            crate::iceberg::compact::execute_managed_compaction_group(&task)?
        };
        encode_compaction_outcome_json(&outcome)
    }
}

fn shared_provider() -> Arc<IoStorageProvider> {
    ensure_wire_codecs();
    crate::IoGlobalContext::current().shared_provider.clone()
}

/// Returns a process-wide [`WorkerStorageProvider`] backed by `goose-io` (zero-disk spill
/// disabled).
pub fn io_storage_provider() -> Arc<dyn WorkerStorageProvider> {
    shared_provider()
}

/// Returns a [`WorkerStorageProvider`] backed by `goose-io`, optionally enabling local-disk
/// operator spill under `spill_dir` (e.g., `<scratch_dir>/spill`).
pub fn io_storage_provider_with_spill_dir(
    spill_dir: Option<PathBuf>,
) -> Arc<dyn WorkerStorageProvider> {
    match spill_dir {
        None => shared_provider(),
        Some(dir) => Arc::new(IoStorageProvider::default().with_spill_dir(Some(dir))),
    }
}

/// Returns a process-wide [`SinkRuntime`] backed by `goose-io`.
pub fn io_sink_runtime() -> Arc<dyn SinkRuntime> {
    shared_provider()
}

/// Returns a [`SinkRuntime`] backed by `goose-io` parameterized with scoped [`StorageCredentials`].
pub fn io_sink_runtime_with_credentials(credentials: StorageCredentials) -> Arc<dyn SinkRuntime> {
    if credentials.is_empty() && *credentials.location_policy() == crate::LocationPolicy::default()
    {
        shared_provider()
    } else {
        Arc::new(IoStorageProvider::with_credentials(credentials))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::COMPRESSED_CHUNK_FLAG;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    use goose_vector::decode_row_vector_chunk;
    use goose_vector::encode_row_vector_chunk;
    use goose_vector::encode_row_vector_chunk_compressed;

    use super::*;

    #[test]
    fn named_iceberg_workers_receive_only_the_table_prefix() {
        let warehouse = "s3://fixture/lake";
        let table = "s3://fixture/lake/sales/events";
        let credentials =
            StorageCredentials::from_wire_entries(vec![(warehouse.into(), Vec::new(), None)])
                .unwrap();
        let provider = IoStorageProvider::with_credentials(credentials);
        let mut spec = SinkSpec::new(
            table,
            goose_ir::SinkFormat::Iceberg,
            goose_ir::SinkWriteMode::Append,
        );
        spec.options.iceberg_catalog = Some(goose_ir::plan::IcebergCatalogWrite {
            warehouse: warehouse.into(),
            namespace: vec!["sales".into()],
            name: "events".into(),
            base: None,
        });
        assert_eq!(
            provider.try_sink_credentials_wire(&spec).unwrap(),
            vec![(table.into(), Vec::new(), None)]
        );
    }

    #[test]
    fn wire_credentials_keep_worker_policy_for_shuffle_and_sink() {
        let policy = crate::LocationPolicy::confined(Vec::new());
        let provider = IoStorageProvider::with_credentials(
            StorageCredentials::default().with_location_policy(policy),
        );
        let grants = vec![("s3://fixture-bucket".into(), Vec::new(), None)];
        let target = std::env::temp_dir().join(crate::new_run_id());
        let location = target.to_str().unwrap();
        assert_eq!(
            provider
                .open_shuffle_store(location, grants.clone())
                .err()
                .unwrap()
                .code,
            ErrorCode::AccessDenied
        );
        let runtime = provider
            .sink_runtime_with_credentials(grants)
            .unwrap()
            .unwrap();
        let spec = SinkSpec::new(
            location,
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
        );
        let staging = runtime.staging_dir_for(location, "fixture-run");
        assert_eq!(
            runtime
                .open_driver_writer(&spec, &Schema::new(Vec::new()), &staging, 1, 0)
                .err()
                .unwrap()
                .code,
            ErrorCode::AccessDenied
        );
        assert!(!target.exists());
        assert!(!staging.exists());
    }

    #[test]
    fn lz4_wire_chunk_compression_roundtrip_and_corruption_bounds() {
        ensure_wire_codecs();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, false),
        ]));
        let n = 512usize;
        let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64 % 8)).collect();
        let tags: Vec<ScalarValue> = (0..n)
            .map(|i| {
                ScalarValue::Utf8(format!(
                    "compressible_wire_exchange_payload_segment_{:02}",
                    i % 4
                ))
            })
            .collect();
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &tags).unwrap()),
            ],
        )
        .unwrap();

        let raw_wire = encode_row_vector_chunk(std::slice::from_ref(&batch));
        let comp_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&batch));
        let header = u32::from_le_bytes(comp_wire[0..4].try_into().unwrap());
        assert_ne!(header & COMPRESSED_CHUNK_FLAG, 0);
        assert!(
            comp_wire.len() * 2 < raw_wire.len(),
            "expected LZ4 wire chunk < 50% of raw size: comp={}, raw={}",
            comp_wire.len(),
            raw_wire.len()
        );
        let decoded = decode_row_vector_chunk(&comp_wire).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0], batch);

        // Corrupt uncompressed_len above MAX_DECOMPRESSED_CHUNK_BYTES -> DataCorruption.
        let mut zip_bomb = comp_wire.clone();
        let over_cap = (MAX_DECOMPRESSED_CHUNK_BYTES as u32) + 1;
        zip_bomb[4..8].copy_from_slice(&over_cap.to_le_bytes());
        assert_eq!(
            decode_row_vector_chunk(&zip_bomb).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }

    #[test]
    fn column_encoded_wire_chunk_roundtrip_and_reservation() {
        use goose_vector::COLUMN_ENCODED_CHUNK_FLAG;
        use goose_vector::ChunkEncodeOptions;
        use goose_vector::WireColumnEncoding;
        use goose_vector::encode_row_vector_chunk_with_options;
        use goose_vector::row_vector_chunk_decode_reservation;

        ensure_wire_codecs();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("tag", DataType::Utf8, false),
        ]));
        let n = 4096usize;
        let ids: Vec<ScalarValue> = (0..n)
            .map(|i| {
                if i % 23 == 7 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i % 11) as i64)
                }
            })
            .collect();
        let tags: Vec<ScalarValue> = (0..n)
            .map(|i| ScalarValue::Utf8(format!("tag-{}", i % 5)))
            .collect();
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &tags).unwrap()),
            ],
        )
        .unwrap();

        for forced in [
            None,
            Some(WireColumnEncoding::ForBitPack),
            Some(WireColumnEncoding::DeltaBitPack),
            Some(WireColumnEncoding::PforFastLanes1024),
        ] {
            let wire = encode_row_vector_chunk_with_options(
                std::slice::from_ref(&batch),
                ChunkEncodeOptions {
                    allowed_encodings: goose_vector::WireColumnEncodingSet::ALL,
                    forced_encoding: forced,
                    block_compress: false,
                    skip_chunk_lz4_when_covered: false,
                },
            );
            let header = u32::from_le_bytes(wire[0..4].try_into().unwrap());
            assert_ne!(header & COLUMN_ENCODED_CHUNK_FLAG, 0, "{forced:?}");
            let hint = u64::from_le_bytes(wire[4..12].try_into().unwrap());
            assert!(hint > 0, "{forced:?}");
            assert_eq!(
                decode_row_vector_chunk(&wire).unwrap()[0],
                batch,
                "{forced:?}"
            );
            let reservation = row_vector_chunk_decode_reservation(&wire).unwrap();
            assert!(reservation >= wire.len() + hint as usize);
        }

        let compressed = encode_row_vector_chunk_with_options(
            std::slice::from_ref(&batch),
            ChunkEncodeOptions {
                allowed_encodings: goose_vector::WireColumnEncodingSet::ALL,
                forced_encoding: None,
                block_compress: true,
                skip_chunk_lz4_when_covered: false,
            },
        );
        let header = u32::from_le_bytes(compressed[0..4].try_into().unwrap());
        assert_ne!(header & COLUMN_ENCODED_CHUNK_FLAG, 0);
        let hint = u64::from_le_bytes(compressed[4..12].try_into().unwrap());
        assert!(hint > 0);
        assert_eq!(decode_row_vector_chunk(&compressed).unwrap()[0], batch);
        let reservation = row_vector_chunk_decode_reservation(&compressed).unwrap();
        assert!(reservation >= compressed.len() + hint as usize);
    }
    #[test]
    fn column_encoded_chunk_covers_all_types_determinism_and_hint_validation() {
        use goose_vector::COLUMN_ENCODED_CHUNK_FLAG;
        use goose_vector::ChunkDecodeStats;
        use goose_vector::ChunkEncodeOptions;
        use goose_vector::FrameEncodeOptions;
        use goose_vector::GooseFrame;
        use goose_vector::WireColumnEncoding;
        use goose_vector::decode_row_vector_chunk_with_stats;
        use goose_vector::encode_row_vector_chunk_with_options;
        use goose_vector::row_vector_chunk_decode_reservation;

        ensure_wire_codecs();
        let types = vec![
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Date32,
            DataType::TimestampMicros,
            DataType::Decimal(15, 2),
            DataType::Utf8,
        ];
        let schema = Arc::new(Schema::new(
            types
                .iter()
                .enumerate()
                .map(|(i, dt)| Field::new(format!("c{i}"), dt.clone(), true))
                .collect(),
        ));
        let n = 512usize;
        let mut columns = Vec::new();
        for (i, dt) in types.iter().enumerate() {
            let values: Vec<ScalarValue> = (0..n)
                .map(|row| {
                    if row % 29 == 3 {
                        return ScalarValue::Null(dt.clone());
                    }
                    let v = ((row + i) % 13) as i64;
                    match dt {
                        DataType::Int8 => ScalarValue::Int8(v as i8),
                        DataType::Int16 => ScalarValue::Int16(v as i16),
                        DataType::Int32 => ScalarValue::Int32(v as i32),
                        DataType::Int64 => ScalarValue::Int64(v),
                        DataType::UInt8 => ScalarValue::UInt8(v as u8),
                        DataType::UInt16 => ScalarValue::UInt16(v as u16),
                        DataType::UInt32 => ScalarValue::UInt32(v as u32),
                        DataType::UInt64 => ScalarValue::UInt64(v as u64),
                        DataType::Date32 => ScalarValue::Date32(v as i32),
                        DataType::TimestampMicros => ScalarValue::TimestampMicros(v * 1_000),
                        DataType::Decimal(15, 2) => ScalarValue::Decimal128(i128::from(v), 15, 2),
                        DataType::Utf8 => ScalarValue::Utf8(format!("value-{}", v % 4)),
                        _ => unreachable!(),
                    }
                })
                .collect();
            columns.push(Arc::new(Vector::from_scalars(dt, &values).unwrap()));
        }
        let batch = RowVector::new(schema, columns).unwrap();

        for forced in [
            None,
            Some(WireColumnEncoding::ForBitPack),
            Some(WireColumnEncoding::DeltaBitPack),
            Some(WireColumnEncoding::PforFastLanes1024),
        ] {
            let options = ChunkEncodeOptions {
                allowed_encodings: goose_vector::WireColumnEncodingSet::ALL,
                forced_encoding: forced,
                block_compress: false,
                skip_chunk_lz4_when_covered: false,
            };
            let first = encode_row_vector_chunk_with_options(std::slice::from_ref(&batch), options);
            let second =
                encode_row_vector_chunk_with_options(std::slice::from_ref(&batch), options);
            assert_eq!(first, second, "{forced:?} must be deterministic");
            let header = u32::from_le_bytes(first[..4].try_into().unwrap());
            assert_ne!(header & COLUMN_ENCODED_CHUNK_FLAG, 0, "{forced:?}");
            let hint = u64::from_le_bytes(first[4..12].try_into().unwrap());
            assert!(hint > 0, "{forced:?}");
            let (decoded, stats): (Vec<RowVector>, ChunkDecodeStats) =
                decode_row_vector_chunk_with_stats(&first).unwrap();
            assert_eq!(decoded, vec![batch.clone()], "{forced:?}");
            assert!(stats.column_decode_cpu_ns.is_some());
            assert!(
                row_vector_chunk_decode_reservation(&first).unwrap() >= first.len() + hint as usize
            );

            // An understated hint is rejected before any encoded column is materialized.
            let mut understated = first.clone();
            understated[4..12].copy_from_slice(&0u64.to_le_bytes());
            assert_eq!(
                decode_row_vector_chunk(&understated).unwrap_err().code,
                ErrorCode::DataCorruption,
                "{forced:?}"
            );
            let mut over_limit = first.clone();
            over_limit[4..12].copy_from_slice(&(1u64 << 40).to_le_bytes());
            assert_eq!(
                decode_row_vector_chunk(&over_limit).unwrap_err().code,
                ErrorCode::DataCorruption,
                "{forced:?}"
            );
        }

        // A chunk that does not declare column encoding cannot smuggle an encoded column past
        // the reservation budget.
        let int_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let ints: Vec<ScalarValue> = (0..256).map(|i| ScalarValue::Int64(i % 7)).collect();
        let int_batch = RowVector::new(
            int_schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &ints).unwrap(),
            )],
        )
        .unwrap();
        let mut frame = Vec::new();
        GooseFrame::try_encode_batch_into_with_options(
            &int_batch,
            &mut frame,
            FrameEncodeOptions {
                allowed_encodings: goose_vector::WireColumnEncodingSet::ALL,
                forced_encoding: Some(WireColumnEncoding::ForBitPack),
            },
        )
        .unwrap();
        let mut unflagged = Vec::with_capacity(8 + frame.len());
        unflagged.extend_from_slice(&1u32.to_le_bytes());
        unflagged.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        unflagged.extend_from_slice(&frame);
        assert_eq!(
            decode_row_vector_chunk(&unflagged).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }

    #[test]
    fn string_lz4_column_encoding_and_chunk_skip() {
        use goose_vector::Bitmap;
        use goose_vector::COLUMN_ENCODED_CHUNK_FLAG;
        use goose_vector::COMPRESSED_CHUNK_FLAG;
        use goose_vector::ChunkEncodeOptions;
        use goose_vector::DictionaryVector;
        use goose_vector::WireColumnEncodingSet;
        use goose_vector::decode_row_vector_chunk;
        use goose_vector::encode_row_vector_chunk_with_options;
        use goose_vector::row_vector_chunk_decode_reservation;

        ensure_wire_codecs();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let n = 4096usize;
        let ids: Vec<ScalarValue> = (0..n as i64).map(ScalarValue::Int64).collect();
        let tags: Vec<ScalarValue> = (0..n)
            .map(|i| {
                if i % 31 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("group-{}", i % 7))
                }
            })
            .collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &tags).unwrap()),
            ],
        )
        .unwrap();

        // All material columns covered -> skip whole-chunk LZ4 even though block_compress=true.
        let covered = encode_row_vector_chunk_with_options(
            std::slice::from_ref(&batch),
            ChunkEncodeOptions {
                allowed_encodings: WireColumnEncodingSet::ALL,
                forced_encoding: None,
                block_compress: true,
                skip_chunk_lz4_when_covered: true,
            },
        );
        let header = u32::from_le_bytes(covered[..4].try_into().unwrap());
        assert_ne!(header & COLUMN_ENCODED_CHUNK_FLAG, 0);
        assert_eq!(header & COMPRESSED_CHUNK_FLAG, 0);
        let hint = u64::from_le_bytes(covered[4..12].try_into().unwrap());
        assert!(hint > 0);
        assert_eq!(
            decode_row_vector_chunk(&covered).unwrap(),
            vec![batch.clone()]
        );
        assert!(
            row_vector_chunk_decode_reservation(&covered).unwrap() >= covered.len() + hint as usize
        );

        // String column not allowed -> uncovered -> whole-chunk LZ4 fallback still applies.
        let fallback = encode_row_vector_chunk_with_options(
            std::slice::from_ref(&batch),
            ChunkEncodeOptions {
                allowed_encodings: WireColumnEncodingSet::ALL_INTEGER,
                forced_encoding: None,
                block_compress: true,
                skip_chunk_lz4_when_covered: true,
            },
        );
        let header = u32::from_le_bytes(fallback[..4].try_into().unwrap());
        assert_ne!(header & COLUMN_ENCODED_CHUNK_FLAG, 0);
        assert_ne!(header & COMPRESSED_CHUNK_FLAG, 0);
        assert_eq!(decode_row_vector_chunk(&fallback).unwrap(), vec![batch]);
        let reservation = row_vector_chunk_decode_reservation(&fallback).unwrap();
        assert!(reservation >= fallback.len());

        // Dictionary strings are covered too: the LZ4-flat candidate can win and decodes by value.
        let dict_schema = Arc::new(Schema::new(vec![Field::new("tag", DataType::Utf8, false)]));
        let values = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("north".into()),
                    ScalarValue::Utf8("south".into()),
                ],
            )
            .unwrap(),
        );
        let indices: Vec<u32> = (0..n as u32).map(|i| i % 2).collect();
        let dict_col = Arc::new(Vector::Dictionary(DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&indices),
            values,
            nulls: Some(Bitmap::from_bools(
                &(0..n).map(|i| i % 19 != 0).collect::<Vec<_>>(),
            )),
        }));
        let dict_batch = RowVector::new(dict_schema, vec![dict_col]).unwrap();
        let dict_wire = encode_row_vector_chunk_with_options(
            std::slice::from_ref(&dict_batch),
            ChunkEncodeOptions {
                allowed_encodings: WireColumnEncodingSet::LZ4,
                forced_encoding: None,
                block_compress: true,
                skip_chunk_lz4_when_covered: true,
            },
        );
        let header = u32::from_le_bytes(dict_wire[..4].try_into().unwrap());
        assert_ne!(header & COLUMN_ENCODED_CHUNK_FLAG, 0);
        assert_eq!(header & COMPRESSED_CHUNK_FLAG, 0);
        let decoded = decode_row_vector_chunk(&dict_wire).unwrap();
        assert_eq!(decoded.len(), 1);
        for row in 0..n {
            assert_eq!(
                decoded[0].column(0).get_scalar(row),
                dict_batch.column(0).get_scalar(row),
                "row {row}"
            );
        }
    }
}
