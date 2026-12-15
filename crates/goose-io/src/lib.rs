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

//! Format-agnostic storage and codec layer isolating Apache OpenDAL (`fs`, `s3`, `gcs`, `azblob`,
//! `http`), `cache2` sparse block caching, Parquet scans and writes, Apache Iceberg v2/v3,
//! streaming JSONL/CSV/TSV, `lz4_flex` operator spill, and the dependency-free `#[repr(C)]` Apache
//! Arrow C Data & Stream Interface.

mod global;
pub use global::IoGlobalContext;
pub use global::IoRuntime;

pub mod caching;
pub mod policy;
pub use caching::CacheHint;
pub use caching::CacheSettings;
pub use caching::CacheStats;
pub use caching::CachingObjectStore;
pub use caching::LocalFileStore;
pub use caching::wrap_with_process_cache;
pub mod adaptive_encoder;
mod arrow_batch;
pub mod arrow_ffi;
pub mod arrow_ipc;
pub mod auth;
pub mod aws_credentials;
mod cached_reader;
pub mod credentials;
mod delegation;
pub mod error;
pub mod execution_log;
pub mod format_spi;
pub mod glob_hive;
pub mod goose_db;
pub mod http_client;
pub mod iceberg;
mod io_channel;
pub mod io_scheduler;
mod local_io;
mod local_scan;
mod location;
pub mod memory;
pub mod mounts;
pub mod object_store;
pub mod opendal_store;
pub use goose_parquet::decoder as parquet_decoder;
pub mod parquet_reader;
pub mod parquet_variant;
pub mod parquet_writer;
pub mod percent;
pub mod pread;
pub mod prefetch;
pub mod range_source;
pub mod runtime_filter;
pub mod sample;
pub mod secrets;
pub mod shuffle_store;
pub mod sink;
pub mod spill;
pub mod stage_scan;
pub mod stats;
pub mod storage_provider;
pub mod table_source;
pub mod text_source;
mod text_stream;
mod uring;
#[cfg(any(windows, test))]
mod windows_file;
pub mod workspace;
pub mod workspace_v2;
pub mod ws;

pub use adaptive_encoder::AdaptiveEncoderConfig;
pub use adaptive_encoder::AdaptiveParquetWriter;
pub use adaptive_encoder::ColumnEncodeDecision;
pub use adaptive_encoder::EncoderProfile;
pub use adaptive_encoder::ParquetEncodeReport;
pub use adaptive_encoder::plan_parquet_encoding;
pub use adaptive_encoder::write_adaptive_parquet_file;
pub use arrow_ffi::ArrowArray;
pub use arrow_ffi::ArrowArrayStream;
pub use arrow_ffi::ArrowSchema;
pub use arrow_ffi::export_arrow_stream;
pub use arrow_ffi::import_arrow_stream;
pub use bytes::Bytes;
pub use cached_reader::CachedChunkReader;
pub use cached_reader::CachedObjectReader;
pub use cached_reader::CachedObjectStream;
pub use cached_reader::ReadOptions;
pub use cached_reader::ScanBudgetMode;
pub use error::IoError;
pub use format_spi::FormatDriver;
pub use format_spi::FormatOpenContext;
pub use format_spi::FormatRegistry;
pub use format_spi::FormatSinkDestination;
pub use format_spi::FormatSinkPart;
pub use format_spi::FormatSinkWriter;
pub use format_spi::FormatStageContext;
pub use glob_hive::absolute_local_path;
pub use glob_hive::contains_glob;
pub use glob_hive::expand_locations_with_roots;
pub use glob_hive::is_supported_data_extension;
pub use glob_hive::is_text_data_extension;
pub use goose_db::GooseAutoCompactPolicy;
pub use goose_db::GooseColumnWriteOptions;
pub use goose_db::GooseCompactionReport;
pub use goose_db::GooseDb;
pub use goose_db::GooseFileWriter;
pub use goose_db::GooseSortKey;
pub use goose_db::GooseStorageStats;
pub use goose_db::GooseTableSource;
pub use goose_db::GooseTableWriter;
pub use goose_db::GooseWriteOptions;
pub use goose_db::GooseWriteSummary;
pub use goose_db::compact_goose_db;
pub use goose_db::compact_goose_db_if_needed;
pub use goose_format;
pub use iceberg::CompactionGroupOutcome;
pub use iceberg::CompactionGroupTask;
pub use iceberg::DEFAULT_COMPACT_MANIFEST_BYTES;
pub use iceberg::DEFAULT_COMPACT_TARGET_FILE_BYTES;
pub use iceberg::DataCompactionConfig;
pub use iceberg::DataCompactionReport;
pub use iceberg::ExpireSnapshotsReport;
pub use iceberg::IcebergSnapshot;
pub use iceberg::IcebergTableMetadata;
pub use iceberg::IcebergTableSource;
pub use iceberg::IcebergTableWriter;
pub use iceberg::OrphanFilesReport;
pub use iceberg::PartitionConfig;
pub use iceberg::PartitionTransform;
pub use iceberg::RewriteManifestsReport;
pub use iceberg::cleanup_aborted_remote_compaction;
pub use iceberg::commit_data_compaction;
pub use iceberg::commit_data_compaction_location;
pub use iceberg::decode_compaction_outcome_json;
pub use iceberg::encode_compaction_task_json;
pub use iceberg::execute_compaction_group;
pub use iceberg::execute_compaction_group_location;
pub use iceberg::expire_snapshots;
pub use iceberg::expire_snapshots_location;
pub use iceberg::plan_data_compaction;
pub use iceberg::plan_data_compaction_location;
pub use iceberg::remote_compaction_staging_dir;
pub use iceberg::remove_orphan_files;
pub use iceberg::remove_orphan_files_location;
pub use iceberg::rewrite_manifests;
pub use iceberg::rewrite_manifests_location;
pub use io_channel::IoOneshotReceiver;
pub use io_channel::IoOneshotSender;
pub use io_channel::io_oneshot;
pub use location::delete_location_directory;
pub use location::delete_location_files;
pub use location::hive_partition;
pub use location::is_dedicated_dir_location;
pub use location::is_parquet_dataset;
pub use location::is_parquet_layout;
pub use location::purge_dataset_directory;
pub use location::same_storage_location;
pub use location::validate_dataset_ancestors;
pub use memory::MemoryTableSource;
pub use object_store::BoxFuture;
pub use object_store::ByteRange;
pub use object_store::CoalesceOptions;
pub use object_store::ObjectReadMetadata;
pub use object_store::ObjectStore;
pub use object_store::ObjectStoreMetrics;
pub use object_store::ObjectStoreMetricsSnapshot;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use object_store::SimulatedObjectStore;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use object_store::SimulatedObjectStoreConfig;
pub use object_store::io_runtime;
pub use object_store::load_parquet_metadata_from_store;
pub use object_store::run_io;
pub use opendal_store::OpenDalObjectStore;
pub use opendal_store::canonicalize_remote_uri;
pub use opendal_store::child_uri;
pub use opendal_store::expand_parquet_locations;
pub use opendal_store::is_remote_uri;
pub use opendal_store::local_path_from_location;
pub use opendal_store::open_store_for_location;
pub use opendal_store::redact_uri;
pub use opendal_store::redact_uri_in_text;
pub use parquet_decoder::EarlyPredicate;
pub use parquet_reader::ParquetTableSource;
pub use parquet_reader::read_parquet_schema;
pub use parquet_writer::StreamingParquetWriter;
pub use parquet_writer::write_parquet_file;
pub use parquet_writer::write_parquet_file_with_field_ids;
pub use policy::HttpUrlPolicy;
pub use policy::LocalPathPolicy;
pub use policy::LocationPolicy;
pub use pread::PreadFile;
pub use prefetch::ObjectStoreScanMode;
pub use prefetch::ObjectStoreScanOptions;
pub use range_source::RangeTableSource;
pub use runtime_filter::BloomFilter;
pub use runtime_filter::EXACT_BITSET_MAX_SPAN;
pub use runtime_filter::RuntimeFilter;
pub use runtime_filter::RuntimeFilterKind;
pub use sample::SampleMetadataSource;
pub use sample::SampleTableSource;
pub use sample::is_sample_uri;
pub use sink::DriverSinkOutcome;
pub use sink::DriverSinkWriter;
pub use sink::SinkCommitSummary;
pub use sink::SinkConfig;
pub use sink::SinkFormat;
pub use sink::SinkWriteMode;
pub use sink::cleanup_staging_dir;
pub use sink::commit_custom_local_directory;
pub use sink::commit_custom_single_file;
pub use sink::commit_sink;
pub use sink::decode_driver_outcomes_json;
pub use sink::decode_sink_commit_summary_json;
pub use sink::discover_parquet_files;
pub use sink::encode_driver_outcomes_json;
pub use sink::encode_sink_commit_summary_json;
pub use sink::new_run_id;
pub use sink::staging_dir_for;
pub use sink::staging_dir_for_location;
pub use spill::DiskSpillRuntime;
pub use stage_scan::encode_custom_stage_source;
pub use stage_scan::encode_custom_stage_source_with_options;
pub use storage_provider::IoStorageProvider;
pub use storage_provider::ensure_wire_chunk_compression;
pub use storage_provider::ensure_wire_codecs;
pub use storage_provider::io_sink_runtime;
pub use storage_provider::io_storage_provider;
pub use storage_provider::io_storage_provider_with_spill_dir;
pub use table_source::CustomMorsel;
pub use table_source::IoMorsel;
pub use table_source::MemoryMorsel;
pub use table_source::ParquetMorsel;
pub use table_source::ScanPlanStats;
pub use table_source::SinkCommitInfo;
pub use table_source::SinkDriverWriter;
pub use table_source::SinkRuntime;
pub use table_source::TableSource;
pub use table_source::WireGrantEntry;
pub use table_source::WorkerStorageProvider;
pub use table_source::source_format_name;
pub use table_source::source_partition_columns;
pub use text_source::StdinBuffer;
pub use text_source::TextFormat;
pub use text_source::TextScanOptions;
pub use text_source::TextTableSource;
pub use text_source::is_stdin_location;
pub use text_stream::TextCompression;

/// Converts filesystem failures without exposing authentication state.
pub fn local_access_error(path: &std::path::Path, error: std::io::Error) -> IoError {
    if let Some(error) = error.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return error.clone();
    }
    let message = format!("Cannot access '{}': {error}", path.display());
    match error.kind() {
        std::io::ErrorKind::NotFound => IoError::table_not_found(message),
        std::io::ErrorKind::PermissionDenied => IoError::auth_required(message),
        _ => IoError::transport(message),
    }
}

/// Whether a table reference identifies an ad-hoc dataset.
pub fn looks_like_data_location(name: &str) -> bool {
    looks_like_data_location_with_registry(name, IoGlobalContext::current().format_registry())
}

fn unique_folded_names<'a, T>(
    entries: impl Iterator<Item = (&'a str, T)>,
) -> std::collections::HashMap<String, Option<T>> {
    let mut folded = std::collections::HashMap::new();
    for (name, value) in entries {
        folded
            .entry(name.to_ascii_lowercase())
            .and_modify(|previous| *previous = None)
            .or_insert(Some(value));
    }
    folded
}

/// Recognizes path and URI syntax, including extensions registered by this session.
pub fn looks_like_data_location_with_registry(name: &str, registry: &FormatRegistry) -> bool {
    format_spi::FormatCandidates::new(registry).recognizes_extension(name)
        || name.starts_with("goose_scan://")
        || is_remote_uri(name)
        || name
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("file://"))
        || name == "-"
        || contains_glob(name)
        || name.contains('/')
        || std::path::Path::new(name).is_absolute()
        || goose_db::is_goose_location(name)
        || is_supported_data_extension(name)
        || name.to_ascii_lowercase().ends_with(".metadata.json")
}

/// Physical file formats accepted by a built-in scan. Open options are supplied
/// by the SQL binder or by explicit registration; neither path re-detects them.
#[derive(Clone, Copy)]
pub enum BuiltinFileFormat {
    Goose,
    Parquet,
    Text(Option<TextFormat>),
    Iceberg,
}

impl BuiltinFileFormat {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "goose" => Some(Self::Goose),
            "parquet" => Some(Self::Parquet),
            "csv" => Some(Self::Text(Some(TextFormat::Csv))),
            "tsv" => Some(Self::Text(Some(TextFormat::Tsv))),
            "jsonl" | "ndjson" => Some(Self::Text(Some(TextFormat::Jsonl))),
            "iceberg" => Some(Self::Iceberg),
            _ => None,
        }
    }

    pub fn open(
        self,
        name: &str,
        location: &str,
        credentials: credentials::StorageCredentials,
        table: Option<&str>,
        snapshot: Option<i64>,
        options: TextScanOptions,
    ) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
        use std::sync::Arc;
        Ok(match self {
            Self::Goose => {
                Arc::new(GooseDb::inspect_location(location, credentials)?.open_table(name, table)?)
            }
            Self::Parquet => {
                parquet_reader::ParquetListing::expand(&[location.to_owned()], &credentials)?
                    .open_shared(name, credentials, options.filename)?
            }
            Self::Text(format) => Arc::new(TextTableSource::open_locations_with_options(
                name,
                vec![location.to_owned()],
                format,
                options,
                credentials,
            )?),
            Self::Iceberg => Arc::new(IcebergTableSource::open_location(
                name,
                location,
                snapshot,
                credentials,
            )?),
        })
    }
}

/// Opens a local or remote dataset using built-in formats and the host's registered drivers.
pub fn open_any_location(
    name: impl Into<String>,
    location: &str,
    credentials: credentials::StorageCredentials,
) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
    open_any_location_with_registry(
        name,
        location,
        credentials,
        IoGlobalContext::current().format_registry(),
    )
}

/// Opens a dataset with session registrations taking precedence over host registrations.
/// Built-in types remain authoritative for their file extensions and table directories.
pub fn open_any_location_with_registry(
    name: impl Into<String>,
    location: &str,
    credentials: credentials::StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
    let trimmed = location.trim();
    credentials.location_policy().check_read_path(trimmed)?;
    ensure_wire_codecs();
    let table_name = name.into();
    let clean = trimmed.split(['?', '#']).next().unwrap_or(trimmed);

    let open = |format: BuiltinFileFormat| {
        format.open(
            &table_name,
            trimmed,
            credentials.clone(),
            None,
            None,
            TextScanOptions::default(),
        )
    };
    if goose_db::is_goose_location(trimmed) {
        return open(BuiltinFileFormat::Goose);
    }
    if clean
        .rsplit('.')
        .next()
        .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
    {
        return open(BuiltinFileFormat::Parquet);
    }
    if is_text_data_extension(clean) || text_source::is_stdin_location(trimmed) {
        return open(BuiltinFileFormat::Text(None));
    }
    if clean.to_ascii_lowercase().ends_with(".metadata.json") {
        return open(BuiltinFileFormat::Iceberg);
    }

    let candidates = format_spi::FormatCandidates::new(registry);
    let non_glob = !contains_glob(trimmed);
    let is_dir = !candidates.is_empty()
        && (clean.ends_with('/')
            || (!is_remote_uri(trimmed)
                && non_glob
                && local_path_from_location(trimmed)?.is_dir()));
    let custom = (!is_dir && non_glob)
        .then(|| candidates.by_extension(trimmed))
        .flatten();
    if let Some(driver) = custom {
        return driver.open_table(&FormatOpenContext::new(
            &table_name,
            trimmed,
            &Default::default(),
            &credentials,
        ));
    }

    // Direct HTTP object stores do not support catalog directory listings.
    let http_magic_probe = non_glob
        && !is_dir
        && candidates.has_magic_probe()
        && clean.split_once("://").is_some_and(|(scheme, _)| {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        });

    // Iceberg accepts explicit .json metadata as well as table directories.
    if non_glob && (!http_magic_probe || clean.to_ascii_lowercase().ends_with(".json")) {
        let is_iceberg = if is_remote_uri(trimmed) {
            let store = OpenDalObjectStore::from_uri(trimmed, credentials.clone())?;
            iceberg::metadata::find_latest_metadata_location_in_store(&store, trimmed)?.is_some()
        } else {
            iceberg::metadata::try_is_iceberg_table_dir(&local_path_from_location(trimmed)?)?
        };
        if is_iceberg {
            return open(BuiltinFileFormat::Iceberg);
        }
    }

    if !http_magic_probe {
        let mut listed_sizes = std::collections::HashMap::new();
        let (text, parquet) = builtin_directory_files(
            trimmed,
            &credentials,
            non_glob && !is_dir && candidates.has_magic_probe(),
            &mut listed_sizes,
        )?;
        if !parquet.is_empty() {
            return Ok(parquet_reader::ParquetListing {
                files: parquet,
                sizes: listed_sizes,
                has_glob_or_dir: true,
            }
            .open_shared(&table_name, credentials, false)?);
        }
        if !text.is_empty() {
            return Ok(std::sync::Arc::new(TextTableSource::open_expanded(
                table_name,
                text,
                credentials,
                text_source::DEFAULT_TEXT_STRIPE_BYTES,
            )?));
        }
    }

    if !is_dir
        && non_glob
        && let Some(driver) = candidates.by_magic(trimmed, &credentials)?
    {
        return driver.open_table(&FormatOpenContext::new(
            &table_name,
            trimmed,
            &Default::default(),
            &credentials,
        ));
    }

    exn::bail!(IoError::table_not_found(format!(
        "No supported data files at '{}'",
        redact_uri(trimmed)
    )))
}

fn builtin_directory_files(
    trimmed: &str,
    credentials: &credentials::StorageCredentials,
    allow_missing: bool,
    listed_sizes: &mut std::collections::HashMap<String, u64>,
) -> exn::Result<(Vec<glob_hive::ExpandedFile>, Vec<glob_hive::ExpandedFile>), IoError> {
    // Plain directory or wildcard glob containing Parquet or Text files (incl. Hive k=v/)
    let files = match glob_hive::expand_with_listed_sizes(
        &[trimmed.to_owned()],
        credentials,
        Some(is_supported_data_extension),
        Some(listed_sizes),
    ) {
        Ok(files) => files,
        Err(error) if allow_missing && error.code == goose_ir::ErrorCode::TableNotFound => {
            Vec::new()
        }
        Err(error) => return Err(error),
    };
    let (text, parquet): (Vec<_>, Vec<_>) = files
        .into_iter()
        .filter(|f| {
            is_supported_data_extension(&f.uri)
                && f.scan_root.as_ref().is_none_or(|root| {
                    f.uri
                        .strip_prefix(root.trim_end_matches('/'))
                        .is_none_or(|relative| {
                            !relative
                                .trim_start_matches('/')
                                .rsplit_once('/')
                                .is_some_and(|(dirs, _)| {
                                    dirs.split('/').any(|dir| dir == "metadata")
                                })
                        })
                })
        })
        .partition(|f| is_text_data_extension(&f.uri));

    Ok((text, parquet))
}

/// Opens a dataset in an explicitly named built-in or registered format.
pub fn open_with_format(
    name: impl Into<String>,
    location: &str,
    format: &str,
    options: &std::collections::BTreeMap<String, String>,
    credentials: credentials::StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
    let location = location.trim();
    credentials.location_policy().check_read_path(location)?;
    if is_stdin_location(location) {
        exn::bail!(IoError::invalid_sql(
            "Explicit format opens do not accept stdin"
        ));
    }
    ensure_wire_codecs();
    let name = name.into();
    let format = format.trim().to_ascii_lowercase();
    if let Some(driver) = registry.resolve(&format) {
        return driver.open_table(&FormatOpenContext::new(
            &name,
            location,
            options,
            &credentials,
        ));
    }
    if !options.is_empty() {
        exn::bail!(IoError::invalid_sql("Unsupported explicit format options"));
    }
    BuiltinFileFormat::named(&format)
        .ok_or_else(|| IoError::invalid_sql("Unknown format driver"))?
        .open(
            &name,
            location,
            credentials,
            None,
            None,
            TextScanOptions::default(),
        )
}
