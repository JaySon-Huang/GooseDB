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

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use asyncband::shutdown as async_shutdown;
use goose_control::AuthState;
use goose_control::BearerToken;
use goose_control::ClusterTokens;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::OptimizeOptions;
use goose_io::workspace::WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;

use crate::cli::ProvisionerKind;
use crate::cli::ServeArgs;
use crate::cli::ShuffleCompressionArg;
use crate::cli::ShuffleModeArg;
use crate::config;
use crate::config::ByteSize;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::platform::close_cache;
use crate::platform::default_threads;
use crate::platform::open_cache;
use crate::platform::prepare_local_warehouse;
use crate::platform::resolve_cache_settings;
use crate::platform::resolve_drain_timeout;
use crate::platform::resolve_idle_exit_secs;
use crate::platform::resolve_memory_limit_bytes;
use crate::platform::resolve_optional_threads;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_size;
use crate::platform::resolve_string;
use crate::platform::resolve_u64;
use crate::platform::resolve_usize;
use crate::platform::wait_for_shutdown_signal;
use crate::workspace;

const AUTO_COMPACT_INTERVAL_SECS: u64 = 60;

pub(crate) struct ResolvedServeConfig {
    allow_local_paths: bool,
    read_only: bool,
    cors_allow_origins: Vec<String>,
    warehouse: Option<String>,
    pub(crate) http_addr: String,
    scratch_dir: Option<PathBuf>,
    auto_compact: bool,
    shuffle_mode: ShuffleModeArg,
    shuffle_compression: ShuffleCompressionArg,
    shuffle_column_encoding: goose_exec::ShuffleColumnEncoding,
    shuffle_uri: Option<String>,
    pub(crate) state_uri: Option<String>,
    pub(crate) job_store_tier: goose_control::JobStoreTier,
    default_timeout_ms: Option<u64>,
    default_max_scan_bytes: Option<u64>,
    max_cell_input_rows: Option<usize>,
    max_cell_input_bytes: Option<usize>,
    notebooks_dir: Option<PathBuf>,
    drain_timeout: Duration,
    pub(crate) idle_exit_secs: Option<u64>,
    pub(crate) bearer: Option<String>,
    cluster_tokens: ClusterTokens,
    pub(crate) common_threads: Option<usize>,
    pub(crate) memory_limit_bytes: Option<usize>,
    cache: goose_io::caching::CacheSettings,
    pub(crate) pool: goose_control::PoolConfig,
    pub(crate) provisioner: ProvisionerKind,
    provisioner_webhook: Option<String>,
    provisioner_webhook_token: Option<String>,
}

fn parse_cors_origins(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<Vec<String>, CliError> {
    let origins = if !args.cors_allow_origin.is_empty() {
        args.cors_allow_origin.clone()
    } else if let Some(value) = config::non_empty_env("GOOSE_CORS_ALLOW_ORIGIN") {
        value.split(',').map(str::to_owned).collect()
    } else {
        file.server.cors_allow_origins.clone()
    };
    let policy = goose_io::HttpUrlPolicy::default();
    origins
        .into_iter()
        .map(|raw| {
            let origin = raw.trim();
            let parsed = policy.validate_http_url(origin).map_err(|_| {
                CliError::invalid_arg(
                    "Each CORS origin must be a specific HTTP(S) origin; wildcard is rejected",
                )
            })?;
            if parsed.origin().ascii_serialization() != origin {
                exn::bail!(CliError::invalid_arg(
                    "A CORS origin must contain only a scheme, host and optional port",
                ));
            }
            Ok(origin.to_owned())
        })
        .collect()
}

fn resolve_pool_config(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<goose_control::PoolConfig, CliError> {
    let mut pool = goose_control::PoolConfig {
        prewarm_enabled: !args.no_prewarm,
        ..Default::default()
    };
    if let Some(v) = resolve_usize(args.min_workers, "GOOSE_MIN_WORKERS", file.pool.min_workers)? {
        pool.min_workers = v;
    }
    if let Some(v) = resolve_usize(args.max_workers, "GOOSE_MAX_WORKERS", file.pool.max_workers)? {
        pool.max_workers = v;
    }
    if let Some(v) = resolve_u64(
        args.idle_ttl_secs,
        "GOOSE_IDLE_TTL_SECS",
        file.pool.idle_ttl_secs,
    )? {
        pool.idle_ttl_secs = v;
    }
    if let Some(sz) = resolve_size(
        args.scale_out_threshold,
        "GOOSE_SCALE_OUT_THRESHOLD",
        file.pool.scale_out_threshold,
    )? {
        pool.scale_out_threshold_bytes = sz.as_u64();
    }
    pool.max_local_scan_bytes = resolve_size(
        args.max_local_scan,
        "GOOSE_MAX_LOCAL_SCAN",
        file.pool.max_local_scan,
    )?
    .map(|size| size.as_u64());
    pool.validate().map_err(CliError::from_control)?;
    Ok(pool)
}

pub(crate) fn resolve_serve_config(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<ResolvedServeConfig, CliError> {
    let allow_local_paths = config::resolve_allow_local_paths(
        args.allow_local_paths,
        file.server.allow_local_paths.unwrap_or(false),
    )?;
    let read_only = config::resolve_bool_env(
        args.read_only,
        "GOOSE_READ_ONLY",
        file.server.read_only.unwrap_or(false),
    )?;
    let cors_allow_origins = parse_cors_origins(args, file)?;
    let warehouse = resolve_string(
        args.warehouse.as_deref(),
        "GOOSE_WAREHOUSE",
        file.server.warehouse.as_deref(),
    );
    let http_addr = resolve_string(
        args.http.as_deref(),
        "GOOSE_HTTP_ADDR",
        file.server.http.as_deref(),
    )
    .unwrap_or_else(|| "127.0.0.1:8080".into());
    let scratch_dir = resolve_scratch_dir(
        args.common.scratch_dir.as_deref(),
        file.server.scratch_dir.as_deref(),
    );

    let state_uri = resolve_string(
        args.state_uri.as_deref(),
        "GOOSE_STATE_URI",
        file.server.state_uri.as_deref(),
    );
    let tier = resolve_string(
        args.job_store_tier.as_deref(),
        "GOOSE_JOB_STORE_TIER",
        file.server.job_store_tier.as_deref(),
    );
    let job_store_tier = goose_control::JobStoreTier::resolve(
        tier.as_deref().unwrap_or("auto"),
        scratch_dir.as_deref(),
        state_uri.as_deref(),
    )
    .map_err(CliError::invalid_arg)?;

    let auto_compact = args.auto_compact || file.server.auto_compact.unwrap_or(false);
    let shuffle_mode = if let Some(value) = args.shuffle_mode {
        value
    } else if let Some(raw) = config::non_empty_env("GOOSE_SHUFFLE_MODE") {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => ShuffleModeArg::Auto,
            "direct_tcp" | "direct-tcp" => ShuffleModeArg::DirectTcp,
            "object_store" | "object-store" => ShuffleModeArg::ObjectStore,
            other => {
                exn::bail!(CliError::invalid_arg(format!(
                    "Invalid GOOSE_SHUFFLE_MODE '{other}' (expected auto, direct_tcp, or object_store)"
                )));
            }
        }
    } else {
        file.server.shuffle_mode.unwrap_or(ShuffleModeArg::Auto)
    };
    let shuffle_compression = if let Some(value) = args.shuffle_compression {
        value
    } else if let Some(raw) = config::non_empty_env("GOOSE_SHUFFLE_COMPRESSION") {
        parse_shuffle_compression_env(&raw)?
    } else {
        file.server
            .shuffle_compression
            .unwrap_or(ShuffleCompressionArg::Auto)
    };
    let shuffle_column_encoding = if let Some(value) = args.shuffle_column_encoding.as_deref() {
        parse_shuffle_column_encoding(value)?
    } else if let Some(raw) = config::non_empty_env("GOOSE_SHUFFLE_COLUMN_ENCODING") {
        parse_shuffle_column_encoding(&raw)?
    } else if let Some(raw) = file.server.shuffle_column_encoding.as_deref() {
        parse_shuffle_column_encoding(raw)?
    } else {
        goose_exec::ShuffleColumnEncoding::default()
    };
    let shuffle_uri = args
        .shuffle_uri
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_SHUFFLE_URI"))
        .or_else(|| file.server.shuffle_uri.clone());
    if let Some(uri) = shuffle_uri.as_deref()
        && !goose_io::is_remote_uri(uri)
    {
        exn::bail!(CliError::invalid_arg(
            "--shuffle-uri must be a remote object-store URI (for example s3://bucket/_goose_shuffle); use --scratch-dir for local node spill and cache"
        ));
    }

    let default_timeout_ms = args
        .default_timeout_secs
        .or(file.server.default_timeout_secs)
        .map(|secs| {
            secs.checked_mul(1000)
                .ok_or_else(|| CliError::invalid_arg("Default timeout too large"))
        })
        .transpose()?;
    let default_max_scan_bytes = resolve_size(
        args.default_max_scan,
        "GOOSE_DEFAULT_MAX_SCAN",
        file.server.default_max_scan,
    )?
    .map(ByteSize::as_u64);
    let max_cell_input_rows = resolve_usize(
        args.max_cell_input_rows,
        "GOOSE_MAX_CELL_INPUT_ROWS",
        file.server.max_cell_input_rows,
    )?;
    if max_cell_input_rows == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-cell-input-rows must be greater than zero"
        ));
    }
    let max_cell_input_bytes = resolve_size(
        args.max_cell_input_bytes,
        "GOOSE_MAX_CELL_INPUT_BYTES",
        file.server.max_cell_input_bytes,
    )?
    .map(|b| usize::try_from(b.as_u64()).unwrap_or(usize::MAX));
    if max_cell_input_bytes == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-cell-input-bytes must be greater than zero"
        ));
    }
    let notebooks_dir = args
        .notebooks_dir
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_NOTEBOOKS_DIR").map(PathBuf::from))
        .or_else(|| file.server.notebooks_dir.clone());

    let drain_timeout =
        resolve_drain_timeout(args.drain_timeout_secs, file.server.drain_timeout_secs)?;
    let idle_exit_secs = resolve_idle_exit_secs(args.idle_exit_secs, file.server.idle_exit_secs)?;
    let bearer = config::resolve_bearer_credential(
        args.token.as_deref(),
        args.token_file.as_deref(),
        || file.auth_credential(),
    )?;

    let common_threads = resolve_optional_threads(args.common.threads, file.execution.threads)?;
    let pool = resolve_pool_config(args, file)?;
    let memory_limit_bytes = resolve_memory_limit_bytes(
        args.common.memory_limit,
        file.execution.memory_limit,
        pool.slots_per_worker,
    )?;
    let cache = resolve_cache_settings(&args.cache, &file.cache, scratch_dir.as_deref())?;

    let provisioner = match args.provisioner {
        Some(p) => p,
        None => config::parse_env_provisioner("GOOSE_PROVISIONER")?
            .or(file.pool.provisioner)
            .unwrap_or(ProvisionerKind::Manual),
    };
    let provisioner_webhook = args
        .provisioner_webhook
        .clone()
        .or_else(|| file.pool.provisioner_webhook.clone());
    let provisioner_webhook_token = resolve_string(
        args.provisioner_webhook_token.as_deref(),
        "GOOSE_PROVISIONER_WEBHOOK_TOKEN",
        file.pool.provisioner_webhook_token.as_deref(),
    );
    let policy = goose_io::HttpUrlPolicy::default();
    if let Some(url) = &provisioner_webhook {
        policy
            .validate_http_url(url)
            .map_err(|e| CliError::invalid_arg(e.to_string()))?;
    }
    Ok(ResolvedServeConfig {
        allow_local_paths,
        read_only,
        cors_allow_origins,
        warehouse,
        http_addr,
        scratch_dir,
        auto_compact,
        shuffle_mode,
        shuffle_compression,
        shuffle_column_encoding,
        shuffle_uri,
        state_uri,
        job_store_tier,
        default_timeout_ms,
        default_max_scan_bytes,
        max_cell_input_rows,
        max_cell_input_bytes,
        notebooks_dir,
        drain_timeout,
        idle_exit_secs,
        cluster_tokens: cluster_tokens(args, &file.auth)?,
        bearer,
        common_threads,
        memory_limit_bytes,
        cache,
        pool,
        provisioner,
        provisioner_webhook,
        provisioner_webhook_token,
    })
}

async fn drain_coordinator(control: &ControlPlane, drain_timeout: Duration) {
    control.begin_drain();
    let deadline = tokio::time::Instant::now() + drain_timeout;
    while tokio::time::Instant::now() < deadline {
        if control.cluster.active_queries() == 0 && control.jobs.active_job_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub(crate) async fn wait_for_coordinator_idle(idle_exit_secs: Option<u64>, control: ControlPlane) {
    let Some(exit_after) = idle_exit_secs.map(Duration::from_secs) else {
        return std::future::pending().await;
    };
    let mut idle_since: Option<tokio::time::Instant> = None;
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if control.cluster.active_queries() == 0 && control.jobs.active_job_count() == 0 {
            let since = *idle_since.get_or_insert_with(tokio::time::Instant::now);
            let elapsed = Duration::from_millis(control.cluster.idle_elapsed_ms());
            if since.elapsed() >= exit_after && elapsed >= exit_after {
                return;
            }
        } else {
            idle_since = None;
        }
    }
}

pub(crate) async fn reload_workspace_blocking(
    control: ControlPlane,
    warehouse: Option<String>,
    spec: WorkspaceSpec,
) -> exn::Result<(), CliError> {
    tokio::task::spawn_blocking(move || control.reload_workspace(warehouse.as_deref(), Some(&spec)))
        .await
        .map_err(|error| CliError::internal(format!("Workspace task failed: {error}")))?
        .map_err(CliError::from_control)
}

fn build_provisioner(
    resolved: &ResolvedServeConfig,
) -> exn::Result<Box<dyn goose_control::WorkerProvisioner>, CliError> {
    match resolved.provisioner {
        ProvisionerKind::Manual => Ok(Box::new(goose_control::ManualProvisioner)),
        ProvisionerKind::Webhook => {
            let url = resolved.provisioner_webhook.clone().ok_or_else(|| {
                CliError::invalid_arg("--provisioner webhook requires --provisioner-webhook")
            })?;
            Ok(Box::new(goose_control::WebhookProvisioner::with_token(
                url,
                resolved.provisioner_webhook_token.clone(),
            )))
        }
    }
}

fn spawn_auto_compact(
    control: ControlPlane,
    interval_secs: u64,
    watch: async_shutdown::ShutdownWatch,
) -> tokio::task::JoinHandle<()> {
    let interval = Duration::from_secs(interval_secs.max(1));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = watch.shutdown_requested() => break,
                _ = tokio::time::sleep(interval) => {
                    if control.cluster.active_queries() > 0 {
                        continue;
                    }
                    let ctrl = control.clone();
                    let compact = tokio::task::spawn_blocking(move || {
                        for rec in ctrl.catalog_view().tables {
                            if rec.kind != goose_control::TableKind::Iceberg
                                || rec.pinned_snapshot_id().is_some()
                            {
                                continue;
                            }
                            if ctrl.cluster.active_queries() > 0 {
                                break;
                            }
                            if let Ok(rep) = ctrl.catalog_maintenance(&rec.name)
                                && rep.compaction_recommended
                                    && let Err(e) = ctrl.optimize_table(
                                        &rec.name,
                                        &OptimizeOptions::default(),
                                    ) {
                                        log::warn!(
                                            "Auto-compact skipped for '{}': {e}",
                                            rec.name
                                        );
                                    }
                        }
                    })
                    .await;
                    if let Err(error) = compact {
                        log::warn!("Auto-compact task failed: {error}");
                    }
                }
            }
        }
    })
}

#[cfg(unix)]
fn spawn_sighup_reloader(
    control: ControlPlane,
    mut hup: tokio::signal::unix::Signal,
    watch: async_shutdown::ShutdownWatch,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = watch.shutdown_requested() => break,
                signal = hup.recv() => if signal.is_none() { break; },
            }
            let ctrl = control.clone();
            match tokio::task::spawn_blocking(move || ctrl.reload()).await {
                Ok(Ok(summary)) => log::info!("Reloaded server configuration: {summary:?}"),
                Ok(Err(error)) => log::warn!("Server reload failed: {error}"),
                Err(error) => log::warn!("Server reload task failed: {error}"),
            }
        }
    })
}

fn cluster_tokens(
    args: &ServeArgs,
    auth: &config::AuthSection,
) -> exn::Result<ClusterTokens, CliError> {
    let tokens = config::cluster_credentials(args.cluster_token_file.as_deref(), auth)?
        .into_iter()
        .map(BearerToken::new)
        .collect::<exn::Result<Vec<_>, ControlError>>()
        .map_err(CliError::from_control)?;
    Ok(ClusterTokens::new(tokens))
}

struct ServerAuth {
    authenticator: Option<goose_control::jobs::Authenticator>,
    dev_secret: Option<String>,
    insecure: bool,
}

fn server_auth(
    args: &ServeArgs,
    auth: &config::AuthSection,
    has_bearer_token: bool,
    existing_dev_secret: Option<&str>,
) -> exn::Result<ServerAuth, CliError> {
    use goose_control::jobs::Authenticator;
    use goose_io::auth::JwtClaimsPolicy;
    use goose_io::auth::JwtVerifier;
    use goose_io::auth::Principal;
    use goose_io::auth::StaticTokens;
    let string = |name, value: &Option<String>| resolve_string(None, name, value.as_deref());
    let insecure = config::insecure_no_auth(args.insecure_no_auth)?;
    let env_key = config::non_empty_env("GOOSE_HMAC_SECRET");
    let env_file = config::non_empty_env("GOOSE_HMAC_SECRET_FILE").map(PathBuf::from);
    let (hmac_secret, hmac_file) = if env_key.is_some() || env_file.is_some() {
        (env_key, env_file)
    } else {
        (auth.hmac_secret.clone(), auth.hmac_secret_file.clone())
    };
    let hmac_issuer = string("GOOSE_HMAC_ISSUER", &auth.hmac_issuer);
    let hmac_audience = string("GOOSE_HMAC_AUDIENCE", &auth.hmac_audience);
    let oidc_uri = string("GOOSE_OIDC_JWKS_URI", &auth.oidc_jwks_uri);
    let oidc_issuer = string("GOOSE_OIDC_ISSUER", &auth.oidc_issuer);
    let oidc_audience = string("GOOSE_OIDC_AUDIENCE", &auth.oidc_audience);
    let tenant_claim = string("GOOSE_TENANT_CLAIM", &auth.tenant_claim);
    let hmac_mode = hmac_secret.is_some()
        || hmac_file.is_some()
        || hmac_issuer.is_some()
        || hmac_audience.is_some();
    let oidc_mode = oidc_uri.is_some() || oidc_issuer.is_some() || oidc_audience.is_some();
    if [
        has_bearer_token,
        !auth.tokens.is_empty(),
        hmac_mode,
        oidc_mode,
        args.dev_token,
        insecure,
    ]
    .into_iter()
    .filter(|mode| *mode)
    .count()
        > 1
    {
        return Err(CliError::invalid_arg("Choose one client authentication mode: static, scoped static, HMAC, OIDC, --dev-token or --insecure-no-auth").into());
    }
    if tenant_claim.is_some() && !(hmac_mode || oidc_mode) {
        return Err(CliError::invalid_arg("tenant_claim requires JWT authentication").into());
    }
    if tenant_claim.as_ref().is_some_and(|v| v.trim().is_empty()) {
        return Err(CliError::invalid_arg("tenant_claim must be nonempty").into());
    }
    let policy = |issuer: Option<String>,
                  audience: Option<String>|
     -> exn::Result<JwtClaimsPolicy, CliError> {
        let required = |s: Option<String>| {
            s.filter(|v| !v.trim().is_empty()).ok_or_else(|| {
                CliError::invalid_arg("JWT authentication requires issuer and audience")
            })
        };
        Ok(JwtClaimsPolicy {
            issuer: required(issuer)?,
            audience: required(audience)?,
            tenant_claim: tenant_claim.unwrap_or_else(|| "tenant".into()),
        })
    };
    let mut dev_secret = None;
    let authenticator = if hmac_mode {
        let secret = match (hmac_secret, hmac_file) {
            (Some(secret), None) => secret,
            (None, Some(file)) => config::read_token(&file)?,
            _ => {
                return Err(CliError::invalid_arg(
                    "Configure one of hmac_secret or hmac_secret_file",
                )
                .into());
            }
        };
        Some(Authenticator::Jwt(
            JwtVerifier::hmac(policy(hmac_issuer, hmac_audience)?, secret.as_bytes())
                .map_err(CliError::from_io)?,
        ))
    } else if oidc_mode {
        let uri = oidc_uri
            .ok_or_else(|| CliError::invalid_arg("OIDC authentication requires oidc_jwks_uri"))?;
        Some(Authenticator::Jwt(
            JwtVerifier::oidc(policy(oidc_issuer, oidc_audience)?, &uri)
                .map_err(CliError::from_io)?,
        ))
    } else if args.dev_token || !auth.tokens.is_empty() {
        let mut table = StaticTokens::default();
        let supported = Principal::operator().scopes;
        for entry in &auth.tokens {
            let scopes = match &entry.scopes {
                Some(scopes) if scopes.is_subset(&supported) => scopes.clone(),
                Some(_) => return Err(CliError::invalid_arg("Unknown static token scope").into()),
                None if entry.roles.is_empty() => supported.clone(),
                None => entry
                    .roles
                    .iter()
                    .filter(|r| supported.contains(*r))
                    .cloned()
                    .collect(),
            };
            let principal = Principal {
                subject: entry.subject.clone(),
                tenant: entry.tenant.clone(),
                roles: entry.roles.clone(),
                scopes,
                quota: entry.quota.clone(),
            };
            match (&entry.token, &entry.sha256) {
                (Some(token), None) => table.add(token, principal),
                (None, Some(hex)) => {
                    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(CliError::invalid_arg("Expected 64 SHA-256 hex digits").into());
                    }
                    let mut hash = [0; 32];
                    for (i, byte) in hash.iter_mut().enumerate() {
                        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16)
                            .map_err(|_| CliError::invalid_arg("Invalid token digest"))?;
                    }
                    table.add_digest(hash, principal)
                }
                _ => {
                    return Err(CliError::invalid_arg(
                        "Each scoped token needs exactly one token or sha256",
                    )
                    .into());
                }
            }
            .map_err(CliError::from_io)?;
        }
        if args.dev_token {
            let secret = match existing_dev_secret {
                Some(secret) => secret.to_owned(),
                None => goose_io::auth::generate_dev_token().map_err(CliError::from_io)?,
            };
            table
                .add(&secret, Principal::operator())
                .map_err(CliError::from_io)?;
            dev_secret = Some(secret);
        }
        Some(Authenticator::Static(table))
    } else {
        None
    };
    Ok(ServerAuth {
        authenticator,
        dev_secret,
        insecure,
    })
}

fn attach_reloader(
    control: ControlPlane,
    args: ServeArgs,
    warehouse: Option<String>,
    dev_secret: Option<String>,
) -> ControlPlane {
    // Capture the facade before installing the callback to avoid a reference cycle.
    let target = control.clone();
    let runtime = tokio::runtime::Handle::current();
    control.with_reloader(Arc::new(move || {
        let load = || -> exn::Result<_, CliError> {
            let file = config::layers::Settings::load(&args.files, true)?.file;
            let bearer = config::resolve_bearer_credential(
                args.token.as_deref(),
                args.token_file.as_deref(),
                || file.auth_credential(),
            )?;
            let server = server_auth(&args, &file.auth, bearer.is_some(), dev_secret.as_deref())?;
            let auth = AuthState {
                auth: bearer
                    .map(BearerToken::new)
                    .transpose()
                    .map_err(CliError::from_control)?,
                authenticator: server.authenticator,
                cluster_auth: cluster_tokens(&args, &file.auth)?,
            };
            let path = workspace::location(args.workspace.clone(), file.server.workspace, false);
            let spec = runtime.block_on(workspace::load(
                path.as_deref(),
                WorkspacePosture::TrustedHost,
            ))?;
            Ok((spec, auth))
        };
        let (spec, auth) = load().map_err(|error| {
            log::warn!("Server configuration rejected ({})", error.code);
            ControlError::invalid_sql("Cannot reload server configuration or credentials")
        })?;
        target
            .reload_server(warehouse.as_deref(), &spec, auth)
            .map_err(|_| {
                ControlError::invalid_sql("Server workspace or authentication change rejected")
                    .into()
            })
    }))
}

pub(crate) async fn run(args: ServeArgs) -> exn::Result<(), CliError> {
    let server_file = config::layers::Settings::load(&args.files, true)?.file;
    if server_file.auth.token.is_some() {
        crate::output::stderr_line(format_args!(
            "Warning: plaintext [auth].token in server configuration; use token_file or a scoped token hash."
        ))?;
    }
    let mut resolved = resolve_serve_config(&args, &server_file)?;

    let ServerAuth {
        authenticator,
        dev_secret,
        insecure,
    } = server_auth(&args, &server_file.auth, resolved.bearer.is_some(), None)?;
    if authenticator.is_none() && resolved.bearer.is_none() && !insecure {
        let addr = tokio::net::lookup_host(&resolved.http_addr)
            .await
            .map_err(|_| CliError::invalid_arg("Invalid HTTP bind address"))?
            .next()
            .ok_or_else(|| CliError::invalid_arg("Missing HTTP bind address"))?;
        if !addr.ip().to_canonical().is_loopback() {
            return Err(CliError::auth_required("Non-loopback HTTP requires [auth], --token-file, --dev-token or explicit --insecure-no-auth").into());
        }
        resolved.http_addr = addr.to_string();
    }
    open_cache(&resolved.cache, "coordinator").await?;

    let warehouse_dir = prepare_local_warehouse(resolved.warehouse.as_deref(), true)?;
    // A positional local warehouse is configured on the coordinator. Workers need its
    // absolute location even when launched from another project directory.
    let warehouse_location = match resolved.warehouse.as_deref() {
        Some(location)
            if location != ":memory:"
                && !goose_io::is_sample_uri(location)
                && !goose_io::is_remote_uri(location) =>
        {
            let path = goose_io::local_path_from_location(location).map_err(CliError::from_io)?;
            Some(
                std::path::absolute(path)
                    .map_err(|e| {
                        CliError::invalid_arg(format!("Cannot resolve local warehouse: {e}"))
                    })?
                    .to_string_lossy()
                    .into_owned(),
            )
        }
        _ => resolved.warehouse.clone(),
    };
    let workspace_path =
        workspace::location(args.workspace.clone(), server_file.server.workspace, false);
    let spec = workspace::load(workspace_path.as_deref(), WorkspacePosture::TrustedHost).await?;
    #[cfg(unix)]
    let hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .map_err(|error| CliError::internal(format!("Cannot register reload signal: {error}")))?;

    let threshold_bytes = resolved.pool.scale_out_threshold_bytes;
    let advertised_host = config::non_empty_env("GOOSE_ADVERTISE_HOST")
        .map(|host| host.trim().to_owned())
        .filter(|host| !host.is_empty());
    let threads = resolved.common_threads.unwrap_or_else(default_threads);
    let config = ControlPlaneConfig {
        mode: "serve".into(),
        coordinator_advertise_host: advertised_host.clone(),
        allow_local_paths: resolved.allow_local_paths,
        cors_allow_origins: resolved.cors_allow_origins.clone(),
        scale_out_threshold_bytes: threshold_bytes,
        num_threads: threads,
        memory_limit_bytes: resolved.memory_limit_bytes,
        warehouse_dir,
        warehouse_location: warehouse_location.clone(),
        shuffle_mode: resolved.shuffle_mode.into(),
        shuffle_wire_compression: resolved.shuffle_compression.into(),
        shuffle_column_encoding: resolved.shuffle_column_encoding,
        shuffle_uri: resolved.shuffle_uri.clone(),
        spill_dir: resolved.scratch_dir.as_ref().map(|d| d.join("spill")),
        ..Default::default()
    };
    if let Some(dir) = &config.spill_dir {
        goose_io::DiskSpillRuntime::reclaim_orphans(dir)
            .map_err(|e| CliError::invalid_arg(format!("Cannot recover scratch directory: {e}")))?;
    }
    let control = ControlPlane::new(config);

    let ws_max_rows = spec.max_cell_input_rows().ok().flatten();
    let ws_max_bytes = spec.max_cell_input_bytes().ok().flatten();
    let notebooks_dir = resolved.notebooks_dir.clone().or_else(|| {
        workspace_path.as_deref().and_then(|raw| {
            if goose_io::is_remote_uri(raw) {
                return None;
            }
            let p = PathBuf::from(raw);
            let parent = p
                .parent()
                .filter(|d| !d.as_os_str().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            Some(parent.join("notebooks"))
        })
    });
    let mut jobs = goose_control::JobOptions {
        authenticator,
        insecure_no_auth: insecure,
        read_only: resolved.read_only,
        default_timeout_ms: resolved.default_timeout_ms,
        default_max_scan_bytes: resolved.default_max_scan_bytes,
        max_input_rows: resolved
            .max_cell_input_rows
            .or(ws_max_rows)
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS),
        max_input_bytes: resolved
            .max_cell_input_bytes
            .or(ws_max_bytes)
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES),
        notebooks_dir,
        scratch_dir: resolved.scratch_dir.clone(),
        state_uri: resolved.state_uri.clone(),
        job_store_tier: resolved.job_store_tier,
        ..Default::default()
    };
    if let Some(token) = resolved.bearer.clone() {
        jobs.auth = Some(goose_control::BearerToken::new(token).map_err(CliError::from_control)?);
    }
    jobs.cluster_auth = std::mem::take(&mut resolved.cluster_tokens);
    reload_workspace_blocking(control.clone(), warehouse_location.clone(), spec).await?;
    let store = std::sync::Arc::new(goose_control::MemoryJobStore::new(200));
    let control = control
        .with_job_store(store, jobs)
        .map_err(CliError::from_control)?;

    let control = attach_reloader(
        control,
        args,
        warehouse_location.clone(),
        dev_secret.clone(),
    );

    crate::execution_log::startup(
        "serve",
        None,
        threads,
        || {
            let session = control.catalog.read_session();
            let cfg = session.config();
            crate::execution_log::StartupMemory {
                limit: cfg.memory_limit_bytes,
                stage: cfg.remote_stage_memory_limit_bytes,
                shuffle: None,
                worker_pool: None,
            }
        },
        resolved.scratch_dir.as_deref(),
    );
    let http_server = HttpControlServer::bind(&resolved.http_addr, control.clone())
        .await
        .map_err(CliError::from_control)?;

    let bound_http = http_server.local_addr();
    if insecure {
        const WARNING: &str = "WARN: --insecure-no-auth allows unauthenticated access to Goose";
        eprintln!("{WARNING}");
        log::warn!("{WARNING}");
    }
    let default_adv_host = advertised_host
        .unwrap_or_else(|| goose_control::detect_advertise_host(Some(bound_http.ip())));
    let local_http_url = format!(
        "http://{}",
        goose_control::format_host_port(&default_adv_host, bound_http.port())
    );
    control.set_coordinator_http_url(local_http_url.clone());

    let backend = build_provisioner(&resolved)?;
    let _pool = control
        .cluster
        .start_pool(resolved.pool, local_http_url.clone(), backend)
        .map_err(CliError::from_control)?;

    if let Some(secret) = dev_secret {
        eprintln!("Goose temporary client token: {secret}");
    }
    let workspace_hint = if workspace_path.is_none()
        && warehouse_location.is_none()
        && goose_ir::GlobalContext::current()
            .host_file_is_regular(std::path::Path::new("Goosefile"))
    {
        "\n  Workspace Hint     : ./Goosefile detected (pass -w Goosefile to load it)"
    } else {
        ""
    };
    crate::output::stderr_line(format_args!(
        "Goose {} ({}) listening:\n\
         \x20 Console & HTTP API : http://{bound_http}/\n  Worker join        : goose worker --join {local_http_url}\n  Execution          : {threads} threads, {} memory{workspace_hint}",
        env!("CARGO_PKG_VERSION"),
        control.mode,
        crate::output::memory_limit(resolved.memory_limit_bytes),
    ))?;

    let (shutdown, guard) = async_shutdown::new();
    let watch_http = guard.watch();
    let h_compact = resolved
        .auto_compact
        .then(|| spawn_auto_compact(control.clone(), AUTO_COMPACT_INTERVAL_SECS, guard.watch()));

    let mut h_http = tokio::spawn(async move { http_server.serve(watch_http).await });
    #[cfg(unix)]
    let reload = spawn_sighup_reloader(control.clone(), hup, guard.watch());

    let http_result = tokio::select! {
        result = &mut h_http => {
            shutdown.request_shutdown();
            result
        }
        _ = wait_for_coordinator_idle(resolved.idle_exit_secs, control.clone()) => {
            log::info!("Goose {} idle for {}s; draining and exiting cleanly.", control.mode, resolved.idle_exit_secs.unwrap_or(0));
            eprintln!("Goose {} idle for {}s; draining and exiting cleanly.", control.mode, resolved.idle_exit_secs.unwrap_or(0));
            drain_coordinator(&control, resolved.drain_timeout).await;
            shutdown.request_shutdown();
            h_http.await
        }
        _ = wait_for_shutdown_signal() => {
            log::info!("Shutting down Goose {}...", control.mode);
            eprintln!("Shutting down Goose {}...", control.mode);
            drain_coordinator(&control, resolved.drain_timeout).await;
            shutdown.request_shutdown();
            h_http.await
        }
    };
    #[cfg(unix)]
    let _ = reload.await;
    if let Some(handle) = h_compact {
        let _ = handle.await;
    }
    close_cache().await?;
    http_result
        .map_err(|e| CliError::internal(format!("HTTP server task failed: {e}")))?
        .map_err(CliError::from_control)?;
    Ok(())
}

fn parse_shuffle_compression_env(raw: &str) -> exn::Result<ShuffleCompressionArg, CliError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(ShuffleCompressionArg::Auto),
        "always" | "on" | "true" | "1" => Ok(ShuffleCompressionArg::Always),
        "never" | "off" | "false" | "0" => Ok(ShuffleCompressionArg::Never),
        other => exn::bail!(CliError::invalid_arg(format!(
            "Invalid GOOSE_SHUFFLE_COMPRESSION={other:?}; expected auto, always/on, or never/off"
        ))),
    }
}

fn parse_shuffle_column_encoding(
    raw: &str,
) -> exn::Result<goose_exec::ShuffleColumnEncoding, CliError> {
    raw.parse::<goose_exec::ShuffleColumnEncoding>().map_err(|error| {
        CliError::invalid_arg(format!(
            "Invalid shuffle_column_encoding {raw:?}: {error}; expected auto, off, or e.g. integer=for,delta,pfor;string=lz4"
        ))
        .into()
    })
}

#[cfg(test)]
mod shuffle_compression_tests {
    use super::*;

    #[test]
    fn parse_shuffle_compression_env_accepts_aliases_and_rejects_invalid() {
        assert_eq!(
            parse_shuffle_compression_env("auto").unwrap(),
            ShuffleCompressionArg::Auto
        );
        assert_eq!(
            parse_shuffle_compression_env(" ON ").unwrap(),
            ShuffleCompressionArg::Always
        );
        assert_eq!(
            parse_shuffle_compression_env("always").unwrap(),
            ShuffleCompressionArg::Always
        );
        assert_eq!(
            parse_shuffle_compression_env("1").unwrap(),
            ShuffleCompressionArg::Always
        );
        assert_eq!(
            parse_shuffle_compression_env("off").unwrap(),
            ShuffleCompressionArg::Never
        );
        assert_eq!(
            parse_shuffle_compression_env("NEVER").unwrap(),
            ShuffleCompressionArg::Never
        );
        assert_eq!(
            parse_shuffle_compression_env("0").unwrap(),
            ShuffleCompressionArg::Never
        );
        assert!(parse_shuffle_compression_env("lz4").is_err());
    }

    #[test]
    fn parse_shuffle_column_encoding_accepts_allowlists_and_rejects_invalid() {
        use goose_vector::WireColumnEncodingSet as Set;
        assert_eq!(
            parse_shuffle_column_encoding("auto").unwrap(),
            goose_exec::ShuffleColumnEncoding::AUTO
        );
        assert_eq!(
            parse_shuffle_column_encoding(" OFF ").unwrap(),
            goose_exec::ShuffleColumnEncoding::OFF
        );
        assert_eq!(
            parse_shuffle_column_encoding("integer=for,delta,pfor;string=lz4").unwrap(),
            goose_exec::ShuffleColumnEncoding::AUTO
        );
        assert_eq!(
            parse_shuffle_column_encoding("integer=none;string=lz4")
                .unwrap()
                .allowed(),
            Set::LZ4
        );
        assert_eq!(
            parse_shuffle_column_encoding("string=lz4")
                .unwrap()
                .allowed(),
            Set::LZ4
        );
        assert_eq!(
            parse_shuffle_column_encoding("integer=for")
                .unwrap()
                .allowed(),
            Set::FOR_BITPACK
        );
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
        ] {
            assert!(
                parse_shuffle_column_encoding(raw).is_err(),
                "{raw:?} should be rejected"
            );
        }
    }
}
