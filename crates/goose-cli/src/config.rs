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

use std::fmt;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;

pub(crate) mod client;
mod diagnostic;
pub(crate) mod layers;

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

use crate::cli::ProvisionerKind;
use crate::cli::ShuffleColumnEncodingArg;
use crate::cli::ShuffleCompressionArg;
use crate::cli::ShuffleModeArg;
use crate::cli::WorkerTransportArg;
use crate::error::CliError;

/// Human-readable byte capacity backed by `bsize::BSize64`, supporting raw byte integers
/// and SI (`K`/`KB`, `M`/`MB`, `G`/`GB`, `T`/`TB`) or IEC (`Ki`/`KiB`, `Mi`/`MiB`, `Gi`/`GiB`,
/// `Ti`/`TiB`) suffixes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(pub u64);

impl ByteSize {
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    pub fn as_usize(self) -> exn::Result<usize, CliError> {
        usize::try_from(self.0).map_err(|_| {
            CliError::invalid_arg(format!(
                "Byte size '{}' exceeds addressable usize capacity",
                self.0
            ))
            .into()
        })
    }
}

impl From<bsize::BSize64> for ByteSize {
    fn from(value: bsize::BSize64) -> Self {
        Self(value.bytes())
    }
}

impl FromStr for ByteSize {
    type Err = CliError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CliError::invalid_arg("Byte size cannot be empty"));
        }
        if trimmed.starts_with('-') {
            return Err(CliError::invalid_arg(format!(
                "Invalid byte size '{raw}': negative values are not allowed"
            )));
        }
        trimmed
            .parse::<bsize::BSize64>()
            .map(Self::from)
            .map_err(|err| CliError::invalid_arg(format!("Invalid byte size '{raw}': {err}")))
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const TIB: u64 = 1u64 << 40;
        const GIB: u64 = 1u64 << 30;
        const MIB: u64 = 1u64 << 20;
        const KIB: u64 = 1u64 << 10;

        if self.0 == 0 {
            write!(f, "0B")
        } else if self.0.is_multiple_of(TIB) {
            write!(f, "{}TiB", self.0 / TIB)
        } else if self.0.is_multiple_of(GIB) {
            write!(f, "{}GiB", self.0 / GIB)
        } else if self.0.is_multiple_of(MIB) {
            write!(f, "{}MiB", self.0 / MIB)
        } else if self.0.is_multiple_of(KIB) {
            write!(f, "{}KiB", self.0 / KIB)
        } else {
            write!(f, "{}B", self.0)
        }
    }
}

impl Serialize for ByteSize {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        bsize::BSize64::deserialize(deserializer).map(Self::from)
    }
}

/// Resolved coordinator URL and bearer credential.
pub struct CoordinatorTarget {
    pub endpoint: String,
    pub token: Option<String>,
}

/// TOML settings shared by SQL clients and coordinators.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfigFile {
    pub client: ClientSection,
    pub repl: ReplSection,
    pub output: OutputSection,
    pub connection: BTreeMap<String, NamedConnection>,
    pub server: ServerSection,
    pub auth: AuthSection,
    pub execution: ExecutionSection,
    pub cache: CacheSection,
    pub pool: PoolSection,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ClientSection {
    pub warehouse: Option<String>,
    pub workspace: Option<String>,
    pub scratch_dir: Option<PathBuf>,
    pub connection: Option<String>,
    pub format: Option<crate::cli::OutputFormat>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ReplSection {
    pub history_hints: Option<bool>,
    pub edit_mode: Option<EditMode>,
    pub history_file: Option<PathBuf>,
    pub history_size: Option<usize>,
    pub format: Option<crate::cli::OutputFormat>,
    pub color: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum EditMode {
    #[default]
    Emacs,
    Vi,
}

impl<'de> Deserialize<'de> for EditMode {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        Self::parse(&text).map_err(|_| serde::de::Error::custom("invalid edit mode"))
    }
}

impl EditMode {
    pub fn parse(value: &str) -> exn::Result<Self, CliError> {
        <Self as clap::ValueEnum>::from_str(value, true)
            .map_err(|_| CliError::invalid_arg("edit_mode expects emacs or vi").into())
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Emacs => "emacs",
            Self::Vi => "vi",
        }
    }
    pub fn editor(self) -> rustyline::EditMode {
        match self {
            Self::Emacs => rustyline::EditMode::Emacs,
            Self::Vi => rustyline::EditMode::Vi,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct OutputSection {
    pub timing: Option<bool>,
}

/// Each endpoint and its credential path are replaced together across layers.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedConnection {
    pub endpoint: String,
    pub token_file: Option<PathBuf>,
}

impl std::fmt::Debug for NamedConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamedConnection")
            .field("endpoint", &goose_io::redact_uri(&self.endpoint))
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ServerSection {
    pub allow_local_paths: Option<bool>,
    pub read_only: Option<bool>,
    pub cors_allow_origins: Vec<String>,
    pub warehouse: Option<String>,
    pub workspace: Option<String>,
    pub http: Option<String>,
    pub scratch_dir: Option<PathBuf>,
    pub auto_compact: Option<bool>,
    pub shuffle_mode: Option<ShuffleModeArg>,
    pub shuffle_compression: Option<ShuffleCompressionArg>,
    pub shuffle_column_encoding: Option<ShuffleColumnEncodingArg>,
    pub shuffle_uri: Option<String>,
    pub state_uri: Option<String>,
    pub job_store_tier: Option<String>,
    pub worker_transport: Option<WorkerTransportArg>,
    pub default_timeout_secs: Option<u64>,
    pub default_max_scan: Option<ByteSize>,
    pub max_cell_input_rows: Option<usize>,
    pub max_cell_input_bytes: Option<ByteSize>,
    pub notebooks_dir: Option<PathBuf>,
    pub drain_timeout_secs: Option<u64>,
    pub idle_exit_secs: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct AuthSection {
    pub cluster_token_file: Option<PathBuf>,
    pub cluster_token_files: Vec<PathBuf>,
    #[serde(skip_serializing)]
    pub tokens: Vec<StaticEntry>,
    #[serde(skip_serializing)]
    pub hmac_secret: Option<String>,
    pub hmac_secret_file: Option<PathBuf>,
    pub hmac_issuer: Option<String>,
    pub hmac_audience: Option<String>,
    pub oidc_issuer: Option<String>,
    pub oidc_audience: Option<String>,
    pub oidc_jwks_uri: Option<String>,
    pub tenant_claim: Option<String>,
    #[serde(skip_serializing)]
    pub token: Option<String>,
    pub token_file: Option<PathBuf>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticEntry {
    pub token: Option<String>,
    pub sha256: Option<String>,
    pub subject: String,
    pub tenant: String,
    pub scopes: Option<std::collections::BTreeSet<String>>,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub quota: goose_io::auth::PrincipalQuota,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ExecutionSection {
    pub threads: Option<usize>,
    pub memory_limit: Option<ByteSize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct CacheSection {
    pub cache_dir: Option<PathBuf>,
    pub cache_disk: Option<ByteSize>,
    pub cache_memory: Option<ByteSize>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct PoolSection {
    pub provisioner: Option<ProvisionerKind>,
    pub min_workers: Option<usize>,
    pub max_workers: Option<usize>,
    pub idle_ttl_secs: Option<u64>,
    pub scale_out_threshold: Option<ByteSize>,
    pub max_local_scan: Option<ByteSize>,
    pub provisioner_webhook: Option<String>,
    #[serde(skip_serializing)]
    pub provisioner_webhook_token: Option<String>,
}

impl std::fmt::Debug for PoolSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolSection")
            .field("provisioner", &(self.provisioner))
            .field("min_workers", &(self.min_workers))
            .field("max_workers", &(self.max_workers))
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for AuthSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthSection")
            .field(
                "configured",
                &(self.token.is_some()
                    || self.token_file.is_some()
                    || self.cluster_token_file.is_some()
                    || !self.cluster_token_files.is_empty()
                    || !self.tokens.is_empty()
                    || self.hmac_secret.is_some()
                    || self.hmac_secret_file.is_some()
                    || self.oidc_issuer.is_some()
                    || self.oidc_jwks_uri.is_some()),
            )
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ServerSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerSection")
            .field(
                "warehouse",
                &(self.warehouse.as_deref().map(goose_io::redact_uri)),
            )
            .field("http", &(self.http))
            .field("allow_local_paths", &(self.allow_local_paths))
            .finish_non_exhaustive()
    }
}

impl ServerConfigFile {
    /// Loads server configuration strictly when `--config <FILE>` or `GOOSE_SERVER_CONFIG` is
    /// provided; returns empty defaults when neither is set (never silently reads CWD files).
    pub fn load(cli_path: Option<&Path>) -> exn::Result<Self, CliError> {
        let resolved_path = match cli_path {
            Some(p) => Some(p.to_path_buf()),
            None => non_empty_env("GOOSE_SERVER_CONFIG").map(PathBuf::from),
        };
        let Some(path) = resolved_path else {
            return Ok(Self::default());
        };
        Self::load_from_path(&path)
    }

    pub fn load_from_path(path: &Path) -> exn::Result<Self, CliError> {
        Ok(layers::Settings::from_paths(vec![(layers::Layer::Explicit, path.to_owned())])?.file)
    }

    pub fn auth_credential(&self) -> exn::Result<Option<String>, CliError> {
        resolve_explicit_credential(self.auth.token.as_deref(), self.auth.token_file.as_deref())
    }
}

pub(super) fn resolve_config_path(p: &Path, base_dir: &Path) -> exn::Result<PathBuf, CliError> {
    if let Ok(tail) = p.strip_prefix("~") {
        let home = goose_ir::GlobalContext::current()
            .home_dir()
            .ok_or_else(|| CliError::internal("Cannot resolve home directory"))?;
        Ok(home.join(tail))
    } else if p.is_absolute() {
        Ok(p.to_path_buf())
    } else {
        Ok(base_dir.join(p))
    }
}

pub fn non_empty_env(key: &str) -> Option<String> {
    goose_ir::GlobalContext::current().non_empty_env(key)
}

pub(crate) fn insecure_no_auth(flag: bool) -> exn::Result<bool, CliError> {
    match non_empty_env("GOOSE_INSECURE_NO_AUTH")
        .map(|v| v.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("false" | "0") => Ok(flag),
        Some("true" | "1") => Ok(true),
        _ => Err(CliError::invalid_arg("GOOSE_INSECURE_NO_AUTH must be true or false").into()),
    }
}

pub(crate) fn resolve_bool_env(
    flag: bool,
    key: &str,
    fallback: bool,
) -> exn::Result<bool, CliError> {
    if flag {
        return Ok(true);
    }
    let Some(value) = non_empty_env(key) else {
        return Ok(fallback);
    };
    match value.trim() {
        "1" | "true" => Ok(true),
        "0" | "false" => Ok(false),
        _ => exn::bail!(CliError::invalid_arg(format!(
            "{key} must be true or false"
        ))),
    }
}

pub(crate) fn resolve_allow_local_paths(flag: bool, fallback: bool) -> exn::Result<bool, CliError> {
    resolve_bool_env(flag, "GOOSE_ALLOW_LOCAL_PATHS", fallback)
}

pub fn parse_env_size(key: &str) -> exn::Result<Option<ByteSize>, CliError> {
    match non_empty_env(key) {
        Some(raw) => ByteSize::from_str(&raw)
            .map(Some)
            .map_err(|e| CliError::invalid_arg(format!("Invalid {key}='{raw}': {e}")).into()),
        None => Ok(None),
    }
}

fn parse_env_int<T: std::str::FromStr>(key: &str) -> exn::Result<Option<T>, CliError> {
    match non_empty_env(key) {
        Some(raw) => raw.trim().parse::<T>().map(Some).map_err(|_| {
            CliError::invalid_arg(format!("Invalid {key} value '{raw}': expected integer")).into()
        }),
        None => Ok(None),
    }
}

pub fn parse_env_u64(key: &str) -> exn::Result<Option<u64>, CliError> {
    parse_env_int(key)
}

pub fn parse_env_usize(key: &str) -> exn::Result<Option<usize>, CliError> {
    parse_env_int(key)
}

pub fn parse_env_provisioner(key: &str) -> exn::Result<Option<ProvisionerKind>, CliError> {
    match non_empty_env(key) {
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "manual" => Ok(Some(ProvisionerKind::Manual)),
            "webhook" => Ok(Some(ProvisionerKind::Webhook)),
            _ => Err(CliError::invalid_arg(format!(
                "Invalid {key} value '{raw}'; expected manual or webhook"
            ))
            .into()),
        },
        None => Ok(None),
    }
}

pub fn resolve_bearer_credential(
    token: Option<&str>,
    token_file: Option<&Path>,
    fallback: impl FnOnce() -> exn::Result<Option<String>, CliError>,
) -> exn::Result<Option<String>, CliError> {
    if let Some(token) = resolve_explicit_credential(token, token_file)? {
        return Ok(Some(token));
    }
    if let Some(token) = env_credential()? {
        return Ok(Some(token));
    }
    fallback()
}

pub fn resolve_explicit_credential(
    token: Option<&str>,
    token_file: Option<&Path>,
) -> exn::Result<Option<String>, CliError> {
    if token.is_some() && token_file.is_some() {
        return Err(
            CliError::invalid_arg("Choose either --token or --token-file, not both").into(),
        );
    }
    if let Some(t) = token {
        return Ok(Some(t.to_string()));
    }
    if let Some(path) = token_file {
        return read_token(path).map(Some);
    }
    Ok(None)
}

pub fn env_credential() -> exn::Result<Option<String>, CliError> {
    if let Some(t) = non_empty_env("GOOSE_TOKEN") {
        return Ok(Some(t));
    }
    if let Some(file) = non_empty_env("GOOSE_TOKEN_FILE") {
        return read_token(Path::new(&file)).map(Some);
    }
    Ok(None)
}

pub fn cluster_credentials(
    explicit: Option<&Path>,
    file: &AuthSection,
) -> exn::Result<Vec<String>, CliError> {
    let env_path = non_empty_env("GOOSE_CLUSTER_TOKEN_FILE").map(PathBuf::from);
    let paths = if let Some(path) = explicit.or(env_path.as_deref()) {
        vec![path]
    } else if let Some(path) = file.cluster_token_file.as_deref() {
        if !file.cluster_token_files.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "Choose cluster_token_file or cluster_token_files"
            ));
        }
        vec![path]
    } else {
        file.cluster_token_files
            .iter()
            .map(PathBuf::as_path)
            .collect()
    };
    let mut tokens = Vec::new();
    for path in paths {
        let text = read_credential_file(path)?;
        let start = tokens.len();
        for line in text.lines() {
            if line.trim().is_empty() || line.trim_start().starts_with('#') {
                continue;
            }
            if !goose_io::auth::valid_bearer(line) {
                exn::bail!(CliError::auth_required("Invalid cluster credential"));
            }
            tokens.push(line.to_owned());
        }
        if tokens.len() == start {
            exn::bail!(CliError::auth_required("Empty cluster credential file"));
        }
    }
    Ok(tokens)
}

pub fn read_token(path: &Path) -> exn::Result<String, CliError> {
    let value = read_credential_file(path)?;
    if !goose_io::auth::valid_bearer(&value) {
        return Err(CliError::auth_required("Invalid credential file").into());
    }
    Ok(value)
}

fn read_credential_file(path: &Path) -> exn::Result<String, CliError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if std::fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o044 != 0) {
            eprintln!(
                "Warning: credential file {} can be read by other users; use chmod 600.",
                path.display()
            );
        }
    }
    const MAX: usize = 32 * 1024;
    let bytes = goose_ir::GlobalContext::current()
        .read_host_file_limited(path, MAX + 3)
        .map_err(|_| {
            CliError::auth_required(format!("Cannot read token file '{}'", path.display()))
        })?;
    if bytes.len() > MAX + 2 {
        return Err(CliError::auth_required("Credential file exceeds size limit").into());
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| CliError::auth_required("Invalid credential file"))?;
    let value = text.trim_end_matches(['\r', '\n']);
    Ok(value.into())
}
