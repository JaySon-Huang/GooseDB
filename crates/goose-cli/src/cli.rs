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

use clap::Args;
use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use serde::Deserialize;
use serde::Serialize;

use crate::config::ByteSize;
use crate::error::CliError;

#[derive(Debug, Parser)]
#[command(
    name = "goose",
    version,
    about = "Analytical SQL engine: run queries in-process or on a coordinator/worker cluster",
    propagate_version = true,
    after_help = r#"Examples:
  goose sql
  goose "SELECT 1"
  goose --flock dev "SELECT 1"
  goose sql data.goose
  goose serve --http 127.0.0.1:8080"#
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

const KNOWN_SUBCOMMANDS: &[&str] = &[
    "sql",
    "serve",
    "worker",
    "profile",
    "config",
    "job",
    "flock",
    "workspace",
];

/// Parses SQL shorthand and opens a positional Goose database or warehouse.
pub fn parse_cli_from<I, T>(itr: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let mut raw: Vec<std::ffi::OsString> = itr.into_iter().map(Into::into).collect();
    if raw.len() == 1 {
        raw.push("--help".into());
    }
    let first = raw.get(1).and_then(|arg| arg.to_str()).unwrap_or_default();
    if first == "sql" {
        promote_sql_warehouse(&mut raw);
        return Cli::try_parse_from(raw);
    }
    if KNOWN_SUBCOMMANDS.contains(&first)
        || matches!(
            first,
            "--help" | "-h" | "--version" | "-V" | "compact" | "context" | "jobs" | "mcp" | "help"
        )
    {
        return Cli::try_parse_from(raw);
    }

    // Accept connection flags before an explicit sql subcommand.
    let mut index = 1;
    while let Some(arg) = raw.get(index).and_then(|arg| arg.to_str()) {
        if arg == "--no-config" {
            index += 1;
        } else if matches!(
            arg,
            "--endpoint"
                | "--token"
                | "--token-file"
                | "--config"
                | "--connection"
                | "--flock"
                | "--input"
                | "--coordinator-id"
        ) {
            index += 2;
        } else if [
            "--endpoint=",
            "--token=",
            "--token-file=",
            "--config=",
            "--connection=",
            "--flock=",
            "--input=",
            "--coordinator-id=",
        ]
        .iter()
        .any(|flag| arg.starts_with(flag))
        {
            index += 1;
        } else {
            break;
        }
    }
    if let Some(subcommand) = raw
        .get(index)
        .filter(|_| index > 1)
        .and_then(|arg| arg.to_str())
    {
        let command_len = match subcommand {
            "sql" | "serve" | "worker" | "job" => 1,
            "config" if raw.get(index + 1).is_some_and(|v| v == "show") => 2,
            _ => 0,
        };
        if command_len > 0 {
            raw[1..index + command_len].rotate_right(command_len);
            if raw[1] == "sql" {
                promote_sql_warehouse(&mut raw);
            }
            return Cli::try_parse_from(raw);
        }
    }
    let shorthand_directory = raw.len() == 2 && std::path::Path::new(&raw[1]).is_dir();
    raw.insert(1, "sql".into());
    promote_sql_warehouse(&mut raw);
    let mut cli = Cli::try_parse_from(raw)?;
    if let Command::Sql(args) = &mut cli.command {
        args.shorthand_directory = shorthand_directory;
    }
    Ok(cli)
}

fn promote_sql_warehouse(args: &mut Vec<std::ffi::OsString>) {
    const VALUE_OPTIONS: &[&str] = &[
        "-w",
        "--workspace",
        "--endpoint",
        "--config",
        "--connection",
        "--flock",
        "--input",
        "--coordinator-id",
        "--token",
        "--token-file",
        "--format",
        "--threads",
        "--memory-limit",
        "--scratch-dir",
        "--cache-dir",
        "--cache-disk",
        "--cache-memory",
        "-f",
        "--file",
        "-c",
        "--command",
    ];
    let mut first_positional = None;
    let mut end_of_options = None;
    let mut index = 2;
    while let Some(arg) = args.get(index) {
        let Some(arg) = arg.to_str() else {
            first_positional.get_or_insert(index);
            index += 1;
            continue;
        };
        if arg == "--" {
            end_of_options = Some(index);
            if index + 1 < args.len() {
                first_positional.get_or_insert(index + 1);
            }
            break;
        }
        let (option, inline_value) = arg
            .split_once('=')
            .map_or((arg, false), |(key, _)| (key, true));
        if matches!(option, "--warehouse" | "--database") {
            return;
        }
        if !arg.starts_with('-') || arg == "-" {
            first_positional.get_or_insert(index);
        } else if option == "--init-workspace" && !inline_value {
            if args
                .get(index + 1)
                .is_some_and(|v| !v.to_string_lossy().starts_with('-'))
            {
                index += 1;
            }
        } else if !inline_value && VALUE_OPTIONS.contains(&option) {
            index += 1;
        }
        index += 1;
    }
    let Some(position) = first_positional else {
        return;
    };
    if !args[position].to_str().is_some_and(is_warehouse_shorthand) {
        return;
    }
    if let Some(delimiter) = end_of_options.filter(|delimiter| *delimiter < position) {
        let warehouse = args.remove(position);
        args.splice(delimiter..delimiter, ["--warehouse".into(), warehouse]);
    } else {
        args.insert(position, "--warehouse".into());
    }
}

fn is_warehouse_shorthand(arg: &str) -> bool {
    if goose_io::is_sample_uri(arg) {
        return !arg.chars().any(char::is_whitespace);
    }
    let path = std::path::Path::new(arg);
    if path.is_dir() {
        return true;
    }
    if path.is_file() {
        return true;
    }
    let first = arg.split_ascii_whitespace().next().unwrap_or_default();
    let begins_sql = [
        "SELECT",
        "WITH",
        "VALUES",
        "CALL",
        "CREATE",
        "DROP",
        "INSERT",
        "COPY",
        "DESCRIBE",
        "DESC",
        "EXPLAIN",
        "SHOW",
        "PIVOT",
        "UNPIVOT",
        "SUMMARIZE",
        "ATTACH",
        "DETACH",
        "USE",
        "SET",
        "OPTIMIZE",
    ]
    .iter()
    .any(|word| first.eq_ignore_ascii_case(word));
    !begins_sql
        && !arg.starts_with('-')
        && !arg.starts_with("/*")
        && (goose_io::goose_db::is_goose_location(arg)
            || (goose_io::is_remote_uri(arg) && !arg.chars().any(char::is_whitespace)))
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run SQL or open a local or remote SQL REPL
    #[command(after_help = CONFIG_ORDER)]
    Sql(Box<SqlArgs>),
    /// Profile a single local query with a timeline and CPU samples
    Profile(crate::profile::Args),
    /// Serve SQL over HTTP with an embedded console
    #[command(after_help = CONFIG_ORDER)]
    Serve(Box<ServeArgs>),
    /// Join a coordinator as an elastic worker
    Worker(WorkerArgs),
    /// Manage jobs on a remote coordinator
    Job(JobArgs),
    /// Manage shared local Flocks (start, inspect, stop)
    #[command(subcommand)]
    Flock(FlockCommand),
    /// Inspect the effective client configuration
    #[command(subcommand)]
    Config(ConfigCommand),
    /// Check, format, or inspect a Goosefile offline
    #[command(subcommand)]
    Workspace(crate::workspace_tools::Tools),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum FlockOutputFormat {
    Table,
    Json,
}

#[derive(Debug, Subcommand)]
pub enum FlockCommand {
    /// List recommended physical Flock profiles or validate a local capacity request
    Profiles {
        /// Optional profile name to resolve (dev, small, medium, large)
        #[arg(long)]
        profile: Option<String>,
        /// Execution threads per node
        #[arg(long, value_name = "N")]
        threads: Option<usize>,
        /// Memory limit per node (e.g. 2GiB, 512MiB)
        #[arg(long, value_name = "SIZE")]
        memory_limit: Option<ByteSize>,
        /// Minimum resident workers (default 0)
        #[arg(long, default_value_t = 0)]
        min_workers: usize,
        /// Maximum workers for elastic scale-out (default 0)
        #[arg(long, default_value_t = 0)]
        max_workers: usize,
        /// Print machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// Start a shared local Flock with physical resource limits and optional elastic idle shutdown
    Up {
        /// Lowercase Flock name (used with `--flock <NAME>`)
        name: String,
        /// Recommended physical profile (dev, small, medium, large); explicit flags override it
        #[arg(long)]
        profile: Option<String>,
        /// Execution threads per node (defaults to profile or host share)
        #[arg(long, value_name = "N")]
        threads: Option<usize>,
        /// Memory limit per node (e.g. 2GiB, 512MiB; defaults to profile or unlimited)
        #[arg(long, value_name = "SIZE")]
        memory_limit: Option<ByteSize>,
        /// Minimum resident workers (default 0; set equal to --max-workers for a fixed pool)
        #[arg(long, default_value_t = 0)]
        min_workers: usize,
        /// Maximum workers for local elastic scale-out (default 0: coordinator-only pool)
        #[arg(long, default_value_t = 0)]
        max_workers: usize,
        /// Idle shutdown timeout in seconds (default 300; 0 disables idle auto-exit)
        #[arg(long, default_value_t = 300)]
        idle_secs: u64,
        /// Optional server Goosefile loaded by the coordinator
        #[arg(short = 'w', long, value_name = "PATH_OR_URI")]
        workspace: Option<String>,
        /// Print machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// List running local Flocks
    Ls {
        /// Print machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// Show live coordinator and worker status for a local Flock
    Status {
        name: String,
        /// Print machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// Stop a running local Flock and clean up its scratch state
    Down {
        name: String,
        /// Print machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    #[command(hide = true, name = "_serve")]
    ServeInternal {
        #[arg(long)]
        name: String,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        threads: usize,
        #[arg(long)]
        memory_bytes: Option<usize>,
        #[arg(long)]
        min_workers: usize,
        #[arg(long)]
        max_workers: usize,
        #[arg(long)]
        idle_secs: u64,
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        workspace: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Show the effective SQL client settings and where they came from
    #[command(after_help = CONFIG_ORDER)]
    Show(Box<SqlOptions>),
}

#[derive(Debug, Default, Args)]
pub struct ConfigFiles {
    /// Read this TOML file after the system, user and project files.
    #[arg(
        long,
        global = true,
        value_name = "FILE",
        help_heading = "Configuration"
    )]
    pub config: Option<PathBuf>,
    /// Skip implicit config files. Explicit files, GOOSE_* variables and flags still apply.
    #[arg(long, global = true, help_heading = "Configuration")]
    pub no_config: bool,
}

pub const CONFIG_ORDER: &str = "Configuration (later settings override earlier ones): defaults, /etc/goose/config.toml, user config.toml, ./goose.toml, --config FILE, GOOSE_* variables, command-line flags. --no-config or GOOSE_NO_CONFIG=1 disables implicit files.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    Box,
    Table,
    Markdown,
    Json,
    #[value(alias = "ndjson")]
    Jsonl,
    Csv,
    Tsv,
    Line,
}

impl<'de> Deserialize<'de> for OutputFormat {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = String::deserialize(d)?;
        Self::from_str(&value, true).map_err(|_| serde::de::Error::custom("unknown output format"))
    }
}

impl OutputFormat {
    pub const fn names() -> &'static [&'static str] {
        &[
            "box", "table", "markdown", "csv", "tsv", "json", "jsonl", "ndjson", "line",
        ]
    }

    pub fn name(self) -> String {
        self.to_possible_value()
            .expect("output format name")
            .get_name()
            .to_owned()
    }

    pub fn parse(s: &str) -> exn::Result<Self, CliError> {
        Self::from_str(s, true).map_err(|error| CliError::invalid_arg(error).into())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ShuffleModeArg {
    Auto,
    #[value(name = "direct-tcp")]
    DirectTcp,
    #[value(name = "object-store")]
    ObjectStore,
}

impl From<ShuffleModeArg> for goose_exec::ShuffleMode {
    fn from(value: ShuffleModeArg) -> Self {
        match value {
            ShuffleModeArg::Auto => goose_exec::ShuffleMode::Auto,
            ShuffleModeArg::DirectTcp => goose_exec::ShuffleMode::DirectTcp,
            ShuffleModeArg::ObjectStore => goose_exec::ShuffleMode::ObjectStore,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ShuffleCompressionArg {
    Auto,
    #[value(alias = "on")]
    #[serde(alias = "on")]
    Always,
    #[value(alias = "off")]
    #[serde(alias = "off")]
    Never,
}

impl From<ShuffleCompressionArg> for goose_exec::ShuffleWireCompression {
    fn from(value: ShuffleCompressionArg) -> Self {
        match value {
            ShuffleCompressionArg::Auto => goose_exec::ShuffleWireCompression::Auto,
            ShuffleCompressionArg::Always => goose_exec::ShuffleWireCompression::Always,
            ShuffleCompressionArg::Never => goose_exec::ShuffleWireCompression::Never,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ShuffleColumnEncodingArg {
    Auto,
    #[value(alias = "never")]
    #[serde(alias = "never")]
    Off,
    #[value(alias = "for-bitpack")]
    #[serde(alias = "for-bitpack")]
    For,
    #[value(alias = "delta-bitpack")]
    #[serde(alias = "delta-bitpack")]
    Delta,
    #[value(alias = "pfor-fastlanes-1024")]
    #[serde(alias = "pfor-fastlanes-1024")]
    Pfor,
}

impl From<ShuffleColumnEncodingArg> for goose_exec::ShuffleColumnEncoding {
    fn from(value: ShuffleColumnEncodingArg) -> Self {
        match value {
            ShuffleColumnEncodingArg::Auto => goose_exec::ShuffleColumnEncoding::Auto,
            ShuffleColumnEncodingArg::Off => goose_exec::ShuffleColumnEncoding::Off,
            ShuffleColumnEncodingArg::For => goose_exec::ShuffleColumnEncoding::ForceForBitPack,
            ShuffleColumnEncodingArg::Delta => goose_exec::ShuffleColumnEncoding::ForceDeltaBitPack,
            ShuffleColumnEncodingArg::Pfor => {
                goose_exec::ShuffleColumnEncoding::ForcePforFastLanes1024
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProvisionerKind {
    Manual,
    Webhook,
}

#[derive(Debug, Default, Args)]
pub struct ExecutionArgs {
    /// Number of morsel execution driver threads (env: GOOSE_THREADS)
    #[arg(help_heading = "Execution & Output", long, value_name = "N")]
    pub threads: Option<usize>,
    /// Per-query execution memory limit (e.g. 512MiB, 4GiB; env: GOOSE_MEMORY_LIMIT)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub memory_limit: Option<ByteSize>,
    /// Disposable scratch space for cache, operator spill, and server query results.
    /// The server clears its previous results at startup (env: GOOSE_SCRATCH_DIR).
    #[arg(help_heading = "Execution & Output", long, value_name = "DIR")]
    pub scratch_dir: Option<PathBuf>,
}

#[derive(Debug, Default, Args)]
pub struct ObjectCacheArgs {
    /// Local object-cache directory (env: GOOSE_CACHE_DIR)
    #[arg(help_heading = "Execution & Output", long, value_name = "DIR")]
    pub cache_dir: Option<PathBuf>,
    /// Disk cache capacity (e.g. 1GiB, 10GiB; env: GOOSE_CACHE_DISK)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub cache_disk: Option<ByteSize>,
    /// In-memory cache capacity (e.g. 256MiB, 2GiB; env: GOOSE_CACHE_MEMORY)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub cache_memory: Option<ByteSize>,
}

#[derive(Args, Default)]
pub struct ConnectionArgs {
    #[command(flatten)]
    pub files: ConfigFiles,
    /// Select a named coordinator connection (env: GOOSE_CONNECTION).
    #[arg(
        visible_alias = "flock",
        long,
        global = true,
        value_name = "NAME",
        help_heading = "Configuration",
        conflicts_with = "endpoint"
    )]
    pub connection: Option<String>,
    /// Remote coordinator HTTP(S) endpoint for ad-hoc remote execution (env: GOOSE_ENDPOINT)
    #[arg(
        help_heading = "Network & Auth",
        long,
        global = true,
        value_name = "URL"
    )]
    pub endpoint: Option<String>,
    /// Bearer token for remote coordinator authentication (env: GOOSE_TOKEN)
    #[arg(
        help_heading = "Network & Auth",
        long,
        global = true,
        value_name = "TOKEN",
        conflicts_with = "token_file",
        allow_hyphen_values = true
    )]
    pub token: Option<String>,
    /// Path to file containing bearer token (env: GOOSE_TOKEN_FILE)
    #[arg(
        help_heading = "Network & Auth",
        long,
        global = true,
        value_name = "PATH",
        conflicts_with = "token"
    )]
    pub token_file: Option<PathBuf>,
}

#[derive(Args)]
pub struct JobArgs {
    #[command(flatten)]
    pub remote: ConnectionArgs,
    /// Send the original coordinator ID. A replacement can serve durable job status and results.
    #[arg(long, global = true, value_name = "ID", help_heading = "Connection")]
    pub coordinator_id: Option<String>,
    /// Include full query plans and execution profiles in job JSON output
    #[arg(short = 'v', long, global = true, help_heading = "Output")]
    pub verbose: bool,
    #[command(subcommand)]
    pub operation: JobCommand,
}

impl std::fmt::Debug for JobArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobArgs")
            .field("operation", &self.operation)
            .finish_non_exhaustive()
    }
}

fn parse_job_id(id: &str) -> Result<String, &'static str> {
    goose_control::jobs::is_valid_job_id(id)
        .then(|| id.to_owned())
        .ok_or("Expected a valid job ID")
}

#[derive(Debug, Subcommand)]
pub enum JobCommand {
    /// List recent jobs visible to the caller
    Ls,
    /// Print job metadata as JSON
    Show {
        #[arg(value_parser = parse_job_id)]
        id: String,
    },
    /// Wait until the job finishes and print its status
    Wait {
        #[arg(value_parser = parse_job_id)]
        id: String,
    },
    /// Request cancellation of a job
    Cancel {
        #[arg(value_parser = parse_job_id)]
        id: String,
    },
    /// Wait for the result and write it in the selected format
    Result {
        #[arg(value_parser = parse_job_id)]
        id: String,
        #[arg(long, value_enum)]
        format: Option<OutputFormat>,
    },
    /// Fetch a bounded page of a retained job result
    Preview {
        #[arg(value_parser = parse_job_id)]
        id: String,
        /// Maximum rows to return (default 10)
        #[arg(long, default_value_t = 10)]
        limit: usize,
        /// Starting row offset (default 0)
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long, value_enum)]
        format: Option<OutputFormat>,
    },
}

#[derive(Args, Default)]
pub struct SqlOptions {
    #[command(flatten)]
    pub remote: ConnectionArgs,
    /// Read a declarative workspace from a file or URI (env: GOOSE_WORKSPACE).
    #[arg(
        help_heading = "Workspace & Data",
        short = 'w',
        long,
        value_name = "FILE"
    )]
    pub workspace: Option<String>,
    /// Disable automatic Goosefile discovery.
    #[arg(help_heading = "Workspace & Data", long)]
    pub no_workspace: bool,

    /// Use a local .goose database, a local directory, or a remote warehouse URI (env:
    /// GOOSE_WAREHOUSE)
    #[arg(
        help_heading = "Workspace & Data",
        long,
        alias = "database",
        conflicts_with = "connection",
        value_name = "DIR_OR_URI"
    )]
    pub warehouse: Option<String>,

    #[command(flatten)]
    pub common: ExecutionArgs,
    #[command(flatten)]
    pub cache: ObjectCacheArgs,
    /// Output format (defaults to box in an interactive terminal and table otherwise)
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub format: Option<OutputFormat>,
    /// Write one elapsed time per completed query to stderr.
    #[arg(long, help_heading = "Execution & Output")]
    pub timing: bool,
    /// Suppress elapsed time even when enabled in configuration.
    #[arg(long, conflicts_with = "timing", help_heading = "Execution & Output")]
    pub no_timing: bool,
}

#[derive(Args)]
pub struct SqlArgs {
    /// Submit one SQL statement to the coordinator, print its job ID (or JSON with --format json),
    /// and exit.
    #[arg(long, conflicts_with_all=["init_workspace", "explain", "profile", "export", "timing"])]
    pub detach: bool,
    /// Bind a retained remote job result as a table input (`ALIAS=JOB_ID`; repeatable)
    #[arg(long = "input", value_name = "ALIAS=JOB_ID", conflicts_with_all = ["init_workspace"], help_heading = "Connection")]
    pub inputs: Vec<String>,
    /// Pin submitted remote queries (and `--input` bindings) to a specific coordinator ID
    #[arg(long, value_name = "ID", conflicts_with_all = ["init_workspace"], help_heading = "Connection")]
    pub coordinator_id: Option<String>,
    #[arg(skip)]
    pub shorthand_directory: bool,
    /// Write a starter workspace (default: ./Goosefile), then exit.
    #[arg(help_heading = "Workspace & Data", long, num_args=0..=1, value_name="PATH", default_missing_value="Goosefile", conflicts_with_all=["file", "command", "sql", "warehouse", "workspace", "endpoint", "no_workspace"])]
    pub init_workspace: Option<PathBuf>,
    #[command(flatten)]
    pub options: SqlOptions,
    /// Print logical, optimized, and physical plans
    #[arg(help_heading = "Execution & Output", long)]
    pub explain: bool,
    /// Print white-box operator execution profile
    #[arg(help_heading = "Execution & Output", long)]
    pub profile: bool,
    /// Save the operator profile of the last completed query as an offline HTML file.
    #[arg(
        help_heading = "Execution & Output",
        long,
        requires = "profile",
        value_name = "FILE"
    )]
    pub export: Option<PathBuf>,
    /// Omit SQL text and SQL details in the offline operator report.
    #[arg(long, requires = "export")]
    pub no_sql: bool,
    /// Execute SQL non-interactively and exit
    #[arg(
        help_heading = "Execution & Output",
        short = 'c',
        long = "command",
        value_name = "SQL",
        conflicts_with = "sql",
        allow_hyphen_values = true
    )]
    pub command: Option<String>,
    /// Execute statements from a SQL script and exit
    #[arg(help_heading = "Execution & Output", short = 'f', long = "file", value_name = "PATH", conflicts_with_all = ["command", "sql"])]
    pub file: Option<PathBuf>,
    /// Positional SQL statement to execute non-interactively (alternative to -c/--command)
    #[arg(value_name = "SQL", conflicts_with = "command")]
    pub sql: Option<String>,
}

#[derive(Args)]
pub struct ServeArgs {
    /// Generate a temporary client token and print it once to stderr.
    #[arg(help_heading = "Network & Auth", long, conflicts_with_all = ["insecure_no_auth", "token", "token_file"])]
    pub dev_token: bool,
    /// Explicitly serve without client authentication (env: GOOSE_INSECURE_NO_AUTH).
    #[arg(help_heading = "Network & Auth", long)]
    pub insecure_no_auth: bool,
    /// Worker keys, one per line, primary first (env: GOOSE_CLUSTER_TOKEN_FILE).
    #[arg(help_heading = "Network & Auth", long, value_name = "PATH")]
    pub cluster_token_file: Option<PathBuf>,
    /// Read a declarative workspace from a file or URI (env: GOOSE_WORKSPACE).
    #[arg(
        help_heading = "Workspace & Data",
        short = 'w',
        long,
        value_name = "FILE"
    )]
    pub workspace: Option<String>,

    /// Optional local .goose database, local directory, or remote URI warehouse root
    /// to auto-discover on startup and use as the default `CREATE TABLE` location (env:
    /// GOOSE_WAREHOUSE)
    #[arg(value_name = "WAREHOUSE")]
    pub warehouse: Option<String>,
    /// Permit SQL and API access to all local filesystem paths (env: GOOSE_ALLOW_LOCAL_PATHS).
    #[arg(help_heading = "Workspace & Data", long)]
    pub allow_local_paths: bool,
    /// Restrict API and SQL execution to read-only queries and disable client workspace/notebook
    /// writes (env: GOOSE_READ_ONLY).
    #[arg(help_heading = "Network & Auth", long)]
    pub read_only: bool,
    /// Allow a specific CORS origin. Repeat the option or separate origins with commas.
    #[arg(help_heading = "Network & Auth", long, value_delimiter = ',')]
    pub cors_allow_origin: Vec<String>,
    #[command(flatten)]
    pub files: ConfigFiles,
    /// Automatically compact fragmented Iceberg tables while the server has zero active queries
    #[arg(hide = true, long)]
    pub auto_compact: bool,
    #[command(flatten)]
    pub cache: ObjectCacheArgs,
    /// Require bearer authorization on API routes (env: GOOSE_TOKEN)
    #[arg(
        help_heading = "Network & Auth",
        long,
        value_name = "TOKEN",
        conflicts_with = "token_file",
        allow_hyphen_values = true
    )]
    pub token: Option<String>,
    /// Load required server bearer authorization from file (env: GOOSE_TOKEN_FILE)
    #[arg(
        help_heading = "Network & Auth",
        long,
        value_name = "PATH",
        conflicts_with = "token"
    )]
    pub token_file: Option<PathBuf>,
    /// Default job execution deadline in seconds
    #[arg(help_heading = "Execution & Output", long, value_name = "SECONDS")]
    pub default_timeout_secs: Option<u64>,
    /// Default estimated scan byte limit (e.g. 10GiB; env: GOOSE_DEFAULT_MAX_SCAN)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub default_max_scan: Option<ByteSize>,
    /// Max rows allowed when reusing an upstream notebook cell result (default: 1000000; env:
    /// GOOSE_MAX_CELL_INPUT_ROWS)
    #[arg(help_heading = "Execution & Output", long, value_name = "ROWS")]
    pub max_cell_input_rows: Option<usize>,
    /// Max logical bytes allowed when reusing an upstream notebook cell result (default: 128MiB;
    /// env: GOOSE_MAX_CELL_INPUT_BYTES)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub max_cell_input_bytes: Option<ByteSize>,
    /// Directory for saving/loading plain-text `.goose.sql` notebooks (defaults to `<Goosefile
    /// dir>/notebooks` when `-w` is used; env: GOOSE_NOTEBOOKS_DIR)
    #[arg(help_heading = "Storage & Workspace", long, value_name = "DIR")]
    pub notebooks_dir: Option<PathBuf>,
    /// HTTP API + Embedded Console bind address (default: 127.0.0.1:8080; env: GOOSE_HTTP_ADDR)
    #[arg(
        help_heading = "Network & Auth",
        long,
        visible_alias = "listen",
        alias = "bind",
        value_name = "HOST:PORT"
    )]
    pub http: Option<String>,
    /// Adaptive scale-out scan threshold when warm workers exist (e.g. 64MiB; env:
    /// GOOSE_SCALE_OUT_THRESHOLD)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub scale_out_threshold: Option<ByteSize>,
    /// Require workers above this estimated scan size (env: GOOSE_MAX_LOCAL_SCAN)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub max_local_scan: Option<ByteSize>,
    /// Distributed shuffle transfer strategy: auto (direct TCP when all workers expose direct
    /// TCP, object_store automatically for multi-worker tunnel pools), direct_tcp, or
    /// object_store (default: auto; env: GOOSE_SHUFFLE_MODE)
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub shuffle_mode: Option<ShuffleModeArg>,
    /// Inter-worker TCP shuffle wire compression policy: auto, always/on, or never/off
    /// (default: auto; env: GOOSE_SHUFFLE_COMPRESSION)
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub shuffle_compression: Option<ShuffleCompressionArg>,
    /// Exchange integer column encoding policy: auto, off, or forced encodings for tests
    /// (default: auto; env: GOOSE_SHUFFLE_COLUMN_ENCODING)
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub shuffle_column_encoding: Option<ShuffleColumnEncodingArg>,
    /// Remote object-store shuffle root URI (e.g. `s3://bucket/_goose_shuffle`; env:
    /// GOOSE_SHUFFLE_URI; defaults to `<warehouse>/_goose_shuffle` for remote warehouses; use
    /// --scratch-dir for local node spill and cache)
    #[arg(help_heading = "Execution & Output", long, value_name = "URI")]
    pub shuffle_uri: Option<String>,
    /// Remote coordinator state root (GOOSE_STATE_URI).
    #[arg(long, value_name = "REMOTE_URI")]
    pub state_uri: Option<String>,
    /// Job and result storage (default auto, GOOSE_JOB_STORE_TIER).
    #[arg(long, value_parser = ["auto", "memory", "scratch", "object-store"])]
    pub job_store_tier: Option<String>,
    /// Maximum seconds to drain in-flight queries on SIGTERM/shutdown (default: 25; env:
    /// GOOSE_DRAIN_TIMEOUT_SECS)
    #[arg(help_heading = "Execution & Output", long, value_name = "SECONDS")]
    pub drain_timeout_secs: Option<u64>,
    /// Self-exit cleanly with code 0 after being idle (0 active queries and jobs) for this many
    /// seconds (env: GOOSE_IDLE_EXIT_SECS)
    #[arg(help_heading = "Execution & Output", long, value_name = "SECONDS")]
    pub idle_exit_secs: Option<u64>,
    /// Skip speculative worker starts for queries that run locally on a cold pool
    #[arg(help_heading = "Worker Pool", long)]
    pub no_prewarm: bool,
    /// Minimum warm workers in the pool (env: GOOSE_MIN_WORKERS)
    #[arg(help_heading = "Worker Pool", long, value_name = "N")]
    pub min_workers: Option<usize>,
    /// Maximum workers in the pool (env: GOOSE_MAX_WORKERS)
    #[arg(help_heading = "Worker Pool", long, value_name = "N")]
    pub max_workers: Option<usize>,
    /// Idle worker drain TTL in seconds (env: GOOSE_IDLE_TTL_SECS)
    #[arg(help_heading = "Worker Pool", long, value_name = "SECONDS")]
    pub idle_ttl_secs: Option<u64>,
    /// Worker provisioning backend (default: manual; env: GOOSE_PROVISIONER)
    #[arg(help_heading = "Worker Pool", long, value_enum)]
    pub provisioner: Option<ProvisionerKind>,
    /// Provisioner webhook URL (required when --provisioner webhook)
    #[arg(help_heading = "Worker Pool", long, value_name = "URL")]
    pub provisioner_webhook: Option<String>,
    /// Optional Bearer token for --provisioner webhook (env: GOOSE_PROVISIONER_WEBHOOK_TOKEN)
    #[arg(
        help_heading = "Worker Pool",
        long,
        value_name = "TOKEN",
        allow_hyphen_values = true
    )]
    pub provisioner_webhook_token: Option<String>,
    #[command(flatten)]
    pub common: ExecutionArgs,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerTransportArg {
    /// Direct TCP listener for coordinator RPCs and peer-to-peer shuffle (default).
    Direct,
    /// Outbound WebSocket control channel to the coordinator with no inbound TCP port required.
    Tunnel,
}

#[derive(Args)]
pub struct WorkerArgs {
    /// Worker keys, one per line, primary first (env: GOOSE_CLUSTER_TOKEN_FILE).
    #[arg(help_heading = "Network & Auth", long, value_name = "PATH")]
    pub cluster_token_file: Option<PathBuf>,
    /// Explicit server TOML configuration file (env: GOOSE_SERVER_CONFIG)
    #[arg(help_heading = "Workspace & Data", long, value_name = "FILE")]
    pub config: Option<PathBuf>,
    /// Optional single local scratch directory (derives `<DIR>/cache` and `<DIR>/spill` when
    /// unset; env: GOOSE_SCRATCH_DIR; omitting keeps local disk untouched for
    /// `readOnlyRootFilesystem: true`)
    #[arg(help_heading = "Execution & Output", long, value_name = "DIR")]
    pub scratch_dir: Option<PathBuf>,
    #[command(flatten)]
    pub cache: ObjectCacheArgs,
    /// Coordinator HTTP(S) URL for worker registration (env: GOOSE_COORDINATOR_URL)
    #[arg(help_heading = "Network & Auth", long, value_name = "URL")]
    pub join: Option<String>,
    /// Worker control-plane transport: direct (inbound TCP) or tunnel (outbound WebSocket, no
    /// inbound port required; env: GOOSE_WORKER_TRANSPORT)
    #[arg(help_heading = "Network & Auth", long, value_enum)]
    pub transport: Option<WorkerTransportArg>,
    /// Worker TCP listener (0.0.0.0:0 with cluster credentials, loopback for local unauthenticated
    /// use).
    #[arg(help_heading = "Network & Auth", long, value_name = "HOST:PORT")]
    pub direct_bind: Option<String>,
    /// Worker RPC address advertised to the cluster (defaults to the coordinator-facing address).
    #[arg(help_heading = "Network & Auth", long, value_name = "HOST:PORT")]
    pub advertise: Option<String>,
    /// Self-exit cleanly after being idle with 0 active stages for this many seconds (env:
    /// GOOSE_IDLE_EXIT_SECS)
    #[arg(help_heading = "Execution & Output", long, value_name = "SECONDS")]
    pub idle_exit_secs: Option<u64>,
    /// Maximum seconds to drain in-flight stages on SIGTERM (default: 25; env:
    /// GOOSE_DRAIN_TIMEOUT_SECS)
    #[arg(help_heading = "Execution & Output", long, value_name = "SECONDS")]
    pub drain_timeout_secs: Option<u64>,
    /// Unique worker identifier
    #[arg(help_heading = "Worker Pool", long, value_name = "WORKER_ID")]
    pub id: Option<String>,
    /// Number of morsel driver threads on this worker (env: GOOSE_THREADS)
    #[arg(help_heading = "Execution & Output", long, value_name = "N")]
    pub threads: Option<usize>,
    /// Per-query execution memory limit (e.g. 1GiB; env: GOOSE_MEMORY_LIMIT)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub memory_limit: Option<ByteSize>,
}

impl std::fmt::Debug for SqlOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlOptions").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for SqlArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlArgs").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ServeArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeArgs").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for WorkerArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerArgs").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_goose_and_local_directory_open_a_warehouse() {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(&dir).unwrap();
        let dir_name = dir.to_str().unwrap();
        let missing = dir.join("new database.goose");
        let missing = missing.to_str().unwrap();
        let existing = dir.join("already.goose");
        std::fs::write(&existing, []).unwrap();
        let existing = existing.to_str().unwrap();
        let parse_sql = |args: &[&str]| {
            let Command::Sql(sql) = parse_cli_from(args.iter().copied()).unwrap().command else {
                panic!("Expected SQL command");
            };
            sql
        };
        for location in [missing, existing, dir_name] {
            assert_eq!(
                parse_sql(&["goose", location]).options.warehouse.as_deref(),
                Some(location)
            );
            let flag = parse_sql(&["goose", location, "-c", "SELECT 1"]);
            assert_eq!(flag.options.warehouse.as_deref(), Some(location));
            assert_eq!(flag.command.as_deref(), Some("SELECT 1"));
            let file = parse_sql(&["goose", location, "-f", "setup.sql"]);
            assert_eq!(file.file.unwrap(), std::path::Path::new("setup.sql"));
            let positional = parse_sql(&["goose", location, "SELECT 2"]);
            assert_eq!(positional.sql.as_deref(), Some("SELECT 2"));
        }
        let explicit = parse_sql(&["goose", "sql", "--database", missing, "SELECT 3"]);
        assert_eq!(explicit.options.warehouse.as_deref(), Some(missing));
        let select = parse_sql(&["goose", "SELECT * FROM app.goose"]);
        assert_eq!(select.sql.as_deref(), Some("SELECT * FROM app.goose"));
        assert!(select.options.warehouse.is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn serve_listen_aliases() {
        for flag in ["--http", "--listen", "--bind"] {
            let Command::Serve(args) = parse_cli_from(["goose", "serve", flag, "localhost:0"])
                .unwrap()
                .command
            else {
                panic!("Expected serve command");
            };
            assert_eq!(args.http.as_deref(), Some("localhost:0"));
        }
    }

    #[test]
    fn positional_sample_warehouses_and_calls_parse() {
        let warehouse = "sample://tpch?sf=0.01";
        let call = "CALL tpch(6)";
        let cli = parse_cli_from(["goose", warehouse, call]).unwrap();
        let Command::Sql(args) = cli.command else {
            panic!("Expected SQL command");
        };
        assert_eq!(args.options.warehouse.as_deref(), Some(warehouse));
        assert_eq!(args.sql.as_deref(), Some(call));

        for sql in [
            call,
            "sample://tpch?sf= 0.01",
            " sample://tpch",
            "sample://tpch\t",
        ] {
            let cli = parse_cli_from(["goose", sql]).unwrap();
            let Command::Sql(args) = cli.command else {
                panic!("Expected SQL command");
            };
            assert!(args.options.warehouse.is_none(), "{sql:?}");
            assert_eq!(args.sql.as_deref(), Some(sql));
        }

        let cli = parse_cli_from(["goose", "serve", warehouse]).unwrap();
        let Command::Serve(args) = cli.command else {
            panic!("Expected serve command");
        };
        assert_eq!(args.warehouse.as_deref(), Some(warehouse));
    }

    #[test]
    fn positional_sql_and_warehouse_flags_parse() {
        let cli = parse_cli_from(["goose", "SELECT 1 AS a", "--format", "json"]).unwrap();
        match cli.command {
            Command::Sql(args) => {
                assert_eq!(args.sql.as_deref(), Some("SELECT 1 AS a"));
                assert!(args.command.is_none());
                assert_eq!(args.options.format, Some(OutputFormat::Json));
            }
            other => panic!("expected Sql command, got {other:?}"),
        }

        let cli2 = parse_cli_from(["goose", "sql", "SELECT 2"]).unwrap();
        match cli2.command {
            Command::Sql(args) => {
                assert_eq!(args.sql.as_deref(), Some("SELECT 2"));
            }
            other => panic!("expected Sql command, got {other:?}"),
        }

        for fmt_flag in ["jsonl", "ndjson"] {
            let cli_jl = parse_cli_from(["goose", "SELECT 1 AS a", "--format", fmt_flag]).unwrap();
            match cli_jl.command {
                Command::Sql(args) => {
                    assert_eq!(args.options.format, Some(OutputFormat::Jsonl));
                }
                other => panic!("expected Sql command for --format {fmt_flag}, got {other:?}"),
            }
            assert_eq!(OutputFormat::parse(fmt_flag).unwrap(), OutputFormat::Jsonl);
        }

        let serve = parse_cli_from([
            "goose",
            "serve",
            "s3://my-bucket/lake",
            "--auto-compact",
            "--provisioner",
            "manual",
            "--scale-out-threshold",
            "64MiB",
        ])
        .unwrap();
        match serve.command {
            Command::Serve(args) => {
                assert_eq!(args.warehouse.as_deref(), Some("s3://my-bucket/lake"));
                assert!(args.auto_compact);
                assert_eq!(args.provisioner, Some(ProvisionerKind::Manual));
                assert_eq!(args.scale_out_threshold, Some(ByteSize(64 << 20)));
            }
            other => panic!("expected Serve command, got {other:?}"),
        }
    }
}
