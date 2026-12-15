---
title: v1.0 Stability & Interface Contracts
description: Authoritative stability tiers, SemVer guarantees, product invariants, byte-size unit rules, and public environment variable allowlist for GooseDB v1.0.
---

# v1.0 Stability & Interface Contracts

This page defines the public contract for GooseDB's first stable release (`v1.0`), separating long-term SemVer commitments from provisional and internal surfaces.

## Core Product Invariants

Every `1.x` release preserves five architectural invariants:

1. **One engine, zero client sizing**: Clients connect to a logical endpoint or Flock (`--endpoint`, `--flock`, or `pygoose.connect(...)`) and never pass t-shirt sizes (`XS`/`S`/`M`/`L`) or node counts.
2. **Two-axis physical operations**: Operators configure compute along two orthogonal axes at startup or orchestration time — per-node physical limits (`--threads`, `--memory-limit`, or a recommended `--profile`) and pool elasticity (`--min-workers`..`--max-workers`, `--idle-ttl-secs`, `--idle-exit-secs`).
3. **Lightweight single-Flock control plane**: GooseDB core stays strictly at one zero-external-database Coordinator plus an elastic Worker pool. Multi-Flock fleet orchestration, billing, and control planes live in external platform layers.
4. **Strict local scratch vs. remote storage separation**: `--scratch-dir` is strictly for disposable local node state (object cache, operator spill, local-tier results). Remote shuffle uses `--shuffle-uri`, and durable cross-restart job history/results use `--state-uri` (`--job-store-tier object-store`).
5. **Layered credential and path isolation**: Read-only or untrusted remote clients cannot access host paths or `internal = true` operator secrets declared in server `Goosefile`s. Coordinator-to-orchestrator integration crosses a single narrow waist (`ProvisioningPlan` + `--transport direct|tunnel`).

## Stability Tiers

| Tier | Surfaces Covered | Compatibility Guarantee (`1.x`) |
| --- | --- | --- |
| **Tier 1 · Stable** | `goose` CLI public subcommands and flags; HTTP `/api/v1/*` public routes, headers, status codes, and 17 `ErrorCode` names; `Goosefile` Workspace DSL; `config.toml` schema and public `GOOSE_*` allowlist; C11 ABI (`include/goose.h`); `pygoose` core API (`connect`, `sql`, `Database`, `Session`, `RemoteSession`, `Job`, `QueryResult`, `SchemaField`, `GooseError`, `version`); core Prometheus `/metrics` names. | **Strict backward compatibility.** Minor versions only add optional fields, routes, encodings, or error codes. Breaking removals require a deprecation notice of at least one minor release and wait for `2.0`. |
| **Tier 2 · Provisional** | Go SDK (`github.com/GeeseLabs/GooseDB/sdks/go`), TypeScript SDK (`sdks/typescript`), `pygoose.Flock` and `pygoose.provisioning` orchestration helpers, Rust `goose-dataframe` API, embedded Web Console UI layout/DOM, and offline HTML profile structure. | Smooth evolution preferred; signatures or UX details may be refined in minor releases with release notes before promotion to Tier 1. |
| **Tier 3 · Internal & Unstable** | Native `.goose` file format (unstable / experimental — excluded from `v1.0` stability guarantees; use Parquet or Apache Iceberg for stable storage in `1.x`), `/api/v1/internal/worker/*` routes, Coordinator-Worker TCP/WebSocket wire protocol, remote shuffle object layout, non-facade Rust workspace crates (`publish = false`), and internal debug/test `GOOSE_*` variables. | No cross-version compatibility commitment. Coordinator and Workers in a Flock must run matching release versions. |

## Evolution & Wire Rules

- **JSON responses**: Clients must ignore unknown fields. Existing fields keep their names and types across `1.x` (64-bit identifiers such as worker `generation` serialize as decimal strings for browser precision safety).
- **JSON & TOML requests**: Configuration structs (`config.toml`, `Goosefile`, `[auth]`) reject unknown fields (`deny_unknown_fields`). `POST /api/v1/jobs` takes per-job resource limits exclusively under `limits: { memory_limit, timeout_ms, max_scan_bytes, max_inflight_reads }` (plus `X-Goose-Timeout-Ms`).
- **Byte-size units (`bsize`)**: All CLI flags, `GOOSE_*` env vars, TOML configs, and `Goosefile` settings share a single `bsize`-backed parser distinguishing decimal SI units (`K`/`KB` = `10^3`, `M`/`MB` = `10^6`, `G`/`GB` = `10^9`, `T`/`TB` = `10^12`) from binary IEC units (`Ki`/`KiB` = `2^10`, `Mi`/`MiB` = `2^20`, `Gi`/`GiB` = `2^30`, `Ti`/`TiB` = `2^40`). Fractional sizes (such as `"1.5GiB"`) are accepted.
- **C11 ABI (`struct_size`)**: `GooseDbOptions`, `GooseSessionOptions`, and `GooseProgress` use prefix-compatible `struct_size` negotiation. Older `1.0` prefixes are zero-extended by newer libraries; newer non-zero trailing options fail explicitly on older libraries; `goose_session_progress` writes the supported prefix, updates `struct_size` to the populated byte length, and zeroes any extra caller tail bytes.
- **Tenant label boundary**: Public HTTP (`X-Goose-Tenant`), C11 (`GooseSessionOptions.tenant_id`), and `pygoose` (`tenant_id`) expose only the immutable tenant label (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"`) for fair scheduling and metrics attribution.
- **`.goose` format (unstable in `v1.0`)**: Excluded from `v1.0` stability guarantees and reserved for stabilization in a later release. Use Parquet or Apache Iceberg for durable cross-version storage in `1.x`.

## Public `GOOSE_*` Environment Variable Allowlist (Tier 1)

Only the environment variables listed below belong to the `1.x` stable contract. All other `GOOSE_*` variables (such as `GOOSE_SHUFFLE_FORCE_SPILL`, `GOOSE_SHUFFLE_INBOX_LIMIT`, `GOOSE_PROFILE_*`, and `GOOSE_TEST_*`) are Tier 3 internal switches.

| Group | Stable Environment Variables |
| --- | --- |
| **Config & Connection** | `GOOSE_CONFIG` (client TOML), `GOOSE_NO_CONFIG`, `GOOSE_SERVER_CONFIG` (server/worker TOML; isolated from client config), `GOOSE_CONNECTION`, `GOOSE_ENDPOINT`, `GOOSE_TOKEN`, `GOOSE_TOKEN_FILE`, `GOOSE_WAREHOUSE`, `GOOSE_WORKSPACE`, `GOOSE_FLOCK_DIR` |
| **Output & Diagnostics** | `GOOSE_FORMAT`, `GOOSE_TIMING`, `GOOSE_HISTORY`, `GOOSE_ERROR_TRACE` |
| **Execution & Storage** | `GOOSE_THREADS`, `GOOSE_MEMORY_LIMIT`, `GOOSE_SCRATCH_DIR`, `GOOSE_CACHE_DIR`, `GOOSE_CACHE_DISK`, `GOOSE_CACHE_MEMORY`, `GOOSE_NOTEBOOKS_DIR`, `GOOSE_STATE_URI`, `GOOSE_JOB_STORE_TIER` |
| **Server & Security** | `GOOSE_HTTP_ADDR`, `GOOSE_READ_ONLY`, `GOOSE_ALLOW_LOCAL_PATHS`, `GOOSE_INSECURE_NO_AUTH`, `GOOSE_CORS_ALLOW_ORIGIN`, `GOOSE_CLUSTER_TOKEN_FILE`, `GOOSE_HMAC_SECRET`, `GOOSE_HMAC_SECRET_FILE`, `GOOSE_HMAC_ISSUER`, `GOOSE_HMAC_AUDIENCE`, `GOOSE_OIDC_ISSUER`, `GOOSE_OIDC_AUDIENCE`, `GOOSE_OIDC_JWKS_URI`, `GOOSE_TENANT_CLAIM`, `GOOSE_DEFAULT_MAX_SCAN`, `GOOSE_MAX_CELL_INPUT_ROWS`, `GOOSE_MAX_CELL_INPUT_BYTES`, `GOOSE_DRAIN_TIMEOUT_SECS`, `GOOSE_IDLE_EXIT_SECS` |
| **Cluster & Elasticity** | `GOOSE_COORDINATOR_URL`, `GOOSE_WORKER_TRANSPORT`, `GOOSE_ADVERTISE_HOST` (plus Kubernetes `POD_IP`), `GOOSE_MIN_WORKERS`, `GOOSE_MAX_WORKERS`, `GOOSE_IDLE_TTL_SECS`, `GOOSE_SCALE_OUT_THRESHOLD`, `GOOSE_MAX_LOCAL_SCAN`, `GOOSE_SHUFFLE_MODE`, `GOOSE_SHUFFLE_COMPRESSION`, `GOOSE_SHUFFLE_COLUMN_ENCODING`, `GOOSE_SHUFFLE_URI`, `GOOSE_PROVISIONER`, `GOOSE_PROVISIONER_WEBHOOK_TOKEN` |
