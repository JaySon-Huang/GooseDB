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

import type { DefaultTheme } from 'vitepress'

export const navEn: DefaultTheme.NavItem[] = [
  { text: 'Guide', link: '/guide/', activeMatch: '^/guide/' },
  {
    text: 'Reference',
    activeMatch: '^/reference/',
    items: [
      { text: 'Overview', link: '/reference/' },
      { text: 'v1.0 Stability & Contracts', link: '/reference/stability' },
      { text: 'SQL & Types', link: '/reference/sql/data-types' },
      { text: 'Functions Index', link: '/reference/sql/functions' },
      { text: 'CLI & Config', link: '/reference/cli' },
      { text: 'Workspace DSL (Goosefile)', link: '/reference/workspace-dsl' },
      { text: 'Python & C11 APIs', link: '/reference/clients/python' },
      { text: 'HTTP API & Console', link: '/reference/api/protocols-and-console' },
      { text: 'File Formats', link: '/reference/formats/open-formats' },
      { text: 'Glossary', link: '/reference/glossary' },
    ],
  },
  { text: 'Architecture', link: '/architecture/', activeMatch: '^/architecture/' },
  { text: 'Benchmarks', link: '/benchmarks/', activeMatch: '^/benchmarks/' },
  { text: 'Blog', link: '/blog/', activeMatch: '^/blog/' },
  {
    text: 'v0.1-dev',
    items: [
      { text: 'Installation & Source Build', link: '/guide/installation' },
      { text: 'Contributing', link: '/contributing/' },
      { text: 'Changelog (GitHub)', link: 'https://github.com/GeeseLabs/GooseDB/blob/main/CHANGELOG.md' },
    ],
  },
]

export const sidebarEn: DefaultTheme.Sidebar = {
  '/guide/': [
    {
      text: 'Get started',
      items: [
        { text: 'What is GooseDB?', link: '/guide/' },
        { text: 'Quickstart', link: '/guide/quickstart' },
        { text: 'From local to cluster', link: '/guide/local-to-cluster' },
        { text: 'Installation & platforms', link: '/guide/installation' },
      ],
    },
    {
      text: 'Query & storage',
      items: [
        { text: 'Parquet, Iceberg & cloud storage', link: '/guide/data-sources' },
        { text: 'CLI & interactive REPL', link: '/guide/cli-and-repl' },
        { text: 'Memory budgets, cache & spill', link: '/guide/caching-and-spill' },
        { text: 'Profiling & observability', link: '/guide/profiling' },
        { text: 'Sample datasets', link: '/guide/sample-datasets' },
      ],
    },
    {
      text: 'Embed & clients',
      items: [
        { text: 'Python (pygoose)', link: '/guide/embed/python' },
        { text: 'Rust & C11 ABI', link: '/guide/embed/c-abi-and-rust' },
        { text: 'TypeScript & Go clients', link: '/guide/embed/sdks' },
      ],
    },
    {
      text: 'Cluster operations',
      items: [
        { text: 'Coordinator & workers', link: '/guide/cluster/coordinator-and-workers' },
        { text: 'Connect a compute provider', link: '/guide/cluster/provisioning' },
        { text: 'Security & deployment', link: '/guide/cluster/security-and-deployment' },
        { text: 'Operations runbook', link: '/guide/cluster/operations-runbook' },
      ],
    },
  ],
  '/reference/': [
    {
      text: 'Reference',
      items: [
        { text: 'Overview', link: '/reference/' },
        { text: 'v1.0 Stability & contracts', link: '/reference/stability' },
      ],
    },
    {
      text: 'SQL',
      items: [
        { text: 'Data types & expressions', link: '/reference/sql/data-types' },
        { text: 'SQL type rules', link: '/reference/sql/type-rules' },
        { text: 'Query syntax', link: '/reference/sql/queries' },
        { text: 'Functions reference', link: '/reference/sql/functions' },
        { text: 'DML, DDL & maintenance', link: '/reference/sql/dml-and-ddl' },
      ],
    },
    {
      text: 'CLI & configuration',
      items: [
        { text: 'CLI subcommands, flags & TOML', link: '/reference/cli' },
        { text: 'Workspace DSL (Goosefile)', link: '/reference/workspace-dsl' },
      ],
    },
    {
      text: 'Client & service APIs',
      items: [
        { text: 'Python API (pygoose)', link: '/reference/clients/python' },
        { text: 'C11 ABI (goose.h)', link: '/reference/clients/c-abi' },
        { text: 'HTTP Jobs API, metrics & Console', link: '/reference/api/protocols-and-console' },
      ],
    },
    {
      text: 'Storage & terminology',
      items: [
        { text: 'Open formats (Parquet, Iceberg, CSV, JSON)', link: '/reference/formats/open-formats' },
        { text: 'Native .goose format', link: '/reference/formats/goose-format' },
        { text: 'Glossary', link: '/reference/glossary' },
      ],
    },
  ],
  '/architecture/': [
    {
      text: 'Overview',
      items: [
        { text: 'Architecture overview', link: '/architecture/' },
        { text: 'Crate boundaries', link: '/architecture/crates' },
      ],
    },
    {
      text: 'Query path',
      items: [
        { text: 'SQL front end', link: '/architecture/sql' },
        { text: 'Types, vectors and functions', link: '/architecture/types' },
        { text: 'Optimizer', link: '/architecture/optimizer' },
        { text: 'Physical planning', link: '/architecture/physical-plan' },
        { text: 'Execution engine', link: '/architecture/execution' },
        { text: 'Memory and spilling', link: '/architecture/memory' },
      ],
    },
    {
      text: 'Distributed',
      items: [
        { text: 'Distributed execution', link: '/architecture/distributed' },
        { text: 'Exchange integer encodings (design)', link: '/architecture/exchange-integer-encoding' },
        { text: 'Coordinator service and CLI', link: '/architecture/coordinator' },
        { text: 'Flock control plane', link: '/architecture/compute-control-plane' },
      ],
    },
    {
      text: 'Storage & cross-cutting',
      items: [
        { text: 'Storage and formats', link: '/architecture/storage' },
        { text: '.goose v1 wire specification', link: '/architecture/goose-format-spec' },
        { text: 'Embedding API', link: '/architecture/embedding' },
        { text: 'Security', link: '/architecture/security' },
        { text: 'Observability', link: '/architecture/observability' },
        { text: 'Testing', link: '/architecture/testing' },
      ],
    },
  ],
  '/benchmarks/': [
    {
      text: 'Benchmarks',
      items: [
        { text: 'SF100 results (121 queries)', link: '/benchmarks/' },
        { text: 'Execution flow (Q9 & Q1)', link: '/benchmarks/flow' },
        { text: 'Reproduce', link: '/benchmarks/reproduce' },
      ],
    },
  ],
  '/contributing/': [
    {
      text: 'Contributing',
      items: [
        { text: 'Contributing guide', link: '/contributing/' },
        { text: 'Documentation style guide', link: '/contributing/doc-style' },
      ],
    },
  ],
}
