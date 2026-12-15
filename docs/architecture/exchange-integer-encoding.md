# Exchange integer column encodings

**Status**: Draft proposal  
**Date**: 2026-12-15  
**Scope**: Exchange wire format (`GooseFrame`), shuffle compression policy, and configuration

## Summary

Exchange wire chunks gain three per-column integer encodings: `ForBitPack`, `DeltaBitPack`, and `PforFastLanes1024`. The encodings are applied to flat integer columns inside `GooseFrame` metadata, before the existing chunk-level LZ4 layer, and only when the existing adaptive `ShuffleWireCompression` decision already enables compression for that chunk. Codec implementations stay in `goose-format` and enter the core through an injected codec trait in `goose-vector`, matching the existing `WireChunkCompression` pattern and preserving the crate dependency boundary.

Decoding reconstructs an ordinary `RowVector`; values and null masks are identical to the `FLAT` representation. Columns that are not eligible, encodings that do not shrink the payload by at least 12.5%, or links where compression is disabled keep the current `FLAT` representation. Frames that do not use the new column tags are byte-for-byte unchanged.

The change extends the useful compression window. On TPC-H SF1 integer columns the three encodings achieve 3.4–31.7× compression with 1.30–1.94 GB/s/core combined encode and decode throughput, while the shuffle-compression study measures 2.42× at 475 MB/s/core for LZ4. The break-even per-core bandwidth (`R_codec × (1 − 1/r)`) moves from 279 MB/s/core for LZ4 to 0.87–1.93 GB/s/core for the integer encodings.

## Context

### Current exchange path

Distributed stages move rows through two transports: a direct worker-to-worker TCP mux (`MuxShuffleChunk`) and an object-store shuffle backed by immutable packed segments. The root stage streams result batches to the coordinator, and inbox drains and spill paths repack batches through the same encoder.

Every exchange payload is produced by `RowVectorChunkEncoder` in `crates/goose-vector/src/serialize.rs`. A wire chunk is:

```text
[batch_count: u32]
  repeat batch_count times:
    [frame_len: u32][GooseFrame bytes]
```

The chunk then optionally passes through whole-chunk LZ4 block compression. Compression sets bit 31 of `batch_count`, appends an `uncompressed_len: u32`, and replaces the payload with codec output. The block codec is injected through `WireChunkCompression` in `crates/goose-vector/src/source.rs`; `goose-io` installs `Lz4WireChunkCompression` and calls the compressed result only when raw bytes are at least 1 KiB and the compressed result plus 8 header bytes is strictly smaller.

`GooseFrame` (`crates/goose-vector/src/frame.rs`, magic `GSF1`) is the binary batch format outside the engine. Its 64-byte header is followed by metadata and a body whose buffers are 64-byte aligned. Today a column has one of four metadata encodings: `COL_ENC_NULL` (0), `COL_ENC_FLAT` (1), `COL_ENC_CONSTANT` (2), and `COL_ENC_DICTIONARY` (3). For `FLAT` columns, the metadata records an optional null bitmap descriptor followed by one value-buffer descriptor. On receive, `GooseFrame::mount_slab_inner` mounts every supported column zero-copy from the received aligned slab. A `GooseFrame` is also the payload format for spill files (`crates/goose-io/src/spill.rs`).

Exchange compression is gated by `ShuffleWireCompression` (`crates/goose-exec/src/config.rs`): `Auto` (default), `Always`, and `Never`. `resolve_wire_compression` in the coordinator RPC layer (`crates/goose-exec/src/distributed/cluster/coordinator/rpc.rs`) resolves the policy per exchange:

- object-store shuffle is always compressed;
- a single target is never compressed;
- under `Auto`, loopback and same-host endpoints are never compressed;
- all other exchanges use per-peer adaptive feedback.

Per-peer feedback (`crates/goose-exec/src/distributed/cluster/exchange_stream/peer_feedback.rs`) seeds compression from a minimum RTT above 1.5 ms, measures steady-state throughput from transfers of at least 256 KiB, and enables LZ4 below 240 MB/s/core while disabling it above 320 MB/s/core. The shuffle writer (`crates/goose-exec/src/distributed/shuffle/writer.rs`) checks `should_compress_bucket` and a memory admission request of roughly three times the encoded chunk size before calling `finish_maybe_compressed`.

### Existing storage integer encodings

`.goose` storage already implements integer page encodings in `crates/goose-format/src/paged/`:

| Page encoding | Candidate in storage `Auto` | Applicable physical values | Body layout after the page null header |
| --- | --- | --- | --- |
| `ForBitPack` | yes | `Int8/16/32/64`, `UInt8/16/32/64`, `Date32`, `TimestampMicros`, narrow decimals | `min_v: i64` (or `u64` for `UInt64`), `bw: u8`, LSB-first packed `value - min_v` deltas |
| `DeltaBitPack` | yes | signed `i64`-backed integers and narrow decimals | `first: i64`, `bw: u8`, LSB-first packed zigzag deltas |
| `PforFastLanes1024` | yes | signed `i64`-backed integers and narrow decimals | `base: i64`, `bw: u8`, `exc_count: u16`, 1,024-lane transposed packed deltas, then optional exception rows and high bits |

`write_int_like_column` selects the page encoding by sampling up to three pages (first, middle, and last, or page zero for short stripes), scoring encoded size with tie-break weights that prefer `PforFastLanes1024` (0.97) and `ForBitPack` (0.98), and writing the winner. `PforFastLanes1024` is a candidate only when a page holds a full 1,024-value transposed block. Pages are fixed at `V2_PAGE_ROWS = 4,096` rows for v2 files.

Storage applies these encodings before page block codecs (`lz4`, `snappy`, `zstd`, `zstd_dict`). The body encoders and decoders are private to `paged` today, and their decoders already perform strict bounds validation (packed length, bit widths, exception counts, exception row ordering) and return `IoError::data_corruption` on malformed input.

### Measured benefit and cost

A TPC-H SF1 integer-column benchmark (4,096-row pages, release build, single thread) measured the storage body encoders directly against raw i64 page bytes compressed with the same `lz4_flex` block codec:

| Codec | Combined rate `R_codec` | TPC-H compression ratio | Break-even `B/c` (median) |
| --- | ---: | ---: | ---: |
| `ForBitPack` | 1.79 GB/s | 3.55–21.2× | 1.42 GB/s/core |
| `DeltaBitPack` | 1.30 GB/s | 3.37–31.7× | 1.22 GB/s/core |
| `PforFastLanes1024` | 1.94 GB/s | 3.55–21.2× | 1.57 GB/s/core |
| LZ4 block | 0.32 GB/s (this host); 475 MB/s in the shuffle study | 1.83–7.2×, median 2.04× (study mean 2.42×) | 0.28 GB/s/core (study) |

`R_codec = 1 / (1 / R_encode + 1 / R_decode)` and a codec pays when `B/c < R_codec × (1 − 1/r)`, where `B/c` is effective network bandwidth per core and `r` is the compression ratio (`docs/blog/2026/shuffle-compression.md`). The integer encodings also have a much higher decode side: `PforFastLanes1024` decodes at 11.5–15.9 GB/s and `ForBitPack` at 4.4–4.7 GB/s.

Compression ratios depend on column shape. Sorted or dense keys compress 31.7× with `DeltaBitPack`; low-cardinality integers such as line numbers and nation keys compress 10.6–21.2× with `ForBitPack` or `PforFastLanes1024`; randomly distributed wide keys still compress 3.5–4.6×.

### Constraints and decision drivers

- **Crate boundary**: core crates, including `goose-vector` and `goose-exec`, must not depend on `goose-format`, `goose-io`, or `goose-parquet` (`docs/architecture/crates.md`, enforced by `cargo x policy`). `goose-format` depends on `goose-vector`, and `goose-io` depends on both.
- **Single codec implementation**: the integer encodings must not be duplicated; storage and exchange should exercise the same encoders, decoders, and validation rules.
- **Fail-closed wire compatibility**: `GooseFrame::mount_slab_inner` rejects unknown column encodings and non-zero header flags. The cluster handshake uses `PROTOCOL_VERSION` and `WORKER_LAYOUT` (`crates/goose-exec/src/distributed/protocol/wire.rs`) to reject mismatched nodes before any stage runs.
- **Zero-copy and bounded memory**: existing `FLAT`/`CONSTANT`/`DICTIONARY` columns mount zero-copy from the received slab. Every allocation must be admitted by the existing memory pools and bounded for untrusted input.
- **Determinism**: shuffle attempts must produce byte-identical chunks for the same input so replay and parity checks remain stable.
- **No regression on fast links**: the shuffle study shows LZ4 compression is CPU-bound on modern clusters. New encoding work must follow the same link-level gate rather than running unconditionally.

## Goals

1. Wire chunks carry eligible flat integer columns encoded with `ForBitPack`, `DeltaBitPack`, or `PforFastLanes1024`, selected independently per column.
2. Encodings are applied only when the existing adaptive wire-compression decision enables compression for the chunk; chunks built for fast links, loopback, or local retention remain unchanged.
3. Decoding an encoded column returns a `Vector` with identical values, null mask, and data type as the `FLAT` frame for every eligible type.
4. Codec logic has one implementation in `goose-format`, enters `goose-vector` through an injected trait, and adds no dependency edge that violates `cargo x policy`.
5. Malformed encoded bodies are rejected with `data_corruption` without panics, out-of-bounds reads, or unbounded allocation.
6. Rollout is staged, kill-switchable, and observable through shuffle metrics.

## Non-Goals

- Adding `Rle`, `DictBitPack`, `ByteStreamSplit`, `AlpFloat`, `Fsst`, or any string or floating-point encoding to exchange.
- Changing `.goose` storage pages, the `PageEncoding` layout, or the storage write path.
- Lazy decoding, predicate pushdown, or operator execution directly on encoded wire bytes. Encoded columns decode to ordinary vectors at frame mount.
- Applying column encodings to client-facing Arrow IPC or HTTP JSON results, Parquet, or CSV.
- Introducing a new adaptive policy model. The proposal reuses `ShuffleWireCompression` and its per-peer feedback; the only new setting is a column-encoding switch and test overrides.
- Encoding spill files or retained local batches in the first release. The decoder accepts the new tags; enabling encoding for those paths is deferred.
- Dictionary sidecars, page indexes, or partial-page skipping for exchange chunks.

## Design

### 1) Data path and ownership

```text
producer side
  RowVector batch
    -> GooseFrame::try_encode_batch_into (goose-vector)
         flat integer column? policy enabled? codec installed?
           yes -> choose encoding, write COL_ENC_FOR / COL_ENC_DELTA / COL_ENC_PFOR body
           no  -> write current COL_ENC_FLAT / CONSTANT / DICTIONARY
    -> RowVectorChunkEncoder::finish_maybe_compressed
         optional chunk-level LZ4 (existing WireChunkCompression)
    -> MuxShuffleChunk | packed object-store segment | StageResultBatch

receiver side
  decode_row_vector_chunk (goose-vector)
    -> optional LZ4 decompress (existing)
    -> GooseFrame::mount_slab_inner
         FLAT / CONSTANT / DICTIONARY columns: zero-copy view into slab (unchanged)
         COL_ENC_FOR / DELTA / PFOR columns: codec decode into owned Vector
    -> RowVector to operators
```

Ownership stays aligned with the crate boundary:

- `goose-vector` owns `GooseFrame`, the new column tag numbers, the `WireColumnCodec` trait, selection call sites, chunk framing, decode dispatch, and memory-budget helpers.
- `goose-format` owns the codec bodies and validation rules. It exposes a small exchange facade over the existing storage integer body functions; the storage page writer is refactored to call the same selection helper so both paths share one source of truth.
- `goose-io` implements `WireColumnCodec` and installs it once during startup beside `ensure_wire_chunk_compression()`.
- `goose-exec` decides when encoding is requested (per bucket or stream), carries the policy in `OutgoingExchange`, and records metrics. It never links `goose-format`.

### 2) Wire format extension

Three new column encoding tags are added to `GooseFrame` metadata. Tags 0–3 keep their current meaning.

| Tag | Name | Eligible frame columns |
| ---: | --- | --- |
| 4 | `ForBitPack` | flat integer-like columns and `UInt64` |
| 5 | `DeltaBitPack` | flat signed `i64`-backed integer-like columns |
| 6 | `PforFastLanes1024` | flat signed `i64`-backed integer-like columns with at least 1,024 rows |

The metadata record for an encoded column is:

```text
[enc_tag: u8]
[has_nulls: u8] ([null_bitmap: BufferDesc] when has_nulls == 1)
[body: BufferDesc]
```

`has_nulls` and the bitmap descriptor reuse the exact `mount_flat` convention so that null metadata is identical for `FLAT` and encoded columns. `body` is one contiguous buffer in the frame body, placed with the existing 64-byte-aligned `BodyBuilder::push_bytes`. The frame header, metadata schema, column order, and `num_rows` are unchanged. `GOOSE_FRAME_VERSION` stays `1` and header `flags` stays `0`.

The body is the same bytes the storage page writer emits after its page null header, with the null bitmap supplied by the codec call rather than serialized again:

- `ForBitPack`: `min_v: i64` (little-endian), `bw: u8`, then `ceil(num_rows × bw / 8)` bytes of LSB-first packed deltas. A NULL slot contributes delta zero. `UInt64` uses the unsigned `min_v`/delta domain from `write_u64_column`.
- `DeltaBitPack`: `first: i64`, `bw: u8`, then LSB-first packed zigzag deltas of consecutive valid values. NULL slots repeat the previous value, matching the storage encoder.
- `PforFastLanes1024`: `base: i64`, `bw: u8`, `exc_count: u16`, the 1,024-lane transposed lane stream (`fastlanes_packed_len(num_rows, bw)` bytes), and, when `exc_count > 0`, `exc_bw: u8`, `exc_rows: 2 × exc_count` little-endian `u16` rows in strictly increasing order, and `ceil(exc_count × exc_bw / 8)` bytes of packed high bits. NULL slots contribute delta zero. As in storage, `bw < 64` whenever exceptions exist and `bw + exc_bw <= 64`.

Decoding reuses the storage body parsers (`for_bitpack_header`, `decode_i64_delta_to_vec`, `PforPage::parse`, `check_packed_bytes`, and the `IntLikeKind` conversion helpers). Malformed bodies (truncated lanes, `bw > 64`, invalid exception rows, decoded-row count mismatch) return `VectorError::data_corruption`. The existing `MAX_FRAME_LOGICAL_BYTES` charge remains in effect: the logical size of the column is charged before its encoding tag is read, and a decoded buffer cannot exceed the frame limit.

Because `ColumnEncoded` bodies do not carry a null-header byte, the frame decoder supplies the frame's null bitmap to the codec and constructs the output `Vector` with that bitmap. No lossy conversion is allowed: `TimestampMicros` skips encoding when the nanosecond conversion used by storage would overflow (same condition as `write_paged_column`), and `Decimal128` skips encoding unless every non-null coefficient fits in `i64` (same predicate as storage).

Chunk framing gets one additive flag and an 8-byte hint when column encoding is enabled (`RowVectorChunkEncoder::with_options`), because a column-encoded body expands into owned vectors on decode and a chunk's compressed payload hides frame metadata before decompression:

```text
COLUMN_ENCODED_CHUNK_FLAG = 0x4000_0000

uncompressed: [batch_count | COLUMN_ENCODED_CHUNK_FLAG: u32 LE]
              [decoded_column_bytes: u64 LE]
              [frame_len: u32 LE][GooseFrame] ...

compressed:   [batch_count | COLUMN_ENCODED_CHUNK_FLAG | COMPRESSED_CHUNK_FLAG: u32 LE]
              [decoded_column_bytes: u64 LE]
              [uncompressed_len: u32 LE][compressed frames]
```

The hint is the sum over encoded columns of `nominal_byte_width × rows + null_bitmap_words × 8 + rows × 16` (decode scratch bound), accumulated from `FrameEncodeStats`. Chunks built without column encoding keep the existing 4-byte header and open at frame offset 0; chunks built with `column_encoding` enabled always carry the flag and hint, even when a batch ends up flat. The mux single-frame fast path intentionally does not match the flagged header, so those chunks use the normal `Bytes` path. `row_vector_chunk_decode_reservation` includes the hint, and frame mounting enforces the same formula per encoded column against the remaining hint, rejecting an understated hint (or an encoded column smuggled into a chunk without the flag) as `data_corruption` before `codec.decode` allocates the owned vector.

### 3) Codec selection

Selection is per column and runs inside `GooseFrame::try_encode_batch_into` only when column encoding is requested for the frame and a wire column codec is installed.

1. Only `Vector::Flat` columns are considered. `Constant`, `Dictionary`, and all-null columns keep their existing frame encodings.
2. A type is eligible when it is an integer-like type accepted by storage's `IntLikeKind::from_data_type` (`Int8/16/32/64`, `UInt8/16/32`, `Date32`, `TimestampMicros`), or `Decimal128` whose non-null values fit `i64`. `UInt64` is eligible for `ForBitPack` only.
3. Columns smaller than a minimum batch size (64 rows) or columns with no eligible encoding are left `FLAT`.
4. For the remaining columns the codec evaluates candidates on at most three sampled ranges of at most 4,096 rows using the same first/middle/last rule as `sample_page_ranges`. `PforFastLanes1024` is a candidate only when the sample holds at least 1,024 rows.
5. Candidate scores are the encoded body sizes with the storage tie-break weights (`PforFastLanes1024` 0.97, `ForBitPack` 0.98; earlier enum order on exact ties). This keeps storage `Auto` and exchange selection identical for the same column data; the storage scoring loop is factored into a shared helper with an explicit candidate set.
6. The winning encoding is applied to the entire column once. The encoded result is accepted only when `encoded_body_len × 8 <= flat_value_bytes × 7`, i.e. at least 12.5% smaller than the current flat value bytes, and when the body fits the frame limits. Otherwise the encoder falls back to `COL_ENC_FLAT`. The final check protects against sampling error on small or heterogeneous batches. Forced modes bypass `choose` and this acceptance threshold (they still require the codec and the chunk-level gate).
7. Selection is deterministic: fixed sample ranges, fixed candidate order, and fixed weights. The same `RowVector` always produces the same frame bytes.

Selection encodes at most three sample ranges per candidate per column per frame; the final encode happens once for the chosen candidate. Types stored narrower than `i64` (and `TimestampMicros`) are normalized once per selection attempt, bounded by `rows × 24` bytes per column; sample scratch and the normalization buffer are included in `GooseFrame::encode_workspace_bound_with_options` so memory admission covers the transient allocation.

### 4) Codec ownership and injection

`goose-vector` gains a `WireColumnEncoding` enum and a `WireColumnCodec` trait beside `WireChunkCompression` in `crates/goose-vector/src/source.rs`:

```text
WireColumnEncoding { ForBitPack, DeltaBitPack, PforFastLanes1024 }
WireColumnCodec
  choose(data_type, flat_values, nulls) -> Option<WireColumnEncoding>
  encode(encoding, data_type, flat_values, nulls, out) -> Result<(), VectorError>
  decode(encoding, data_type, body, num_rows, nulls) -> Result<Vector, VectorError>
```

The trait is installed and resolved through the same `GlobalContext` extension mechanism as `WireChunkCompression` (`install_wire_column_codec`, `wire_column_codec`). `goose-vector` never imports codec crates or `goose-format` types.

`goose-format` adds a public exchange facade (for example `goose_format::exchange`) exposing:

- `choose_encoding` — the shared candidate scorer restricted to the three exchange encodings;
- `encode_column` — writes one of the three bodies into a caller-provided `Vec<u8>`;
- `decode_column` — validates and decodes one body into a `goose_vector::Vector` using the matching `IntLikeKind` (including `UInt64` FOR and `NarrowDecimal`).

The existing private page body functions are moved behind this facade (visibility changes only), and `write_int_like_column` calls the same scorer so storage and exchange scores cannot drift.

`goose-io` implements `FormatWireColumnCodec` and installs it through a single `ensure_wire_codecs()` function called wherever `ensure_wire_chunk_compression()` is called today (`IoStorageProvider::with_credentials`, `with_spill_dir`, `OpenDalShuffleStore::open`, spill runtime construction, and `goose-io` initialization). If the codec is not installed, the encoder simply never selects an encoded column, and the decoder rejects encoded tags with the same explicit error style as a compressed chunk received without `WireChunkCompression`.

### 5) Chunk integration and policy

`RowVectorChunkEncoder` gains an explicit options value, `ChunkEncodeOptions { column_encoding: bool, forced_encoding: Option<WireColumnEncoding>, block_compress: bool }`, and `with_options` records it before batches are pushed. `RowVectorChunkEncoder::default()` and `finish_maybe_compressed(compress)` keep `column_encoding = false`; the per-batch encoding happens during `try_push`, so the option must be present when batches are pushed.

Call sites:

| Call site | `column_encoding` | `block_compress` |
| --- | --- | --- |
| `distributed/shuffle/writer.rs` (`DriverShuffleWriter::flush`) | same predicate as current `compress` (`should_compress_bucket(bucket)` plus admission) | current `compress` |
| `distributed/result_stream.rs` | configured policy (`auto`/forced; `off` disables) | current memory-based `compress` gate |
| `distributed/inbox.rs` (`drain_exchange`) | configured worker policy (default `auto`), as today's `finish_maybe_compressed(true)` | `true` |
| `distributed/retained.rs` | `false` | `false` |
| `serialize.rs` helpers | `encode_row_vector_chunk` false / `try_encode_row_vector_chunk_compressed` true | same as column encoding |
| `goose-io/src/spill.rs` | `false` in phase 1 | existing spill block compression unchanged |

Because the shuffle writer builds a bucket's encoder before flush, the writer passes the policy predicate (`should_compress_bucket`) when constructing the encoder. Memory admission for the chunk stays as today; if admission for block compression fails, the chunk is sent without block compression while already-written column encodings remain valid.

Policy reuse: the existing `ShuffleWireCompression` gate already captures whether a chunk's link is slow enough to justify compression, including object-store `Always`, single-target `Never`, loopback `Never`, and per-peer RTT/throughput feedback. Column encoding rides the same decision; no new link heuristic is introduced.

A new setting `shuffle_column_encoding` controls the feature:

| Value | Behavior |
| --- | --- |
| `auto` | Column encoding is enabled whenever the chunk-level compression gate is enabled and the codec is installed. |
| `off` | Never emit encoded columns; decoders still accept them. Kill switch. |
| `for` / `delta` / `pfor` | Test and benchmark overrides: force the named encoding on every eligible column instead of running selection. They still require the chunk-level compression gate to be enabled and are not intended for production. |

`Auto` is the default setting; operators can set `GOOSE_SHUFFLE_COLUMN_ENCODING=off` (or `--shuffle-column-encoding off`) as an immediate emission kill switch.

The setting follows the existing `ShuffleWireCompression` plumbing: `ExecutionConfig` in `goose-exec`, `ControlPlaneConfig` in `goose-control`, `OutgoingExchange` on the wire, CLI flag `--shuffle-column-encoding`, and environment variable `GOOSE_SHUFFLE_COLUMN_ENCODING`. The `OutgoingExchange` field is serialized beside the existing `wire_compression` byte.

Chunk-level LZ4 remains layered after column encoding and keeps its existing “strictly smaller” check. A mixed chunk can still contain string or dictionary columns that benefit from LZ4. Skipping LZ4 for fully column-encoded chunks is left to measurement after telemetry exists (see Open Questions).

### 6) Decode path and memory accounting

`GooseFrame::mount_slab_inner` dispatches tags 4–6 to `wire_column_codec().decode(...)`. The body slice is validated with `BodyMount::claim_region` before the codec sees it, and decoding consumes the chunk hint budget (section 2) before allocating. Encoded columns return owned `Vector`s (`FlatVector` with owned `AlignedBuffer`s); non-encoded columns stay zero-copy views into the received slab. Mixed frames are supported.

Decode reservation helpers use the chunk hint rather than parsing compressed frame metadata:

- `row_vector_chunk_decode_reservation` in `serialize.rs` keeps `data.len() + decoded × 3 + batch_count × RowVector` and adds the validated `decoded_column_bytes` hint.
- `RowVectorChunkEncoder::try_push_bounded` keeps its `5 × encoded_len` peak heuristic and adds the accumulated `column_decoded_bytes` hint so a consumer's decode budget reflects encoded columns before it mounts a chunk.
- `Rows` with encoded columns are bounded by the per-column budget check (`nominal_byte_width × rows + null bitmap bytes + rows × 16`); an understated hint fails closed with `data_corruption` before the owned allocation.

Existing logical-byte caps remain: `mount_slab_inner` charges `nominal_byte_width × num_rows` per column against `MAX_FRAME_LOGICAL_BYTES` before reading the encoding tag, and `MAX_FRAME_ROWS` bounds row counts. Decode scratch (for example `tmp_u64`/`tmp_i64` in `PageDecodeScratch`) is bounded by the frame row count and stays on the receiver's existing scratch path; decoded output buffers are owned by the returned `Vector` and are accounted in the reservation rather than the thread-local scratch. `decode_row_vector_chunk_with_stats` returns the accumulated column-decode CPU alongside the mounted batches for the shuffle metrics.

`GooseFrame::mount_slab_trusted` (spill reload) uses the same dispatch, so existing spill files stay readable and future spill encoding would not need a separate decoder.

### 7) Failure handling and fallback

- Codec not installed: the encoder selects `FLAT` only; a frame carrying tags 4–6 is a decode error because a mixed build is not a supported state.
- Selection or encoding failure, unsupported type, overflow in narrow conversions, or a sub-threshold saving: write `COL_ENC_FLAT` and continue. Shuffle correctness never depends on the optimization.
- Decode failure on a received frame: `VectorError::data_corruption`, handled by the existing stage retry/restart path. No partial `RowVector` is returned.
- Memory admission failure for the chunk: preserve the existing behavior for block compression; column encoding has already produced a valid, smaller frame with bounded scratch.

### 8) Observability

Extend `ShuffleMetric` in `crates/goose-exec/src/metrics/shuffle.rs` with column-encoding counters, serialized through the existing `ShuffleCounters` wire encoding:

- `ColumnEncodedColumns` — number of columns emitted with tags 4–6;
- `ColumnRawBytes` — flat value bytes of those columns before encoding;
- `ColumnEncodedBytes` — encoded body bytes after encoding;
- `ColumnEncodeCpuNs` and `ColumnDecodeCpuNs` — thread CPU time attributed to codec selection/encoding and decode, measured around those calls when the CPU clock is available.

Existing `RawBytes`, `EncodedBytes`, `CompressCpuNs`, and `DecodeCpuNs` continue to describe the whole chunk. The new counters make the actual ratio and CPU trade-off visible per shuffle edge and are used to validate the rollout and the threshold. The console shuffle heatmap treats the two new CPU counters as time-series keys like the existing `*_cpu_ns` fields.

### 9) Compatibility and invariants

- `GSF1` version, `flags`, and reserved fields stay unchanged. New column tags are additive; old readers reject them with `Unknown column encoding` as they already do for unknown tags. The chunk header `COLUMN_ENCODED_CHUNK_FLAG` bit is also additive; old chunk readers reject the flagged header.
- `WORKER_LAYOUT` moves from `X3MD` to `X3ME` and the new `OutgoingExchange.shuffle_column_encoding` policy field is serialized beside `wire_compression`. `Ping`, `Pong`, and `OpenJob` layout checks then reject mixed-version coordinator/worker pairs at handshake with `Incompatible worker layout`, matching how earlier layout changes were handled. All participants must come from the same build, as today.
- Decoded columns preserve data type, values, null mask, column order, and schema exactly; row-wise differential parity must pass for all modes.
- Deterministic selection guarantees byte-identical chunks for identical inputs across attempts and retries.
- Storage invariants are untouched: `.goose` compatibility corpus and page encoding tests must remain byte-identical.
- Existing frame bounds remain valid: `encoded_size_bound` remains an upper bound for `FLAT` frames; `encode_workspace_bound` is extended to include selection scratch; `row_vector_chunk_decode_reservation` is an upper bound on decoded memory.
- Kill switch rollback: `shuffle_column_encoding = off` stops emission immediately. A binary rollback requires all cluster nodes to roll back together because `WORKER_LAYOUT` changes; per-node mixed versions are rejected by design.

## Rollout Plan

- **Phase A — format and codec foundation.** Add the `goose-format` exchange facade and shared selection helper; add `WireColumnEncoding`/`WireColumnCodec` and `FormatWireColumnCodec`; add frame tags, body encode/decode, validation, and unit/fuzz tests. Encoder remains disabled outside tests; no wire message changes.
- **Phase B — exchange integration.** Add `ChunkEncodeOptions`, selection threshold, and the new call-site options; add `shuffle_column_encoding` config, `OutgoingExchange` field, `WORKER_LAYOUT` bump, and shuffle metrics. Ship with `auto` as the default and `off` as the kill switch.
- **Phase C — validation and tuning.** Run multi-node parity, object-store and direct-TCP benchmarks, and the TPC-H integer-column benchmark gates; adjust the threshold or rollout default if telemetry shows a regression. Operators can set `--shuffle-column-encoding off` / `GOOSE_SHUFFLE_COLUMN_ENCODING=off` immediately.
- **Follow-ups (separate changes).** Consider enabling the same encodings for spill batches; evaluate skipping LZ4 on fully column-encoded chunks; consider `Rle` for long-run columns after its own benchmark gate.

## Validation Strategy

- **Unit round-trips** in `goose-vector/src/frame.rs` and `serialize.rs` for each tag and every eligible type: no nulls, mixed nulls, all-null, boundary values (integer min/max, `UInt64::MAX`, `Date32`, `TimestampMicros` limits, coefficients at the `i64` boundary for decimals), 1-row and multi-page batches, and `PforFastLanes1024` with and without exceptions. Compare decoded values, types, null masks, and `RowVector` structure.
- **Adversarial decode tests and fuzzing**: truncated bodies, `bw > 64`, mismatched packed lengths, non-increasing exception rows, exceptions outside `num_rows`, overlapping or out-of-range `BufferDesc`, trailing metadata, and tampered null bitmaps. Assert `data_corruption`, bounded preflight reservation, and no panic or excessive allocation; extend the wire fuzz corpus in `goose-test-utils`.
- **Chunk-level tests**: forced `for`/`delta`/`pfor` round-trips through `RowVectorChunkEncoder` and `decode_row_vector_chunk`; compressed-plus-encoded chunks; reservation bounds (`row_vector_chunk_decode_reservation`, `try_push_bounded`) against actual decoded allocation; mixed frames with constant, dictionary, string, and encoded integer columns.
- **Determinism and parity**: the same input produces identical frame bytes on repeated encodes; forced all-encodings runs pass the existing row-wise differential oracle and multi-mode `.slt` suites; `crates/goose-dataframe/tests/it/distributed_exchange.rs` and `goose-control/tests/it/aqe_e2e.rs` run with forced encodings enabled; a `WORKER_LAYOUT` mismatch test asserts handshake rejection.
- **Storage regression**: existing `goose-format` page encoding tests, compatibility fixture corpus (`crates/goose-format/tests/fixtures/goose_compat/`), and storage benchmark checks must be byte-identical after the shared scorer refactor.
- **Policy and benchmark gates**: `cargo x policy`, `cargo x lint`, `cargo x check`, and `cargo x test`; a TPC-H SF1 integer-column benchmark must reproduce the ratio and throughput baseline recorded in this proposal; multi-node tests must verify that `Auto` emits zero column-encoded frames on fast-link/loopback paths and that slow-link/object-store paths reduce wire bytes; `cargo x bench --quick` guards query latency regressions.
- **Documentation checks**: `node docs/scripts/check-diagrams.mjs`, `typos`, and `npm --prefix docs run build`.

## Risks and Mitigations

| Risk | Mitigation |
| --- | --- |
| Receiver CPU or memory regression from decoding owned buffers | Gate by the same slow-link policy as LZ4; threshold requires at least 12.5% saving; decoded buffers admitted through updated reservation; decode rates are 1.6–14.5 GB/s versus 1.9 GB/s for LZ4. |
| Double CPU cost of column encoding plus LZ4 | Reuse per-peer adaptive gate; keep LZ4 size check; separate `EncodeCpuNs`/`CompressCpuNs` and column counters to verify; skip-LZ4 follow-up pending telemetry. |
| Mixed-version nodes fail mid-shuffle | Bump `WORKER_LAYOUT` when emission lands; layout checks reject at `Ping`/`OpenJob`; default-off until validation passes; `off` kill switch. |
| Decoder becomes an attack surface | Reuse storage validation; add adversarial tests and fuzz targets; enforce frame logical byte and row limits; fail with `data_corruption` before allocation. |
| Sampling picks a poor encoding or small savings | Shared scoring semantics with storage; final full-column 12.5% check falls back to `FLAT`; deterministic tie-break. |
| Memory accounting undercounts decoded columns or scratch | Update `encode_workspace_bound`, `row_vector_chunk_decode_reservation`, and `try_push_bounded`; add tests comparing reservations against actual peak usage. |
| Shared-codec refactor changes storage behavior | Refactor visibility/scorer only; keep storage candidate set, weights, and outputs identical; compatibility fixtures and storage tests are mandatory gates. |
| Core crate layering violation | Codec behind `WireColumnCodec` trait in `goose-vector`; implementation in `goose-io`/`goose-format`; `cargo x policy` enforced. |

## Alternatives Considered

- **Apply integer encodings unconditionally on every chunk.** Rejected: the shuffle study shows LZ4 is already a net loss on fast links; unconditional encoding would pay codec CPU where the NIC is faster than the codec. Reuse `ShuffleWireCompression` instead.
- **Add a separate column-encoding policy and peer feedback loop.** Rejected for the first version: the existing link gate produces the right decision boundary and is already tested. Only an `off` switch and test force modes are added.
- **Introduce a new chunk-level columnar container.** Rejected: it would duplicate schema/null metadata, break the zero-copy mount path for all existing columns, and add a second self-describing format. Extending `GooseFrame` column metadata is additive.
- **Move the integer codecs into `goose-vector`.** Rejected for this change: the codecs are tuned and tested next to storage, and moving them risks storage regressions. Trait injection matches the existing `WireChunkCompression` design and keeps one implementation.
- **Extend `WireChunkCompression` with column methods.** Rejected: block codec and column codec have different contracts, units, and failure modes. A separate `WireColumnCodec` trait keeps ownership clear.
- **Enable the same encodings in spill and retained local batches immediately.** Deferred: exchange is the network-bound target; spill uses local disk and has its own compression path. The decoder is shared, so enabling spill later is additive.
- **Include `Rle` or `DictBitPack` in the first version.** Deferred: `Rle` has a narrow break-even range (only long runs), and `DictBitPack` needs dictionary sidecars and sampling machinery not present in `GooseFrame`. The three chosen encodings cover the measured TPC-H integer columns.

## Open Questions

1. Should block LZ4 be skipped once every column in a chunk is column-encoded? Current design keeps the LZ4 size check, which is safe but may spend CPU scanning packed bytes. Decide after Phase C telemetry on `ColumnEncodedBytes` versus chunk `EncodedBytes`.
2. Should spill batches opt into the same integer encodings after Phase C? The format and decoder already support it; the decision needs a local-disk vs CPU benchmark.

## Code entry points

- `crates/goose-vector/src/frame.rs` — `GooseFrame` encode, mount, and column metadata.
- `crates/goose-vector/src/serialize.rs` — `RowVectorChunkEncoder`, chunk header, decode reservation.
- `crates/goose-vector/src/source.rs` — `WireChunkCompression`, new `WireColumnEncoding` / `WireColumnCodec` trait and installation.
- `crates/goose-format/src/paged/{encode.rs,decode.rs,pfor.rs,fastlanes.rs,bitpack.rs}` — integer body codecs and validation; new exchange facade module.
- `crates/goose-io/src/storage_provider.rs`, `shuffle_store.rs`, `spill.rs`, `lib.rs` — `FormatWireColumnCodec` implementation and `ensure_wire_codecs()` installation.
- `crates/goose-exec/src/distributed/shuffle/writer.rs`, `result_stream.rs`, `inbox.rs`, `retained.rs` — chunk call sites and encoding options.
- `crates/goose-exec/src/distributed/cluster/coordinator/rpc.rs`, `exchange_stream/peer_feedback.rs`, `config.rs` — `ShuffleWireCompression` resolution and new `shuffle_column_encoding` setting.
- `crates/goose-exec/src/distributed/protocol/wire.rs` — `OutgoingExchange` policy serialization and `WORKER_LAYOUT`.
- `crates/goose-exec/src/metrics/shuffle.rs` — shuffle counters.
- `crates/goose-control/src/lib.rs`, `crates/goose-cli/src/{cli.rs,serve.rs,config.rs}` — control-plane and CLI/env configuration.
