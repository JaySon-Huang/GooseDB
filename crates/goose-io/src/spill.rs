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

//! Local-disk operator spill runtime (`DiskSpillRuntime`) backed by 64-byte-aligned
//! [`GooseFrame`] encoding, `lz4_flex` block compression, CRC32 integrity verification,
//! positional [`PreadFile`] reads, and RAII directory cleanup on `Drop`.

use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_vector::GooseFrame;
use goose_vector::MutableAlignedSlab;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::WireChunkSpan;
use parking_lot::Mutex;

use crate::error::IoError;
use crate::memory::IoMemoryCharge;
use crate::pread::PreadFile;

/// Maximum uncompressed bytes per LZ4 compression block (`4 MiB`).
const SPILL_LZ4_CHUNK_BYTES: usize = 4 * 1024 * 1024;
const SPILL_BUF_WRITER_BYTES: usize = 256 * 1024;
/// Sequential buffer per coalesced exchange spill shard (bounded to <=16 MiB across 256 shards).
const EXCHANGE_SPILL_BUF_WRITER_BYTES: usize = 64 * 1024;
/// Fallback LRU cache size of open positional readers per query spill directory when the host
/// open-file descriptor limit is unavailable.
const MAX_READ_CACHE_FDS: usize = 16;

fn read_cache_fd_limit() -> usize {
    goose_ir::GlobalContext::current()
        .open_file_limit()
        .map_or(MAX_READ_CACHE_FDS, |limit| (limit / 64).clamp(16, 128))
}
const COALESCE_MAX_GAP_BYTES: u64 = 64 * 1024;
const COALESCE_MAX_SPAN_BYTES: u64 = 8 * 1024 * 1024;

const SPILL_DIR_PREFIX: &str = ".goose-spill-";

struct SpillQueryDir {
    dir: PathBuf,
    read_cache: Mutex<Vec<(PathBuf, PreadFile)>>,
    owner: Mutex<Option<SpillOwner>>,
    bytes_spilled: AtomicU64,
    live_bytes: AtomicU64,
    files_created: AtomicU64,
    next_file_seq: AtomicU64,
}

// Unix locks the directory inode itself, so cleanup needs no sidecar file.
struct SpillOwner {
    #[cfg(unix)]
    _lease: File,
}

impl SpillQueryDir {
    fn ensure_created(&self) -> exn::Result<(), IoError> {
        let mut owner = self.owner.lock();
        if owner.is_some() {
            return Ok(());
        }
        let root = self.dir.parent().expect("spill directory parent");
        let create = || -> std::io::Result<SpillOwner> {
            std::fs::create_dir_all(root)?;
            #[cfg(unix)]
            let _root_lease = lock_spill_directory(root)?;
            // Never reuse a directory belonging to another query or process.
            std::fs::create_dir(&self.dir)?;
            #[cfg(unix)]
            let lease = lock_spill_directory(&self.dir)?;
            Ok(SpillOwner {
                #[cfg(unix)]
                _lease: lease,
            })
        };
        *owner = Some(create().map_err(|e| crate::local_access_error(&self.dir, e))?);
        Ok(())
    }
}

#[cfg(unix)]
fn lock_spill_directory(path: &Path) -> std::io::Result<File> {
    let file = File::open(path)?;
    file.lock()?;
    Ok(file)
}

impl Drop for SpillQueryDir {
    fn drop(&mut self) {
        if self.owner.get_mut().is_some() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ChunkIndex {
    file_offset: u64,
    compressed_len: u32,
    uncompressed_len: u32,
    crc32: u32,
}

#[derive(Debug, Clone)]
enum BatchIndex {
    Wire(ChunkIndex),
    Rows {
        rows: usize,
        total_uncompressed_len: usize,
        chunks: Vec<ChunkIndex>,
    },
}

impl BatchIndex {
    fn compressed_scratch_bytes(chunks: &[ChunkIndex]) -> usize {
        chunks
            .iter()
            .map(|c| c.compressed_len as usize)
            .max()
            .unwrap_or(0)
    }
}

/// Concrete local-disk [`SpillRuntime`] rooted at `<spill_root>/.goose-spill-<run-id>/`.
///
/// The query subdirectory is created lazily on the first spilled file and recursively deleted
/// when the last reference to the runtime and its spill files drops (covering normal completion,
/// cancellation, error returns, and panic unwinds).
#[derive(Clone)]
pub struct DiskSpillRuntime {
    inner: Arc<SpillQueryDir>,
}

impl DiskSpillRuntime {
    /// Creates a new isolated per-query spill runtime under `spill_root` (typically
    /// `<scratch_dir>/spill`). Does not touch disk until `create_spill_file` is called.
    pub fn new(spill_root: impl Into<PathBuf>) -> Self {
        crate::storage_provider::ensure_wire_codecs();
        let dir = spill_root
            .into()
            .join(format!("{SPILL_DIR_PREFIX}{}", crate::new_run_id()));
        Self {
            inner: Arc::new(SpillQueryDir {
                dir,
                read_cache: Mutex::default(),
                owner: Mutex::default(),
                bytes_spilled: AtomicU64::new(0),
                live_bytes: AtomicU64::new(0),
                files_created: AtomicU64::new(0),
                next_file_seq: AtomicU64::new(1),
            }),
        }
    }

    /// Reclaims scratch directories left by interrupted processes. Other processes can
    /// keep using the same root. Unrecognized entries and live leases stay untouched.
    pub fn reclaim_orphans(root: &Path) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            let _root_lease = match lock_spill_directory(root) {
                Ok(lease) => lease,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            };
            for entry in std::fs::read_dir(root)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(id) = name.to_str().and_then(|s| s.strip_prefix(SPILL_DIR_PREFIX)) else {
                    continue;
                };
                let mut parts = id.split('-');
                let valid_id = parts
                    .next()
                    .is_some_and(|s| u32::from_str_radix(s, 16).is_ok())
                    && parts
                        .next()
                        .is_some_and(|s| u64::from_str_radix(s, 16).is_ok())
                    && parts.next().is_some_and(|s| s.parse::<u64>().is_ok())
                    && parts.next().is_none();
                if !valid_id {
                    continue;
                }
                match entry.file_type() {
                    Ok(ty) if ty.is_dir() => (),
                    Ok(_) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                }
                let path = entry.path();
                let lease = match File::open(&path) {
                    Ok(file) => file,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                match lease.try_lock() {
                    Ok(()) => match std::fs::remove_dir_all(path) {
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                        result => result?,
                    },
                    Err(std::fs::TryLockError::WouldBlock) => (),
                    Err(std::fs::TryLockError::Error(e)) => return Err(e),
                }
            }
        }
        #[cfg(not(unix))]
        let _ = root;
        Ok(())
    }

    /// Returns the isolated per-query directory path that will hold spill files for this query.
    pub fn query_dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Creates a typed concrete [`DiskSpillFileWriter`] (useful in unit/integration tests that
    /// inspect the on-disk file path).
    pub fn create_disk_spill_file(&self, tag: &str) -> exn::Result<DiskSpillFileWriter, IoError> {
        self.inner.ensure_created()?;
        let file_seq = self.inner.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let safe_tag: String = tag
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let path = self.inner.dir.join(format!("{safe_tag}_{file_seq}.gsf"));
        let file = File::create(&path).map_err(|e| {
            let category = if tag == "exchange" {
                "sender_retained_frame"
            } else if tag.starts_with("inbox_") {
                "receiver_batch"
            } else {
                "operator_spill"
            };
            crate::execution_log::resource_error(category, "create", &e);
            exn::Exn::new(IoError::internal(format!(
                "Failed to create spill file {}: {e} [resource={category}]",
                path.display()
            )))
        })?;
        let mut budget = goose_vector::ContainerMemory::current();
        // Each open radix partition has a writer. In containers keep just a small
        // sequential buffer per partition and return larger frame buffers after use.
        let buffer_capacity = if budget.is_some() {
            64 << 10
        } else if tag == "exchange" {
            EXCHANGE_SPILL_BUF_WRITER_BYTES
        } else {
            SPILL_BUF_WRITER_BYTES
        };
        let mut buffers = IoMemoryCharge::spill_workspace(budget.clone());
        buffers.grow_to(buffer_capacity, "Spill writer buffers")?;
        if budget.is_some()
            && !crate::memory::memory_backed(&file)
                .map_err(|error| crate::local_access_error(&path, error))?
        {
            budget = None;
        }
        let file = crate::local_io::AdmittedFile::new(file)
            .map_err(|e| crate::local_access_error(&path, e))?;
        self.inner.files_created.fetch_add(1, Ordering::Relaxed);
        Ok(DiskSpillFileWriter {
            file: SpillFile {
                query_dir: Arc::clone(&self.inner),
                path,
                pages: IoMemoryCharge::new(budget),
                live_bytes: 0,
            },
            writer: BufWriter::with_capacity(buffer_capacity, file),
            buffers,
            file_pos: 0,
            index: Vec::new(),
            index_chunks_bytes: 0,
            frame_scratch: Vec::new(),
            uncompressed_bytes: 0,
            compressed_bytes: 0,
        })
    }
}

impl SpillRuntime for DiskSpillRuntime {
    fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        Ok(Box::new(self.create_disk_spill_file(tag)?))
    }

    fn bytes_spilled(&self) -> u64 {
        self.inner.bytes_spilled.load(Ordering::Relaxed)
    }

    fn files_created(&self) -> u64 {
        self.inner.files_created.load(Ordering::Relaxed)
    }

    fn live_bytes(&self) -> u64 {
        self.inner.live_bytes.load(Ordering::Relaxed)
    }
}

// Keep the compressed pages charged for exactly the lifetime of the file. A
// consumed merge run or partition can free its space while other runs are live.
struct SpillFile {
    query_dir: Arc<SpillQueryDir>,
    path: PathBuf,
    pages: IoMemoryCharge,
    live_bytes: u64,
}

impl SpillFile {
    // Concurrent partition readers share a small bounded LRU cache of open descriptors.
    // A concurrent read holds its own Arc even if another reader evicts its cache entry.
    fn reader(&self) -> exn::Result<PreadFile, IoError> {
        let cache = &self.query_dir.read_cache;
        {
            let mut entries = cache.lock();
            if let Some(pos) = entries.iter().position(|(path, _)| path == &self.path) {
                let entry = entries.remove(pos);
                let reader = entry.1.clone();
                entries.push(entry);
                return Ok(reader);
            }
        }
        let reader = PreadFile::open(&self.path)?;
        let evicted = {
            let mut entries = cache.lock();
            if let Some(pos) = entries.iter().position(|(path, _)| path == &self.path) {
                let entry = entries.remove(pos);
                let existing = entry.1.clone();
                entries.push(entry);
                return Ok(existing);
            }
            let limit = read_cache_fd_limit();
            let excess = entries.len().saturating_add(1).saturating_sub(limit);
            let evicted: Vec<_> = if excess > 0 {
                entries.drain(..excess).collect()
            } else {
                Vec::new()
            };
            entries.push((self.path.clone(), reader.clone()));
            evicted
        };
        drop(evicted);
        Ok(reader)
    }
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        let removed = {
            let mut entries = self.query_dir.read_cache.lock();
            entries
                .iter()
                .position(|(path, _)| path == &self.path)
                .map(|pos| entries.remove(pos))
        };
        drop(removed);
        if self.live_bytes != 0 {
            let n = self.live_bytes;
            let _ =
                self.query_dir
                    .live_bytes
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                        Some(v.saturating_sub(n))
                    });
        }
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Sequential buffered writer compressing 64-byte-aligned [`GooseFrame`] batches with `lz4_flex`.
pub struct DiskSpillFileWriter {
    index_chunks_bytes: usize,
    writer: BufWriter<crate::local_io::AdmittedFile>,
    buffers: IoMemoryCharge,
    file: SpillFile,
    file_pos: u64,
    index: Vec<BatchIndex>,
    frame_scratch: Vec<u8>,
    uncompressed_bytes: u64,
    compressed_bytes: u64,
}

impl DiskSpillFileWriter {
    pub fn file_path(&self) -> &Path {
        &self.file.path
    }

    pub fn uncompressed_bytes(&self) -> u64 {
        self.uncompressed_bytes
    }

    pub fn compressed_bytes(&self) -> u64 {
        self.compressed_bytes
    }

    pub fn finish_disk(mut self) -> exn::Result<DiskSpillFileReader, IoError> {
        {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            self.writer
                .flush()
                .map_err(|e| exn::Exn::new(crate::local_access_error(&self.file.path, e)))?;
        }
        drop(self.writer);
        // Queued runs retain the file and index. Reads share the runtime’s bounded descriptor
        // cache.
        Ok(DiskSpillFileReader {
            file: self.file,
            index: self.index,
        })
    }
}

impl DiskSpillFileWriter {
    fn append_block(&mut self, bytes: &[u8], decoded: u32) -> exn::Result<ChunkIndex, IoError> {
        let offset = self.file_pos;
        let len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill block exceeds u32::MAX"))?;
        let end = offset.saturating_add(u64::from(len));
        let pages = end
            .checked_next_multiple_of(4096)
            .and_then(|b| usize::try_from(b).ok())
            .unwrap_or(usize::MAX);
        self.file.pages.grow_to(pages, "Memory-backed spill")?;
        {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            self.writer
                .write_all(bytes)
                .map_err(|e| crate::local_access_error(&self.file.path, e))?;
        }
        self.file_pos = end;
        let added = u64::from(len);
        self.file.live_bytes = self.file.live_bytes.saturating_add(added);
        self.file
            .query_dir
            .live_bytes
            .fetch_add(added, Ordering::Relaxed);
        Ok(ChunkIndex {
            file_offset: offset,
            compressed_len: len,
            uncompressed_len: decoded,
            crc32: crc32fast::hash(bytes),
        })
    }

    fn append(&mut self, batch: &RowVector, streaming: bool) -> exn::Result<u64, IoError> {
        let mut workspace = self.buffers.temporary_workspace();
        if workspace.is_metered() {
            let bound = GooseFrame::encode_workspace_bound(batch);
            if let Err(error) = workspace.grow_to(bound, "Spill frame encoding") {
                if !streaming || batch.active_rows() <= 1 {
                    return Err(error);
                }
                // Only subdivide before any part of this frame is appended.
                // Readers stream the resulting frames in their original row order.
                let middle = batch.num_rows / 2;
                let mut written = 0;
                for (offset, len) in [(0, middle), (middle, batch.num_rows - middle)] {
                    let part = batch.slice(offset, len);
                    if part.active_rows() != 0 {
                        written += self.append(&part, true)?;
                    }
                }
                return Ok(written);
            }
        }
        let mut frame = std::mem::take(&mut self.frame_scratch);
        frame.clear();
        GooseFrame::try_encode_batch_into(batch, &mut frame).map_err(IoError::from_vector)?;
        let total_uncompressed = frame.len();
        let chunk_bytes = total_uncompressed.min(SPILL_LZ4_CHUNK_BYTES);
        // The LZ4 block encoder uses a 4K-entry lookup table and allocates a
        // worst-case output buffer before shrinking it to the compressed length.
        let compression_bytes = frame
            .capacity()
            .saturating_add(lz4_flex::block::get_maximum_output_size(chunk_bytes))
            .saturating_add(4096 * std::mem::size_of::<u32>());
        workspace.shrink_to(compression_bytes);
        workspace.grow_to(compression_bytes, "Spill compression")?;
        let mut chunks = Vec::with_capacity(total_uncompressed.div_ceil(SPILL_LZ4_CHUNK_BYTES));
        let mut batch_compressed_bytes = 0u64;

        for slice in frame.chunks(SPILL_LZ4_CHUNK_BYTES) {
            let compressed = lz4_flex::block::compress(slice);
            let block = self.append_block(&compressed, slice.len() as u32)?;
            batch_compressed_bytes += u64::from(block.compressed_len);
            chunks.push(block);
        }

        if !workspace.is_metered() {
            self.frame_scratch = frame;
        }
        self.uncompressed_bytes = self
            .uncompressed_bytes
            .saturating_add(total_uncompressed as u64);
        self.compressed_bytes = self.compressed_bytes.saturating_add(batch_compressed_bytes);
        goose_vector::ScanByteBudget::current().observe_spill(batch_compressed_bytes);
        self.file
            .query_dir
            .bytes_spilled
            .fetch_add(batch_compressed_bytes, Ordering::Relaxed);
        self.index_chunks_bytes = self
            .index_chunks_bytes
            .saturating_add(chunks.capacity() * size_of::<ChunkIndex>());
        self.index.push(BatchIndex::Rows {
            rows: batch.active_rows(),
            total_uncompressed_len: total_uncompressed,
            chunks,
        });
        Ok(batch_compressed_bytes)
    }
}
impl SpillFileWriter for DiskSpillFileWriter {
    fn retained_bytes(&self) -> usize {
        self.writer
            .capacity()
            .saturating_add(self.frame_scratch.capacity())
            .saturating_add(self.index.capacity() * size_of::<BatchIndex>())
            .saturating_add(self.index_chunks_bytes)
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, false)
    }

    fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, true)
    }

    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        let len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill chunk exceeds u32::MAX"))?;
        let block = self.append_block(bytes, len)?;
        self.index.push(BatchIndex::Wire(block));
        let written = u64::from(len);
        self.compressed_bytes += written;
        self.uncompressed_bytes += written;
        goose_vector::ScanByteBudget::current().observe_spill(written);
        self.file
            .query_dir
            .bytes_spilled
            .fetch_add(written, Ordering::Relaxed);
        Ok(written)
    }

    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
        Ok(Box::new((*self).finish_disk()?))
    }
}

/// Thread-safe random-access spill reader decompressing LZ4 blocks directly into 64B-aligned
/// [`goose_vector::AlignedSlab`]s and mounting [`RowVector`]s with zero extra payload copy.
pub struct DiskSpillFileReader {
    file: SpillFile,
    index: Vec<BatchIndex>,
}

impl DiskSpillFileReader {
    pub fn file_path(&self) -> &Path {
        &self.file.path
    }
}

impl SpillFileReader for DiskSpillFileReader {
    fn num_batches(&self) -> usize {
        self.index.len()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        match self.index.get(idx)? {
            BatchIndex::Wire(_) => None,
            BatchIndex::Rows { rows, .. } => Some(*rows),
        }
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        match self.index.get(idx)? {
            BatchIndex::Wire(block) => Some(block.uncompressed_len as usize),
            BatchIndex::Rows {
                total_uncompressed_len,
                ..
            } => Some(*total_uncompressed_len),
        }
    }

    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        match self.index.get(idx)? {
            BatchIndex::Wire(block) => Some(block.uncompressed_len as usize),
            BatchIndex::Rows {
                total_uncompressed_len,
                chunks,
                ..
            } => Some(
                total_uncompressed_len.saturating_add(BatchIndex::compressed_scratch_bytes(chunks)),
            ),
        }
    }

    fn read_wire_chunk(&self, idx: usize) -> exn::Result<Vec<u8>, IoError> {
        let Some(BatchIndex::Wire(block)) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
        };
        let mut bytes = vec![0; block.uncompressed_len as usize];
        {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            self.file
                .reader()?
                .read_exact_at(block.file_offset, &mut bytes)?;
        }
        if crc32fast::hash(&bytes) != block.crc32 {
            exn::bail!(IoError::data_corruption("Spill wire chunk CRC32 mismatch"));
        }
        Ok(bytes)
    }

    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        if indices.len() <= 1 {
            return indices
                .iter()
                .map(|&idx| {
                    let bytes = self.read_wire_chunk(idx)?;
                    let len = bytes.len();
                    Ok(WireChunkSpan {
                        bytes,
                        ranges: std::iter::once(0..len).collect(),
                    })
                })
                .collect();
        }
        let mut blocks = Vec::with_capacity(indices.len());
        for &idx in indices {
            let Some(BatchIndex::Wire(block)) = self.index.get(idx) else {
                exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
            };
            blocks.push(*block);
        }
        let pread = self.file.reader()?;
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < blocks.len() {
            let first = blocks[pos];
            let span_start = first.file_offset;
            let mut span_end = first
                .file_offset
                .saturating_add(u64::from(first.compressed_len));
            let mut end = pos + 1;
            while end < blocks.len() {
                let next = blocks[end];
                let next_end = next
                    .file_offset
                    .saturating_add(u64::from(next.compressed_len));
                if next.file_offset < span_end
                    || next.file_offset - span_end > COALESCE_MAX_GAP_BYTES
                    || next_end.saturating_sub(span_start) > COALESCE_MAX_SPAN_BYTES
                {
                    break;
                }
                span_end = next_end;
                end += 1;
            }
            let span_len = usize::try_from(span_end - span_start)
                .map_err(|_| IoError::overflow("Coalesced spill read span overflow"))?;
            let mut buf = vec![0; span_len];
            {
                let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                pread.read_exact_at(span_start, &mut buf)?;
            }
            let mut ranges = Vec::with_capacity(end - pos);
            for block in &blocks[pos..end] {
                let rel = (block.file_offset - span_start) as usize;
                let len = block.uncompressed_len as usize;
                let slice = &buf[rel..rel + len];
                if crc32fast::hash(slice) != block.crc32 {
                    exn::bail!(IoError::data_corruption("Spill wire chunk CRC32 mismatch"));
                }
                ranges.push(rel..rel + len);
            }
            out.push(WireChunkSpan { bytes: buf, ranges });
            pos = end;
        }
        Ok(out)
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
        let Some(entry) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption(format!(
                "Spill batch index {idx} out of bounds (len {})",
                self.index.len()
            )));
        };
        let BatchIndex::Rows {
            total_uncompressed_len,
            chunks,
            ..
        } = entry
        else {
            exn::bail!(IoError::data_corruption("Expected a spilled batch"));
        };
        let mut slab = MutableAlignedSlab::zeroed(*total_uncompressed_len);
        let dst_all = slab.as_mut_slice();
        let mut dst_pos = 0usize;
        let mut compressed = Vec::with_capacity(BatchIndex::compressed_scratch_bytes(chunks));
        let pread = self.file.reader()?;
        for chunk in chunks {
            let comp_len = chunk.compressed_len as usize;
            let ulen = chunk.uncompressed_len as usize;
            compressed.resize(comp_len, 0);
            {
                let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                pread.read_exact_at(chunk.file_offset, &mut compressed)?;
            }
            let actual_crc = crc32fast::hash(&compressed);
            if actual_crc != chunk.crc32 {
                exn::bail!(IoError::data_corruption(format!(
                    "Spill block CRC32 mismatch in {} at offset {} (expected {:#010x}, got {:#010x})",
                    self.file.path.display(),
                    chunk.file_offset,
                    chunk.crc32,
                    actual_crc
                )));
            }
            let written = lz4_flex::block::decompress_into(
                &compressed,
                &mut dst_all[dst_pos..dst_pos + ulen],
            )
            .map_err(|e| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "LZ4 decompression failed for spill block in {}: {e}",
                    self.file.path.display()
                )))
            })?;
            if written != ulen {
                exn::bail!(IoError::data_corruption(format!(
                    "LZ4 decompressed length {written} != expected {ulen}"
                )));
            }
            dst_pos += ulen;
        }
        GooseFrame::mount_slab_trusted(slab.freeze()).map_err(IoError::from_vector)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Seek;
    use std::io::SeekFrom;
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn compressed_shuffle_chunk_is_spilled_byte_for_byte() {
        let root = std::env::temp_dir().join(crate::new_run_id());
        let disk = DiskSpillRuntime::new(&root);
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Utf8("x".repeat(16_384)),
                1,
            ))],
        )
        .unwrap();
        let bytes = goose_vector::encode_row_vector_chunk_compressed(&[batch]);
        assert!(bytes.len() < 1024);
        let mut writer = disk.create_disk_spill_file("inbox").unwrap();
        assert_eq!(writer.write_wire_chunk(&bytes).unwrap(), bytes.len() as u64);
        let reader = writer.finish_disk().unwrap();
        assert_eq!(std::fs::read(reader.file_path()).unwrap(), bytes);
        assert_eq!(reader.read_wire_chunk(0).unwrap(), bytes);
        assert_eq!(reader.read_working_bytes(0), Some(bytes.len()));
        drop(reader);
        drop(disk);
        std::fs::remove_dir(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn recovery_reclaims_abandoned_queries_and_preserves_live_owners() {
        let root = std::env::temp_dir().join(crate::new_run_id());
        let live = DiskSpillRuntime::new(&root);
        let file = live.create_disk_spill_file("live").unwrap();
        let abandoned = root.join(format!("{SPILL_DIR_PREFIX}{}", crate::new_run_id()));
        std::fs::create_dir(&abandoned).unwrap();
        std::fs::write(abandoned.join("run_1.gsf"), b"orphan").unwrap();
        std::fs::create_dir(root.join(".goose-spill-backup")).unwrap();
        DiskSpillRuntime::reclaim_orphans(&root).unwrap();
        assert!(file.file_path().is_file());
        assert!(!abandoned.exists());
        assert!(root.join(".goose-spill-backup").is_dir());
        drop(file);
        drop(live);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bounded_writer_splits_selected_dictionary_without_losing_order() {
        let context = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(Some(2 << 20))
            .build();
        let _guard = context.enter();
        let root = std::env::temp_dir().join(format!("goose_split_writer_{}", std::process::id()));
        let rt = DiskSpillRuntime::new(&root);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let distinct: Vec<_> = (0..64)
            .map(|i| ScalarValue::Utf8(format!("{i}{}", "a".repeat(1024))))
            .collect();
        let dictionary = Arc::new(Vector::from_scalars(&DataType::Utf8, &distinct).unwrap());
        // A slice has fewer rows than the dictionary, so the frame encoder
        // materializes the referenced values. Exercise a nested repeated value.
        let inner = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(
                &(0..1000).map(|i| i % 64).collect::<Vec<_>>(),
            ),
            values: dictionary,
            nulls: None,
        }));
        let indices: Vec<_> = (0..600u32).map(|i| i % 7).collect();
        let col = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&indices),
            values: inner,
            nulls: None,
        }));
        let selection = goose_vector::SelectivityVector::from_bitmap(
            goose_vector::Bitmap::from_bools(&(0..600).map(|i| i % 2 == 1).collect::<Vec<_>>()),
        );
        let batch = RowVector::new(schema.clone(), vec![col])
            .unwrap()
            .with_selection(selection);
        let mut writer = rt.create_disk_spill_file("selected").unwrap();
        assert!(writer.write_batch(&batch).is_err());
        writer.write_streaming_batch(&batch).unwrap();
        let constant = RowVector::new(
            schema.clone(),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Utf8("wide".repeat(8192)),
                4_096,
            ))],
        )
        .unwrap();
        writer.write_batch(&constant).unwrap();
        let reader = writer.finish_disk().unwrap();
        let last = reader.num_batches() - 1;
        assert!(last > 1);
        let parts = (0..last)
            .map(|i| reader.read_batch(i).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(RowVector::concat(schema, &parts).unwrap(), batch.compact());
        // Random access still returns one complete batch for one atomic append.
        assert_eq!(reader.read_batch(last).unwrap(), constant);
        drop(reader);
        drop(rt);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn lz4_spill_roundtrip_compression_crc_and_raii_cleanup() {
        let root =
            std::env::temp_dir().join(format!("goose_disk_spill_unit_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let query_dir_path;
        {
            let rt = DiskSpillRuntime::new(&root);
            query_dir_path = rt.query_dir().to_path_buf();
            // Lazy creation: directory does not exist until first spill file.
            assert!(!query_dir_path.exists());

            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("payload", DataType::Utf8, false),
            ]));
            let ids: Vec<ScalarValue> = (0..2_000_i64).map(ScalarValue::Int64).collect();
            let strs: Vec<ScalarValue> = (0..2_000_i64)
                .map(|i| {
                    ScalarValue::Utf8(format!(
                        "repeated_analytical_region_segment_value_{:03}",
                        i % 16
                    ))
                })
                .collect();
            let batch = RowVector::new(
                schema,
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Utf8, &strs).unwrap()),
                ],
            )
            .unwrap();

            let mut writer = rt.create_disk_spill_file("sort_run").unwrap();
            let written = writer.write_batch(&batch).unwrap();
            assert!(written > 0);
            assert!(
                writer.uncompressed_bytes() as f64 / writer.compressed_bytes().max(1) as f64 > 1.5,
                "expected LZ4 compression ratio > 1.5x, uncompressed={}, compressed={}",
                writer.uncompressed_bytes(),
                writer.compressed_bytes()
            );
            let reader = writer.finish_disk().unwrap();
            assert_eq!(reader.num_batches(), 1);
            let decoded = reader.read_batch(0).unwrap();
            assert_eq!(decoded, batch);
            assert_eq!(rt.files_created(), 1);
            assert_eq!(rt.bytes_spilled(), written);

            // Corrupt a byte on disk and verify CRC32 catches it with DataCorruption.
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(reader.file_path())
                .unwrap();
            f.seek(SeekFrom::Start(0)).unwrap();
            let mut b = [0u8; 1];
            std::io::Read::read_exact(&mut f, &mut b).unwrap();
            b[0] ^= 0xFF;
            f.seek(SeekFrom::Start(0)).unwrap();
            f.write_all(&b).unwrap();
            f.flush().unwrap();

            let err = reader.read_batch(0).unwrap_err();
            assert_eq!(err.code, ErrorCode::DataCorruption);
            assert!(err.message.contains("CRC32"));
        }
        // RAII Drop cleanup removed the query spill directory completely!
        assert!(
            !query_dir_path.exists(),
            "RAII Drop must remove {}",
            query_dir_path.display()
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn live_bytes_tracks_open_spill_files_and_drops_to_zero() {
        let root = std::env::temp_dir().join(format!("goose_spill_live_{}", crate::new_run_id()));
        let rt = DiskSpillRuntime::new(&root);
        assert_eq!(rt.live_bytes(), 0);

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ids: Vec<ScalarValue> = (0..512).map(ScalarValue::Int64).collect();
        let batch = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            )],
        )
        .unwrap();

        let mut w1 = rt.create_disk_spill_file("run_a").unwrap();
        let b1 = w1.write_batch(&batch).unwrap();
        assert_eq!(rt.live_bytes(), b1);
        let r1 = w1.finish_disk().unwrap();
        assert_eq!(rt.live_bytes(), b1);

        let mut w2 = rt.create_disk_spill_file("run_b").unwrap();
        let b2 = w2.write_batch(&batch).unwrap();
        assert_eq!(rt.live_bytes(), b1 + b2);
        let r2 = w2.finish_disk().unwrap();
        assert_eq!(rt.live_bytes(), b1 + b2);
        assert_eq!(rt.bytes_spilled(), b1 + b2);

        drop(r1);
        assert_eq!(rt.live_bytes(), b2);
        assert_eq!(rt.bytes_spilled(), b1 + b2);

        drop(r2);
        assert_eq!(rt.live_bytes(), 0);
        assert_eq!(rt.bytes_spilled(), b1 + b2);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn coalesced_wire_chunks_read_into_zero_copy_spans_and_verify_crc32() {
        let root = std::env::temp_dir().join(format!("goose_spill_wire_{}", crate::new_run_id()));
        let rt = DiskSpillRuntime::new(&root);
        let mut w = rt.create_disk_spill_file("exchange").unwrap();
        let payloads: Vec<Vec<u8>> = (0..6u8).map(|i| vec![i.wrapping_mul(37); 4096]).collect();
        for p in &payloads {
            w.write_wire_chunk(p).unwrap();
        }
        let r = w.finish_disk().unwrap();
        assert_eq!(rt.files_created(), 1);
        let spans = r.read_wire_chunks(&[0, 1, 2, 3, 4, 5]).unwrap();
        assert_eq!(
            spans.len(),
            1,
            "contiguous chunks should coalesce into 1 read"
        );
        assert_eq!(spans[0].ranges.len(), 6);
        for (i, range) in spans[0].ranges.iter().enumerate() {
            assert_eq!(&spans[0].bytes[range.clone()], payloads[i].as_slice());
        }
        // Corrupt a byte inside chunk 3 and verify CRC32 fails the coalesced read.
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(r.file_path())
            .unwrap();
        f.seek(SeekFrom::Start(4096 * 3 + 17)).unwrap();
        f.write_all(&[0xFF]).unwrap();
        f.flush().unwrap();
        let err = r.read_wire_chunks(&[2, 3, 4]).err().expect("corrupt chunk");
        assert_eq!(err.code, ErrorCode::DataCorruption);
        drop(r);
        let _ = std::fs::remove_dir_all(&root);
    }
}
