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

//! Per-driver shuffle batch scattering, compaction, checksums, and credit-paced flushing.

use super::*;

pub(super) fn check_shuffle(
    cancelled: &AtomicBool,
    failed: &AtomicBool,
) -> Result<(), DistributedError> {
    if cancelled.load(Ordering::Acquire)
        || failed.load(Ordering::Acquire)
        || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
    {
        return Err(DistributedError::cancelled(
            "Shuffle cancelled while waiting for credit",
        ));
    }
    Ok(())
}

pub(super) fn wait_for_shuffle_credit(
    ticket: Option<crate::pool::DriverTicket>,
) -> Result<(), DistributedError> {
    let _wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::Credit);
    match crate::pool::credit::wait_for_credit(ticket.clone()) {
        crate::pool::credit::CreditWait::Resumed => Ok(()),
        crate::pool::credit::CreditWait::Blocking => {
            crate::pool::DriverBlock::OutputCredit(ticket).wait_local();
            Ok(())
        }
        crate::pool::credit::CreditWait::Stopped => {
            Err(DistributedError::cancelled("Shuffle driver stopped"))
        }
    }
}

impl DriverShuffleWriter<'_> {
    fn record_rows(&mut self, bucket: usize, batch: &RowVector) {
        let s = self.shuffle;
        debug_assert!(batch.selection.is_none());
        s.bucket_rows[bucket].fetch_add(batch.num_rows as u64, Ordering::Relaxed);
        s.bucket_bytes[bucket].fetch_add(batch.logical_byte_size() as u64, Ordering::Relaxed);
        if s.needs_reproducible_output() && !batch.columns.is_empty() {
            // Hash bounded windows up to 2048 rows so dictionary columns with <= 2048
            // entries hash their dictionary values once per batch rather than every 256 rows.
            let scratch = self.hash_scratch.get_or_insert_with(|| Box::new([0; 2048]));
            for start in (0..batch.num_rows).step_by(scratch.len()) {
                let rows = (batch.num_rows - start).min(scratch.len());
                let hashes = &mut scratch[..rows];
                for (index, column) in batch.columns.iter().enumerate() {
                    if rows == batch.num_rows {
                        goose_vector::hash_key_column(column, hashes, index, batch.columns.len());
                    } else {
                        goose_vector::hash_key_column(
                            &column.slice(start, rows),
                            hashes,
                            index,
                            batch.columns.len(),
                        );
                    }
                }
                let sum = hashes.iter().copied().fold(0u64, u64::wrapping_add);
                s.bucket_digest[bucket].fetch_add(sum, Ordering::Relaxed);
            }
        }
    }

    fn map_shuffle_err(&self, err: DistributedError) -> exn::Exn<ExecError> {
        let exec_err = ExecError::from(err.clone());
        let s = self.shuffle;
        record_shuffle_error(s.error, s.failed, s.outbox, err);
        exn::Exn::new(exec_err)
    }

    pub(crate) fn push(&mut self, b: RowVector) -> exn::Result<(), ExecError> {
        let s = self.shuffle;
        if s.cancelled.load(Ordering::Acquire) || s.failed.load(Ordering::Acquire) {
            return Err(exn::Exn::new(ExecError::cancelled("Shuffle cancelled")));
        }
        self.stage_scatter(b).map_err(|e| self.map_shuffle_err(e))
    }

    fn stage_scatter(&mut self, batch: RowVector) -> Result<(), DistributedError> {
        let s = self.shuffle;
        // Scatter one dense input rather than encoding a short vector per bucket
        // per input batch. Live consumers still receive their first batch immediately.
        let (target, byte_target) = if s.has_shuffle_store {
            (
                s.num_buckets.saturating_mul(s.chunk_max_rows / 4),
                s.num_buckets
                    .saturating_mul(s.chunk_max_bytes)
                    .min(32 << 20),
            )
        } else {
            (
                s.num_buckets.saturating_mul(256).min(s.chunk_max_rows * 4),
                4 * COMMITTED_CHUNK_TARGET_BYTES,
            )
        };
        if s.exchange.stream_overlap
            || s.num_buckets <= 8
            || !matches!(s.exchange.partitioning, Partitioning::Hash(_, _))
            || batch.active_rows() >= target
        {
            self.flush_scatter()?;
            return self.push_inner(batch);
        }
        // Charge retained slabs (deduplicated across staged batches) plus dense
        // concatenation, permutation and gather workspace before staging. Under
        // pressure fall back to the original batch.
        let rows = batch.active_rows();
        let limit = (s.scatter_pool.limit_bytes() / 2).min(byte_target);
        let mut batch = batch;

        let batch_priv_bytes = |b: &RowVector| {
            std::mem::size_of::<RowVector>()
                + b.columns.capacity() * std::mem::size_of::<Arc<goose_vector::Vector>>()
        };

        // A sparse view can pin a large parent arena. On a materialized exchange,
        // pack it before deciding whether its rows fit the scatter buffer.
        if s.exchange.attempt.is_some()
            && batch.columns.iter().all(|column| {
                !matches!(column.as_ref(), goose_vector::Vector::Dictionary(dict) if dict.values.len() > rows)
            })
        {
            let approx_mem = batch.approx_memory_bytes();
            let standalone_decoded = batch.decoded_bytes();
            let standalone_workspace = standalone_decoded
                .saturating_mul(3)
                .saturating_add(rows.saturating_mul(16));
            let standalone_bytes = approx_mem.saturating_add(standalone_workspace);
            if standalone_bytes > limit.min(4 * COMMITTED_CHUNK_TARGET_BYTES)
                && standalone_workspace < limit
            {
                let packing = goose_vector::GooseFrame::encode_workspace_bound(&batch);
                if packing <= limit {
                    let held = self.scatter_charge.bytes().saturating_add(
                        self.scatter_slabs
                            .values()
                            .copied()
                            .fold(0usize, usize::saturating_add),
                    );
                    if held.saturating_add(packing) > limit {
                        self.flush_scatter()?;
                    }
                    if self.scatter_charge.try_grow(packing).is_ok() {
                        batch = batch.into_compact();
                        self.scatter_charge.shrink(packing);
                    }
                }
            }
        }

        let batch_priv = batch_priv_bytes(&batch);

        let compute_plan = |pending: &[RowVector],
                            pending_rows: usize,
                            scatter_private: usize,
                            scatter_slabs: &SharedSlabs,
                            scatter_col_decoded: &[usize],
                            scatter_col_sharing: &[ScatterColSharing],
                            batch: &RowVector| {
            let next_rows = pending_rows.saturating_add(rows);
            let mut next_sharing = Vec::with_capacity(batch.columns.len());
            let mut next_col_decoded = Vec::with_capacity(batch.columns.len());
            let mut effective_decoded = 0usize;
            for (i, col) in batch.columns.iter().enumerate() {
                let prev_sharing = scatter_col_sharing
                    .get(i)
                    .copied()
                    .unwrap_or(ScatterColSharing::None);
                let sharing = match pending.first() {
                    None => match col.as_ref() {
                        goose_vector::Vector::Dictionary(_) => ScatterColSharing::SharedDict,
                        goose_vector::Vector::Constant(_) => ScatterColSharing::SharedConst,
                        goose_vector::Vector::Flat(_) => ScatterColSharing::None,
                    },
                    Some(first) => match (
                        prev_sharing,
                        first.columns.get(i).map(Arc::as_ref),
                        col.as_ref(),
                    ) {
                        (
                            ScatterColSharing::SharedDict,
                            Some(goose_vector::Vector::Dictionary(a)),
                            goose_vector::Vector::Dictionary(b),
                        ) if Arc::ptr_eq(&a.values, &b.values) => ScatterColSharing::SharedDict,
                        (
                            ScatterColSharing::SharedConst,
                            Some(goose_vector::Vector::Constant(a)),
                            goose_vector::Vector::Constant(b),
                        ) if a.same_value(b) => ScatterColSharing::SharedConst,
                        _ => ScatterColSharing::None,
                    },
                };
                // Preserved constants stay O(1) across concat and scatter gather; preserved
                // shared dictionaries only allocate u32 indices + optional null bitmap.
                // Defer per-row `decoded_bytes_for` scans on shared columns unless sharing breaks.
                let (dec, col_work) = match sharing {
                    ScatterColSharing::SharedConst => (0, 0),
                    ScatterColSharing::SharedDict => (0, next_rows.saturating_mul(5)),
                    ScatterColSharing::None => {
                        let prev_dec = if prev_sharing != ScatterColSharing::None {
                            pending.iter().fold(0usize, |acc, pb| {
                                let p_active = pb.active_rows();
                                acc.saturating_add(pb.columns[i].decoded_bytes_for(
                                    0..pb.num_rows,
                                    pb.selection.as_ref(),
                                    p_active,
                                ))
                            })
                        } else {
                            scatter_col_decoded.get(i).copied().unwrap_or(0)
                        };
                        let cur_dec = col.decoded_bytes_for(
                            0..batch.num_rows,
                            batch.selection.as_ref(),
                            rows,
                        );
                        let dec = prev_dec.saturating_add(cur_dec);
                        (dec, dec)
                    }
                };
                next_sharing.push(sharing);
                next_col_decoded.push(dec);
                effective_decoded = effective_decoded.saturating_add(col_work);
            }
            let next_workspace = effective_decoded
                .saturating_mul(3)
                .saturating_add(next_rows.saturating_mul(16));
            let next_private = scatter_private.saturating_add(batch_priv);
            let next_charge_private = next_private.saturating_add(next_workspace);
            let mut next_slabs = scatter_slabs.clone();
            batch.visit_allocations(|id, size| {
                next_slabs.insert((id, size), size);
            });
            let slab_bytes = next_slabs
                .values()
                .copied()
                .fold(0usize, usize::saturating_add);
            let total_bytes = next_charge_private.saturating_add(slab_bytes);
            (
                total_bytes,
                next_private,
                next_charge_private,
                next_slabs,
                next_col_decoded,
                next_sharing,
            )
        };

        let mut plan = compute_plan(
            &self.pending,
            self.pending_rows,
            self.scatter_private,
            &self.scatter_slabs,
            &self.scatter_col_decoded,
            &self.scatter_col_sharing,
            &batch,
        );
        if !self.pending.is_empty() && plan.0 > limit {
            self.flush_scatter()?;
            plan = compute_plan(
                &self.pending,
                self.pending_rows,
                self.scatter_private,
                &self.scatter_slabs,
                &self.scatter_col_decoded,
                &self.scatter_col_sharing,
                &batch,
            );
        }
        let (
            total_bytes,
            next_private,
            next_charge_private,
            next_slabs,
            next_col_decoded,
            next_sharing,
        ) = plan;
        if total_bytes > limit
            || self
                .scatter_charge
                .resize_state(next_charge_private, next_slabs.clone())
                .is_err()
        {
            self.flush_scatter()?;
            return self.push_inner(batch);
        }
        self.scatter_private = next_private;
        self.scatter_slabs = next_slabs;
        self.scatter_col_decoded = next_col_decoded;
        self.scatter_col_sharing = next_sharing;
        self.pending.push(batch);
        self.pending_rows += rows;
        if self.pending_rows >= target {
            self.flush_scatter()?;
        }
        Ok(())
    }

    fn flush_scatter(&mut self) -> Result<(), DistributedError> {
        if let Some(first) = self.pending.first() {
            let batch = if self.pending.len() == 1 {
                self.pending.pop().expect("one pending input")
            } else {
                RowVector::concat(first.schema.clone(), &self.pending)
                    .map_err(|e| DistributedError::from_vector_value(&e))?
            };
            self.pending.clear();
            self.pending_rows = 0;
            self.scatter_private = 0;
            self.scatter_slabs.clear();
            self.scatter_col_decoded.clear();
            self.scatter_col_sharing.clear();
            let res = self.push_inner(batch);
            self.scatter_charge.clear();
            res?;
        }
        Ok(())
    }

    fn push_inner(&mut self, b: RowVector) -> Result<(), DistributedError> {
        let s = self.shuffle;
        for (((&(index, _), key_range), &shared), observed) in s
            .exchange
            .filter_keys
            .iter()
            .zip(&mut self.key_ranges)
            .zip(&s.shared_blooms)
            .zip(&mut self.observed_keys)
        {
            let column = b
                .columns
                .get(index as usize)
                .ok_or_else(|| DistributedError::data_corruption("Invalid build key index"))?;
            let mut add = |value| {
                key_range.insert(value, Some(s.pool));
                if !shared.is_empty() {
                    KeyRange::insert_shared(shared, value);
                    if observed
                        .as_ref()
                        .is_some_and(|keys| keys.len() >= EXACT_REPLAY_KEYS)
                    {
                        *observed = None;
                    } else if let Some(keys) = observed.as_mut()
                        && keys.last() != Some(&value)
                    {
                        keys.push(value);
                    }
                }
            };
            match (column.as_ref(), &b.selection) {
                (
                    goose_vector::Vector::Flat(
                        goose_vector::FlatVector::Int64 {
                            values,
                            nulls: None,
                        }
                        | goose_vector::FlatVector::TimestampMicros {
                            values,
                            nulls: None,
                        },
                    ),
                    None,
                ) => values.as_slice().iter().copied().for_each(&mut add),
                (
                    goose_vector::Vector::Flat(
                        goose_vector::FlatVector::Int32 {
                            values,
                            nulls: None,
                        }
                        | goose_vector::FlatVector::Date32 {
                            values,
                            nulls: None,
                        },
                    ),
                    None,
                ) => values
                    .as_slice()
                    .iter()
                    .map(|&v| i64::from(v))
                    .for_each(&mut add),
                _ => {
                    if !matches!(
                        column.data_type(),
                        goose_ir::DataType::Int32
                            | goose_ir::DataType::Int64
                            | goose_ir::DataType::Date32
                            | goose_ir::DataType::TimestampMicros
                    ) {
                        return Err(DistributedError::data_corruption("Invalid build key type"));
                    }
                    let observe = |row| match column.get_scalar(row) {
                        goose_ir::ScalarValue::Int32(v) | goose_ir::ScalarValue::Date32(v) => {
                            add(i64::from(v))
                        }
                        goose_ir::ScalarValue::Int64(v)
                        | goose_ir::ScalarValue::TimestampMicros(v) => add(v),
                        _ => {}
                    };
                    match &b.selection {
                        Some(sel) => sel.iter_selected().for_each(observe),
                        None => (0..b.num_rows).for_each(observe),
                    }
                }
            }
        }
        if matches!(s.exchange.partitioning, Partitioning::Broadcast) {
            let b = b.into_compact();
            if b.num_rows == 0 {
                return Ok(());
            }
            self.record_rows(0, &b);
            if !s.has_shuffle_store && s.exchange.local_target_idx.is_some() {
                (s.deposit)(0, b.clone())?;
            }
            if s.has_shuffle_store || !s.remote.is_empty() {
                self.append(0, b)?;
            }
        } else if s.exchange.exchange_id & crate::distributed::cluster::SHARED_EXCHANGE != 0
            && matches!(s.exchange.partitioning, Partitioning::RoundRobin(_))
        {
            // A shared CTE without explicit repartitioning preserves its producer partition.
            self.push_bucket(s.producer_worker_id % s.num_buckets, b.into_compact())?;
        } else {
            crate::operators::exchange::scatter_batch(
                b,
                &s.exchange.partitioning,
                s.num_buckets,
                &s.round_robin,
                |bucket, rows| {
                    self.push_bucket(bucket, rows)
                        .map_err(|e| ExecError::from(e).into())
                },
            )
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        }
        Ok(())
    }

    fn push_bucket(&mut self, b_idx: usize, pb: RowVector) -> Result<(), DistributedError> {
        let s = self.shuffle;
        if pb.num_rows > 0 {
            self.record_rows(b_idx, &pb);
            let owner = usize::from(s.exchange.bucket_owners[b_idx]);
            if let Some(retain) = s.retain_local.filter(|_| {
                s.exchange.attempt.is_some()
                    && s.exchange.object_store.is_none()
                    && Some(owner) == s.exchange.local_target_idx
                    // A raw frame must not overtake this driver's pending encoded rows.
                    && self.chunks[b_idx].rows == 0
            }) {
                // A remote reader of this raw frame must fit the same decode window as
                // a normally encoded chunk. Oversized rows take the normal split path.
                let bound = goose_vector::GooseFrame::encoded_size_bound(&pb).saturating_add(8);
                // The first shard can be handed off without copying. Repeated small
                // shards in the same hash bucket share an encoded replay chunk.
                let coalesce = s.num_buckets > 1
                    && matches!(s.exchange.partitioning, Partitioning::Hash(..))
                    && s.chunk_seq[b_idx].load(Ordering::Relaxed) != 0
                    && pb.num_rows < s.chunk_max_rows / 2
                    && bound < s.chunk_max_bytes / 8;
                if !coalesce
                    && bound <= COMMITTED_CHUNK_TARGET_BYTES
                    && s.decode_budget.is_none_or(|limit| {
                        // Lazy remote replay always writes one uncompressed frame.
                        bound
                            .saturating_mul(4)
                            .saturating_add(size_of::<RowVector>())
                            <= limit
                    })
                    && retain(b_idx as u16, &s.chunk_seq[b_idx], &pb)?
                {
                    return Ok(());
                }
            }
            if !s.has_shuffle_store && Some(owner) == s.exchange.local_target_idx {
                // Short-lived remote scatters can share the input payload. An inbox may
                // retain its shard past this driver; repack sparse string slabs first.
                (s.deposit)(b_idx as u16, pb.into_compact())?;
            } else {
                self.append(b_idx, pb)?;
            }
        }
        Ok(())
    }

    pub(super) fn append(
        &mut self,
        bucket: usize,
        batch: RowVector,
    ) -> Result<(), DistributedError> {
        let s = self.shuffle;
        let mut offset = 0;
        let mut take = batch.num_rows.min(s.chunk_max_rows);
        while offset < batch.num_rows {
            check_shuffle(s.cancelled, s.failed)?;
            let piece = if take == batch.num_rows {
                batch.clone()
            } else {
                batch.slice(offset, take)
            };
            let previous = self.chunks[bucket].encoder.capacity_bytes();
            let held = self.charge.bytes();
            let encode_options = self.chunks[bucket].options;
            // A growing Vec may temporarily own a second copy of its old allocation.
            let workspace = goose_vector::GooseFrame::encode_workspace_bound_with_options(
                &piece,
                goose_vector::FrameEncodeOptions {
                    allowed_encodings: encode_options.allowed_encodings,
                    forced_encoding: encode_options.forced_encoding,
                },
            )
            .saturating_add(previous)
            .saturating_add(8);
            let mut encoding = s.codec_workspace.as_ref().map(RwLock::read);
            if let Err(error) = self.charge.try_grow(workspace) {
                drop(encoding);
                if let Some(largest) = self
                    .chunks
                    .iter()
                    .enumerate()
                    .filter(|(_, chunk)| chunk.rows != 0)
                    .max_by_key(|(_, chunk)| chunk.encoder.capacity_bytes())
                    .map(|(i, _)| i)
                {
                    self.flush(largest)?;
                    continue;
                }
                if take > 1 {
                    take = take.div_ceil(2);
                    continue;
                }
                // At one row there is nothing left to flush or split. Other drivers
                // may be growing an encoder or compressing its frame. Retry once
                // after those temporary reservations settle to retained capacity.
                let Some(lock) = &s.codec_workspace else {
                    return Err(DistributedError::from_exec_value(&error));
                };
                // Sample pending deliveries before the last reservation attempt. An ACK
                // can free its frame and clear the outgoing queue between these checks.
                let mut outstanding = s.outbox.has_outstanding();
                for stream in s.mux.iter().flatten() {
                    outstanding |= stream.outstanding()?;
                }
                let exclusive = lock.write();
                if let Err(err) = self.charge.try_grow(workspace) {
                    drop(exclusive);
                    if workspace <= s.pool.limit_bytes() && outstanding {
                        wait_for_shuffle_credit(None)?;
                        continue;
                    }
                    return Err(DistributedError::from_exec_value(&err));
                }
                encoding = Some(RwLockWriteGuard::downgrade(exclusive));
            }
            let chunk = &mut self.chunks[bucket];
            let peer = s.encoding.get(bucket);
            let started = peer.and_then(|_| shuffle::cpu_now());
            let accepted = if let Some(budget) = s.decode_budget {
                if take == 1 && chunk.rows == 0 {
                    // A row is indivisible. The reader checks its actual decode charge.
                    chunk.encoder.try_push(&piece).map(|()| true)
                } else {
                    chunk.encoder.try_push_bounded(&piece, budget)
                }
            } else {
                chunk.encoder.try_push(&piece).map(|()| true)
            }
            .map_err(|e| DistributedError::from_vector_value(&e))?;
            if let Some(peer) = peer {
                shuffle::record(peer, &[shuffle::cpu_delta(M::EncodeCpuNs, started)]);
            }
            if !accepted && chunk.rows == 0 {
                // The failed trial may have grown the empty encoder.
                chunk.reset();
            }
            self.charge
                .try_resize(held - previous + chunk.encoder.capacity_bytes())
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            drop(encoding);
            if accepted {
                chunk.rows += take;
                offset += take;
                take = take.min(batch.num_rows - offset);
                if chunk.rows >= s.chunk_max_rows
                    || chunk.encoder.encoded_bytes() >= s.chunk_max_bytes
                {
                    self.flush(bucket)?;
                }
            } else if chunk.rows != 0 {
                self.flush(bucket)?;
            } else {
                take = take.div_ceil(2);
            }
        }
        Ok(())
    }

    pub(super) fn flush(&mut self, bucket: usize) -> Result<(), DistributedError> {
        let s = self.shuffle;
        if self.chunks[bucket].rows == 0 {
            return Ok(());
        }
        let next_options = s.chunk_encode_options(bucket);
        let encoder = std::mem::replace(&mut self.chunks[bucket], Chunk::new(next_options)).encoder;
        let capacity = encoder.capacity_bytes();
        let mut charge = MemoryReservation::new(Some(s.pool.clone()), "Shuffle frame");
        charge
            .take_charge(&mut self.charge, capacity)
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        let encoding = s.codec_workspace.as_ref().map(RwLock::read);
        let compress = s.should_compress_bucket(bucket)
            && charge
                .try_grow(encoder.encoded_bytes().saturating_mul(3))
                .is_ok();
        let compress = encoder.should_compress_chunk(compress);
        let raw_bytes = encoder.encoded_bytes();
        let column_encoded_columns = encoder.column_encoded_columns();
        let column_raw_bytes = encoder.column_raw_bytes();
        let column_encoded_bytes = encoder.column_encoded_bytes();
        let column_encode_cpu_ns = encoder.column_encode_cpu_ns();
        let peer = s.encoding.get(bucket);
        let started = peer.and_then(|_| shuffle::cpu_now());
        let bytes = encoder.finish_maybe_compressed(compress);
        if let Some(peer) = peer {
            let mut counters = vec![
                (M::EncodedFrames, 1),
                (M::RawBytes, raw_bytes as u64),
                (M::EncodedBytes, bytes.len() as u64),
                shuffle::cpu_delta(
                    if compress {
                        M::CompressCpuNs
                    } else {
                        M::EncodeCpuNs
                    },
                    started,
                ),
            ];
            if column_encoded_columns > 0 {
                counters.push((M::ColumnEncodedColumns, column_encoded_columns));
                counters.push((M::ColumnRawBytes, column_raw_bytes));
                counters.push((M::ColumnEncodedBytes, column_encoded_bytes));
                if let Some(ns) = column_encode_cpu_ns {
                    counters.push((M::ColumnEncodeCpuNs, ns));
                }
            }
            shuffle::record(peer, &counters);
        }
        charge
            .try_resize(bytes.capacity())
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        drop(encoding);
        check_shuffle(s.cancelled, s.failed)?;
        let frame = Frame {
            bucket: bucket as u16,
            // Number before enqueue: the writer can publish a later local frame
            // while a remote sender is still picking up this encoded frame.
            sequence: if s.has_shuffle_store {
                s.chunk_seq[bucket].fetch_add(1, Ordering::Relaxed)
            } else {
                0
            },
            bytes: Arc::new(bytes),
            _charge: Arc::new(charge),
        };
        if let Some(retain) = s.inline_retained {
            retain(frame.bucket, frame.sequence, frame.bytes)?;
        } else if s.has_shuffle_store {
            s.send_frame(bucket, frame)?;
        } else if matches!(s.exchange.partitioning, Partitioning::Broadcast) {
            // Offer to every writable destination before waiting on a slow peer.
            let mut pending = s.remote.clone();
            while !pending.is_empty() {
                let mut blocked = None;
                let mut i = 0;
                while i < pending.len() {
                    let signal = s.credit_signal(pending[i]);
                    let observed = signal.generation();
                    if s.offer(pending[i], &frame)? {
                        pending.swap_remove(i);
                    } else {
                        blocked.get_or_insert((signal, observed));
                        i += 1;
                    }
                }
                if pending.is_empty() {
                    break;
                }
                check_shuffle(s.cancelled, s.failed)?;
                wait_for_shuffle_credit(
                    blocked.map(|(s, n)| crate::pool::DriverTicket::new(s, n)),
                )?;
            }
        } else {
            let owner = usize::from(s.exchange.bucket_owners[bucket]);
            s.send_frame(owner, frame)?;
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> exn::Result<(), ExecError> {
        self.flush_scatter().map_err(|e| self.map_shuffle_err(e))?;
        if !self.key_ranges.is_empty() {
            let mut shared = self.shuffle.key_ranges.lock();
            for ((_, dst), src) in shared.iter_mut().zip(std::mem::take(&mut self.key_ranges)) {
                dst.merge(src, Some(self.shuffle.pool));
            }
            drop(shared);
            let mut observed = self.shuffle.observed_keys.lock();
            for (dst, src) in observed
                .iter_mut()
                .zip(std::mem::take(&mut self.observed_keys))
            {
                match (dst.as_mut(), src) {
                    (Some(dst), Some(src)) if dst.len() + src.len() <= EXACT_REPLAY_KEYS => {
                        dst.extend(src);
                    }
                    _ => *dst = None,
                }
            }
        }
        for i in 0..self.chunks.len() {
            if let Err(e) = self.flush(i) {
                return Err(self.map_shuffle_err(e));
            }
        }
        Ok(())
    }
}
