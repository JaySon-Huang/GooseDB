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

use std::sync::mpsc;
use std::time::Duration;

use goose_io::DiskSpillRuntime;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::IoError;
use goose_vector::Vector;
use goose_vector::encode_row_vector_chunk;

use super::*;

fn batch(value: i64) -> RowVector {
    RowVector::new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(value), 1))],
    )
    .unwrap()
}

#[test]
fn pending_eviction_leaves_other_buckets_live_and_cannot_publish_after_clear() {
    struct PausedDisk {
        disk: DiskSpillRuntime,
        entered: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
    }
    impl SpillRuntime for PausedDisk {
        fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            let writer = self.disk.create_spill_file(tag)?;
            self.entered.send(()).unwrap();
            self.resume
                .lock()
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            Ok(writer)
        }
        fn bytes_spilled(&self) -> u64 {
            self.disk.bytes_spilled()
        }
        fn files_created(&self) -> u64 {
            self.disk.files_created()
        }
    }
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let (tx, entered) = mpsc::channel();
    let (resume, rx) = mpsc::channel();
    let disk = Arc::new(PausedDisk {
        disk: DiskSpillRuntime::new(&root),
        entered: tx,
        resume: Mutex::new(rx),
    });
    let pool = MemoryPool::new(1 << 20);
    let inbox = Arc::new(WorkerInbox::with_pool(pool.clone()));
    inbox.open_with_spill(1, Some(disk.clone()));
    let wire = encode_row_vector_chunk(&[batch(42)]);
    assert!(inbox.push_wire(1, 7, 0, wire.clone(), 1 << 20).unwrap());
    let charged = pool.reserved_bytes();
    let waiting = inbox
        .open_stream(1, 7, Some(vec![0]), false, MemoryPool::unbounded())
        .unwrap();
    std::thread::scope(|scope| {
        let late = scope.spawn(|| inbox.push_wire(1, 7, 0, wire.clone(), 128));
        entered.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(waiting.poll_batch().unwrap().is_pending());
        assert!(!inbox.push_wire(1, 7, 0, wire.clone(), 1 << 20).unwrap());
        assert!(inbox.push_wire(1, 7, 1, wire.clone(), 1 << 20).unwrap());
        let other = inbox
            .open_stream(1, 7, Some(vec![1]), false, MemoryPool::unbounded())
            .unwrap();
        assert_eq!(
            other.next_batch().unwrap().unwrap().get_row(0),
            batch(42).get_row(0)
        );
        inbox.clear(1).unwrap();
        assert_eq!(pool.reserved_bytes(), charged);
        inbox.open(1);
        assert!(inbox.push_wire(1, 7, 0, wire.clone(), 1 << 20).unwrap());
        resume.send(()).unwrap();
        assert_eq!(
            late.join().unwrap().unwrap_err().code,
            goose_ir::ErrorCode::Cancelled
        );
        assert_eq!(
            waiting.next_batch().unwrap_err().code,
            goose_ir::ErrorCode::Cancelled
        );
    });
    assert_eq!(
        inbox.drain_exchange_wire_chunks(1, 7).unwrap(),
        vec![(0, wire)]
    );
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(std::fs::read_dir(disk.disk.query_dir()).unwrap().count(), 0);
    drop(disk);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn mixed_spill_replays_in_bucket_order_and_raw_frames_survive_drain() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let disk = Arc::new(DiskSpillRuntime::new(&root));
    let inbox = Arc::new(WorkerInbox::default());
    inbox.open_with_spill(1, Some(disk.clone()));
    let a = encode_row_vector_chunk(&[batch(1), batch(2)]);
    let b = encode_row_vector_chunk(&[batch(4)]);
    assert!(inbox.push_wire(1, 7, 0, a.clone(), 1 << 20).unwrap());
    inbox.push_local(1, 7, 0, vec![batch(3)], 1).unwrap();
    assert!(inbox.push_wire(1, 7, 0, b.clone(), 1).unwrap());
    let stage = MemoryPool::new(64 * 1024);
    for _ in 0..2 {
        let shared = inbox.open_stream(1, 7, None, true, stage.clone()).unwrap();
        for value in 1..=4 {
            let next = shared.next_batch().unwrap().unwrap();
            assert_eq!(next.get_row(0), batch(value).get_row(0));
            if value == 1 {
                assert!(stage.reserved_bytes() > 0);
            }
        }
        assert!(shared.next_batch().unwrap().is_none());
    }
    assert_eq!(stage.reserved_bytes(), 0);
    let out = inbox.drain_exchange_wire_chunks(1, 7).unwrap();
    assert_eq!(out.len(), 3);
    assert_eq!(out[0], (0, a));
    assert_eq!(out[2], (0, b));
    assert_eq!(disk.files_created(), 1);
    // Opaque wire storage defers frame validation to a consumer, even under spill pressure.
    let bad = vec![1, 0, 0, 0, 99, 0, 0, 0];
    assert!(inbox.push_wire(1, 8, 0, bad.clone(), 1).unwrap());
    assert_eq!(
        inbox.drain_exchange_wire_chunks(1, 8).unwrap(),
        vec![(0, bad)]
    );
    inbox.clear(1).unwrap();
    drop(disk);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn failed_spill_keeps_acknowledged_records_and_restores_evicted_hot_charge() {
    struct FailingDisk {
        disk: DiskSpillRuntime,
        fail: Arc<AtomicBool>,
    }
    struct Writer {
        inner: Box<dyn SpillFileWriter>,
        fail: Arc<AtomicBool>,
    }
    impl SpillRuntime for FailingDisk {
        fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            Ok(Box::new(Writer {
                inner: self.disk.create_spill_file(tag)?,
                fail: self.fail.clone(),
            }))
        }
        fn bytes_spilled(&self) -> u64 {
            self.disk.bytes_spilled()
        }
        fn files_created(&self) -> u64 {
            self.disk.files_created()
        }
    }
    impl SpillFileWriter for Writer {
        fn retained_bytes(&self) -> usize {
            self.inner.retained_bytes()
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            self.inner.write_batch(batch)
        }
        fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
            if self.fail.swap(false, Ordering::AcqRel) {
                exn::bail!(IoError::internal("injected write failure"));
            }
            self.inner.write_wire_chunk(bytes)
        }
        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            self.inner.finish()
        }
    }
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let fail = Arc::new(AtomicBool::new(false));
    let disk = Arc::new(FailingDisk {
        disk: DiskSpillRuntime::new(&root),
        fail: fail.clone(),
    });
    let pool = MemoryPool::new(1 << 20);
    let inbox = WorkerInbox::with_pool(pool.clone());
    inbox.open_with_spill(1, Some(disk.clone()));
    let first = encode_row_vector_chunk(&[batch(1)]);
    let second = encode_row_vector_chunk(&[batch(2)]);
    for initial_limit in [1, 1 << 20] {
        assert!(
            inbox
                .push_wire(1, 7, 0, first.clone(), initial_limit)
                .unwrap()
        );
        let charged = pool.reserved_bytes();
        fail.store(true, Ordering::Release);
        assert!(
            inbox
                .push_wire(1, 7, 0, second.clone(), 1)
                .unwrap_err()
                .message
                .contains("injected write failure")
        );
        assert_eq!(pool.reserved_bytes(), charged);
        assert!(inbox.push_wire(1, 7, 0, second.clone(), 1).unwrap());
        assert_eq!(
            inbox.drain_exchange_wire_chunks(1, 7).unwrap(),
            vec![(0, first.clone()), (0, second.clone())]
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }
    inbox.clear(1).unwrap();
    drop(disk);
    std::fs::remove_dir(root).unwrap();
}

struct ObservedCodec {
    codec: Arc<dyn goose_vector::WireChunkCompression>,
    observe: Box<dyn Fn(bool) + Send + Sync>,
}

impl goose_vector::WireChunkCompression for ObservedCodec {
    fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
        (self.observe)(false);
        self.codec.compress(raw)
    }

    fn decompress(
        &self,
        src: &[u8],
        len: usize,
    ) -> exn::Result<Vec<u8>, goose_vector::VectorError> {
        (self.observe)(true);
        self.codec.decompress(src, len)
    }
}

fn large_batch() -> RowVector {
    RowVector::new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
        vec![Arc::new(Vector::new_constant(
            ScalarValue::Utf8("s".repeat(16_384)),
            1,
        ))],
    )
    .unwrap()
}

#[test]
fn hot_wire_keeps_its_inbox_charge_while_cold_decode_charges_the_stage_once() {
    goose_io::ensure_wire_chunk_compression();
    let codec = goose_vector::source::wire_chunk_compression().unwrap();
    let bytes = goose_vector::encode_row_vector_chunk_compressed(&[large_batch()]);
    let full = goose_vector::row_vector_chunk_decode_reservation(&bytes).unwrap();
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let disk = Arc::new(DiskSpillRuntime::new(&root));
    for cold in [false, true] {
        let mut input = bytes.clone();
        input.reserve_exact(8192);
        let expected_hot = if cold {
            0
        } else {
            wire_chunk_cost(input.capacity())
        };
        let expected_stage = if cold { full } else { full - bytes.len() };
        let stage = MemoryPool::new(expected_stage);
        let worker = MemoryPool::new(1 << 20);
        let inbox = Arc::new(WorkerInbox::with_pool(worker.clone()));
        inbox.open_with_spill(1, Some(disk.clone()));
        assert!(
            inbox
                .push_wire(1, 3, 0, input, if cold { 1 } else { 1 << 20 })
                .unwrap()
        );

        let stream = inbox.open_stream(1, 3, None, false, stage.clone()).unwrap();
        let isolated = goose_ir::GlobalContext::isolated().build();
        let _scope = isolated.enter();
        let stage_probe = stage.clone();
        let worker_probe = worker.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        goose_vector::install_wire_chunk_compression(Arc::new(ObservedCodec {
            codec: codec.clone(),
            observe: Box::new(move |decoding| {
                assert!(decoding);
                assert_eq!(worker_probe.reserved_bytes(), expected_hot);
                assert_eq!(stage_probe.reserved_bytes(), expected_stage);
                counter.fetch_add(1, Ordering::Relaxed);
            }),
        }));
        assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, 1);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(worker.reserved_bytes(), 0);
        assert_eq!(stage.reserved_bytes(), 0);
    }
    drop(disk);
    std::fs::remove_dir(root).unwrap();
}

#[test]
fn local_ready_batch_keeps_the_shared_hot_charge_until_handoff() {
    let worker = MemoryPool::new(1 << 20);
    let stage = MemoryPool::new(1);
    let inbox = WorkerInbox::with_pool(worker.clone());
    inbox.open(1);
    inbox.push_local(1, 3, 0, vec![batch(9)], 1 << 20).unwrap();
    let charged = worker.reserved_bytes();
    let snapshot = {
        let guard = inbox.inner.lock();
        guard.jobs[&1].exchanges[&3].buckets[&0].entries[0].clone()
    };
    let mut ready = snapshot.decode(&stage, &AtomicBool::new(false)).unwrap();
    inbox.clear(1).unwrap();
    assert!(charged > 0);
    assert_eq!(worker.reserved_bytes(), charged);
    assert_eq!(stage.reserved_bytes(), 0);
    assert_eq!(
        ready.pop_front().unwrap().into_batch().get_row(0),
        batch(9).get_row(0)
    );
    assert_eq!(worker.reserved_bytes(), 0);
}

#[test]
fn drain_keeps_earlier_hot_wire_charged_while_encoding_later_batches() {
    goose_io::ensure_wire_chunk_compression();
    let codec = goose_vector::source::wire_chunk_compression().unwrap();
    let worker = MemoryPool::new(1 << 20);
    let inbox = WorkerInbox::with_pool(worker.clone());
    let wire = encode_row_vector_chunk(&[batch(7)]);
    let pointer = wire.as_ptr();
    let charged = wire_chunk_cost(wire.capacity());
    inbox.open(1);
    assert!(inbox.push_wire(1, 3, 0, wire, 1 << 20).unwrap());
    inbox
        .push_local(1, 3, 1, vec![large_batch()], 1 << 20)
        .unwrap();
    let isolated = goose_ir::GlobalContext::isolated().build();
    let _scope = isolated.enter();
    let observed = Arc::new(AtomicBool::new(false));
    let seen = observed.clone();
    let pool = worker.clone();
    goose_vector::install_wire_chunk_compression(Arc::new(ObservedCodec {
        codec,
        observe: Box::new(move |decoding| {
            assert!(!decoding);
            // The earlier hot wire stays charged, and so does the encoder repacking the batch.
            assert!(pool.reserved_bytes() > charged);
            seen.store(true, Ordering::Release);
        }),
    }));
    let frames = inbox
        .drain_exchange_wire_chunks_with_policy(1, 3, crate::ShuffleColumnEncoding::OFF)
        .unwrap();
    assert!(observed.load(Ordering::Acquire));
    assert_eq!(frames[0].1.as_ptr(), pointer);
    assert_eq!(frames.len(), 2);
    assert_eq!(worker.reserved_bytes(), 0);
}

#[cfg(target_os = "linux")]
#[test]
fn paused_consumers_do_not_pin_a_descriptor_per_sealed_run() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let disk = Arc::new(DiskSpillRuntime::new(&root));
    let inbox = WorkerInbox::default();
    inbox.open_with_spill(1, Some(disk.clone()));
    let wire = encode_row_vector_chunk(&[batch(7)]);
    for round in 1..=8 {
        for bucket in 0..4 {
            for _ in 0..32 {
                assert!(inbox.push_wire(1, 7, bucket, wire.clone(), 1).unwrap());
            }
        }
        assert!(disk.files_created() >= round * 4);
        let open = std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
            .filter(|path| {
                path.starts_with(disk.query_dir())
                    && path.extension().is_some_and(|ext| ext == "gsf")
            })
            .count();
        assert!(open <= 4, "{open} descriptors after round {round}");
    }
    let chunks = inbox.drain_exchange_wire_chunks(1, 7).unwrap();
    assert_eq!(chunks.len(), 4 * 8 * 32);
    assert!(chunks.iter().all(|(_, bytes)| *bytes == wire));
    inbox.clear(1).unwrap();
    drop(disk);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn draining_a_spilled_exchange_charges_the_worker_pool() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let disk = Arc::new(DiskSpillRuntime::new(&root));
    let pool = MemoryPool::new(16 * 1024);
    let inbox = Arc::new(WorkerInbox::with_pool(pool.clone()));
    inbox.open_with_spill(1, Some(disk.clone()));
    let large = encode_row_vector_chunk(&(0..4_096).map(batch).collect::<Vec<_>>());
    assert!(large.len() > 16 * 1024);
    assert!(inbox.push_wire(1, 7, 0, large, 1).unwrap());
    assert_eq!(disk.files_created(), 1);
    assert_eq!(pool.reserved_bytes(), 0);
    // Reading the spilled chunk back would exceed the worker limit, so the drain must fail
    // with a memory error rather than load it outside the pool.
    let err = inbox.drain_exchange_wire_chunks(1, 7).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 0);
    inbox.clear(1).unwrap();
    drop(disk);
    std::fs::remove_dir_all(root).unwrap();
}

fn ints(start: i64, rows: usize) -> RowVector {
    let values: Vec<_> = (start..start + rows as i64)
        .map(ScalarValue::Int64)
        .collect();
    RowVector::new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &values).unwrap(),
        )],
    )
    .unwrap()
}

/// A stage's stateful operator holds almost the whole worker budget. Decoding hot and
/// spilled shuffle input must spill that operator through the job's arbiter rather than
/// fail with a `ShuffleDecode` memory error.
#[test]
fn shuffle_decode_spills_a_job_operator_instead_of_failing() {
    use crate::metrics::OperatorMetrics;
    use crate::operators::hash_join::spill::GraceBuildCollector;
    use crate::spill_arbiter::SpillConsumer;

    const LIMIT: usize = 512 << 10;
    const ROWS: usize = 2048;
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let disk = Arc::new(DiskSpillRuntime::new(&dir));
    for shared in [false, true] {
        let inbox = Arc::new(WorkerInbox::with_pool(MemoryPool::new(1 << 20)));
        inbox.open_with_spill(1, Some(disk.clone()));
        let spilled_before = disk.bytes_spilled();
        let mut decode = 0;
        for chunk in 0..6 {
            let wire = encode_row_vector_chunk(&[ints(chunk * ROWS as i64, ROWS)]);
            decode = decode.max(goose_vector::row_vector_chunk_decode_reservation(&wire).unwrap());
            // Alternate resident chunks with chunks spilled on arrival.
            let hot_limit = if chunk % 2 == 0 { 1 << 20 } else { 1 };
            assert!(inbox.push_wire(1, 7, 0, wire, hot_limit).unwrap());
        }
        assert!(disk.bytes_spilled() > spilled_before);

        let root = MemoryPool::new(LIMIT);
        let arbiter = inbox.job_spill_arbiter(1, LIMIT).unwrap();
        assert!(Arc::ptr_eq(
            &arbiter,
            &inbox.job_spill_arbiter(1, 1).unwrap()
        ));
        let stage = root.child_with_arbiter(LIMIT, arbiter.clone());
        let operators = stage.child(LIMIT);
        let execution = MemoryPool::for_execution(Some(&operators), None);
        assert!(Arc::ptr_eq(&execution.spill_arbiter, &arbiter));

        let scratch = Arc::new(DiskSpillRuntime::new(&dir));
        let collector = Arc::new(GraceBuildCollector::new(
            vec![goose_ir::col("x")],
            scratch.clone(),
            OperatorMetrics::new_arc(),
            Some(execution.clone()),
            1,
            1,
        ));
        let registration = execution.spill_arbiter.register(&collector);
        let mut next = 1 << 40;
        while root.available_bytes() >= decode {
            assert_eq!(scratch.bytes_spilled(), 0, "the victim must stay resident");
            collector.ingest_batch(ints(next, 256)).unwrap();
            next += 256;
        }
        assert!(collector.reclaimable_bytes() > LIMIT / 2);
        assert_eq!(scratch.bytes_spilled(), 0);

        let stream = inbox
            .open_stream(1, 7, None, shared, stage.clone())
            .unwrap();
        let mut values = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.active_rows() {
                let ScalarValue::Int64(value) = batch.column(0).get_scalar(row) else {
                    panic!("expected an integer")
                };
                values.push(value);
            }
        }
        assert_eq!(values, (0..6 * ROWS as i64).collect::<Vec<_>>());
        assert!(scratch.bytes_spilled() > 0);
        assert_eq!(collector.reclaimable_bytes(), 0);
        drop((stream, registration, collector));
        assert_eq!(root.reserved_bytes(), 0);
        inbox.clear(1).unwrap();
        assert!(inbox.job_spill_arbiter(1, LIMIT).is_none());
    }
    drop(disk);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Concurrent readers decode distinct entries outside the cursor lock. Every row is
/// delivered once, and a reader sees EOF only after the others have published theirs.
#[test]
fn concurrent_shared_readers_deliver_every_batch_once() {
    let inbox = Arc::new(WorkerInbox::with_pool(MemoryPool::new(64 << 20)));
    inbox.open(1);
    for chunk in 0..64 {
        let wire = encode_row_vector_chunk(&[ints(chunk * 100, 50), ints(chunk * 100 + 50, 50)]);
        assert!(inbox.push_wire(1, 7, 0, wire, 64 << 20).unwrap());
    }
    let stage = MemoryPool::new(64 << 20);
    let stream = inbox.open_stream(1, 7, None, true, stage.clone()).unwrap();
    let rows = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut local = Vec::new();
                while let Some(batch) = stream.next_batch().unwrap() {
                    let ScalarValue::Int64(first) = batch.column(0).get_scalar(0) else {
                        panic!("expected an integer")
                    };
                    local.push(first);
                }
                rows.lock().extend(local);
            });
        }
    });
    let mut rows = rows.into_inner();
    rows.sort_unstable();
    assert_eq!(rows, (0..128).map(|i| i * 50).collect::<Vec<_>>());
    // A single reader observes the exact entry order.
    let ordered = inbox.open_stream(1, 7, None, true, stage.clone()).unwrap();
    let mut firsts = Vec::new();
    while let Some(batch) = ordered.next_batch().unwrap() {
        let ScalarValue::Int64(first) = batch.column(0).get_scalar(0) else {
            panic!("expected an integer")
        };
        firsts.push(first);
    }
    assert_eq!(firsts, (0..128).map(|i| i * 50).collect::<Vec<_>>());
    drop((stream, ordered));
    assert_eq!(stage.reserved_bytes(), 0);
    inbox.clear(1).unwrap();
}
