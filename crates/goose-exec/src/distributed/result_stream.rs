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

use std::io;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_vector::GooseFrame;
use goose_vector::QueryDeadline;
use goose_vector::RowVectorChunkEncoder;
use goose_vector::decode_row_vector_chunk;
use goose_vector::row_vector_chunk_decode_reservation;
use parking_lot::Mutex;

use super::DistributedError;
use super::protocol::ChunkPayload;
use super::protocol::WireMessage;
use super::transport::read_frame_bounded;
use super::transport::tunnel::TunnelResultChannel;
use super::transport::write_frame;
use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::engine::RootOutput;

const TARGET_BYTES: usize = 1 << 20;

pub(super) fn deliver(
    sink: &RootOutput,
    pool: Arc<MemoryPool>,
    bytes: ChunkPayload,
) -> exn::Result<(), DistributedError> {
    let needed =
        row_vector_chunk_decode_reservation(&bytes).map_err(DistributedError::from_vector)?;
    let mut charge = MemoryReservation::new(Some(pool), "Root result decode");
    charge
        .try_grow(needed)
        .map_err(DistributedError::from_exec)?;
    let batches = decode_row_vector_chunk(&bytes).map_err(DistributedError::from_vector)?;
    // Mounted vectors now own their buffers. A paused consumer must not hold
    // host-wide ingress bytes or transient decompression headroom.
    drop(bytes);
    charge
        .try_resize(crate::memory_pool::estimate_batches_bytes(&batches))
        .map_err(DistributedError::from_exec)?;
    for batch in batches {
        if batch.active_rows() != 0 {
            sink(batch).map_err(DistributedError::from_exec)?;
        }
    }
    Ok(())
}

/// Transport sink for streaming root stage result batches back to the coordinator.
pub(super) enum ResultChannel {
    Tcp(TcpStream),
    Tunnel(TunnelResultChannel),
}

impl ResultChannel {
    fn send_batch(&mut self, msg: &WireMessage) -> exn::Result<(), DistributedError> {
        match self {
            Self::Tcp(socket) => write_frame(socket, msg).inspect_err(|_| {
                // The length prefix or any prefix of the body may be on the
                // wire. Forbid the stage handler from appending a terminal frame.
                let _ = socket.shutdown(Shutdown::Both);
            }),
            Self::Tunnel(channel) => channel.send_batch(msg),
        }
    }

    fn wait_credit(&mut self, cancelled: &AtomicBool) -> exn::Result<(), DistributedError> {
        match self {
            Self::Tcp(socket) => wait_credit(socket, cancelled),
            Self::Tunnel(channel) => channel.wait_credit(cancelled),
        }
    }
}

/// One outstanding packet per root fragment. The response doubles as credit for
/// its successor, so the worker stops pulling while the consumer processes it.
pub(super) fn sender(
    channel: ResultChannel,
    cancelled: Arc<AtomicBool>,
    pool: Arc<MemoryPool>,
    column_encoding_policy: crate::ShuffleColumnEncoding,
) -> RootOutput {
    let channel = Mutex::new(channel);
    Arc::new(move |batch| {
        let mut channel = channel.lock();
        let mut offset = 0;
        while offset < batch.num_rows {
            let mut count = batch.num_rows - offset;
            let mut charge = MemoryReservation::new(Some(pool.clone()), "Root result encode");
            let bytes = loop {
                let slice = if count == batch.num_rows {
                    batch.clone()
                } else {
                    batch.slice(offset, count)
                };
                if slice.active_rows() == 0 {
                    break None;
                }
                let (allowed_encodings, forced_encoding) =
                    column_encoding_policy.chunk_options(true);
                let workspace = GooseFrame::encode_workspace_bound_with_options(
                    &slice,
                    goose_vector::FrameEncodeOptions {
                        allowed_encodings,
                        forced_encoding,
                    },
                )
                .saturating_add(8);
                // A dictionary may own large unused values even in a small
                // logical slice. Narrow the slice before allocating its frame.
                if count > 1 && workspace > 8 * TARGET_BYTES {
                    count = count.div_ceil(2);
                    continue;
                }
                if let Err(error) = charge.try_resize(workspace) {
                    if count == 1 {
                        return Err(error);
                    }
                    count = count.div_ceil(2);
                    continue;
                }
                let mut encoder =
                    RowVectorChunkEncoder::with_options(goose_vector::ChunkEncodeOptions {
                        allowed_encodings,
                        forced_encoding,
                        block_compress: false,
                        skip_chunk_lz4_when_covered: !allowed_encodings.is_empty(),
                    });
                encoder.try_push(&slice).map_err(ExecError::from_vector)?;
                charge.try_resize(encoder.capacity_bytes())?;
                let compress = charge
                    .try_grow(encoder.encoded_bytes().saturating_mul(3))
                    .is_ok();
                let compress = encoder.should_compress_chunk(compress);
                let bytes = encoder.finish_maybe_compressed(compress);
                charge.try_resize(bytes.capacity())?;
                if count == 1 || bytes.len() <= TARGET_BYTES {
                    break Some(bytes);
                }
                count = count.div_ceil(2);
            };
            offset += count;
            let Some(bytes) = bytes else { continue };
            let result = channel
                .send_batch(&WireMessage::StageResultBatch {
                    bytes: bytes.into(),
                })
                .and_then(|()| channel.wait_credit(&cancelled));
            if let Err(error) = result {
                cancelled.store(true, Ordering::Release);
                return Err(ExecError::from_distributed(error));
            }
        }
        Ok(())
    })
}

fn wait_credit(
    stream: &mut TcpStream,
    cancelled: &AtomicBool,
) -> exn::Result<(), DistributedError> {
    loop {
        if cancelled.load(Ordering::Acquire) || QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(DistributedError::cancelled("Root result stream cancelled"));
        }
        stream
            .set_read_timeout(Some(Duration::from_millis(50)))
            .map_err(|e| DistributedError::transport(e.to_string()))?;
        match stream.peek(&mut [0]) {
            Ok(0) => exn::bail!(DistributedError::cancelled(
                "Root result consumer disconnected"
            )),
            Ok(_) => break,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::TimedOut
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => exn::bail!(DistributedError::transport(e.to_string())),
        }
    }
    match read_frame_bounded(stream, 1, Duration::from_secs(5)).inspect_err(|_| {
        let _ = stream.shutdown(Shutdown::Both);
    })? {
        WireMessage::ResultCredit => Ok(()),
        WireMessage::StopResultStream => {
            Err(DistributedError::cancelled("Root result consumer stopped").into())
        }
        _ => {
            let _ = stream.shutdown(Shutdown::Both);
            Err(DistributedError::data_corruption("Unexpected root result acknowledgement").into())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::mpsc::sync_channel;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn root_decode_releases_network_bytes_before_delivering_and_skips_empty_batches() {
        struct Network(Vec<u8>, Arc<AtomicBool>);
        impl AsRef<[u8]> for Network {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
        impl Drop for Network {
            fn drop(&mut self) {
                self.1.store(true, Ordering::Release);
            }
        }
        let released = Arc::new(AtomicBool::new(false));
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let data = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(3), 128))],
        )
        .unwrap();
        let bytes = goose_vector::encode_row_vector_chunk(&[data.slice(0, 0), data]);
        let owner = ChunkPayload::from_owner(Network(bytes, released.clone()));
        let sink: RootOutput = Arc::new(move |batch| {
            assert!(released.load(Ordering::Acquire));
            assert_eq!(batch.active_rows(), 128);
            Ok(())
        });
        let pool = MemoryPool::new(16 << 20);
        deliver(&sink, pool.clone(), owner).unwrap();
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn malformed_root_credit_closes_the_writer_before_its_terminal_frame() {
        use std::io::Read;
        use std::io::Write;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut consumer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (worker, _) = listener.accept().unwrap();
        let producer = std::thread::spawn(move || {
            let mut terminal = worker.try_clone().unwrap();
            let sink = sender(
                ResultChannel::Tcp(worker),
                Arc::default(),
                MemoryPool::new(1 << 20),
                crate::ShuffleColumnEncoding::OFF,
            );
            let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
            let batch = RowVector::new(
                schema,
                vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 1))],
            )
            .unwrap();
            let error = sink(batch).unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
            assert!(
                write_frame(
                    &mut terminal,
                    &WireMessage::error(error.code, error.message.clone())
                )
                .is_err()
            );
        });
        assert!(matches!(
            read_frame_bounded(&mut consumer, 1 << 20, Duration::from_secs(3)).unwrap(),
            WireMessage::StageResultBatch { .. }
        ));
        // A credit frame has one byte of payload. Leave a partial two-byte
        // control frame in the socket and verify the failed lane sends nothing.
        consumer.write_all(&[2, 0, 0, 0, 77]).unwrap();
        producer.join().unwrap();
        let read = consumer.read(&mut [0]);
        assert!(
            matches!(read, Ok(0))
                || read.is_err_and(|e| e.kind() == io::ErrorKind::ConnectionReset)
        );
    }

    #[test]
    fn root_credit_is_returned_by_the_consumer_and_stop_wakes_the_worker() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut consumer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (worker, _) = listener.accept().unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = cancelled.clone();
        let (sent, completed) = sync_channel(1);
        let producer = std::thread::spawn(move || {
            let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
            let batch = RowVector::new(
                schema,
                vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 32))],
            )
            .unwrap();
            let send = sender(
                ResultChannel::Tcp(worker),
                flag,
                MemoryPool::new(1 << 20),
                crate::ShuffleColumnEncoding::OFF,
            );
            send(batch.clone()).unwrap();
            sent.send(()).unwrap();
            send(batch).unwrap_err().code
        });
        let next = |socket: &mut TcpStream| {
            assert!(matches!(
                read_frame_bounded(socket, 1 << 20, Duration::from_secs(3)).unwrap(),
                WireMessage::StageResultBatch { .. }
            ));
        };
        next(&mut consumer);
        assert!(completed.try_recv().is_err());
        write_frame(&mut consumer, &WireMessage::ResultCredit).unwrap();
        completed.recv_timeout(Duration::from_secs(3)).unwrap();
        next(&mut consumer);
        write_frame(&mut consumer, &WireMessage::StopResultStream).unwrap();
        assert_eq!(producer.join().unwrap(), goose_ir::ErrorCode::Cancelled);
        assert!(cancelled.load(Ordering::Acquire));
    }
}
