use crate::protocol::{Frame, Parser, ProtocolError};
use bytes::BytesMut;
use std::{
    io,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use thiserror::Error;
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{self, MissedTickBehavior},
};

const DEFAULT_BUFFER_CAPACITY: usize = 16 * 1024;
const SYNC_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendFsync {
    Always,
    EverySecond,
    No,
}

#[derive(Debug, Error)]
pub enum AofError {
    #[error("AOF I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid RESP in AOF: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("AOF queue capacity must be greater than zero")]
    InvalidQueueCapacity,
    #[error("AOF writer channel is closed")]
    WriterClosed,
    #[error("AOF writer stopped before acknowledging an append")]
    WriterStopped,
    #[error("AOF writer failed: {0}")]
    WriterFailure(String),
    #[error("AOF ends with an incomplete RESP frame")]
    TruncatedLog,
    #[error("AOF replay command failed at frame {0}")]
    ReplayCommandFailed(usize),
}

pub struct AofWriter;

impl AofWriter {
    pub async fn start(
        path: impl AsRef<Path>,
        policy: AppendFsync,
        queue_capacity: usize,
    ) -> Result<(AofWriterHandle, JoinHandle<Result<(), AofError>>), AofError> {
        if queue_capacity == 0 {
            return Err(AofError::InvalidQueueCapacity);
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await?;
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let writer_task = tokio::spawn(run_writer(file, receiver, policy));

        Ok((AofWriterHandle { sender, policy }, writer_task))
    }
}

#[derive(Clone)]
pub struct AofWriterHandle {
    sender: mpsc::Sender<AppendRequest>,
    policy: AppendFsync,
}

impl AofWriterHandle {
    pub async fn append(&self, frame: &Frame) -> Result<(), AofError> {
        let mut encoded = BytesMut::new();
        frame.encode(&mut encoded);
        let (acknowledgement, acknowledgement_rx) = match self.policy {
            AppendFsync::Always => {
                let (sender, receiver) = oneshot::channel();
                (Some(sender), Some(receiver))
            }
            AppendFsync::EverySecond | AppendFsync::No => (None, None),
        };

        self.sender
            .send(AppendRequest {
                bytes: encoded.freeze(),
                acknowledgement,
            })
            .await
            .map_err(|_| AofError::WriterClosed)?;

        if let Some(receiver) = acknowledgement_rx {
            match receiver.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(AofError::WriterFailure(error)),
                Err(_) => Err(AofError::WriterStopped),
            }
        } else {
            Ok(())
        }
    }
}

struct AppendRequest {
    bytes: bytes::Bytes,
    acknowledgement: Option<oneshot::Sender<Result<(), String>>>,
}

async fn run_writer(
    mut file: File,
    mut receiver: mpsc::Receiver<AppendRequest>,
    policy: AppendFsync,
) -> Result<(), AofError> {
    let mut sync_interval = time::interval(SYNC_INTERVAL);
    sync_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut pending = Vec::new();

    loop {
        let request = if policy == AppendFsync::EverySecond {
            tokio::select! {
                request = receiver.recv() => request,
                _ = sync_interval.tick() => {
                    file.sync_data().await?;
                    continue;
                }
            }
        } else {
            receiver.recv().await
        };

        let Some(request) = request else {
            break;
        };

        pending.push(request);
        while let Ok(request) = receiver.try_recv() {
            pending.push(request);
        }

        let mut batch = BytesMut::new();
        for request in &pending {
            batch.extend_from_slice(&request.bytes);
        }

        let write_result = async {
            file.write_all(&batch).await?;
            file.flush().await?;
            if policy == AppendFsync::Always {
                file.sync_data().await?;
            }
            Ok::<(), io::Error>(())
        }
        .await;

        match write_result {
            Ok(()) => {
                for request in pending.drain(..) {
                    if let Some(acknowledgement) = request.acknowledgement {
                        let _ = acknowledgement.send(Ok(()));
                    }
                }
            }
            Err(error) => {
                let message = error.to_string();
                for request in pending.drain(..) {
                    if let Some(acknowledgement) = request.acknowledgement {
                        let _ = acknowledgement.send(Err(message.clone()));
                    }
                }
                return Err(AofError::Io(error));
            }
        }
    }

    file.flush().await?;
    if policy != AppendFsync::No {
        file.sync_data().await?;
    }
    Ok(())
}

pub async fn replay(
    path: impl AsRef<Path>,
    mut apply: impl FnMut(Frame) -> Frame,
) -> Result<usize, AofError> {
    let mut file = match File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(AofError::Io(error)),
    };
    let mut buffer = BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY);
    let mut applied = 0;

    loop {
        let read = file.read_buf(&mut buffer).await?;
        while let Some(frame) = Parser::parse(&mut buffer)? {
            let response = apply(frame);
            if matches!(response, Frame::Error(_)) {
                return Err(AofError::ReplayCommandFailed(applied + 1));
            }
            applied += 1;
        }

        if read == 0 {
            break;
        }
    }

    if !buffer.is_empty() {
        return Err(AofError::TruncatedLog);
    }

    Ok(applied)
}

#[cfg(test)]
mod tests {
    use super::{replay, AofError, AofWriter, AppendFsync};
    use crate::protocol::Frame;
    use bytes::Bytes;
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };
    use tokio::fs;

    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

    fn temporary_path(label: &str) -> PathBuf {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "rudis-aof-{label}-{}-{sequence}.resp",
            std::process::id(),
        ))
    }

    fn command(name: &'static [u8], key: &'static [u8], value: &'static [u8]) -> Frame {
        Frame::Array(Some(vec![
            Frame::BulkString(Some(Bytes::from_static(name))),
            Frame::BulkString(Some(Bytes::from_static(key))),
            Frame::BulkString(Some(Bytes::from_static(value))),
        ]))
    }

    #[tokio::test]
    async fn always_policy_acknowledges_after_append_and_replay_reads_frames_in_order() {
        let path = temporary_path("always");
        let (writer, task) = AofWriter::start(&path, AppendFsync::Always, 8)
            .await
            .unwrap();
        let first = command(b"SET", b"one", b"1");
        let second = command(b"SET", b"two", b"2");
        writer.append(&first).await.unwrap();
        writer.append(&second).await.unwrap();
        drop(writer);
        task.await.unwrap().unwrap();

        let mut replayed = Vec::new();
        let count = replay(&path, |frame| {
            replayed.push(frame);
            Frame::SimpleString(Bytes::from_static(b"OK"))
        })
        .await
        .unwrap();
        assert_eq!(count, 2);
        assert_eq!(replayed, vec![first, second]);
        fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn every_second_and_no_policies_flush_queued_frames_on_shutdown() {
        for (label, policy) in [
            ("every-second", AppendFsync::EverySecond),
            ("no", AppendFsync::No),
        ] {
            let path = temporary_path(label);
            let (writer, task) = AofWriter::start(&path, policy, 8).await.unwrap();
            writer
                .append(&command(b"SET", b"key", b"value"))
                .await
                .unwrap();
            drop(writer);
            task.await.unwrap().unwrap();

            let mut replayed = 0;
            assert_eq!(
                replay(&path, |_| {
                    replayed += 1;
                    Frame::SimpleString(Bytes::from_static(b"OK"))
                })
                .await
                .unwrap(),
                1
            );
            assert_eq!(replayed, 1);
            fs::remove_file(path).await.unwrap();
        }
    }

    #[tokio::test]
    async fn replay_accepts_a_missing_file_and_rejects_a_truncated_frame() {
        let missing = temporary_path("missing");
        assert_eq!(
            replay(&missing, |_| Frame::SimpleString(Bytes::from_static(b"OK")))
                .await
                .unwrap(),
            0
        );

        let truncated = temporary_path("truncated");
        fs::write(&truncated, b"$4\r\nabc").await.unwrap();
        assert!(matches!(
            replay(&truncated, |_| Frame::SimpleString(Bytes::from_static(
                b"OK"
            )))
            .await,
            Err(AofError::TruncatedLog)
        ));
        fs::remove_file(truncated).await.unwrap();
    }

    #[tokio::test]
    async fn replay_rejects_commands_that_return_resp_errors() {
        let path = temporary_path("rejected");
        let (writer, task) = AofWriter::start(&path, AppendFsync::No, 4).await.unwrap();
        writer
            .append(&command(b"BAD", b"key", b"value"))
            .await
            .unwrap();
        drop(writer);
        task.await.unwrap().unwrap();

        let result = replay(&path, |_| {
            Frame::Error(Bytes::from_static(b"ERR bad command"))
        })
        .await;
        assert!(matches!(result, Err(AofError::ReplayCommandFailed(1))));
        fs::remove_file(path).await.unwrap();
    }
}
