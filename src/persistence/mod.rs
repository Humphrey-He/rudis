use crate::{
    protocol::{Frame, Parser, ProtocolError},
    replication::{LogEntryKind, LogPosition, NodeId, NodeIdentity, ReplicationLogEntry},
    storage::{AofSnapshotEntry, DataValue, ShardedDb},
};
use bytes::{Bytes, BytesMut};
use parking_lot::Mutex as ParkingMutex;
use std::{
    collections::HashSet,
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufWriter},
    sync::{mpsc, oneshot, Mutex, OwnedMutexGuard},
    task::JoinHandle,
    time::{self, MissedTickBehavior},
};

const DEFAULT_BUFFER_CAPACITY: usize = 16 * 1024;
const REWRITE_IO_BUFFER_CAPACITY: usize = 64 * 1024;
const SYNC_INTERVAL: Duration = Duration::from_secs(1);
const REPLICATION_MAGIC: &[u8; 8] = b"RUDIS-RL";
const IDENTITY_MAGIC: &[u8; 8] = b"RUDIS-ID";
static IDENTITY_TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static REPLICATION_TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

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
    #[error("AOF rewrite is already in progress")]
    RewriteAlreadyInProgress,
    #[error("AOF rewrite failed: {0}")]
    RewriteFailed(String),
    #[error("AOF backup failed: {0}")]
    BackupFailed(String),
    #[error("AOF backup size mismatch: expected {expected} bytes, copied {copied} bytes")]
    BackupSizeMismatch { expected: u64, copied: u64 },
}

#[derive(Debug, Error)]
pub enum ReplicationPersistenceError {
    #[error("replication persistence I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid replication persistence format")]
    InvalidFormat,
    #[error("replication log validation failed: {0}")]
    LogValidation(#[from] crate::replication::ReplicationError),
    #[error("node identity incarnation regressed from {existing} to {incoming}")]
    IncarnationRegression { existing: u64, incoming: u64 },
    #[error("requested cluster id does not match the persisted node identity")]
    ClusterMismatch,
    #[error("node identity incarnation exhausted")]
    IncarnationExhausted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicationLogCheckpoint {
    pub last: Option<LogPosition>,
    pub entries: usize,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AofRewriteStatus {
    pub enabled: bool,
    pub file_size_bytes: u64,
    pub rewriting: bool,
    pub last_rewrite_duration_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AofReplayDiagnostics {
    pub file_size_bytes: u64,
    pub valid_bytes: u64,
    pub frame_count: usize,
    pub repaired_tail_bytes: u64,
    pub elapsed_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AofCheckpoint {
    pub file_size_bytes: u64,
    pub frame_count: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AofRecoveryState {
    #[default]
    Ready,
    Checkpointing,
    Rewriting,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AofRecoveryStatus {
    pub state: AofRecoveryState,
    pub last_checkpoint: Option<AofCheckpoint>,
    pub last_replay: Option<AofReplayDiagnostics>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AofValidationStatus {
    Valid,
    IncompleteTail { bytes: u64 },
    ProtocolCorruption { offset: u64, error: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AofValidationReport {
    pub file_size_bytes: u64,
    pub valid_bytes: u64,
    pub frame_count: usize,
    pub elapsed_ms: u64,
    pub status: AofValidationStatus,
}

impl AofValidationReport {
    pub fn is_valid(&self) -> bool {
        matches!(self.status, AofValidationStatus::Valid)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AofBackupDiagnostics {
    pub source_file_size_bytes: u64,
    pub backup_file_size_bytes: u64,
    pub elapsed_ms: u64,
}

struct AofSharedState {
    rewriting: AtomicBool,
    file_size_bytes: AtomicU64,
    has_last_rewrite: AtomicBool,
    last_rewrite_duration_ms: AtomicU64,
    rewrite_base_keys: ParkingMutex<HashSet<Bytes>>,
    rewrite_capture_lock: Mutex<()>,
    frame_count: AtomicU64,
    recovery_status: ParkingMutex<AofRecoveryStatus>,
}

impl AofSharedState {
    fn status(&self) -> AofRewriteStatus {
        AofRewriteStatus {
            enabled: true,
            file_size_bytes: self.file_size_bytes.load(Ordering::Relaxed),
            rewriting: self.rewriting.load(Ordering::Acquire),
            last_rewrite_duration_ms: self
                .has_last_rewrite
                .load(Ordering::Acquire)
                .then(|| self.last_rewrite_duration_ms.load(Ordering::Relaxed)),
        }
    }

    fn record_rewrite_duration(&self, started: Instant) {
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last_rewrite_duration_ms
            .store(duration_ms, Ordering::Relaxed);
        self.has_last_rewrite.store(true, Ordering::Release);
    }
}

struct RewriteLifecycleGuard {
    shared: Arc<AofSharedState>,
    started: Option<Instant>,
}

struct AofRenameOutcome {
    // The rename has completed even when syncing the parent directory fails.
    parent_sync_error: Option<io::Error>,
}

impl RewriteLifecycleGuard {
    fn new(shared: Arc<AofSharedState>) -> Self {
        Self {
            shared,
            started: None,
        }
    }

    fn begin(&mut self) {
        self.shared.rewrite_base_keys.lock().clear();
        self.started = Some(Instant::now());
        self.shared.rewriting.store(true, Ordering::Release);
    }

    fn finish(&mut self) {
        self.shared.rewriting.store(false, Ordering::Release);
        self.shared.rewrite_base_keys.lock().clear();
        if let Some(started) = self.started.take() {
            self.shared.record_rewrite_duration(started);
        }
    }
}

impl Drop for RewriteLifecycleGuard {
    fn drop(&mut self) {
        self.finish();
    }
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

        let path = path.as_ref().to_owned();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .await?;
        let replay_diagnostics = scan_and_repair_tail(&mut file, |_, _| Ok(())).await?;
        let shared = Arc::new(AofSharedState {
            rewriting: AtomicBool::new(false),
            file_size_bytes: AtomicU64::new(file.metadata().await?.len()),
            has_last_rewrite: AtomicBool::new(false),
            last_rewrite_duration_ms: AtomicU64::new(0),
            rewrite_base_keys: ParkingMutex::new(HashSet::new()),
            rewrite_capture_lock: Mutex::new(()),
            frame_count: AtomicU64::new(
                u64::try_from(replay_diagnostics.frame_count).unwrap_or(u64::MAX),
            ),
            recovery_status: ParkingMutex::new(AofRecoveryStatus {
                state: AofRecoveryState::Ready,
                last_checkpoint: None,
                last_replay: Some(replay_diagnostics),
            }),
        });
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let writer_task = tokio::spawn(run_writer(
            file,
            receiver,
            policy,
            Arc::clone(&shared),
            path.clone(),
        ));

        Ok((
            AofWriterHandle {
                sender,
                policy,
                path: Arc::new(path),
                shared,
            },
            writer_task,
        ))
    }
}

#[derive(Clone)]
pub struct AofWriterHandle {
    sender: mpsc::Sender<WriterRequest>,
    policy: AppendFsync,
    path: Arc<PathBuf>,
    shared: Arc<AofSharedState>,
}

impl AofWriterHandle {
    pub fn rewrite_status(&self) -> AofRewriteStatus {
        self.shared.status()
    }

    pub fn recovery_status(&self) -> AofRecoveryStatus {
        *self.shared.recovery_status.lock()
    }

    pub async fn checkpoint(&self) -> Result<AofCheckpoint, AofError> {
        let (acknowledgement, acknowledgement_rx) = oneshot::channel();
        self.sender
            .send(WriterRequest::Checkpoint { acknowledgement })
            .await
            .map_err(|_| AofError::WriterClosed)?;
        match acknowledgement_rx.await {
            Ok(Ok(checkpoint)) => Ok(checkpoint),
            Ok(Err(error)) => Err(AofError::WriterFailure(error)),
            Err(_) => Err(AofError::WriterStopped),
        }
    }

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
            .send(WriterRequest::Append(AppendRequest {
                bytes: encoded.freeze(),
                acknowledgement,
            }))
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

    pub async fn capture_rewrite_base(
        &self,
        database: &ShardedDb,
        keys: &[Bytes],
    ) -> Result<(), AofError> {
        if !self.shared.rewriting.load(Ordering::Acquire) || keys.is_empty() {
            return Ok(());
        }

        let _capture_guard = self.shared.rewrite_capture_lock.lock().await;
        if !self.shared.rewriting.load(Ordering::Acquire) {
            return Ok(());
        }

        let new_keys = {
            let captured_keys = self.shared.rewrite_base_keys.lock();
            keys.iter()
                .filter(|key| !captured_keys.contains(*key))
                .cloned()
                .collect::<Vec<_>>()
        };
        if new_keys.is_empty() {
            return Ok(());
        }

        let entries = new_keys
            .iter()
            .map(|key| {
                let frames = match database.aof_snapshot_key(key) {
                    Some(entry) => {
                        let mut frames =
                            vec![command_frame(&[Bytes::from_static(b"DEL"), key.clone()])];
                        frames.extend(snapshot_commands(entry));
                        frames
                    }
                    None => vec![command_frame(&[Bytes::from_static(b"DEL"), key.clone()])],
                };
                let encoded_frames = frames
                    .into_iter()
                    .map(|frame| {
                        let mut encoded = BytesMut::new();
                        frame.encode(&mut encoded);
                        encoded.freeze()
                    })
                    .collect();
                (key.clone(), encoded_frames)
            })
            .collect();
        let (acknowledgement, acknowledgement_rx) = oneshot::channel();
        self.sender
            .send(WriterRequest::CaptureRewriteBase {
                entries,
                acknowledgement,
            })
            .await
            .map_err(|_| AofError::WriterClosed)?;
        match acknowledgement_rx.await {
            Ok(Ok(())) => {
                if self.shared.rewriting.load(Ordering::Acquire) {
                    let mut captured_keys = self.shared.rewrite_base_keys.lock();
                    captured_keys.extend(new_keys);
                }
                Ok(())
            }
            Ok(Err(error)) => Err(AofError::WriterFailure(error)),
            Err(_) => Err(AofError::WriterStopped),
        }
    }

    pub async fn start_rewrite(
        &self,
        database: Arc<ShardedDb>,
        write_order: Arc<Mutex<()>>,
    ) -> Result<(), AofError> {
        let writer = self.clone();
        let (acknowledgement, acknowledgement_rx) = oneshot::channel();
        tokio::spawn(async move {
            match writer.begin_rewrite().await {
                Ok(()) => {
                    let _ = acknowledgement.send(Ok(()));
                    writer
                        .rewrite_snapshot_and_finish(database, write_order)
                        .await;
                }
                Err(error) => {
                    let _ = acknowledgement.send(Err(error));
                }
            }
        });
        acknowledgement_rx
            .await
            .map_err(|_| AofError::WriterStopped)?
    }

    async fn begin_rewrite(&self) -> Result<(), AofError> {
        let (acknowledgement, acknowledgement_rx) = oneshot::channel();
        self.sender
            .send(WriterRequest::BeginRewrite { acknowledgement })
            .await
            .map_err(|_| AofError::WriterClosed)?;
        match acknowledgement_rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) if error == "rewrite already in progress" => {
                Err(AofError::RewriteAlreadyInProgress)
            }
            Ok(Err(error)) => Err(AofError::WriterFailure(error)),
            Err(_) => Err(AofError::WriterStopped),
        }
    }

    async fn rewrite_snapshot_and_finish(
        &self,
        database: Arc<ShardedDb>,
        write_order: Arc<Mutex<()>>,
    ) {
        match write_rewrite_snapshot(&database, &self.path).await {
            Ok(temporary_path) => {
                let _write_barrier: OwnedMutexGuard<()> = write_order.lock_owned().await;
                if self.finish_rewrite(temporary_path.clone()).await.is_err() {
                    let _ = tokio::fs::remove_file(temporary_path).await;
                    let _ = self.abort_rewrite().await;
                }
            }
            Err(_) => {
                let _ = tokio::fs::remove_file(rewrite_temp_path(&self.path)).await;
                let _ = self.abort_rewrite().await;
            }
        }
    }

    async fn finish_rewrite(&self, temporary_path: PathBuf) -> Result<(), AofError> {
        let (acknowledgement, acknowledgement_rx) = oneshot::channel();
        self.sender
            .send(WriterRequest::FinishRewrite {
                temporary_path,
                acknowledgement,
            })
            .await
            .map_err(|_| AofError::WriterClosed)?;
        match acknowledgement_rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(AofError::RewriteFailed(error)),
            Err(_) => Err(AofError::WriterStopped),
        }
    }

    async fn abort_rewrite(&self) -> Result<(), AofError> {
        let (acknowledgement, acknowledgement_rx) = oneshot::channel();
        self.sender
            .send(WriterRequest::AbortRewrite { acknowledgement })
            .await
            .map_err(|_| AofError::WriterClosed)?;
        acknowledgement_rx
            .await
            .map_err(|_| AofError::WriterStopped)?
            .map_err(AofError::WriterFailure)
    }
}

struct AppendRequest {
    bytes: bytes::Bytes,
    acknowledgement: Option<oneshot::Sender<Result<(), String>>>,
}

enum WriterRequest {
    Append(AppendRequest),
    Checkpoint {
        acknowledgement: oneshot::Sender<Result<AofCheckpoint, String>>,
    },
    BeginRewrite {
        acknowledgement: oneshot::Sender<Result<(), String>>,
    },
    CaptureRewriteBase {
        entries: Vec<(Bytes, Vec<bytes::Bytes>)>,
        acknowledgement: oneshot::Sender<Result<(), String>>,
    },
    FinishRewrite {
        temporary_path: PathBuf,
        acknowledgement: oneshot::Sender<Result<(), String>>,
    },
    AbortRewrite {
        acknowledgement: oneshot::Sender<Result<(), String>>,
    },
}

async fn run_writer(
    mut file: File,
    mut receiver: mpsc::Receiver<WriterRequest>,
    policy: AppendFsync,
    shared: Arc<AofSharedState>,
    path: PathBuf,
) -> Result<(), AofError> {
    let mut sync_interval = time::interval(SYNC_INTERVAL);
    sync_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut pending = Vec::new();
    let mut rewrite_buffer: Option<Vec<bytes::Bytes>> = None;
    let mut rewrite_lifecycle = RewriteLifecycleGuard::new(Arc::clone(&shared));
    let mut pending_control = None;

    loop {
        let request = if let Some(request) = pending_control.take() {
            Some(request)
        } else if policy == AppendFsync::EverySecond {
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

        match request {
            WriterRequest::Append(request) => {
                pending.push(request);
                loop {
                    match receiver.try_recv() {
                        Ok(WriterRequest::Append(request)) => pending.push(request),
                        Ok(control) => {
                            pending_control = Some(control);
                            break;
                        }
                        Err(_) => break,
                    }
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
                        let batch_size = u64::try_from(batch.len()).unwrap_or(u64::MAX);
                        let _ = shared.file_size_bytes.try_update(
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                            |size| Some(size.saturating_add(batch_size)),
                        );
                        let batch_frames = u64::try_from(pending.len()).unwrap_or(u64::MAX);
                        let _ = shared.frame_count.try_update(
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                            |count| Some(count.saturating_add(batch_frames)),
                        );
                        if let Some(buffer) = &mut rewrite_buffer {
                            buffer.extend(pending.iter().map(|request| request.bytes.clone()));
                        }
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
            WriterRequest::Checkpoint { acknowledgement } => {
                {
                    let mut status = shared.recovery_status.lock();
                    status.state = AofRecoveryState::Checkpointing;
                }
                let checkpoint_result = async {
                    file.flush().await?;
                    file.sync_data().await?;
                    let replay_diagnostics =
                        scan_and_repair_tail(&mut file, |_, _| Ok(()))
                            .await
                            .map_err(|error| io::Error::other(error.to_string()))?;
                    if replay_diagnostics.repaired_tail_bytes > 0 {
                        file.sync_data().await?;
                    }
                    let checkpoint = AofCheckpoint {
                        file_size_bytes: replay_diagnostics.file_size_bytes,
                        frame_count: u64::try_from(replay_diagnostics.frame_count)
                            .unwrap_or(u64::MAX),
                    };
                    Ok::<(AofCheckpoint, AofReplayDiagnostics), io::Error>((
                        checkpoint,
                        replay_diagnostics,
                    ))
                }
                .await;
                let mut status = shared.recovery_status.lock();
                status.state = AofRecoveryState::Ready;
                match checkpoint_result {
                    Ok((checkpoint, replay_diagnostics)) => {
                        shared
                            .file_size_bytes
                            .store(checkpoint.file_size_bytes, Ordering::Relaxed);
                        shared
                            .frame_count
                            .store(checkpoint.frame_count, Ordering::Relaxed);
                        status.last_checkpoint = Some(checkpoint);
                        status.last_replay = Some(replay_diagnostics);
                        let _ = acknowledgement.send(Ok(checkpoint));
                    }
                    Err(error) => {
                        let _ = acknowledgement.send(Err(error.to_string()));
                    }
                }
            }
            WriterRequest::BeginRewrite { acknowledgement } => {
                if rewrite_buffer.is_some() {
                    let _ = acknowledgement.send(Err("rewrite already in progress".to_owned()));
                } else {
                    rewrite_buffer = Some(Vec::new());
                    rewrite_lifecycle.begin();
                    shared.recovery_status.lock().state = AofRecoveryState::Rewriting;
                    let _ = acknowledgement.send(Ok(()));
                }
            }
            WriterRequest::CaptureRewriteBase {
                entries,
                acknowledgement,
            } => {
                if let Some(buffer) = &mut rewrite_buffer {
                    for (_key, frames) in entries {
                        buffer.extend(frames);
                    }
                }
                let _ = acknowledgement.send(Ok(()));
            }
            WriterRequest::FinishRewrite {
                temporary_path,
                acknowledgement,
            } => {
                let Some(buffer) = rewrite_buffer.as_ref() else {
                    let _ = acknowledgement.send(Err("rewrite is not active".to_owned()));
                    continue;
                };
                let finish_result = async {
                    let mut temporary_file = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .append(true)
                        .open(&temporary_path)
                        .await?;
                    append_rewrite_buffer(&mut temporary_file, buffer).await?;
                    temporary_file.flush().await?;
                    temporary_file.sync_all().await?;
                    let replay_diagnostics =
                        scan_and_repair_tail(&mut temporary_file, |_, _| Ok(()))
                            .await
                            .map_err(|error| io::Error::other(error.to_string()))?;
                    let file_size = temporary_file.metadata().await?.len();
                    let rename_path = temporary_path.clone();
                    let destination_path = path.clone();
                    let rename_outcome = tokio::task::spawn_blocking(move || {
                        rename_aof_and_sync_parent(&rename_path, &destination_path)
                    })
                    .await
                    .map_err(|error| io::Error::other(error.to_string()))??;
                    Ok::<(File, u64, u64, AofRenameOutcome), io::Error>((
                        temporary_file,
                        file_size,
                        u64::try_from(replay_diagnostics.frame_count).unwrap_or(u64::MAX),
                        rename_outcome,
                    ))
                }
                .await;

                match finish_result {
                    Ok((replacement_file, file_size, frame_count, rename_outcome)) => {
                        // The path already points to the replacement, so keep its handle even
                        // when the parent-directory sync reports an error.
                        file = replacement_file;
                        shared.file_size_bytes.store(file_size, Ordering::Relaxed);
                        shared.frame_count.store(frame_count, Ordering::Relaxed);
                        rewrite_buffer = None;
                        rewrite_lifecycle.finish();
                        shared.recovery_status.lock().state = AofRecoveryState::Ready;
                        let result = rename_outcome
                            .parent_sync_error
                            .map_or(Ok(()), |error| Err(error.to_string()));
                        let _ = acknowledgement.send(result);
                    }
                    Err(error) => {
                        rewrite_buffer = None;
                        rewrite_lifecycle.finish();
                        shared.recovery_status.lock().state = AofRecoveryState::Ready;
                        let _ = acknowledgement.send(Err(error.to_string()));
                    }
                }
            }
            WriterRequest::AbortRewrite { acknowledgement } => {
                rewrite_buffer = None;
                rewrite_lifecycle.finish();
                shared.recovery_status.lock().state = AofRecoveryState::Ready;
                let _ = acknowledgement.send(Ok(()));
            }
        }
    }

    file.flush().await?;
    if policy != AppendFsync::No {
        file.sync_data().await?;
    }
    Ok(())
}

fn rename_aof_and_sync_parent(
    temporary_path: &Path,
    destination_path: &Path,
) -> io::Result<AofRenameOutcome> {
    match std::fs::rename(temporary_path, destination_path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            std::fs::remove_file(destination_path)?;
            std::fs::rename(temporary_path, destination_path)?;
        }
        Err(error) => return Err(error),
    }

    #[cfg(unix)]
    let parent_sync_error = sync_parent_directory(destination_path).err();
    #[cfg(not(unix))]
    let parent_sync_error = None;

    Ok(AofRenameOutcome { parent_sync_error })
}

#[cfg(unix)]
fn sync_parent_directory(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::File::open(parent)?.sync_all()
}

async fn write_rewrite_snapshot(database: &ShardedDb, path: &Path) -> Result<PathBuf, AofError> {
    let temporary_path = rewrite_temp_path(path);
    match tokio::fs::remove_file(&temporary_path).await {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(AofError::Io(error)),
    }
    let temporary_file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&temporary_path)
        .await?;
    let mut temporary_file = BufWriter::with_capacity(REWRITE_IO_BUFFER_CAPACITY, temporary_file);
    let mut encoded = BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY);

    for shard_index in 0..database.shard_count() {
        let Some(entries) = database.aof_snapshot_shard(shard_index) else {
            continue;
        };
        for entry in entries {
            for frame in snapshot_commands(entry) {
                encoded.clear();
                frame.encode(&mut encoded);
                temporary_file.write_all(&encoded).await?;
                if encoded.capacity() > REWRITE_IO_BUFFER_CAPACITY {
                    encoded = BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY);
                }
            }
        }
    }

    temporary_file.flush().await?;
    temporary_file.get_ref().sync_all().await?;
    Ok(temporary_path)
}

async fn append_rewrite_buffer(file: &mut File, frames: &[Bytes]) -> io::Result<()> {
    let mut batch = BytesMut::with_capacity(REWRITE_IO_BUFFER_CAPACITY);
    for frame in frames {
        if frame.len() > REWRITE_IO_BUFFER_CAPACITY {
            if !batch.is_empty() {
                file.write_all(&batch).await?;
                batch.clear();
            }
            file.write_all(frame).await?;
            continue;
        }

        if batch.len().saturating_add(frame.len()) > REWRITE_IO_BUFFER_CAPACITY {
            file.write_all(&batch).await?;
            batch.clear();
        }
        batch.extend_from_slice(frame);
    }

    if !batch.is_empty() {
        file.write_all(&batch).await?;
    }
    Ok(())
}

fn rewrite_temp_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".rewrite.tmp");
    path.with_file_name(name)
}

fn backup_temp_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".backup.tmp");
    path.with_file_name(name)
}

fn snapshot_commands(entry: AofSnapshotEntry) -> Vec<Frame> {
    let mut commands = Vec::new();
    let key = entry.key;
    let is_context_key = key.starts_with(b"__ai__:context:");
    let is_lease_key = key.starts_with(b"__ai__:lease:") || key.starts_with(b"__ai__:lease-seq:");
    let is_idempotency_key = key.starts_with(b"__ai__:idempotency:");
    let is_run_key = key.starts_with(b"__ai__:run:");
    match entry.value {
        DataValue::String(value) => {
            if is_context_key {
                let mut arguments = vec![
                    Bytes::from_static(b"AI.CONTEXT.RESTORE"),
                    key.clone(),
                    value,
                ];
                if let Some(deadline) = entry.expires_at_unix_ms {
                    arguments.push(Bytes::from_static(b"PXAT"));
                    arguments.push(Bytes::from(deadline.to_string()));
                }
                commands.push(command_frame(&arguments));
            } else if is_lease_key {
                let mut arguments =
                    vec![Bytes::from_static(b"AI.LEASE.RESTORE"), key.clone(), value];
                if let Some(deadline) = entry.expires_at_unix_ms {
                    arguments.push(Bytes::from_static(b"PXAT"));
                    arguments.push(Bytes::from(deadline.to_string()));
                }
                commands.push(command_frame(&arguments));
            } else if is_idempotency_key {
                let mut arguments = vec![
                    Bytes::from_static(b"AI.IDEMPOTENCY.RESTORE"),
                    key.clone(),
                    value,
                ];
                if let Some(deadline) = entry.expires_at_unix_ms {
                    arguments.push(Bytes::from_static(b"PXAT"));
                    arguments.push(Bytes::from(deadline.to_string()));
                }
                commands.push(command_frame(&arguments));
            } else if is_run_key {
                let mut arguments = vec![Bytes::from_static(b"AI.RUN.RESTORE"), key.clone(), value];
                if let Some(deadline) = entry.expires_at_unix_ms {
                    arguments.push(Bytes::from_static(b"PXAT"));
                    arguments.push(Bytes::from(deadline.to_string()));
                }
                commands.push(command_frame(&arguments));
            } else {
                commands.push(command_frame(&[
                    Bytes::from_static(b"SET"),
                    key.clone(),
                    value,
                ]));
            }
        }
        DataValue::Hash(fields) => {
            let mut arguments = vec![Bytes::from_static(b"HSET"), key.clone()];
            for (field, value) in fields {
                arguments.push(field);
                arguments.push(value);
            }
            commands.push(command_frame(&arguments));
        }
        DataValue::List(values) => {
            let mut arguments = vec![Bytes::from_static(b"RPUSH"), key.clone()];
            arguments.extend(values);
            commands.push(command_frame(&arguments));
        }
        DataValue::Set(values) => {
            let mut arguments = vec![Bytes::from_static(b"SADD"), key.clone()];
            arguments.extend(values);
            commands.push(command_frame(&arguments));
        }
        DataValue::ZSet(zset) => {
            for (member, score) in zset.iter_by_score() {
                commands.push(command_frame(&[
                    Bytes::from_static(b"ZADD"),
                    key.clone(),
                    Bytes::from(score.to_string()),
                    member.clone(),
                ]));
            }
        }
        DataValue::Stream(stream) => {
            if stream.entries.is_empty() {
                commands.push(command_frame(&[
                    Bytes::from_static(b"XADD"),
                    key.clone(),
                    Bytes::from_static(b"MAXLEN"),
                    Bytes::from_static(b"="),
                    Bytes::from_static(b"0"),
                    Bytes::from(stream.last_id.to_string()),
                    Bytes::from_static(b"__rudis_rewrite__"),
                    Bytes::new(),
                ]));
            } else {
                for (id, fields) in stream.entries {
                    let mut arguments = vec![
                        Bytes::from_static(b"XADD"),
                        key.clone(),
                        Bytes::from(id.to_string()),
                    ];
                    for (field, value) in fields {
                        arguments.push(field);
                        arguments.push(value);
                    }
                    commands.push(command_frame(&arguments));
                }
            }
        }
    }
    if !is_context_key && !is_lease_key && !is_idempotency_key && !is_run_key {
        if let Some(deadline) = entry.expires_at_unix_ms {
            commands.push(command_frame(&[
                Bytes::from_static(b"PEXPIREAT"),
                key,
                Bytes::from(deadline.to_string()),
            ]));
        }
    }
    commands
}

fn command_frame(arguments: &[Bytes]) -> Frame {
    Frame::Array(Some(
        arguments
            .iter()
            .cloned()
            .map(|argument| Frame::BulkString(Some(argument)))
            .collect(),
    ))
}

pub async fn replay(
    path: impl AsRef<Path>,
    apply: impl FnMut(Frame) -> Frame,
) -> Result<usize, AofError> {
    Ok(replay_with_diagnostics(path, apply).await?.frame_count)
}

pub async fn replay_with_diagnostics(
    path: impl AsRef<Path>,
    mut apply: impl FnMut(Frame) -> Frame,
) -> Result<AofReplayDiagnostics, AofError> {
    let mut file = match OpenOptions::new().read(true).write(true).open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(AofReplayDiagnostics::default())
        }
        Err(error) => return Err(AofError::Io(error)),
    };

    scan_and_repair_tail(&mut file, |frame, frame_index| {
        let response = apply(frame);
        if matches!(response, Frame::Error(_)) {
            return Err(AofError::ReplayCommandFailed(frame_index));
        }
        Ok(())
    })
    .await
}

pub async fn validate_aof(path: impl AsRef<Path>) -> Result<AofValidationReport, AofError> {
    let started = Instant::now();
    let mut file = File::open(path).await?;
    let file_size_bytes = file.metadata().await?.len();
    file.seek(io::SeekFrom::Start(0)).await?;
    let mut buffer = BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY);
    let mut frame_count = 0_usize;
    let mut valid_bytes = 0_u64;

    loop {
        let read = file.read_buf(&mut buffer).await?;
        while !buffer.is_empty() {
            let buffered_length = buffer.len();
            let frame = match Parser::parse(&mut buffer) {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(error) => {
                    return Ok(AofValidationReport {
                        file_size_bytes,
                        valid_bytes,
                        frame_count,
                        elapsed_ms: u64::try_from(started.elapsed().as_millis())
                            .unwrap_or(u64::MAX),
                        status: AofValidationStatus::ProtocolCorruption {
                            offset: valid_bytes,
                            error: error.to_string(),
                        },
                    })
                }
            };
            let consumed = buffered_length - buffer.len();
            valid_bytes += u64::try_from(consumed).expect("frame length fits in u64");
            frame_count += 1;
            drop(frame);
        }

        if read == 0 {
            break;
        }
    }

    let status = if buffer.is_empty() {
        AofValidationStatus::Valid
    } else {
        AofValidationStatus::IncompleteTail {
            bytes: file_size_bytes.saturating_sub(valid_bytes),
        }
    };
    Ok(AofValidationReport {
        file_size_bytes,
        valid_bytes,
        frame_count,
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        status,
    })
}

pub async fn backup_aof(
    source_path: impl AsRef<Path>,
    backup_path: impl AsRef<Path>,
) -> Result<AofBackupDiagnostics, AofError> {
    let started = Instant::now();
    let source_path = source_path.as_ref().to_owned();
    let backup_path = backup_path.as_ref().to_owned();
    let temporary_path = backup_temp_path(&backup_path);
    match tokio::fs::remove_file(&temporary_path).await {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(AofError::Io(error)),
    }

    let result = async {
        let source = File::open(&source_path).await?;
        let source_size = source.metadata().await?.len();
        let mut temporary = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&temporary_path)
            .await?;
        let copied = tokio::io::copy(&mut source.take(source_size), &mut temporary).await?;
        if copied != source_size {
            return Err(AofError::BackupSizeMismatch {
                expected: source_size,
                copied,
            });
        }
        temporary.flush().await?;
        temporary.sync_all().await?;
        drop(temporary);

        let rename_path = temporary_path.clone();
        let destination_path = backup_path.clone();
        tokio::task::spawn_blocking(move || {
            rename_aof_and_sync_parent(&rename_path, &destination_path)
        })
        .await
        .map_err(|error| AofError::BackupFailed(error.to_string()))?
        .map_err(|error| AofError::BackupFailed(error.to_string()))?;

        let backup_size = tokio::fs::metadata(&backup_path).await?.len();
        if backup_size != source_size {
            return Err(AofError::BackupSizeMismatch {
                expected: source_size,
                copied: backup_size,
            });
        }
        Ok(AofBackupDiagnostics {
            source_file_size_bytes: source_size,
            backup_file_size_bytes: backup_size,
            elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        })
    }
    .await;

    if result.is_err() {
        let _ = tokio::fs::remove_file(&temporary_path).await;
    }
    result
}

pub async fn persist_replication_log(
    path: impl AsRef<Path>,
    entries: &[ReplicationLogEntry],
) -> Result<ReplicationLogCheckpoint, ReplicationPersistenceError> {
    let path = path.as_ref().to_owned();
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    let sequence = REPLICATION_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let temp = path.with_extension(format!("replication.tmp.{}-{sequence}", std::process::id()));
    let result = async {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(REPLICATION_MAGIC);
        let mut previous = 0_u64;
        for entry in entries {
            entry.verify()?;
            let expected = previous
                .checked_add(1)
                .ok_or(ReplicationPersistenceError::InvalidFormat)?;
            if entry.position.index != expected {
                return Err(ReplicationPersistenceError::InvalidFormat);
            }
            previous = entry.position.index;
            bytes.extend_from_slice(&entry.position.term.to_be_bytes());
            bytes.extend_from_slice(&entry.position.index.to_be_bytes());
            bytes.extend_from_slice(&entry.leader_id.as_bytes());
            bytes.push(match entry.kind {
                LogEntryKind::Command => 1,
                LogEntryKind::Checkpoint => 2,
                LogEntryKind::RecoveryBarrier => 3,
            });
            bytes.extend_from_slice(&entry.checksum.to_be_bytes());
            let length = u32::try_from(entry.payload.len())
                .map_err(|_| ReplicationPersistenceError::InvalidFormat)?;
            bytes.extend_from_slice(&length.to_be_bytes());
            bytes.extend_from_slice(&entry.payload);
        }
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp)
            .await?;
        file.write_all(&bytes).await?;
        file.sync_all().await?;
        drop(file);

        let rename_temp = temp.clone();
        let rename_path = path.clone();
        let rename_outcome = tokio::task::spawn_blocking(move || {
            rename_aof_and_sync_parent(&rename_temp, &rename_path)
        })
        .await
        .map_err(|error| io::Error::other(error.to_string()))??;
        if let Some(error) = rename_outcome.parent_sync_error {
            return Err(ReplicationPersistenceError::Io(error));
        }
        Ok(ReplicationLogCheckpoint {
            last: entries.last().map(|entry| entry.position),
            entries: entries.len(),
            bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        })
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&temp).await;
    }
    result
}

pub async fn load_replication_log(
    path: impl AsRef<Path>,
) -> Result<Vec<ReplicationLogEntry>, ReplicationPersistenceError> {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    if bytes.len() < REPLICATION_MAGIC.len() || &bytes[..8] != REPLICATION_MAGIC {
        return Err(ReplicationPersistenceError::InvalidFormat);
    }
    let mut offset = 8_usize;
    let mut expected = 1_u64;
    let mut entries = Vec::new();
    while offset < bytes.len() {
        if bytes.len().saturating_sub(offset) < 8 + 8 + 16 + 1 + 8 + 4 {
            return Err(ReplicationPersistenceError::InvalidFormat);
        }
        let term = u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        offset += 8;
        let index = u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        offset += 8;
        let leader = NodeId::from_bytes(bytes[offset..offset + 16].try_into().unwrap());
        offset += 16;
        let kind = match bytes[offset] {
            1 => LogEntryKind::Command,
            2 => LogEntryKind::Checkpoint,
            3 => LogEntryKind::RecoveryBarrier,
            _ => return Err(ReplicationPersistenceError::InvalidFormat),
        };
        offset += 1;
        let checksum = u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        offset += 8;
        let length = usize::try_from(u32::from_be_bytes(
            bytes[offset..offset + 4].try_into().unwrap(),
        ))
        .map_err(|_| ReplicationPersistenceError::InvalidFormat)?;
        offset += 4;
        if index != expected || bytes.len().saturating_sub(offset) < length {
            return Err(ReplicationPersistenceError::InvalidFormat);
        }
        let entry = ReplicationLogEntry {
            position: LogPosition::new(term, index),
            leader_id: leader,
            kind,
            payload: Bytes::copy_from_slice(&bytes[offset..offset + length]),
            checksum,
        };
        entry.verify()?;
        entries.push(entry);
        offset += length;
        if offset < bytes.len() {
            expected = expected
                .checked_add(1)
                .ok_or(ReplicationPersistenceError::InvalidFormat)?;
        }
    }
    Ok(entries)
}

pub async fn persist_node_identity(
    path: impl AsRef<Path>,
    identity: NodeIdentity,
) -> Result<(), ReplicationPersistenceError> {
    identity.validate()?;
    let path = path.as_ref().to_owned();
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    match load_node_identity(&path).await {
        Ok(existing) if identity.incarnation < existing.incarnation => {
            return Err(ReplicationPersistenceError::IncarnationRegression {
                existing: existing.incarnation,
                incoming: identity.incarnation,
            });
        }
        Ok(_) => {}
        Err(ReplicationPersistenceError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let sequence = IDENTITY_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let temp = path.with_extension(format!("identity.tmp.{}-{sequence}", std::process::id()));
    let mut bytes = Vec::from(*IDENTITY_MAGIC);
    bytes.extend_from_slice(&identity.cluster_id.as_bytes());
    bytes.extend_from_slice(&identity.node_id.as_bytes());
    bytes.extend_from_slice(&identity.incarnation.to_be_bytes());
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temp)
        .await?;
    file.write_all(&bytes).await?;
    file.sync_all().await?;
    drop(file);
    tokio::fs::rename(temp, path).await?;
    Ok(())
}

/// Load the persisted identity and advance its incarnation for a new process.
///
/// A missing file creates a new node identity. The generated IDs are intended
/// for local bootstrap only and become stable once the file is persisted. A
/// caller may provide a cluster ID to keep several nodes in one scope.
pub async fn load_or_create_node_identity(
    path: impl AsRef<Path>,
    requested_cluster_id: Option<NodeId>,
) -> Result<NodeIdentity, ReplicationPersistenceError> {
    let path = path.as_ref().to_owned();
    match load_node_identity(&path).await {
        Ok(existing) => {
            if let Some(cluster_id) = requested_cluster_id {
                if cluster_id != existing.cluster_id {
                    return Err(ReplicationPersistenceError::ClusterMismatch);
                }
            }
            let incarnation = existing
                .incarnation
                .checked_add(1)
                .ok_or(ReplicationPersistenceError::IncarnationExhausted)?;
            let next = NodeIdentity {
                incarnation,
                ..existing
            };
            persist_node_identity(&path, next).await?;
            Ok(next)
        }
        Err(ReplicationPersistenceError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            let cluster_id =
                requested_cluster_id.unwrap_or_else(|| generated_node_id(0x434c5553544552));
            let mut node_id = generated_node_id(0x4e4f444500000001);
            if node_id == cluster_id {
                node_id = generated_node_id(0x4e4f444500000002);
            }
            let identity = NodeIdentity {
                cluster_id,
                node_id,
                incarnation: 1,
            };
            persist_node_identity(&path, identity).await?;
            Ok(identity)
        }
        Err(error) => Err(error),
    }
}

fn generated_node_id(salt: u64) -> NodeId {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let sequence = u128::from(IDENTITY_TEMP_SEQUENCE.load(Ordering::Relaxed));
    let process = u128::from(std::process::id());
    let mut state = now ^ (process << 64) ^ (sequence << 32) ^ u128::from(salt);
    let mut bytes = [0_u8; 16];
    for byte in &mut bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state as u8;
    }
    if bytes.iter().all(|byte| *byte == 0) {
        bytes[0] = 1;
    }
    NodeId::from_bytes(bytes)
}

pub async fn load_node_identity(
    path: impl AsRef<Path>,
) -> Result<NodeIdentity, ReplicationPersistenceError> {
    let bytes = tokio::fs::read(path).await?;
    if bytes.len() != 8 + 16 + 16 + 8 || &bytes[..8] != IDENTITY_MAGIC {
        return Err(ReplicationPersistenceError::InvalidFormat);
    }
    let identity = NodeIdentity {
        cluster_id: NodeId::from_bytes(bytes[8..24].try_into().unwrap()),
        node_id: NodeId::from_bytes(bytes[24..40].try_into().unwrap()),
        incarnation: u64::from_be_bytes(bytes[40..48].try_into().unwrap()),
    };
    identity.validate()?;
    Ok(identity)
}

async fn scan_and_repair_tail(
    file: &mut File,
    mut apply: impl FnMut(Frame, usize) -> Result<(), AofError>,
) -> Result<AofReplayDiagnostics, AofError> {
    let started = Instant::now();
    let original_file_size = file.metadata().await?.len();
    file.seek(io::SeekFrom::Start(0)).await?;
    let mut buffer = BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY);
    let mut applied = 0_usize;
    let mut valid_length = 0_u64;

    loop {
        let read = file.read_buf(&mut buffer).await?;
        while !buffer.is_empty() {
            let buffered_length = buffer.len();
            let Some(frame) = Parser::parse(&mut buffer)? else {
                break;
            };
            let consumed = buffered_length - buffer.len();
            valid_length += u64::try_from(consumed).expect("frame length fits in u64");
            apply(frame, applied + 1)?;
            applied += 1;
        }

        if read == 0 {
            break;
        }
    }

    if !buffer.is_empty() {
        file.set_len(valid_length).await?;
    }

    file.seek(io::SeekFrom::End(0)).await?;
    let file_size_bytes = file.metadata().await?.len();
    Ok(AofReplayDiagnostics {
        file_size_bytes,
        valid_bytes: valid_length,
        frame_count: applied,
        repaired_tail_bytes: original_file_size.saturating_sub(file_size_bytes),
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    })
}

#[cfg(test)]
mod tests {
    use super::{
        backup_aof, replay, replay_with_diagnostics, validate_aof, AofError, AofValidationStatus,
        AofWriter, AppendFsync,
    };
    use crate::protocol::{Frame, ProtocolError};
    use crate::{cmd::Dispatcher, storage::ShardedDb, CommandExecutor};
    use bytes::{Bytes, BytesMut};
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
        sync::Arc,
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

    fn encode(frame: &Frame) -> Vec<u8> {
        let mut encoded = BytesMut::new();
        frame.encode(&mut encoded);
        encoded.to_vec()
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
    async fn aof_persists_evicted_keys_as_delete_commands() {
        let path = temporary_path("eviction");
        let database = Arc::new(ShardedDb::with_maxmemory(1, Some(100)).unwrap());
        let (writer, task) = AofWriter::start(&path, AppendFsync::No, 8).await.unwrap();
        let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());

        for (key, value) in [(b"a".as_slice(), b"1".as_slice()), (b"b", b"2")] {
            assert_eq!(
                dispatcher.execute(command(b"SET", key, value)).await,
                Frame::SimpleString(Bytes::from_static(b"OK"))
            );
        }

        drop(dispatcher);
        drop(writer);
        task.await.unwrap().unwrap();

        let mut replayed = Vec::new();
        replay(&path, |frame| {
            replayed.push(frame);
            Frame::SimpleString(Bytes::from_static(b"OK"))
        })
        .await
        .unwrap();
        assert_eq!(
            replayed,
            vec![
                command(b"SET", b"a", b"1"),
                command(b"SET", b"b", b"2"),
                Frame::Array(Some(vec![
                    Frame::BulkString(Some(Bytes::from_static(b"DEL"))),
                    Frame::BulkString(Some(Bytes::from_static(b"a"))),
                ])),
            ]
        );
        fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn backup_aof_replaces_destination_and_preserves_validated_bytes() {
        let source = temporary_path("backup-source");
        let backup = temporary_path("backup-destination");
        let first = command(b"SET", b"first", b"1");
        let second = command(b"SET", b"second", b"2");
        let mut contents = encode(&first);
        contents.extend_from_slice(&encode(&second));
        fs::write(&source, &contents).await.unwrap();
        fs::write(&backup, b"stale backup").await.unwrap();

        let diagnostics = backup_aof(&source, &backup).await.unwrap();
        assert_eq!(diagnostics.source_file_size_bytes, contents.len() as u64);
        assert_eq!(diagnostics.backup_file_size_bytes, contents.len() as u64);
        assert_eq!(fs::read(&backup).await.unwrap(), contents);
        let validation = validate_aof(&backup).await.unwrap();
        assert!(validation.is_valid());
        assert_eq!(validation.frame_count, 2);

        fs::remove_file(source).await.unwrap();
        fs::remove_file(backup).await.unwrap();
    }

    #[tokio::test]
    async fn canceled_rewrite_base_capture_does_not_poison_later_captures() {
        let path = temporary_path("cancelled-base-capture");
        let (writer, task) = AofWriter::start(&path, AppendFsync::No, 8).await.unwrap();
        let database = Arc::new(ShardedDb::new(1).unwrap());
        let key = Bytes::from_static(b"captured-key");
        database
            .set_value_with_ttl(
                key.clone(),
                crate::storage::DataValue::String(Bytes::from_static(b"value")),
                None,
            )
            .unwrap();
        writer.begin_rewrite().await.unwrap();

        let capture_guard = writer.shared.rewrite_capture_lock.lock().await;
        let capture_writer = writer.clone();
        let capture_database = Arc::clone(&database);
        let capture_key = key.clone();
        let mut capture_task = tokio::spawn(async move {
            capture_writer
                .capture_rewrite_base(&capture_database, &[capture_key])
                .await
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut capture_task,)
                .await
                .is_err()
        );
        capture_task.abort();
        assert!(capture_task.await.unwrap_err().is_cancelled());
        drop(capture_guard);

        writer
            .capture_rewrite_base(&database, std::slice::from_ref(&key))
            .await
            .unwrap();
        assert!(writer.shared.rewrite_base_keys.lock().contains(&key));
        writer.abort_rewrite().await.unwrap();
        drop(writer);
        task.await.unwrap().unwrap();
        fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn canceled_rewrite_start_waiter_leaves_background_rewrite_to_finish() {
        let path = temporary_path("cancelled-rewrite-start");
        let (writer, task) = AofWriter::start(&path, AppendFsync::No, 8).await.unwrap();
        let database = Arc::new(ShardedDb::new(1).unwrap());
        let key = Bytes::from_static(b"rewrite-key");
        let value = Bytes::from_static(b"rewrite-value");
        database
            .set_value_with_ttl(
                key.clone(),
                crate::storage::DataValue::String(value.clone()),
                None,
            )
            .unwrap();
        let write_order = Arc::new(tokio::sync::Mutex::new(()));
        let mut start = Box::pin(writer.start_rewrite(Arc::clone(&database), write_order));
        let first_poll_pending = std::future::poll_fn(|context| {
            match std::future::Future::poll(start.as_mut(), context) {
                std::task::Poll::Pending => std::task::Poll::Ready(true),
                std::task::Poll::Ready(_) => std::task::Poll::Ready(false),
            }
        })
        .await;
        assert!(first_poll_pending);
        drop(start);

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while writer.rewrite_status().last_rewrite_duration_ms.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached AOF rewrite should finish after its waiter is canceled");
        assert!(!writer.rewrite_status().rewriting);

        drop(writer);
        task.await.unwrap().unwrap();

        let restored_database = Arc::new(ShardedDb::new(1).unwrap());
        let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
        assert_eq!(
            replay(&path, |request| restored_dispatcher.execute_sync(request))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            restored_database
                .key_snapshot(&key)
                .map(|snapshot| snapshot.value),
            Some(crate::storage::DataValue::String(value))
        );
        fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn replay_accepts_a_missing_file_and_truncates_only_an_incomplete_tail() {
        let missing = temporary_path("missing");
        assert_eq!(
            replay(&missing, |_| Frame::SimpleString(Bytes::from_static(b"OK")))
                .await
                .unwrap(),
            0
        );

        let truncated = temporary_path("truncated");
        let first = command(b"SET", b"key", b"value");
        let valid_prefix = encode(&first);
        let mut contents = valid_prefix.clone();
        contents.extend_from_slice(b"$4\r\nabc");
        let repaired_tail_bytes = (contents.len() - valid_prefix.len()) as u64;
        fs::write(&truncated, contents).await.unwrap();

        let validation = validate_aof(&truncated).await.unwrap();
        assert_eq!(validation.valid_bytes, valid_prefix.len() as u64);
        assert_eq!(
            validation.status,
            AofValidationStatus::IncompleteTail {
                bytes: repaired_tail_bytes
            }
        );

        let mut replayed = Vec::new();
        let diagnostics = replay_with_diagnostics(&truncated, |frame| {
            replayed.push(frame);
            Frame::SimpleString(Bytes::from_static(b"OK"))
        })
        .await
        .unwrap();
        assert_eq!(diagnostics.frame_count, 1);
        assert_eq!(diagnostics.valid_bytes, valid_prefix.len() as u64);
        assert_eq!(diagnostics.file_size_bytes, valid_prefix.len() as u64);
        assert_eq!(diagnostics.repaired_tail_bytes, repaired_tail_bytes);
        assert!(diagnostics.elapsed_ms < 10_000);
        assert_eq!(replayed, vec![first]);
        assert_eq!(fs::read(&truncated).await.unwrap(), valid_prefix);
        fs::remove_file(truncated).await.unwrap();
    }

    #[tokio::test]
    async fn replay_preserves_aof_after_protocol_corruption() {
        let path = temporary_path("damaged");
        let first = command(b"SET", b"first", b"1");
        let last = command(b"SET", b"last", b"2");
        let mut contents = encode(&first);
        contents.extend_from_slice(b"?invalid\r\n");
        contents.extend_from_slice(&encode(&last));
        fs::write(&path, &contents).await.unwrap();

        assert!(matches!(
            AofWriter::start(&path, AppendFsync::No, 4).await,
            Err(AofError::Protocol(ProtocolError::UnknownType(b'?')))
        ));
        assert_eq!(fs::read(&path).await.unwrap(), contents);
        let valid_prefix_bytes = encode(&first).len() as u64;
        let validation = validate_aof(&path).await.unwrap();
        assert_eq!(validation.valid_bytes, valid_prefix_bytes);
        assert!(matches!(
            validation.status,
            AofValidationStatus::ProtocolCorruption { offset, .. }
                if offset == valid_prefix_bytes
        ));

        let mut replayed = Vec::new();
        let result = replay(&path, |frame| {
            replayed.push(frame);
            Frame::SimpleString(Bytes::from_static(b"OK"))
        })
        .await;

        assert!(matches!(
            result,
            Err(AofError::Protocol(ProtocolError::UnknownType(b'?')))
        ));
        assert_eq!(replayed, vec![first]);
        assert_eq!(fs::read(&path).await.unwrap(), contents);
        fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn writer_start_repairs_incomplete_tail_before_appending() {
        let path = temporary_path("writer-repair");
        let first = command(b"SET", b"first", b"1");
        let second = command(b"SET", b"second", b"2");
        let mut contents = encode(&first);
        contents.extend_from_slice(b"*2\r\n$3\r\nSET\r\n$4\r\nke");
        fs::write(&path, contents).await.unwrap();

        let (writer, task) = AofWriter::start(&path, AppendFsync::No, 4).await.unwrap();
        writer.append(&second).await.unwrap();
        drop(writer);
        task.await.unwrap().unwrap();

        let mut expected = encode(&first);
        expected.extend_from_slice(&encode(&second));
        assert_eq!(fs::read(&path).await.unwrap(), expected);
        assert_eq!(
            replay(&path, |_| Frame::SimpleString(Bytes::from_static(b"OK")))
                .await
                .unwrap(),
            2
        );
        fs::remove_file(path).await.unwrap();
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
