use crate::{
    protocol::{Frame, Parser, ProtocolError},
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
    time::{Duration, Instant},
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
const DEFAULT_REWRITE_BUFFER_LIMIT_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_AUTO_REWRITE_MIN_SIZE_BYTES: u64 = 64 * 1024 * 1024;

const REWRITE_STATUS_NONE: u8 = 0;
const REWRITE_STATUS_SUCCEEDED: u8 = 1;
const REWRITE_STATUS_FAILED: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendFsync {
    Always,
    EverySecond,
    No,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AofRewriteConfig {
    pub buffer_limit_bytes: usize,
    pub auto_growth_multiplier: Option<u32>,
    pub auto_min_size_bytes: u64,
}

impl Default for AofRewriteConfig {
    fn default() -> Self {
        Self {
            buffer_limit_bytes: DEFAULT_REWRITE_BUFFER_LIMIT_BYTES,
            auto_growth_multiplier: None,
            auto_min_size_bytes: DEFAULT_AUTO_REWRITE_MIN_SIZE_BYTES,
        }
    }
}

#[derive(Debug, Error)]
pub enum AofError {
    #[error("AOF I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid RESP in AOF: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("AOF queue capacity must be greater than zero")]
    InvalidQueueCapacity,
    #[error("AOF rewrite buffer limit must be greater than zero")]
    InvalidRewriteBufferLimit,
    #[error("AOF rewrite auto-growth multiplier must be greater than one")]
    InvalidAutoGrowthMultiplier,
    #[error("AOF rewrite auto minimum size must be greater than zero")]
    InvalidAutoRewriteMinSize,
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
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AofRewriteStatus {
    pub enabled: bool,
    pub file_size_bytes: u64,
    pub rewriting: bool,
    pub last_rewrite_duration_ms: Option<u64>,
    pub last_rewrite_succeeded: Option<bool>,
}

struct AofSharedState {
    config: AofRewriteConfig,
    rewriting: AtomicBool,
    file_size_bytes: AtomicU64,
    auto_rewrite_baseline_bytes: AtomicU64,
    auto_rewrite_pending: AtomicBool,
    rewrite_abort_requested: AtomicBool,
    rewrite_status: std::sync::atomic::AtomicU8,
    has_last_rewrite: AtomicBool,
    last_rewrite_duration_ms: AtomicU64,
    rewrite_base_keys: ParkingMutex<HashSet<Bytes>>,
    rewrite_capture_lock: Mutex<()>,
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
            last_rewrite_succeeded: match self.rewrite_status.load(Ordering::Acquire) {
                REWRITE_STATUS_SUCCEEDED => Some(true),
                REWRITE_STATUS_FAILED => Some(false),
                _ => None,
            },
        }
    }

    fn record_rewrite_result(&self, started: Instant, succeeded: bool) {
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last_rewrite_duration_ms
            .store(duration_ms, Ordering::Relaxed);
        self.rewrite_status.store(
            if succeeded {
                REWRITE_STATUS_SUCCEEDED
            } else {
                REWRITE_STATUS_FAILED
            },
            Ordering::Release,
        );
        if !succeeded {
            self.auto_rewrite_baseline_bytes.store(
                self.file_size_bytes.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
        }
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
        self.clear_rewrite_base_keys();
        self.shared
            .rewrite_abort_requested
            .store(false, Ordering::Release);
        self.started = Some(Instant::now());
        self.shared.rewriting.store(true, Ordering::Release);
    }

    fn finish(&mut self, succeeded: bool) {
        self.clear_rewrite_base_keys();
        if let Some(started) = self.started.take() {
            self.shared.record_rewrite_result(started, succeeded);
        }
        self.shared.rewriting.store(false, Ordering::Release);
    }

    fn clear_rewrite_base_keys(&self) {
        let captured_keys = {
            let mut captured_keys = self.shared.rewrite_base_keys.lock();
            std::mem::take(&mut *captured_keys)
        };
        drop(captured_keys);
    }
}

impl Drop for RewriteLifecycleGuard {
    fn drop(&mut self) {
        self.shared
            .rewrite_abort_requested
            .store(true, Ordering::Release);
        self.finish(false);
    }
}

pub struct AofWriter;

impl AofWriter {
    pub async fn start(
        path: impl AsRef<Path>,
        policy: AppendFsync,
        queue_capacity: usize,
    ) -> Result<(AofWriterHandle, JoinHandle<Result<(), AofError>>), AofError> {
        Self::start_with_config(path, policy, queue_capacity, AofRewriteConfig::default()).await
    }

    pub async fn start_with_config(
        path: impl AsRef<Path>,
        policy: AppendFsync,
        queue_capacity: usize,
        config: AofRewriteConfig,
    ) -> Result<(AofWriterHandle, JoinHandle<Result<(), AofError>>), AofError> {
        if queue_capacity == 0 {
            return Err(AofError::InvalidQueueCapacity);
        }
        if config.buffer_limit_bytes == 0 {
            return Err(AofError::InvalidRewriteBufferLimit);
        }
        if config.auto_growth_multiplier.is_some_and(|multiplier| multiplier <= 1) {
            return Err(AofError::InvalidAutoGrowthMultiplier);
        }
        if config.auto_growth_multiplier.is_some() && config.auto_min_size_bytes == 0 {
            return Err(AofError::InvalidAutoRewriteMinSize);
        }

        let path = path.as_ref().to_owned();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .await?;
        scan_and_repair_tail(&mut file, |_, _| Ok(())).await?;
        let file_size_bytes = file.metadata().await?.len();
        let shared = Arc::new(AofSharedState {
            config,
            rewriting: AtomicBool::new(false),
            file_size_bytes: AtomicU64::new(file_size_bytes),
            auto_rewrite_baseline_bytes: AtomicU64::new(file_size_bytes),
            auto_rewrite_pending: AtomicBool::new(false),
            rewrite_abort_requested: AtomicBool::new(false),
            rewrite_status: std::sync::atomic::AtomicU8::new(REWRITE_STATUS_NONE),
            has_last_rewrite: AtomicBool::new(false),
            last_rewrite_duration_ms: AtomicU64::new(0),
            rewrite_base_keys: ParkingMutex::new(HashSet::new()),
            rewrite_capture_lock: Mutex::new(()),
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

    pub fn check_auto_rewrite(
        &self,
        database: Arc<ShardedDb>,
        write_order: Arc<Mutex<()>>,
    ) {
        if self.shared.config.auto_growth_multiplier.is_none() {
            return;
        }

        let _ = self.sender.try_send(WriterRequest::CheckAutoRewrite {
            database,
            write_order,
            writer: self.clone(),
        });
    }

    pub async fn capture_rewrite_base(
        &self,
        database: &ShardedDb,
        keys: &[Bytes],
    ) -> Result<(), AofError> {
        if !self.shared.rewriting.load(Ordering::Acquire)
            || self.shared.rewrite_abort_requested.load(Ordering::Acquire)
            || keys.is_empty()
        {
            return Ok(());
        }

        let _capture_guard = self.shared.rewrite_capture_lock.lock().await;
        if !self.shared.rewriting.load(Ordering::Acquire)
            || self.shared.rewrite_abort_requested.load(Ordering::Acquire)
        {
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

        let mut entries = Vec::new();
        let mut encoded_size = 0usize;
        for key in &new_keys {
            let frames = match database.aof_snapshot_key(key) {
                Some(entry) => {
                    let mut frames =
                        vec![command_frame(&[Bytes::from_static(b"DEL"), key.clone()])];
                    frames.extend(snapshot_commands(entry));
                    frames
                }
                None => vec![command_frame(&[Bytes::from_static(b"DEL"), key.clone()])],
            };
            let mut encoded_frames = Vec::with_capacity(frames.len());
            for frame in frames {
                let Some(frame_size) = encoded_command_frame_len(&frame) else {
                    self.request_rewrite_abort().await?;
                    return Ok(());
                };
                let Some(new_size) = encoded_size.checked_add(frame_size) else {
                    self.request_rewrite_abort().await?;
                    return Ok(());
                };
                if new_size > self.shared.config.buffer_limit_bytes {
                    self.request_rewrite_abort().await?;
                    return Ok(());
                }

                let mut encoded = BytesMut::with_capacity(frame_size);
                frame.encode(&mut encoded);
                debug_assert_eq!(encoded.len(), frame_size);
                encoded_size = new_size;
                encoded_frames.push(encoded.freeze());
            }
            entries.push((key.clone(), encoded_frames));
        }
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
        match write_rewrite_snapshot(&database, &self.path, &self.shared).await {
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

    async fn request_rewrite_abort(&self) -> Result<(), AofError> {
        let (acknowledgement, acknowledgement_rx) = oneshot::channel();
        self.sender
            .send(WriterRequest::RequestRewriteAbort { acknowledgement })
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
    RequestRewriteAbort {
        acknowledgement: oneshot::Sender<Result<(), String>>,
    },
    CheckAutoRewrite {
        database: Arc<ShardedDb>,
        write_order: Arc<Mutex<()>>,
        writer: AofWriterHandle,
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
    let mut rewrite_buffer_bytes = 0usize;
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
                        if rewrite_buffer.is_some() {
                            let new_size = rewrite_buffer_bytes.checked_add(batch.len());
                            if new_size.is_some_and(|size| {
                                size <= shared.config.buffer_limit_bytes
                            }) {
                                rewrite_buffer
                                    .as_mut()
                                    .expect("rewrite buffer was checked")
                                    .extend(pending.iter().map(|request| request.bytes.clone()));
                                rewrite_buffer_bytes = new_size.unwrap_or(rewrite_buffer_bytes);
                            } else {
                                rewrite_buffer = None;
                                rewrite_buffer_bytes = 0;
                                shared
                                    .rewrite_abort_requested
                                    .store(true, Ordering::Release);
                            }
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
            WriterRequest::BeginRewrite { acknowledgement } => {
                if shared.rewriting.load(Ordering::Acquire) {
                    let _ = acknowledgement.send(Err("rewrite already in progress".to_owned()));
                } else {
                    rewrite_buffer = Some(Vec::new());
                    rewrite_buffer_bytes = 0;
                    rewrite_lifecycle.begin();
                    let _ = acknowledgement.send(Ok(()));
                }
            }
            WriterRequest::CaptureRewriteBase {
                entries,
                acknowledgement,
            } => {
                if rewrite_buffer.is_some() {
                    let additional_bytes = entries
                        .iter()
                        .flat_map(|(_, frames)| frames)
                        .try_fold(0usize, |total, frame| total.checked_add(frame.len()));
                    let new_size = additional_bytes
                        .and_then(|additional| rewrite_buffer_bytes.checked_add(additional));
                    if new_size.is_some_and(|size| size <= shared.config.buffer_limit_bytes) {
                        let buffer = rewrite_buffer
                            .as_mut()
                            .expect("rewrite buffer was checked");
                        for (_key, frames) in entries {
                            buffer.extend(frames);
                        }
                        rewrite_buffer_bytes = new_size.unwrap_or(rewrite_buffer_bytes);
                    } else {
                        rewrite_buffer = None;
                        rewrite_buffer_bytes = 0;
                        shared
                            .rewrite_abort_requested
                            .store(true, Ordering::Release);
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
                    let file_size = temporary_file.metadata().await?.len();
                    let rename_path = temporary_path.clone();
                    let destination_path = path.clone();
                    let rename_outcome = tokio::task::spawn_blocking(move || {
                        rename_aof_and_sync_parent(&rename_path, &destination_path)
                    })
                    .await
                    .map_err(|error| io::Error::other(error.to_string()))??;
                    Ok::<(File, u64, AofRenameOutcome), io::Error>((
                        temporary_file,
                        file_size,
                        rename_outcome,
                    ))
                }
                .await;

                match finish_result {
                    Ok((replacement_file, file_size, rename_outcome)) => {
                        // The path already points to the replacement, so keep its handle even
                        // when the parent-directory sync reports an error.
                        file = replacement_file;
                        shared.file_size_bytes.store(file_size, Ordering::Relaxed);
                        shared
                            .auto_rewrite_baseline_bytes
                            .store(file_size, Ordering::Relaxed);
                        rewrite_buffer = None;
                        rewrite_buffer_bytes = 0;
                        let result = rename_outcome
                            .parent_sync_error
                            .map_or(Ok(()), |error| Err(error.to_string()));
                        if result.is_ok() {
                            rewrite_lifecycle.finish(true);
                        }
                        let _ = acknowledgement.send(result);
                    }
                    Err(error) => {
                        let _ = acknowledgement.send(Err(error.to_string()));
                    }
                }
            }
            WriterRequest::AbortRewrite { acknowledgement } => {
                rewrite_buffer = None;
                rewrite_buffer_bytes = 0;
                if shared.rewriting.load(Ordering::Acquire) {
                    rewrite_lifecycle.finish(false);
                }
                let _ = acknowledgement.send(Ok(()));
            }
            WriterRequest::RequestRewriteAbort { acknowledgement } => {
                rewrite_buffer = None;
                rewrite_buffer_bytes = 0;
                shared
                    .rewrite_abort_requested
                    .store(true, Ordering::Release);
                let _ = acknowledgement.send(Ok(()));
            }
            WriterRequest::CheckAutoRewrite {
                database,
                write_order,
                writer,
            } => {
                let Some(multiplier) = shared.config.auto_growth_multiplier else {
                    continue;
                };
                if shared.rewriting.load(Ordering::Acquire) {
                    continue;
                }
                let current_size = shared.file_size_bytes.load(Ordering::Relaxed);
                let baseline_size = shared
                    .auto_rewrite_baseline_bytes
                    .load(Ordering::Relaxed);
                let threshold = baseline_size
                    .saturating_mul(u64::from(multiplier))
                    .max(shared.config.auto_min_size_bytes);
                if current_size < threshold
                    || shared
                        .auto_rewrite_pending
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                {
                    continue;
                }

                shared
                    .auto_rewrite_baseline_bytes
                    .store(current_size, Ordering::Relaxed);
                let shared = Arc::clone(&shared);
                tokio::spawn(async move {
                    let _ = writer.start_rewrite(database, write_order).await;
                    shared.auto_rewrite_pending.store(false, Ordering::Release);
                });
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
    std::fs::rename(temporary_path, destination_path)?;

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

async fn write_rewrite_snapshot(
    database: &ShardedDb,
    path: &Path,
    shared: &AofSharedState,
) -> Result<PathBuf, AofError> {
    if shared.rewrite_abort_requested.load(Ordering::Acquire) {
        return Err(AofError::RewriteFailed(
            "rewrite aborted after its buffer limit was reached".to_owned(),
        ));
    }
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
        if shared.rewrite_abort_requested.load(Ordering::Acquire) {
            return Err(AofError::RewriteFailed(
                "rewrite was aborted while exporting the snapshot".to_owned(),
            ));
        }
        let Some(entries) = database.aof_snapshot_shard(shard_index) else {
            continue;
        };
        for entry in entries {
            for frame in snapshot_commands(entry) {
                if shared.rewrite_abort_requested.load(Ordering::Acquire) {
                    return Err(AofError::RewriteFailed(
                        "rewrite was aborted while exporting the snapshot".to_owned(),
                    ));
                }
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

fn snapshot_commands(entry: AofSnapshotEntry) -> Vec<Frame> {
    let mut commands = Vec::new();
    let key = entry.key;
    match entry.value {
        DataValue::String(value) => {
            commands.push(command_frame(&[
                Bytes::from_static(b"SET"),
                key.clone(),
                value,
            ]));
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
    if let Some(deadline) = entry.expires_at_unix_ms {
        commands.push(command_frame(&[
            Bytes::from_static(b"PEXPIREAT"),
            key,
            Bytes::from(deadline.to_string()),
        ]));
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

fn encoded_command_frame_len(frame: &Frame) -> Option<usize> {
    let Frame::Array(Some(arguments)) = frame else {
        return None;
    };

    let mut encoded_len = 1usize
        .checked_add(decimal_digits(arguments.len()))?
        .checked_add(2)?;
    for argument in arguments {
        let Frame::BulkString(Some(value)) = argument else {
            return None;
        };
        let argument_len = 5usize
            .checked_add(decimal_digits(value.len()))?
            .checked_add(value.len())?;
        encoded_len = encoded_len.checked_add(argument_len)?;
    }
    Some(encoded_len)
}

fn decimal_digits(mut value: usize) -> usize {
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}

pub async fn replay(
    path: impl AsRef<Path>,
    mut apply: impl FnMut(Frame) -> Frame,
) -> Result<usize, AofError> {
    let mut file = match OpenOptions::new().read(true).write(true).open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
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

async fn scan_and_repair_tail(
    file: &mut File,
    mut apply: impl FnMut(Frame, usize) -> Result<(), AofError>,
) -> Result<usize, AofError> {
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
    Ok(applied)
}

#[cfg(test)]
mod tests {
    use super::{replay, AofError, AofWriter, AppendFsync};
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
        fs::write(&truncated, contents).await.unwrap();

        let mut replayed = Vec::new();
        assert_eq!(
            replay(&truncated, |frame| {
                replayed.push(frame);
                Frame::SimpleString(Bytes::from_static(b"OK"))
            })
            .await
            .unwrap(),
            1
        );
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
