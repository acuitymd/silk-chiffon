//! Bounded one-object upload lifecycle shared by file formats.

mod task;

pub use task::ObjectUploadTask;

use std::{
    fmt,
    io::{self, Write},
    num::NonZeroUsize,
    sync::Arc,
};

use bytes::{Bytes, BytesMut};
use clap::Args;
use futures::{Sink, SinkExt, StreamExt, channel::mpsc};
use object_store::{MultipartUpload, ObjectStoreExt, PutPayload};
use thiserror::Error;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::{
    HashAlgorithms, PreparedOutputTarget, UploadedObject, handle::StorageHandle, hash::ObjectHasher,
};

const DEFAULT_PART_SIZE: usize = 10 * 1024 * 1024;
const DEFAULT_MAX_IN_FLIGHT_PARTS: usize = 8;
/// Chunks smaller than this are copied together before a request takes them.
const MIN_SEGMENT: usize = 1024 * 1024;

/// Parsed command-line settings for storage-owned object uploads.
#[derive(Args, Clone, Debug)]
#[command(about = None, long_about = None)]
pub(crate) struct ObjectUploadArgs {
    /// Adaptive single-put threshold and multipart part size.
    #[arg(
        long = "object-store-upload-part-size",
        default_value = "10MiB",
        value_parser = parse_part_size
    )]
    part_size: NonZeroUsize,
    /// Maximum multipart part requests in flight across the command.
    #[arg(
        long = "object-store-max-in-flight-parts",
        default_value_t = NonZeroUsize::new(DEFAULT_MAX_IN_FLIGHT_PARTS).unwrap()
    )]
    max_in_flight_parts: NonZeroUsize,
}

impl ObjectUploadArgs {
    pub(crate) fn into_settings(self) -> ObjectUploadSettings {
        ObjectUploadSettings::new(self.part_size, self.max_in_flight_parts)
    }
}

/// Immutable upload limits shared by every output handle in one storage session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ObjectUploadSettings {
    part_size: NonZeroUsize,
    max_in_flight_parts: NonZeroUsize,
}

impl ObjectUploadSettings {
    /// Creates upload settings from validated positive limits.
    pub(crate) const fn new(part_size: NonZeroUsize, max_in_flight_parts: NonZeroUsize) -> Self {
        Self {
            part_size,
            max_in_flight_parts,
        }
    }
}

impl Default for ObjectUploadSettings {
    fn default() -> Self {
        Self::new(
            NonZeroUsize::new(DEFAULT_PART_SIZE).unwrap(),
            NonZeroUsize::new(DEFAULT_MAX_IN_FLIGHT_PARTS).unwrap(),
        )
    }
}

#[derive(Debug)]
pub(crate) struct ObjectUploadContext {
    pub(crate) settings: ObjectUploadSettings,
    part_permits: Arc<Semaphore>,
}

impl ObjectUploadContext {
    pub(crate) fn new(settings: ObjectUploadSettings) -> Self {
        Self {
            settings,
            part_permits: Arc::new(Semaphore::new(settings.max_in_flight_parts.get())),
        }
    }
}

/// Failure while writing, completing, aborting, or driving one object upload.
#[derive(Debug, Error)]
pub enum ObjectUploadError {
    #[error("failed to write output object {target}: {source}")]
    Write {
        target: Url,
        #[source]
        source: anyhow::Error,
    },
    #[error("failed to complete output object {target}: {source}")]
    Complete {
        target: Url,
        #[source]
        source: anyhow::Error,
    },
    #[error("failed to abort output object {target}: {source}")]
    Abort {
        target: Url,
        #[source]
        source: anyhow::Error,
    },
    #[error("output upload task for {target} failed: {source}")]
    Task {
        target: Url,
        #[source]
        source: tokio::task::JoinError,
    },
    #[error("output object {target} already has a byte writer")]
    WriterAlreadyTaken { target: Url },
}

pub(crate) enum TerminalAction {
    Complete,
    Abort,
}

struct ActiveUpload {
    terminal: Option<oneshot::Sender<TerminalAction>>,
    cancellation: CancellationToken,
    task: JoinHandle<Result<Option<UploadedObject>, ObjectUploadError>>,
}

impl ActiveUpload {
    async fn complete(mut self, target: &Url) -> Result<UploadedObject, ObjectUploadError> {
        let terminal_sent = self
            .terminal
            .take()
            .expect("terminal action has not been sent")
            .send(TerminalAction::Complete)
            .is_ok();
        let result = self.join(target).await?;
        if !terminal_sent {
            return Err(ObjectUploadError::Complete {
                target: target.clone(),
                source: anyhow::anyhow!("upload task stopped before completion"),
            });
        }
        result.ok_or_else(|| ObjectUploadError::Complete {
            target: target.clone(),
            source: anyhow::anyhow!("upload was aborted instead of completed"),
        })
    }

    async fn abort(mut self, target: &Url) -> Result<(), ObjectUploadError> {
        self.request_abort();
        // Cancellation can finish before the worker receives the abort message.
        if self.join(target).await?.is_some() {
            return Err(ObjectUploadError::Abort {
                target: target.clone(),
                source: anyhow::anyhow!("upload completed instead of aborting"),
            });
        }
        Ok(())
    }

    fn request_abort(&mut self) {
        self.cancellation.cancel();
        if let Some(terminal) = self.terminal.take() {
            let _ = terminal.send(TerminalAction::Abort);
        }
    }

    async fn join(self, target: &Url) -> Result<Option<UploadedObject>, ObjectUploadError> {
        self.task.await.map_err(|source| ObjectUploadError::Task {
            target: target.clone(),
            source,
        })?
    }
}

/// Storage-owned state machine for writing exactly one object.
pub struct ObjectUpload {
    target: Url,
    settings: ObjectUploadSettings,
    worker: Option<UploadTransport>,
    active: Option<ActiveUpload>,
    direct_writer: Option<mpsc::Sender<Bytes>>,
}

impl fmt::Debug for ObjectUpload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObjectUpload")
            .field("target", &self.target)
            .field("active", &self.active.is_some())
            .finish()
    }
}

impl ObjectUpload {
    /// Creates an upload for one prepared output target.
    pub fn new(target: PreparedOutputTarget) -> Self {
        let hashes = target.hashes();
        #[cfg(feature = "gcs")]
        let (streaming, target) = {
            let mut target = target;
            (target.gcs_streaming.take(), target)
        };
        let handle = target.into_handle();
        let target = handle.url().clone();
        let settings = handle.object_upload_context.settings;
        #[cfg(feature = "gcs")]
        let settings = if streaming.is_some() {
            ObjectUploadSettings {
                part_size: NonZeroUsize::new(crate::gcs::MAX_WRITE_CHUNK_BYTES)
                    .expect("the GCS chunk limit is positive"),
                ..settings
            }
        } else {
            settings
        };
        Self {
            target,
            settings,
            worker: Some({
                #[cfg(feature = "gcs")]
                {
                    match streaming {
                        Some(stream) => UploadTransport::GcsStreaming(
                            stream,
                            hashes,
                            Arc::clone(&handle.object_upload_context.part_permits),
                        ),
                        None => UploadTransport::ObjectStore(Box::new(UploadWorker::new(
                            handle, hashes,
                        ))),
                    }
                }
                #[cfg(not(feature = "gcs"))]
                UploadTransport::ObjectStore(Box::new(UploadWorker::new(handle, hashes)))
            }),
            active: None,
            direct_writer: None,
        }
    }

    /// Returns the maximum byte chunk accepted from a format bridge.
    pub fn part_size(&self) -> NonZeroUsize {
        self.settings.part_size
    }

    /// Writes bytes through the bounded async upload bridge.
    pub async fn write(&mut self, mut bytes: Bytes) -> Result<(), ObjectUploadError> {
        if self.direct_writer.is_none() {
            if self.active.is_some() {
                return Err(ObjectUploadError::WriterAlreadyTaken {
                    target: self.target.clone(),
                });
            }
            let sender = self.start_worker();
            self.direct_writer = Some(sender);
        }
        let part_size = self.settings.part_size.get();
        let sender = self.direct_writer.as_mut().expect("created above");
        while !bytes.is_empty() {
            let chunk = bytes.split_to(bytes.len().min(part_size));
            sender
                .send(chunk)
                .await
                .map_err(|source| ObjectUploadError::Write {
                    target: self.target.clone(),
                    source: anyhow::Error::new(source),
                })?;
        }
        Ok(())
    }

    /// Creates the bounded synchronous writer used by blocking codecs.
    pub fn blocking_writer(&mut self) -> Result<BlockingObjectUploadWriter, ObjectUploadError> {
        if self.active.is_some() {
            return Err(ObjectUploadError::WriterAlreadyTaken {
                target: self.target.clone(),
            });
        }
        let part_size = self.settings.part_size.get();
        Ok(BlockingObjectUploadWriter {
            sender: self.start_worker(),
            target: self.target.clone(),
            part_size,
        })
    }

    /// Creates the bounded async byte sink used by format-specific adapters.
    pub fn writer(
        &mut self,
    ) -> Result<impl Sink<Bytes, Error = mpsc::SendError> + Send + Unpin + use<>, ObjectUploadError>
    {
        if self.active.is_some() {
            return Err(ObjectUploadError::WriterAlreadyTaken {
                target: self.target.clone(),
            });
        }
        Ok(self.start_worker())
    }

    /// Makes the object durable and returns its canonical URL with the size and digests of its bytes.
    pub async fn complete(mut self) -> Result<UploadedObject, ObjectUploadError> {
        self.direct_writer.take();
        if let Some(worker) = self.worker.take() {
            match worker {
                UploadTransport::ObjectStore(worker) => return (*worker).complete().await,
                #[cfg(feature = "gcs")]
                streaming @ UploadTransport::GcsStreaming(..) => {
                    drop(self.start_upload_task(streaming));
                }
            }
        }
        self.active
            .take()
            .expect("an active upload has a task")
            .complete(&self.target)
            .await
    }

    /// Cancels in-flight work and awaits multipart cleanup.
    pub async fn abort(mut self) -> Result<(), ObjectUploadError> {
        self.direct_writer.take();
        if self.worker.take().is_some() {
            return Ok(());
        }
        self.active
            .take()
            .expect("an active upload has a task")
            .abort(&self.target)
            .await
    }

    fn start_worker(&mut self) -> mpsc::Sender<Bytes> {
        let worker = self
            .worker
            .take()
            .expect("a writer can be created only once");
        self.start_upload_task(worker)
    }

    fn start_upload_task(&mut self, worker: UploadTransport) -> mpsc::Sender<Bytes> {
        let (sender, receiver) = mpsc::channel(1);
        let (terminal, terminal_receiver) = oneshot::channel();
        let cancellation = CancellationToken::new();
        self.active = Some(ActiveUpload {
            terminal: Some(terminal),
            cancellation: cancellation.clone(),
            task: tokio::spawn(async move {
                match worker {
                    UploadTransport::ObjectStore(worker) => {
                        run_upload(*worker, receiver, terminal_receiver, cancellation).await
                    }
                    #[cfg(feature = "gcs")]
                    UploadTransport::GcsStreaming(stream, hashes, hash_slots) => {
                        stream
                            .run(
                                hashes,
                                hash_slots,
                                receiver,
                                terminal_receiver,
                                cancellation,
                            )
                            .await
                    }
                }
            }),
        });
        sender
    }
}

impl Drop for ObjectUpload {
    fn drop(&mut self) {
        self.direct_writer.take();
        if let Some(active) = self.active.as_mut() {
            active.request_abort();
        }
    }
}

/// Bounded `std::io::Write` bridge for synchronous format encoders.
pub struct BlockingObjectUploadWriter {
    sender: mpsc::Sender<Bytes>,
    target: Url,
    part_size: usize,
}

impl fmt::Debug for BlockingObjectUploadWriter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockingObjectUploadWriter")
            .field("target", &self.target)
            .field("part_size", &self.part_size)
            .finish()
    }
}

impl Write for BlockingObjectUploadWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        for chunk in buffer.chunks(self.part_size) {
            futures::executor::block_on(self.sender.send(Bytes::copy_from_slice(chunk))).map_err(
                |_| io::Error::new(io::ErrorKind::BrokenPipe, "object upload task stopped"),
            )?;
        }
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum UploadTransport {
    ObjectStore(Box<UploadWorker>),
    #[cfg(feature = "gcs")]
    GcsStreaming(
        Box<crate::gcs::StreamingUpload>,
        HashAlgorithms,
        Arc<Semaphore>,
    ),
}

async fn run_upload(
    mut worker: UploadWorker,
    mut bytes: mpsc::Receiver<Bytes>,
    mut terminal: oneshot::Receiver<TerminalAction>,
    cancellation: CancellationToken,
) -> Result<Option<UploadedObject>, ObjectUploadError> {
    loop {
        tokio::select! {
            biased;
            action = &mut terminal => {
                return match action.unwrap_or(TerminalAction::Abort) {
                    TerminalAction::Abort => worker.abort().await.map(|()| None),
                    TerminalAction::Complete => {
                        bytes.close();
                        while let Some(chunk) = bytes.next().await {
                            if worker.write(chunk, &cancellation).await?.is_cancelled() {
                                return worker.abort().await.map(|()| None);
                            }
                        }
                        worker.complete().await.map(Some)
                    }
                };
            }
            chunk = bytes.next() => match chunk {
                Some(chunk) => {
                    if worker.write(chunk, &cancellation).await?.is_cancelled() {
                        return worker.abort().await.map(|()| None);
                    }
                }
                None => {
                    return match terminal.await.unwrap_or(TerminalAction::Abort) {
                        TerminalAction::Abort => worker.abort().await.map(|()| None),
                        TerminalAction::Complete => worker.complete().await.map(Some),
                    };
                }
            },
        }
    }
}

struct UploadWorker {
    handle: StorageHandle,
    target: Url,
    settings: ObjectUploadSettings,
    part_permits: Arc<Semaphore>,
    buffer: RequestBuffer,
    multipart: Option<MultipartState>,
    hasher: ObjectHasher,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum WriteProgress {
    Written,
    Cancelled,
}

impl WriteProgress {
    fn is_cancelled(self) -> bool {
        self == Self::Cancelled
    }
}

impl UploadWorker {
    fn new(handle: StorageHandle, hashes: HashAlgorithms) -> Self {
        let context = Arc::clone(&handle.object_upload_context);
        Self {
            target: handle.url().clone(),
            handle,
            settings: context.settings,
            part_permits: Arc::clone(&context.part_permits),
            buffer: RequestBuffer::default(),
            multipart: None,
            hasher: ObjectHasher::new(hashes),
        }
    }

    async fn write(
        &mut self,
        bytes: Bytes,
        cancellation: &CancellationToken,
    ) -> Result<WriteProgress, ObjectUploadError> {
        if cancellation.is_cancelled() {
            return Ok(WriteProgress::Cancelled);
        }
        if self.multipart.is_none()
            && self.buffer.len().saturating_add(bytes.len()) < self.settings.part_size.get()
        {
            self.buffer.push(bytes, &mut self.hasher);
            return Ok(WriteProgress::Written);
        }

        if self.multipart.is_none() {
            let store = self.handle.object_store();
            // Multipart creation must yield a handle before cancellation can clean it up.
            let upload = store
                .put_multipart(self.handle.object_path())
                .await
                .map_err(|source| ObjectUploadError::Write {
                    target: self.target.clone(),
                    source: source.into(),
                })?;
            // the buffer is still under one part, so it becomes the first part's start
            self.multipart = Some(MultipartState::new(
                upload,
                self.settings,
                Arc::clone(&self.part_permits),
                std::mem::take(&mut self.buffer),
            ));
            if cancellation.is_cancelled() {
                return Ok(WriteProgress::Cancelled);
            }
        }

        self.write_multipart(bytes, cancellation).await
    }

    async fn write_multipart(
        &mut self,
        bytes: Bytes,
        cancellation: &CancellationToken,
    ) -> Result<WriteProgress, ObjectUploadError> {
        let result = self
            .multipart
            .as_mut()
            .expect("created before multipart writes")
            .write(bytes, &mut self.hasher, cancellation)
            .await;
        match result {
            Ok(progress) => Ok(progress),
            Err(primary) => {
                let cleanup = self.abort_multipart().await.err();
                Err(ObjectUploadError::Write {
                    target: self.target.clone(),
                    source: primary_with_cleanup(primary, cleanup),
                })
            }
        }
    }

    async fn complete(mut self) -> Result<UploadedObject, ObjectUploadError> {
        if self.multipart.is_none() {
            let payload = self.buffer.take(&mut self.hasher);
            let hasher = std::mem::take(&mut self.hasher);
            let store = self.handle.object_store();
            let (put, described) = tokio::join!(
                store.put(self.handle.object_path(), payload),
                hasher.finish(self.target.clone()),
            );
            return put
                .map_err(anyhow::Error::from)
                .and_then(|put| {
                    described
                        .map(|object| with_upload_info(object, put))
                        .map_err(anyhow::Error::from)
                })
                .map_err(|source| ObjectUploadError::Complete {
                    target: self.target.clone(),
                    source,
                });
        }

        match self.complete_multipart().await {
            Ok(object) => Ok(object),
            Err(primary) => {
                let cleanup = self.abort_multipart().await.err();
                Err(ObjectUploadError::Complete {
                    target: self.target.clone(),
                    source: primary_with_cleanup(primary, cleanup),
                })
            }
        }
    }

    /// Uploads the last part, then completes the object once every part is
    /// uploaded and hashed.
    async fn complete_multipart(&mut self) -> anyhow::Result<UploadedObject> {
        let multipart = self.multipart.as_mut().expect("checked by the caller");
        multipart.start_last_part(&mut self.hasher).await?;
        let hasher = std::mem::take(&mut self.hasher);
        let (parts, described) =
            tokio::join!(multipart.join_parts(), hasher.finish(self.target.clone()));
        parts?;
        let object = described?;
        let put = multipart.complete().await?;
        Ok(with_upload_info(object, put))
    }

    async fn abort(&mut self) -> Result<(), ObjectUploadError> {
        self.abort_multipart()
            .await
            .map_err(|source| ObjectUploadError::Abort {
                target: self.target.clone(),
                source,
            })
    }

    async fn abort_multipart(&mut self) -> anyhow::Result<()> {
        if let Some(mut multipart) = self.multipart.take() {
            multipart.abort().await?;
        }
        Ok(())
    }
}

struct MultipartState {
    upload: Box<dyn MultipartUpload>,
    settings: ObjectUploadSettings,
    part_permits: Arc<Semaphore>,
    buffer: RequestBuffer,
    tasks: JoinSet<object_store::Result<()>>,
}

impl MultipartState {
    fn new(
        upload: Box<dyn MultipartUpload>,
        settings: ObjectUploadSettings,
        part_permits: Arc<Semaphore>,
        buffer: RequestBuffer,
    ) -> Self {
        Self {
            upload,
            settings,
            part_permits,
            buffer,
            tasks: JoinSet::new(),
        }
    }

    async fn write(
        &mut self,
        mut bytes: Bytes,
        hasher: &mut ObjectHasher,
        cancellation: &CancellationToken,
    ) -> anyhow::Result<WriteProgress> {
        let part_size = self.settings.part_size.get();
        while !bytes.is_empty() {
            if cancellation.is_cancelled() {
                return Ok(WriteProgress::Cancelled);
            }
            let remaining = part_size - self.buffer.len();
            let length = bytes.len().min(remaining);
            self.buffer.push(bytes.split_to(length), hasher);
            if self.buffer.len() == part_size {
                let payload = self.buffer.take(hasher);
                if self
                    .start_part_or_cancel(payload, hasher, cancellation)
                    .await?
                    .is_cancelled()
                {
                    return Ok(WriteProgress::Cancelled);
                }
            }
        }
        Ok(WriteProgress::Written)
    }

    async fn start_last_part(&mut self, hasher: &mut ObjectHasher) -> anyhow::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let payload = self.buffer.take(hasher);
        while self.tasks.len() >= self.settings.max_in_flight_parts.get() {
            self.join_one().await?;
        }
        let permit = Arc::clone(&self.part_permits)
            .acquire_owned()
            .await
            .map_err(part_limiter_closed)?;
        self.spawn_part(payload, permit, hasher);
        Ok(())
    }

    async fn start_part_or_cancel(
        &mut self,
        payload: PutPayload,
        hasher: &ObjectHasher,
        cancellation: &CancellationToken,
    ) -> anyhow::Result<WriteProgress> {
        while self.tasks.len() >= self.settings.max_in_flight_parts.get() {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Ok(WriteProgress::Cancelled),
                result = self.join_one() => result?,
            }
        }
        if cancellation.is_cancelled() {
            return Ok(WriteProgress::Cancelled);
        }
        let permit = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(WriteProgress::Cancelled),
            permit = Arc::clone(&self.part_permits).acquire_owned() => {
                permit.map_err(part_limiter_closed)?
            }
        };
        if cancellation.is_cancelled() {
            return Ok(WriteProgress::Cancelled);
        }
        self.spawn_part(payload, permit, hasher);
        Ok(WriteProgress::Written)
    }

    /// Uploads one part. Its slot returns once the part is uploaded and every
    /// hashing lane has passed it, so a lane that falls behind holds slots as a
    /// slow upload would.
    fn spawn_part(
        &mut self,
        payload: PutPayload,
        permit: OwnedSemaphorePermit,
        hasher: &ObjectHasher,
    ) {
        let slot = Arc::new(permit);
        hasher.hold(&slot);
        let part = self.upload.put_part(payload);
        self.tasks.spawn(async move {
            let _slot = slot;
            part.await
        });
    }

    async fn join_one(&mut self) -> anyhow::Result<()> {
        self.tasks
            .join_next()
            .await
            .expect("called only with an in-flight part")??;
        Ok(())
    }

    async fn join_parts(&mut self) -> anyhow::Result<()> {
        while !self.tasks.is_empty() {
            self.join_one().await?;
        }
        Ok(())
    }

    async fn complete(&mut self) -> anyhow::Result<object_store::PutResult> {
        Ok(self.upload.complete().await?)
    }

    async fn abort(&mut self) -> anyhow::Result<()> {
        self.tasks.shutdown().await;
        self.upload.abort().await?;
        Ok(())
    }
}

fn with_upload_info(object: UploadedObject, put: object_store::PutResult) -> UploadedObject {
    if object.url().scheme() == "gs" {
        object.with_gcs_info(crate::GcsUploadInfo {
            generation: put.version,
            etag: put.e_tag,
        })
    } else {
        object
    }
}

/// Bytes for the next request, kept in the chunks they arrived in.
///
/// The format writers send chunks they copied for the upload, so the request
/// can send them as they are, and the hashing lanes read that same memory.
/// Chunks under [`MIN_SEGMENT`] are copied together first, so many small writes
/// don't make a request of many small slices.
#[derive(Default)]
struct RequestBuffer {
    segments: Vec<Bytes>,
    small: BytesMut,
    len: usize,
}

impl RequestBuffer {
    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn push(&mut self, bytes: Bytes, hasher: &mut ObjectHasher) {
        self.len += bytes.len();
        if bytes.len() < MIN_SEGMENT {
            self.small.extend_from_slice(&bytes);
            if self.small.len() >= MIN_SEGMENT {
                self.seal_small(hasher);
            }
        } else {
            self.seal_small(hasher);
            self.seal(bytes, hasher);
        }
    }

    /// Hands every byte to `hasher` and returns them as one request body.
    fn take(&mut self, hasher: &mut ObjectHasher) -> PutPayload {
        self.seal_small(hasher);
        self.len = 0;
        self.segments.drain(..).collect()
    }

    fn seal_small(&mut self, hasher: &mut ObjectHasher) {
        if !self.small.is_empty() {
            let segment = std::mem::take(&mut self.small).freeze();
            self.seal(segment, hasher);
        }
    }

    fn seal(&mut self, segment: Bytes, hasher: &mut ObjectHasher) {
        hasher.update(&segment);
        self.segments.push(segment);
    }
}

fn part_limiter_closed(_: tokio::sync::AcquireError) -> object_store::Error {
    object_store::Error::Generic {
        store: "object upload",
        source: Box::new(io::Error::other("multipart part limiter closed")),
    }
}

fn primary_with_cleanup(primary: anyhow::Error, cleanup: Option<anyhow::Error>) -> anyhow::Error {
    match cleanup {
        Some(cleanup) => anyhow::Error::new(PrimaryWithCleanup { primary, cleanup }),
        None => primary,
    }
}

#[derive(Debug)]
struct PrimaryWithCleanup {
    primary: anyhow::Error,
    cleanup: anyhow::Error,
}

impl fmt::Display for PrimaryWithCleanup {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}; multipart cleanup also failed: {:#}",
            self.primary, self.cleanup
        )
    }
}

impl std::error::Error for PrimaryWithCleanup {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.primary.source()
    }
}

fn parse_part_size(input: &str) -> Result<NonZeroUsize, String> {
    let bytes = input
        .parse::<bytesize::ByteSize>()
        .map_err(|error| error.to_string())?
        .as_u64();
    let size =
        usize::try_from(bytes).map_err(|_| format!("upload part size is too large: {input}"))?;
    NonZeroUsize::new(size).ok_or_else(|| "upload part size must be at least 1 byte".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn abort_succeeds_if_the_worker_already_cancelled() {
        let (terminal, receiver) = oneshot::channel();
        drop(receiver);
        let active = ActiveUpload {
            terminal: Some(terminal),
            cancellation: CancellationToken::new(),
            task: tokio::spawn(async { Ok(None) }),
        };

        active
            .abort(&Url::parse("gs://test-bucket/output.parquet").unwrap())
            .await
            .unwrap();
    }
}
