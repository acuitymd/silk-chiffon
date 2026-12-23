use std::{
    convert::Infallible,
    future::pending,
    pin::pin,
    sync::Arc,
    task::{Context as TaskContext, Poll},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use bytes::Bytes;
use futures::{SinkExt, Stream, StreamExt, channel::mpsc};
use googleapis_tonic_google_storage_v2::google::storage::v2::{
    ChecksummedData, Object, ObjectChecksums, WriteObjectRequest, WriteObjectSpec,
    storage_client::StorageClient,
    write_object_request::{Data, FirstMessage},
    write_object_response::WriteStatus,
};
use object_store::gcp::GcpCredentialProvider;
use tokio::{
    sync::{Semaphore, oneshot},
    time::{Instant, sleep},
};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request,
    body::Body,
    codegen::Service,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
use url::Url;

use crate::{
    GcsUploadInfo, GcsWriteCondition, HashAlgorithms, ObjectUploadError, OutputTarget,
    UploadedObject, hash::ObjectHasher, progress::UploadProgress, upload::TerminalAction,
};

pub(crate) const MAX_WRITE_CHUNK_BYTES: usize = 2 * 1024 * 1024;
const KEEPALIVE: Duration = Duration::from_secs(15);
/// How long GCS can be unresponsive without `--gcs-request-timeout`. This is as long as the retries of an
/// HTTP upload last by default, because a streaming upload cannot be retried.
const DEFAULT_UNRESPONSIVE_LIMIT: Duration = Duration::from_secs(3 * 60);
/// GCS ends an upload that sends no message for about 6 minutes. TCP keepalives and HTTP/2 pings do
/// not count.
const EMPTY_MESSAGE_INTERVAL: Duration = Duration::from_secs(60);
/// HTTP/2 can send only what the transport already took when GCS allows more. With a local server, pieces
/// of 64 KiB made uploads 3 to 8% slower than whole messages. Pieces of this size were as fast.
const PIECE_BYTES: usize = 512 * 1024;

#[derive(Clone)]
pub(super) struct StreamingClient {
    endpoint: Endpoint,
    credentials: Option<GcpCredentialProvider>,
    unresponsive_limit: Duration,
}

impl StreamingClient {
    pub(super) fn new(
        endpoint: String,
        credentials: Option<GcpCredentialProvider>,
        unresponsive_limit: Option<Duration>,
    ) -> Result<Self> {
        // the connection is idle while the query produces nothing, and some networks forget an idle
        // connection, so send keepalives as often as the client for HTTP uploads does
        let mut endpoint = Endpoint::from_shared(endpoint)?
            .http2_adaptive_window(true)
            .tcp_keepalive(Some(KEEPALIVE))
            .tcp_keepalive_interval(Some(KEEPALIVE))
            .tcp_keepalive_retries(Some(3));
        if endpoint.uri().scheme_str() == Some("https") {
            endpoint = endpoint.tls_config(ClientTlsConfig::new().with_webpki_roots())?;
        } else {
            ensure!(
                credentials.is_none(),
                "a plaintext --gcs-grpc-endpoint requires --gcs-anonymous"
            );
        }
        Ok(Self {
            endpoint,
            credentials,
            unresponsive_limit: unresponsive_limit.unwrap_or(DEFAULT_UNRESPONSIVE_LIMIT),
        })
    }
}

#[derive(Clone)]
pub(crate) struct StreamingUpload {
    client: StreamingClient,
    target: Url,
    spec: WriteObjectSpec,
}

impl StreamingUpload {
    pub(super) fn new(
        client: StreamingClient,
        target: &OutputTarget,
        condition: GcsWriteCondition,
    ) -> Result<Self> {
        let bucket = target
            .store_url()
            .host_str()
            .context("GCS output has no bucket")?;
        let if_generation_match = match condition {
            GcsWriteCondition::Unconditional => None,
            GcsWriteCondition::GenerationMatch(generation) => {
                ensure!(
                    generation >= 0,
                    "the expected GCS generation must be nonnegative"
                );
                Some(generation)
            }
        };
        let spec = WriteObjectSpec {
            resource: Some(Object {
                bucket: format!("projects/_/buckets/{bucket}"),
                name: target.object_path().as_ref().to_owned(),
                ..Object::default()
            }),
            if_generation_match,
            ..WriteObjectSpec::default()
        };
        Ok(Self {
            client,
            target: target.url().clone(),
            spec,
        })
    }

    pub(crate) async fn run(
        self,
        hashes: HashAlgorithms,
        hash_slots: Arc<Semaphore>,
        bytes: mpsc::Receiver<Bytes>,
        terminal: oneshot::Receiver<TerminalAction>,
        cancellation: CancellationToken,
    ) -> Result<Option<UploadedObject>, ObjectUploadError> {
        let target = self.target.clone();
        cancellation
            .run_until_cancelled(self.write(hashes, hash_slots, bytes, terminal))
            .await
            .transpose()
            .map_err(|source| ObjectUploadError::Complete { target, source })
    }

    async fn write(
        self,
        hashes: HashAlgorithms,
        hash_slots: Arc<Semaphore>,
        bytes: mpsc::Receiver<Bytes>,
        terminal: oneshot::Receiver<TerminalAction>,
    ) -> Result<UploadedObject> {
        let resource = self
            .spec
            .resource
            .as_ref()
            .expect("the upload has a destination");
        let routing = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("bucket", &resource.bucket)
            .finish();
        let authorization = if let Some(credentials) = self.client.credentials {
            let credential = credentials
                .get_credential()
                .await
                .context("get GCS credentials")?;
            let mut authorization: tonic::metadata::MetadataValue<_> =
                format!("Bearer {}", credential.bearer).parse()?;
            authorization.set_sensitive(true);
            Some(authorization)
        } else {
            None
        };

        let (describe, description) = oneshot::channel();
        let messages = write_requests(
            self.spec,
            self.target,
            hashes,
            hash_slots,
            bytes,
            terminal,
            describe,
        );
        // without a buffer, sending a message waits until the transport takes it
        let (sender, requests) = mpsc::channel(0);
        let mut request = Request::new(requests);
        request
            .metadata_mut()
            .insert("x-goog-request-params", routing.parse()?);
        if let Some(authorization) = authorization {
            request
                .metadata_mut()
                .insert("authorization", authorization);
        }
        // GCS allows 100 uploads at once on a connection, and one more waits until another ends. With
        // `nosort-multi` none ends until the input does, so uploads that share a connection can wait
        // for each other forever.
        let progress = UploadProgress::default();
        let mut storage = StorageClient::new(TrackedChannel {
            channel: self.client.endpoint.connect_lazy(),
            progress: progress.clone(),
        });
        let result = tokio::select! {
            biased;
            result = storage.write_object(request) => result,
            unresponsive = send_until_unresponsive(
                messages,
                sender,
                &progress,
                self.client.unresponsive_limit,
            ) => return Err(unresponsive),
        };
        // A real GCS rejection must win over the missing local completion caused by that rejection.
        let response = result.context("GCS WriteObject")?.into_inner();
        let Some(WriteStatus::Resource(object)) = response.write_status else {
            anyhow::bail!("GCS returned no finalized object from WriteObject");
        };
        ensure!(
            object.generation > 0,
            "GCS returned no generation from WriteObject"
        );
        Ok(description
            .await
            .context("GCS completed before Silk Chiffon finished encoding")??
            .with_gcs_info(GcsUploadInfo {
                generation: Some(object.generation.to_string()),
                etag: (!object.etag.is_empty()).then_some(object.etag),
            }))
    }
}

/// Reports the progress of the request that it sends.
#[derive(Clone)]
struct TrackedChannel {
    channel: Channel,
    progress: UploadProgress,
}

impl Service<http::Request<Body>> for TrackedChannel {
    type Response = <Channel as Service<http::Request<Body>>>::Response;
    type Error = <Channel as Service<http::Request<Body>>>::Error;
    type Future = <Channel as Service<http::Request<Body>>>::Future;

    fn poll_ready(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        self.channel
            .call(request.map(|body| Body::new(self.progress.track(body, PIECE_BYTES))))
    }
}

/// Sends `messages`, and returns an error once GCS took no more of one, or did not respond after the
/// last one, for at least as long as `limit`.
///
/// A limit on the whole RPC would also count the time to run the query and encode the file, and end a
/// healthy upload.
async fn send_until_unresponsive(
    messages: impl Stream<Item = WriteObjectRequest>,
    mut sender: mpsc::Sender<WriteObjectRequest>,
    progress: &UploadProgress,
    limit: Duration,
) -> anyhow::Error {
    let unresponsive =
        |_| anyhow!("GCS did not respond within the --gcs-request-timeout of {limit:?}");
    let mut messages = pin!(messages);
    let mut slowest = Duration::ZERO;
    while let Some(message) = messages.next().await {
        let started = Instant::now();
        let sent = progress.wait(limit, sender.send(message)).await;
        slowest = slowest.max(started.elapsed());
        match sent {
            Ok(Ok(())) => {}
            // the RPC ended, and its result says why
            Ok(Err(_)) => break,
            Err(error) => return unresponsive(error),
        }
    }
    drop(sender);
    // The transport and the system can hold several messages that GCS did not get yet, and nothing reports
    // when they send them. The slowest message shows how slow the network is. The whole upload does not,
    // because it includes the query.
    let limit_for_answer = limit.max(slowest * 4);
    match progress
        .wait(limit_for_answer, pending::<Infallible>())
        .await
    {
        Err(error) => unresponsive(error),
    }
}

fn write_requests(
    spec: WriteObjectSpec,
    target: Url,
    algorithms: HashAlgorithms,
    hash_slots: Arc<Semaphore>,
    mut bytes: mpsc::Receiver<Bytes>,
    mut terminal: oneshot::Receiver<TerminalAction>,
    describe: oneshot::Sender<Result<UploadedObject, tokio::task::JoinError>>,
) -> impl Stream<Item = WriteObjectRequest> {
    async_stream::stream! {
        let mut first = Some(FirstMessage::WriteObjectSpec(spec));
        let mut hasher = ObjectHasher::new(algorithms);
        let mut crc = 0;
        let mut offset = 0;
        let mut completing = false;
        loop {
            let chunk = if completing {
                bytes.next().await
            } else {
                tokio::select! {
                    biased;
                    action = &mut terminal => match action {
                        Ok(TerminalAction::Complete) => {
                            bytes.close();
                            completing = true;
                            continue;
                        }
                        Ok(TerminalAction::Abort) | Err(_) => return,
                    },
                    chunk = bytes.next() => chunk,
                    () = sleep(EMPTY_MESSAGE_INTERVAL) => {
                        yield WriteObjectRequest {
                            first_message: first.take(),
                            write_offset: offset,
                            data: Some(Data::ChecksummedData(ChecksummedData {
                                content: Bytes::new(),
                                crc32c: Some(0),
                            })),
                            ..WriteObjectRequest::default()
                        };
                        continue;
                    }
                }
            };
            let Some(mut chunk) = chunk else { break };
            while !chunk.is_empty() {
                let content = chunk.split_to(chunk.len().min(MAX_WRITE_CHUNK_BYTES));
                // The digest lanes retain the chunk even after gRPC has sent it.
                let slot = if algorithms.is_empty() {
                    None
                } else {
                    Some(Arc::new(
                        Arc::clone(&hash_slots).acquire_owned().await.expect("upload slots stay open"),
                    ))
                };
                hasher.update(&content);
                if let Some(slot) = slot {
                    hasher.hold(&slot);
                }
                let chunk_crc = crc32c::crc32c(&content);
                crc = crc32c::crc32c_combine(crc, chunk_crc, content.len());
                let size = i64::try_from(content.len()).expect("GCS message is capped at 2 MiB");
                yield WriteObjectRequest {
                    first_message: first.take(),
                    write_offset: offset,
                    data: Some(Data::ChecksummedData(ChecksummedData {
                        content,
                        crc32c: Some(chunk_crc),
                    })),
                    ..WriteObjectRequest::default()
                };
                offset += size;
            }
        }

        // A producer can drop its writer on error. Only explicit completion publishes the object.
        if !completing && !matches!(terminal.await, Ok(TerminalAction::Complete)) {
            return;
        }
        let object = hasher.finish(target).await;
        let ready = object.is_ok();
        let _ = describe.send(object);
        if ready {
            yield WriteObjectRequest {
                first_message: first,
                write_offset: offset,
                object_checksums: Some(ObjectChecksums { crc32c: Some(crc), ..ObjectChecksums::default() }),
                finish_write: true,
                ..WriteObjectRequest::default()
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::pin_mut;
    use http::{HeaderMap, HeaderValue, Response};
    use http_body_util::{BodyExt, Full};
    use hyper::{body::Incoming, server::conn::http2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tokio::{net::TcpListener, time::timeout};

    const LIMIT: Duration = Duration::from_millis(300);
    /// What storage.googleapis.com announces in its HTTP/2 settings.
    const GCS_STREAMS_PER_CONNECTION: u32 = 100;

    fn client(server: &TcpListener, unresponsive_limit: Option<Duration>) -> StreamingClient {
        let endpoint = format!("http://{}", server.local_addr().unwrap());
        StreamingClient::new(endpoint, None, unresponsive_limit).unwrap()
    }

    fn upload_with(client: StreamingClient) -> StreamingUpload {
        StreamingUpload {
            client,
            target: Url::parse("gs://test/export.parquet").unwrap(),
            spec: WriteObjectSpec {
                resource: Some(Object::default()),
                ..WriteObjectSpec::default()
            },
        }
    }

    /// Finalizes every upload that `listener` receives, and waits `pause` after each piece of one.
    async fn serve(listener: TcpListener, pause: Duration) {
        // a WriteObjectResponse whose resource has generation 7, after the prefix with its length
        const FINALIZED: &[u8] = &[0, 0, 0, 0, 4, 0x12, 2, 0x18, 7];

        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let answer = service_fn(move |request: http::Request<Incoming>| async move {
                let mut body = request.into_body();
                while let Some(frame) = body.frame().await {
                    frame?;
                    if !pause.is_zero() {
                        sleep(pause).await;
                    }
                }
                let trailers = HeaderMap::from_iter([(
                    http::HeaderName::from_static("grpc-status"),
                    HeaderValue::from_static("0"),
                )]);
                let body = Full::new(Bytes::from_static(FINALIZED))
                    .with_trailers(async { Some(Ok::<_, Infallible>(trailers)) });
                Ok::<_, hyper::Error>(
                    Response::builder()
                        .header("content-type", "application/grpc")
                        .body(body)
                        .unwrap(),
                )
            });
            tokio::spawn(
                http2::Builder::new(TokioExecutor::new())
                    .max_concurrent_streams(GCS_STREAMS_PER_CONNECTION)
                    .initial_stream_window_size(64 * 1024)
                    .serve_connection(TokioIo::new(stream), answer),
            );
        }
    }

    /// Uploads `chunks` with `client`. The input takes `delay` before each chunk and before the end.
    async fn upload(
        client: StreamingClient,
        chunks: Vec<Bytes>,
        delay: Duration,
    ) -> Result<Option<UploadedObject>, ObjectUploadError> {
        let upload = upload_with(client);
        let (mut output, input) = mpsc::channel(1);
        let (complete, terminal) = oneshot::channel();
        tokio::spawn(async move {
            for chunk in chunks {
                sleep(delay).await;
                if output.send(chunk).await.is_err() {
                    return;
                }
            }
            sleep(delay).await;
            let _ = complete.send(TerminalAction::Complete);
        });
        let run = upload.run(
            HashAlgorithms::default(),
            Arc::new(Semaphore::new(1)),
            input,
            terminal,
            CancellationToken::new(),
        );
        timeout(Duration::from_secs(10), run)
            .await
            .expect("no limit applied")
    }

    #[tokio::test]
    async fn the_timeout_does_not_count_a_slow_input() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = client(&listener, Some(LIMIT));
        tokio::spawn(serve(listener, Duration::ZERO));
        let chunks = vec![
            Bytes::from_static(b"rows"),
            Bytes::from(vec![0; MAX_WRITE_CHUNK_BYTES]),
        ];
        let uploaded = upload(client, chunks, LIMIT * 2).await.unwrap().unwrap();
        assert_eq!(uploaded.bytes_written(), 4 + MAX_WRITE_CHUNK_BYTES as u64);
    }

    #[tokio::test]
    async fn one_message_can_take_longer_than_the_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let limit = LIMIT * 2;
        let client = client(&listener, Some(limit));
        tokio::spawn(serve(listener, Duration::from_millis(6)));
        let started = std::time::Instant::now();
        let chunks = vec![Bytes::from(vec![0; MAX_WRITE_CHUNK_BYTES]); 2];
        upload(client, chunks, Duration::ZERO)
            .await
            .unwrap()
            .unwrap();
        assert!(started.elapsed() > limit * 2, "{:?}", started.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn the_end_of_a_slow_upload_can_stay_in_the_buffers_for_longer_than_the_timeout() {
        let limit = Duration::from_secs(30);
        let progress = UploadProgress::default();
        let (sender, mut messages) = mpsc::channel(0);
        let transport = async {
            messages.next().await.unwrap();
            let mut pieces = progress.track(Full::new(Bytes::from_static(b"four")), 1);
            while pieces.frame().await.is_some() {
                sleep(Duration::from_secs(20)).await;
            }
            // the message that ends the upload is small
            messages.next().await.unwrap();
            sleep(limit * 2).await;
        };
        let two = futures::stream::iter(vec![WriteObjectRequest::default(); 2]);
        tokio::select! {
            () = transport => {}
            error = send_until_unresponsive(two, sender, &progress, limit) => panic!("{error}"),
        }
    }

    #[tokio::test]
    async fn open_uploads_do_not_wait_for_each_other() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = client(&listener, None);
        tokio::spawn(serve(listener, Duration::ZERO));

        let mut inputs = Vec::new();
        let mut uploads = Vec::new();
        for _ in 0..GCS_STREAMS_PER_CONNECTION + 50 {
            let (output, input) = mpsc::channel(1);
            let (complete, terminal) = oneshot::channel();
            inputs.push((output, complete));
            uploads.push(tokio::spawn(upload_with(client.clone()).run(
                HashAlgorithms::default(),
                Arc::new(Semaphore::new(1)),
                input,
                terminal,
                CancellationToken::new(),
            )));
        }
        // like `nosort-multi`, write to each output in turn, and complete them only at the end
        let write = async {
            for _ in 0..5 {
                for (output, _) in &mut inputs {
                    output.send(Bytes::from(vec![0; 40_000])).await.unwrap();
                }
            }
            for (_, complete) in inputs {
                assert!(complete.send(TerminalAction::Complete).is_ok());
            }
            for upload in uploads {
                let uploaded = upload.await.unwrap().unwrap().unwrap();
                assert_eq!(uploaded.bytes_written(), 200_000);
            }
        };
        timeout(Duration::from_secs(10), write)
            .await
            .expect("the uploads wait for each other");
    }

    #[tokio::test]
    async fn the_timeout_ends_an_upload_that_gcs_does_not_answer() {
        // the system accepts the connection, and nothing reads from it
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        for (chunks, delay) in [
            // waits for the response
            (vec![Bytes::from_static(b"rows")], Duration::ZERO),
            // wait for room to send more data
            (
                vec![Bytes::from(vec![0; MAX_WRITE_CHUNK_BYTES]); 8],
                Duration::ZERO,
            ),
            // the transport takes several small messages at once, and looks for one more
            (
                vec![Bytes::from(vec![0; 10_000]); 200],
                Duration::from_millis(1),
            ),
        ] {
            let error = upload(client(&listener, Some(LIMIT)), chunks, delay)
                .await
                .unwrap_err();
            let error = format!("{:#}", anyhow::Error::new(error));
            assert!(error.contains("--gcs-request-timeout"), "{error}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_upload_without_data_is_never_silent_for_long() {
        let (mut output, input) = mpsc::channel(1);
        let (complete, terminal) = oneshot::channel();
        let (describe, _description) = oneshot::channel();
        let stream = write_requests(
            WriteObjectSpec::default(),
            Url::parse("gs://test/export.parquet").unwrap(),
            HashAlgorithms::default(),
            Arc::new(Semaphore::new(1)),
            input,
            terminal,
            describe,
        );
        pin_mut!(stream);
        let mut next = async || {
            timeout(Duration::from_secs(5 * 60), stream.next())
                .await
                .expect("GCS ends an upload that is silent for 6 minutes")
                .unwrap()
        };
        let empty = Some(Data::ChecksummedData(ChecksummedData {
            content: Bytes::new(),
            crc32c: Some(0),
        }));

        // before the first row, and again later
        let first = next().await;
        assert!(first.first_message.is_some());
        assert_eq!(first.data, empty);
        output.send(Bytes::from_static(b"rows")).await.unwrap();
        let rows = next().await;
        assert!(rows.first_message.is_none());
        assert_eq!(rows.write_offset, 0);
        for _ in 0..2 {
            let pause = next().await;
            assert_eq!(pause.write_offset, 4);
            assert_eq!(pause.data, empty);
            assert!(!pause.finish_write);
        }

        assert!(complete.send(TerminalAction::Complete).is_ok());
        let last = next().await;
        assert!(last.finish_write);
        assert_eq!(last.write_offset, 4);
        assert_eq!(
            last.object_checksums.unwrap().crc32c,
            Some(crc32c::crc32c(b"rows"))
        );
    }

    #[tokio::test]
    async fn writes_ordered_checked_messages_and_finishes_only_on_complete() {
        let (mut output, input) = mpsc::channel(1);
        let (complete, terminal) = oneshot::channel();
        let (describe, description) = oneshot::channel();
        let bytes = Bytes::from(vec![0x9a; MAX_WRITE_CHUNK_BYTES + 3]);
        output.send(bytes.clone()).await.unwrap();

        let hash_slots = Arc::new(Semaphore::new(1));
        let occupied = Arc::clone(&hash_slots).acquire_owned().await.unwrap();
        let stream = write_requests(
            WriteObjectSpec {
                if_generation_match: Some(0),
                ..WriteObjectSpec::default()
            },
            Url::parse("gs://test/export.parquet").unwrap(),
            [crate::HashAlgorithm::Crc32c].into_iter().collect(),
            hash_slots,
            input,
            terminal,
            describe,
        );
        pin_mut!(stream);
        assert!(futures::poll!(stream.next()).is_pending());
        drop(occupied);

        let first = stream.next().await.unwrap();
        assert!(matches!(
            &first.first_message,
            Some(FirstMessage::WriteObjectSpec(spec)) if spec.if_generation_match == Some(0)
        ));
        let second = stream.next().await.unwrap();
        for (message, offset, contents) in [
            (first, 0, &bytes[..MAX_WRITE_CHUNK_BYTES]),
            (
                second,
                MAX_WRITE_CHUNK_BYTES,
                &bytes[MAX_WRITE_CHUNK_BYTES..],
            ),
        ] {
            let Some(Data::ChecksummedData(data)) = message.data else {
                panic!("chunk missing");
            };
            assert_eq!(usize::try_from(message.write_offset).unwrap(), offset);
            assert_eq!(data.content, contents);
            assert_eq!(data.crc32c, Some(crc32c::crc32c(contents)));
            assert!(!message.finish_write);
        }
        // The writer dropped. Commit still requires the producer's successful terminal signal.
        drop(output);
        assert!(futures::poll!(stream.next()).is_pending());
        assert!(complete.send(TerminalAction::Complete).is_ok());
        let final_message = stream.next().await.unwrap();
        assert!(final_message.finish_write);
        assert_eq!(
            final_message.object_checksums.unwrap().crc32c,
            Some(crc32c::crc32c(&bytes))
        );
        let uploaded = description.await.unwrap().unwrap();
        assert_eq!(
            uploaded.bytes_written(),
            u64::try_from(bytes.len()).unwrap()
        );
        assert_eq!(
            uploaded.digests().get(crate::HashAlgorithm::Crc32c),
            Some(format!("{:08x}", crc32c::crc32c(&bytes)).as_str())
        );
    }
}
