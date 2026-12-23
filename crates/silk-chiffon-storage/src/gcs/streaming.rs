use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{Stream, StreamExt, channel::mpsc, stream};
use googleapis_tonic_google_storage_v2::google::storage::v2::{
    ChecksummedData, Object, ObjectChecksums, WriteObjectRequest, WriteObjectSpec,
    storage_client::StorageClient,
    write_object_request::{Data, FirstMessage},
    write_object_response::WriteStatus,
};
use object_store::gcp::GcpCredentialProvider;
use parking_lot::Mutex;
use tokio::sync::{Semaphore, oneshot};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
use url::Url;

use crate::{
    GcsUploadInfo, GcsWriteCondition, HashAlgorithms, ObjectUploadError, OutputTarget,
    UploadedObject, hash::ObjectHasher, upload::TerminalAction,
};

pub(crate) const MAX_WRITE_CHUNK_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct StreamingClient {
    channel: Channel,
    credentials: Option<GcpCredentialProvider>,
    timeout: Option<Duration>,
}

impl StreamingClient {
    pub(super) fn new(
        endpoint: String,
        credentials: Option<GcpCredentialProvider>,
        timeout: Option<Duration>,
    ) -> Result<Self> {
        let mut endpoint = Endpoint::from_shared(endpoint)?.http2_adaptive_window(true);
        if endpoint.uri().scheme_str() == Some("https") {
            endpoint = endpoint.tls_config(ClientTlsConfig::new().with_webpki_roots())?;
        } else {
            ensure!(
                credentials.is_none(),
                "a plaintext --gcs-grpc-endpoint requires --gcs-anonymous"
            );
        }
        Ok(Self {
            channel: endpoint.connect_lazy(),
            credentials,
            timeout,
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
        // the wait for the connection counts too
        let waiting_since = Arc::new(Mutex::new(Some(Instant::now())));
        let mut request = Request::new(record_waits(messages, Arc::clone(&waiting_since)));
        request
            .metadata_mut()
            .insert("x-goog-request-params", routing.parse()?);
        if let Some(authorization) = authorization {
            request
                .metadata_mut()
                .insert("authorization", authorization);
        }
        let mut storage = StorageClient::new(self.client.channel);
        let result = tokio::select! {
            biased;
            result = storage.write_object(request) => result,
            timeout = waited_too_long(&waiting_since, self.client.timeout) => anyhow::bail!(
                "GCS did not respond within the --gcs-request-timeout of {timeout:?}"
            ),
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

/// Sets `waiting_since` while GCS holds up the upload, and clears it while the query or the encoder does.
///
/// The transport asks for the next message only once GCS has room for more data. So the wait for GCS
/// lasts from one message until the transport asks for the next, and from the end of the stream until
/// the response.
fn record_waits(
    messages: impl Stream<Item = WriteObjectRequest>,
    waiting_since: Arc<Mutex<Option<Instant>>>,
) -> impl Stream<Item = WriteObjectRequest> {
    let mut messages = Box::pin(messages);
    stream::poll_fn(move |context| {
        let message = messages.poll_next_unpin(context);
        *waiting_since.lock() = message.is_ready().then(Instant::now);
        message
    })
}

/// Returns `timeout` once one wait for GCS has lasted that long.
///
/// A limit on the whole RPC would also count the time to run the query and encode the file, and end a
/// healthy upload.
async fn waited_too_long(
    waiting_since: &Mutex<Option<Instant>>,
    timeout: Option<Duration>,
) -> Duration {
    let Some(timeout) = timeout else {
        return std::future::pending().await;
    };
    loop {
        let waited = waiting_since
            .lock()
            .map_or(Duration::ZERO, |since| since.elapsed());
        match timeout.checked_sub(waited) {
            Some(left) if !left.is_zero() => tokio::time::sleep(left).await,
            _ => return timeout,
        }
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
    use std::convert::Infallible;

    use super::*;
    use futures::{SinkExt, pin_mut};
    use http::{HeaderMap, HeaderValue, Response};
    use http_body_util::{BodyExt, Full};
    use hyper::{body::Incoming, server::conn::http2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tokio::{
        net::TcpListener,
        time::{sleep, timeout},
    };

    const LIMIT: Duration = Duration::from_millis(300);

    /// Uploads `chunks` to `server`. The input takes `delay` before each chunk and before the end.
    async fn upload(
        server: &TcpListener,
        chunks: Vec<Bytes>,
        delay: Duration,
    ) -> Result<Option<UploadedObject>, ObjectUploadError> {
        let endpoint = format!("http://{}", server.local_addr().unwrap());
        let upload = StreamingUpload {
            client: StreamingClient::new(endpoint, None, Some(LIMIT)).unwrap(),
            target: Url::parse("gs://test/export.parquet").unwrap(),
            spec: WriteObjectSpec {
                resource: Some(Object::default()),
                ..WriteObjectSpec::default()
            },
        };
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
        // a WriteObjectResponse whose resource has generation 7, after the prefix with its length
        const FINALIZED: &[u8] = &[0, 0, 0, 0, 4, 0x12, 2, 0x18, 7];

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let serve = async {
            let (stream, _) = listener.accept().await.unwrap();
            let answer = service_fn(|request: http::Request<Incoming>| async {
                request.into_body().collect().await.unwrap();
                let trailers = HeaderMap::from_iter([(
                    http::HeaderName::from_static("grpc-status"),
                    HeaderValue::from_static("0"),
                )]);
                let body = Full::new(Bytes::from_static(FINALIZED))
                    .with_trailers(async { Some(Ok::<_, Infallible>(trailers)) });
                Ok::<_, Infallible>(
                    Response::builder()
                        .header("content-type", "application/grpc")
                        .body(body)
                        .unwrap(),
                )
            });
            http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), answer)
                .await
        };
        let chunks = vec![
            Bytes::from_static(b"rows"),
            Bytes::from(vec![0; MAX_WRITE_CHUNK_BYTES]),
        ];
        let uploaded = tokio::select! {
            uploaded = upload(&listener, chunks, LIMIT * 2) => uploaded.unwrap().unwrap(),
            served = serve => panic!("the server stopped first: {served:?}"),
        };
        assert_eq!(uploaded.bytes_written(), 4 + MAX_WRITE_CHUNK_BYTES as u64);
    }

    #[tokio::test]
    async fn the_timeout_ends_an_upload_that_gcs_does_not_answer() {
        // the system accepts the connection, and nothing reads from it
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // the first waits for the response, and the second for room to send more data
        for chunks in [
            vec![Bytes::from_static(b"rows")],
            vec![Bytes::from(vec![0; MAX_WRITE_CHUNK_BYTES]); 8],
        ] {
            let error = upload(&listener, chunks, Duration::ZERO).await.unwrap_err();
            let error = format!("{:#}", anyhow::Error::new(error));
            assert!(error.contains("--gcs-request-timeout"), "{error}");
        }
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
