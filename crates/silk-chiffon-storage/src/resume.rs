//! Downloads that continue where a lost connection left them.

use std::{ops::Range, sync::Arc, time::Duration};

use bytes::Bytes;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ObjectStore, Result, path::Path,
};
use tokio::time::Instant;

/// How much a request has to deliver before the download can continue with another one. Otherwise, a
/// server that sends a little and then hangs, each time, would never end the download.
const MIN_PROGRESS: u64 = 8 * 1024 * 1024;

/// Starts a download that continues when its connection is lost.
///
/// `object_store` also continues one, but its time for retries starts with the download, so a
/// connection that is lost late in a long download would end it without a single retry. Here, each
/// further request has all the retries again.
///
/// `retry_timeout` is that time for retries. A reader that pauses can use it up, and a server can close
/// a connection that nobody reads from.
pub(crate) async fn get_resuming(
    store: &Arc<dyn ObjectStore>,
    location: &Path,
    options: GetOptions,
    retry_timeout: Duration,
) -> Result<GetResult> {
    let requested = Instant::now();
    let result = store.get_opts(location, options.clone()).await?;
    let Some(e_tag) = result.meta.e_tag.clone() else {
        // nothing would show that the rest comes from the same object
        return Ok(result);
    };
    let meta = result.meta.clone();
    let range = result.range.clone();
    let attributes = result.attributes.clone();
    let extensions = result.extensions.clone();
    let download = Download {
        store: Arc::clone(store),
        location: location.clone(),
        options: GetOptions {
            if_match: Some(e_tag),
            ..options
        },
        left: range.clone(),
        body: result.into_stream(),
        retry_timeout,
        requested,
        waited: requested.elapsed(),
        delivered: 0,
    };
    let body = stream::try_unfold(download, async |mut download| {
        Ok(download.next().await?.map(|bytes| (bytes, download)))
    });
    Ok(GetResult {
        payload: GetResultPayload::Stream(body.boxed()),
        meta,
        range,
        attributes,
        extensions,
    })
}

struct Download {
    store: Arc<dyn ObjectStore>,
    location: Path,
    options: GetOptions,
    left: Range<u64>,
    body: BoxStream<'static, Result<Bytes>>,
    retry_timeout: Duration,
    /// When the current request started, how much of the time since then was spent on it and not by the
    /// reader, and what it delivered.
    requested: Instant,
    waited: Duration,
    delivered: u64,
}

impl Download {
    async fn next(&mut self) -> Result<Option<Bytes>> {
        loop {
            let asked = Instant::now();
            let next = self.body.next().await;
            self.waited += asked.elapsed();
            match next.transpose() {
                Ok(Some(bytes)) => {
                    self.left.start += bytes.len() as u64;
                    self.delivered += bytes.len() as u64;
                    return Ok(Some(bytes));
                }
                Err(_) if self.can_continue() => {
                    self.requested = Instant::now();
                    let options = GetOptions {
                        range: Some(GetRange::Bounded(self.left.clone())),
                        ..self.options.clone()
                    };
                    let rest = self.store.get_opts(&self.location, options).await?;
                    self.body = rest.into_stream();
                    self.waited = self.requested.elapsed();
                    self.delivered = 0;
                }
                end => return end,
            }
        }
    }

    fn can_continue(&self) -> bool {
        let reader_used_up_the_retries =
            self.requested.elapsed() > self.retry_timeout && self.waited <= self.retry_timeout;
        !self.left.is_empty() && (self.delivered >= MIN_PROGRESS || reader_used_up_the_retries)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use object_store::{
        CopyOptions, ListResult, MultipartUpload, ObjectMeta, ObjectStoreExt, PutMultipartOptions,
        PutOptions, PutPayload, PutResult, memory::InMemory,
    };

    use super::*;

    /// Loses the connection of every download after `delivers` bytes.
    #[derive(Debug)]
    struct LosesConnections {
        inner: InMemory,
        delivers: usize,
        requests: AtomicUsize,
    }

    impl std::fmt::Display for LosesConnections {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.inner.fmt(formatter)
        }
    }

    #[async_trait]
    impl ObjectStore for LosesConnections {
        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            let mut result = self.inner.get_opts(location, options.clone()).await?;
            let bytes = self
                .inner
                .get_opts(location, options)
                .await?
                .bytes()
                .await?;
            let lost = (bytes.len() > self.delivers).then(|| object_store::Error::Generic {
                store: "test",
                source: "connection lost".into(),
            });
            let delivered = bytes.slice(..bytes.len().min(self.delivers));
            result.payload = GetResultPayload::Stream(
                stream::iter([Ok(delivered)].into_iter().chain(lost.map(Err))).boxed(),
            );
            Ok(result)
        }

        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            options: PutOptions,
        ) -> Result<PutResult> {
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            options: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    const RETRY_TIMEOUT: Duration = Duration::from_secs(180);
    const PROGRESS: usize = 8 * 1024 * 1024;
    const _: () = assert!(PROGRESS as u64 == MIN_PROGRESS);

    fn object() -> Bytes {
        (0..=u8::MAX).cycle().take(PROGRESS * 5 / 2).collect()
    }

    async fn store(delivers: usize) -> (Arc<LosesConnections>, Path) {
        let location = Path::from("object");
        let inner = InMemory::new();
        inner.put(&location, object().into()).await.unwrap();
        let store = LosesConnections {
            inner,
            delivers,
            requests: AtomicUsize::new(0),
        };
        (Arc::new(store), location)
    }

    fn resuming(store: &Arc<LosesConnections>) -> Arc<dyn ObjectStore> {
        let store: Arc<dyn ObjectStore> = Arc::<LosesConnections>::clone(store);
        crate::handle::read_only_store(store, Some(RETRY_TIMEOUT))
    }

    #[tokio::test]
    async fn a_download_continues_as_long_as_it_progresses() {
        let (store, location) = store(PROGRESS).await;
        let read = resuming(&store);

        let whole = read.get(&location).await.unwrap().bytes().await.unwrap();
        assert!(whole == object());
        assert_eq!(store.requests.load(Ordering::Relaxed), 3);

        let range = 1..PROGRESS as u64 * 2;
        let ranges = read.get_ranges(&location, &[range]).await.unwrap();
        assert!(ranges == [object().slice(1..PROGRESS * 2)]);
    }

    #[tokio::test]
    async fn a_download_that_hardly_progresses_is_an_error() {
        let (store, location) = store(PROGRESS - 1).await;
        let read = resuming(&store);

        let download = read.get(&location).await.unwrap();
        let error = download.bytes().await.unwrap_err();
        assert!(error.to_string().contains("connection lost"), "{error}");
        assert_eq!(store.requests.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_pauses_does_not_use_up_the_retries() {
        let (store, location) = store(PROGRESS / 2).await;
        let read = resuming(&store);

        let mut body = read.get(&location).await.unwrap().into_stream();
        let mut whole = Vec::new();
        while let Some(bytes) = body.next().await {
            whole.extend(bytes.unwrap());
            tokio::time::sleep(RETRY_TIMEOUT * 2).await;
        }
        assert!(whole == object());
    }

    #[tokio::test]
    async fn a_download_does_not_continue_with_another_object() {
        let (store, location) = store(PROGRESS).await;
        let read = resuming(&store);

        let mut body = read.get(&location).await.unwrap().into_stream();
        body.next().await.unwrap().unwrap();
        store.put(&location, object().into()).await.unwrap();
        let error = body.next().await.unwrap().unwrap_err();
        assert!(
            matches!(error, object_store::Error::Precondition { .. }),
            "{error}"
        );
    }

    /// Serves `object()` to two requests. The first connection is lost after `PROGRESS` bytes, and the
    /// second request gets `rest` as its response and then loses its connection.
    #[cfg(feature = "s3")]
    async fn download_with_rest(status: &str, content_range: &str, rest: Bytes) -> Result<Bytes> {
        use object_store::{RetryConfig, aws::AmazonS3Builder};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let left = object().len() - PROGRESS;
        let responses = [
            (
                format!("200 OK\r\nContent-Length: {}", object().len()),
                object().slice(..PROGRESS),
            ),
            (
                format!("{status}\r\nContent-Length: {left}\r\nContent-Range: {content_range}"),
                rest,
            ),
        ];
        let server = tokio::spawn(async move {
            for (head, body) in responses {
                let (mut connection, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(connection.read_u8().await.unwrap());
                }
                let head = format!(
                    "HTTP/1.1 {head}\r\nETag: \"one\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\r\n"
                );
                connection.write_all(head.as_bytes()).await.unwrap();
                // a client that rejects the response closes the connection
                let _ = connection.write_all(&body).await;
            }
        });

        let store = AmazonS3Builder::new()
            .with_http_connector(crate::http_client::StorageConnector)
            .with_endpoint(endpoint)
            .with_bucket_name("bucket")
            .with_allow_http(true)
            .with_skip_signature(true)
            // only a request that has no retries left loses its connection to this module
            .with_retry(RetryConfig {
                max_retries: 0,
                ..RetryConfig::default()
            })
            .build()
            .unwrap();
        let read = crate::handle::read_only_store(Arc::new(store), Some(RETRY_TIMEOUT));
        let whole = read.get(&Path::from("object")).await?.bytes().await;
        server.await.unwrap();
        whole
    }

    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn a_download_continues_only_with_exactly_the_bytes_that_are_left() {
        let last = object().len() - 1;
        let size = object().len();
        let range = format!("bytes {PROGRESS}-{last}/{size}");
        let left = object().slice(PROGRESS..);

        let whole = download_with_rest("206 Partial Content", &range, left.clone()).await;
        assert!(whole.unwrap() == object());

        let from_the_start = format!("bytes 0-{}/{size}", left.len() - 1);
        for (status, content_range, rest) in [
            ("200 OK", range.as_str(), object()),
            ("206 Partial Content", &from_the_start, object()),
            ("206 Partial Content", &range, left.slice(..left.len() - 1)),
        ] {
            let result = download_with_rest(status, content_range, rest).await;
            assert!(result.is_err(), "{status}, {content_range}");
        }
    }
}
