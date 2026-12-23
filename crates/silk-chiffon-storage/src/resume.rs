//! Downloads that continue where a lost connection left them.

use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ObjectStore, Result, path::Path,
};

/// How much a request has to deliver before the download can continue with another one. Otherwise, a
/// server that sends a little and then hangs, each time, would never end the download.
const MIN_PROGRESS: u64 = 8 * 1024 * 1024;

/// Starts a download that continues when its connection is lost.
///
/// `object_store` also continues one, but its time for retries starts with the download, so a
/// connection that is lost late in a long download would end it without a single retry. Here, each
/// further request has all the retries again.
pub(crate) async fn get_resuming(
    store: &Arc<dyn ObjectStore>,
    location: &Path,
    options: GetOptions,
) -> Result<GetResult> {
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
    /// What the current request delivered.
    delivered: u64,
}

impl Download {
    async fn next(&mut self) -> Result<Option<Bytes>> {
        loop {
            match self.body.next().await.transpose() {
                Ok(Some(bytes)) => {
                    self.left.start += bytes.len() as u64;
                    self.delivered += bytes.len() as u64;
                    return Ok(Some(bytes));
                }
                Err(_) if self.delivered >= MIN_PROGRESS && !self.left.is_empty() => {
                    let options = GetOptions {
                        range: Some(GetRange::Bounded(self.left.clone())),
                        ..self.options.clone()
                    };
                    let rest = self.store.get_opts(&self.location, options).await?;
                    self.body = rest.into_stream();
                    self.delivered = 0;
                }
                end => return end,
            }
        }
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
        crate::handle::read_only_store(store, true)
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
}
