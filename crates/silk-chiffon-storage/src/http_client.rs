//! The HTTP client for cloud storage.
//!
//! `object_store`'s own client limits a whole request. That also counts the time to move a lot of
//! data over a slow network, and the time that the reader of a download spends on the data it already
//! has. This client instead limits how long the server does nothing: it takes no more of an upload,
//! or sends no more of a response that we are waiting for.

use std::{
    error::Error as _,
    pin::Pin,
    str::FromStr,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use object_store::{
    ClientConfigKey, ClientOptions,
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpResponseBody, HttpService,
    },
};
use rand::seq::SliceRandom;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use tokio::time::{Sleep, sleep};

use crate::progress::{Unresponsive, UploadProgress};

/// Small, so that an upload on a slow network shows progress well within the default limit of 30 seconds.
const PIECE_BYTES: usize = 64 * 1024;

#[derive(Debug, Default)]
pub(crate) struct StorageConnector;

impl HttpConnector for StorageConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let service =
            StorageHttpClient::new(options).map_err(|source| object_store::Error::Generic {
                store: "HTTP client",
                source: source.into(),
            })?;
        Ok(HttpClient::new(service))
    }
}

#[derive(Debug)]
struct StorageHttpClient {
    client: reqwest::Client,
    unresponsive_limit: Duration,
    /// The same limit for the body of a response, which `AWS_READ_TIMEOUT` and `GOOGLE_READ_TIMEOUT` can
    /// make shorter.
    download_limit: Duration,
}

impl StorageHttpClient {
    fn new(options: &ClientOptions) -> anyhow::Result<Self> {
        let unresponsive_limit =
            duration(options, ClientConfigKey::Timeout)?.unwrap_or(Duration::MAX);
        let read_timeout = duration(options, ClientConfigKey::ReadTimeout)?;
        Ok(Self {
            client: build_client(options)?,
            unresponsive_limit,
            download_limit: read_timeout
                .map_or(unresponsive_limit, |it| it.min(unresponsive_limit)),
        })
    }
}

/// Applies the settings that `object_store` reads from the environment, such as `GOOGLE_PROXY_URL` and
/// `AWS_ALLOW_HTTP`, except the two time limits that [`StorageHttpClient`] applies itself.
fn build_client(options: &ClientOptions) -> anyhow::Result<reqwest::Client> {
    use ClientConfigKey as Key;

    let mut builder = reqwest::Client::builder()
        .https_only(!flag(options, Key::AllowHttp)?)
        .danger_accept_invalid_certs(flag(options, Key::AllowInvalidCertificates)?)
        .http2_keep_alive_while_idle(flag(options, Key::Http2KeepAliveWhileIdle)?)
        // another crate can turn these on for every client, and then `Content-Length` and byte ranges do
        // not match what the reader gets
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .user_agent(
            options
                .get_config_value(&Key::UserAgent)
                .unwrap_or_else(|| concat!("silk-chiffon/", env!("CARGO_PKG_VERSION")).to_owned()),
        );
    if flag(options, Key::NoSystemCertificates)? {
        builder = builder.tls_certs_only(std::iter::empty());
    }
    if flag(options, Key::RandomizeAddresses)? {
        builder = builder.dns_resolver(Arc::new(ShuffledAddresses));
    }
    if flag(options, Key::Http1Only)? {
        builder = builder.http1_only();
    }
    if flag(options, Key::Http2Only)? {
        builder = builder.http2_prior_knowledge();
    }
    if let Some(timeout) = duration(options, Key::ConnectTimeout)? {
        builder = builder.connect_timeout(timeout);
    }
    if let Some(timeout) = duration(options, Key::PoolIdleTimeout)? {
        builder = builder.pool_idle_timeout(timeout);
    }
    if let Some(interval) = duration(options, Key::Http2KeepAliveInterval)? {
        builder = builder.http2_keep_alive_interval(interval);
    }
    if let Some(timeout) = duration(options, Key::Http2KeepAliveTimeout)? {
        builder = builder.http2_keep_alive_timeout(timeout);
    }
    if let Some(connections) = parsed(options, Key::PoolMaxIdlePerHost)? {
        builder = builder.pool_max_idle_per_host(connections);
    }
    if let Some(size) = parsed::<u32>(options, Key::Http2MaxFrameSize)? {
        builder = builder.http2_max_frame_size(size);
    }
    if let Some(url) = options.get_config_value(&Key::ProxyUrl) {
        let excluded = options
            .get_config_value(&Key::ProxyExcludes)
            .and_then(|hosts| reqwest::NoProxy::from_string(&hosts));
        builder = builder.proxy(reqwest::Proxy::all(url)?.no_proxy(excluded));
        if let Some(certificate) = options.get_config_value(&Key::ProxyCaCertificate) {
            builder =
                builder.tls_certs_merge([reqwest::Certificate::from_pem(certificate.as_bytes())?]);
        }
    }
    Ok(builder.build()?)
}

fn flag(options: &ClientOptions, key: ClientConfigKey) -> anyhow::Result<bool> {
    let value = options
        .get_config_value(&key)
        .map(|value| value.to_ascii_lowercase());
    Ok(match value.as_deref() {
        None | Some("false" | "0" | "no" | "off" | "n") => false,
        Some("true" | "1" | "yes" | "on" | "y") => true,
        Some(value) => anyhow::bail!("{} is not a boolean: {value}", key.as_ref()),
    })
}

fn duration(options: &ClientOptions, key: ClientConfigKey) -> anyhow::Result<Option<Duration>> {
    Ok(options
        .get_config_value(&key)
        .map(|value| humantime::parse_duration(&value))
        .transpose()?)
}

fn parsed<T>(options: &ClientOptions, key: ClientConfigKey) -> anyhow::Result<Option<T>>
where
    T: FromStr<Err: std::error::Error + Send + Sync + 'static>,
{
    Ok(options
        .get_config_value(&key)
        .map(|value| value.parse())
        .transpose()?)
}

/// Spreads connections over the addresses of the server, as `object_store`'s client does.
struct ShuffledAddresses;

impl Resolve for ShuffledAddresses {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let mut addresses: Vec<_> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            addresses.shuffle(&mut rand::rng());
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

impl From<Unresponsive> for HttpError {
    fn from(error: Unresponsive) -> Self {
        Self::new(HttpErrorKind::Timeout, error)
    }
}

#[async_trait]
impl HttpService for StorageHttpClient {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let limit = self.unresponsive_limit;
        let (parts, body) = request.into_parts();
        let url = parts
            .uri
            .to_string()
            .parse()
            .map_err(|error| HttpError::new(HttpErrorKind::Unknown, error))?;
        let mut request = reqwest::Request::new(parts.method, url);
        *request.headers_mut() = parts.headers;
        let progress = UploadProgress::default();
        if body.content_length() > 0 {
            *request.body_mut() = Some(reqwest::Body::wrap(progress.track(body, PIECE_BYTES)));
        }
        let response = progress
            .wait(limit, self.client.execute(request))
            .await?
            .map_err(http_error)?;
        let (parts, body) = http::Response::from(response).into_parts();
        Ok(HttpResponse::from_parts(
            parts,
            HttpResponseBody::new(ResponseBody {
                inner: body,
                limit: self.download_limit,
                waiting: None,
            }),
        ))
    }
}

/// Limits each wait for data. The reader can take as long as it wants between reads.
struct ResponseBody {
    inner: reqwest::Body,
    limit: Duration,
    waiting: Option<Pin<Box<Sleep>>>,
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        // before the timer, because data can have arrived while the reader was busy
        if let Poll::Ready(frame) = Pin::new(&mut self.inner).poll_frame(cx) {
            self.waiting = None;
            return Poll::Ready(frame.map(|frame| frame.map_err(http_error)));
        }
        let limit = self.limit;
        let waiting = self.waiting.get_or_insert_with(|| Box::pin(sleep(limit)));
        ready!(waiting.as_mut().poll(cx));
        self.waiting = None;
        Poll::Ready(Some(Err(Unresponsive(limit).into())))
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Classifies an error the way `object_store` does for its own client, because the kind decides whether
/// a request is retried.
fn http_error(error: reqwest::Error) -> HttpError {
    let kind = if error.is_timeout() {
        HttpErrorKind::Timeout
    } else if error.is_connect() {
        HttpErrorKind::Connect
    } else if error.is_decode() {
        HttpErrorKind::Decode
    } else {
        std::iter::successors(error.source(), |cause| (*cause).source())
            .find_map(kind_of_cause)
            .unwrap_or(HttpErrorKind::Unknown)
    };
    // object_store adds the URL itself, unless it is a secret
    HttpError::new(kind, error.without_url())
}

fn kind_of_cause(cause: &(dyn std::error::Error + 'static)) -> Option<HttpErrorKind> {
    use std::io::ErrorKind;

    if let Some(error) = cause.downcast_ref::<hyper::Error>() {
        if error.is_closed() || error.is_incomplete_message() || error.is_body_write_aborted() {
            return Some(HttpErrorKind::Request);
        }
        return error.is_timeout().then_some(HttpErrorKind::Timeout);
    }
    match cause.downcast_ref::<std::io::Error>()?.kind() {
        ErrorKind::TimedOut => Some(HttpErrorKind::Timeout),
        ErrorKind::ConnectionAborted
        | ErrorKind::ConnectionReset
        | ErrorKind::BrokenPipe
        | ErrorKind::UnexpectedEof => Some(HttpErrorKind::Interrupted),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;
    use object_store::{PutPayload, client::HttpRequestBody};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        time::timeout,
    };

    use super::*;

    const LIMIT: Duration = Duration::from_millis(500);
    /// More than the socket buffers hold, so the server's reads set the pace of an upload.
    const UPLOAD_BYTES: usize = 24 * 1024 * 1024;

    /// Sends `body` to a server that handles its one connection with `answer`.
    async fn send<F>(
        body: HttpRequestBody,
        answer: impl FnOnce(TcpStream) -> F,
    ) -> Result<HttpResponse, HttpError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/object", listener.local_addr().unwrap());
        let options = ClientOptions::new()
            .with_allow_http(true)
            .with_timeout(LIMIT);
        let client = StorageConnector.connect(&options).unwrap();
        let mut request = HttpRequest::new(body);
        *request.method_mut() = http::Method::PUT;
        *request.uri_mut() = url.parse().unwrap();
        let (response, ()) = tokio::join!(
            async {
                timeout(Duration::from_secs(20), client.execute(request))
                    .await
                    .expect("the client gives up on its own")
            },
            async {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(answer(stream));
            },
        );
        response
    }

    fn upload() -> HttpRequestBody {
        PutPayload::from(vec![7; UPLOAD_BYTES]).into()
    }

    /// Reads a request with a body of `length` bytes, waiting `pause` after every 256 KiB.
    async fn read_request(stream: &mut TcpStream, length: usize, pause: Duration) {
        let mut buffer = vec![0; 256 * 1024];
        let mut received = Vec::new();
        let body_start = loop {
            let read = stream.read(&mut buffer).await.unwrap();
            assert_ne!(read, 0, "the client closed the connection");
            received.extend_from_slice(&buffer[..read]);
            if let Some(end) = received.windows(4).position(|end| end == b"\r\n\r\n") {
                break end + 4;
            }
        };
        let mut left = length - (received.len() - body_start);
        while left > 0 {
            let wanted = left.min(buffer.len());
            stream.read_exact(&mut buffer[..wanted]).await.unwrap();
            left -= wanted;
            sleep(pause).await;
        }
    }

    async fn respond(stream: &mut TcpStream, length: usize) {
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\n\r\n");
        stream.write_all(head.as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn an_upload_can_take_longer_than_the_limit() {
        let started = std::time::Instant::now();
        let response = send(upload(), async |mut stream| {
            read_request(&mut stream, UPLOAD_BYTES, Duration::from_millis(15)).await;
            respond(&mut stream, 0).await;
        })
        .await
        .unwrap();

        assert_eq!(response.status(), 200);
        assert!(started.elapsed() > 2 * LIMIT, "{:?}", started.elapsed());
    }

    #[tokio::test]
    async fn a_server_that_stops_taking_an_upload_is_a_timeout() {
        let error = send(upload(), async |stream| {
            sleep(Duration::from_secs(60)).await;
            drop(stream);
        })
        .await
        .unwrap_err();

        assert_eq!(error.kind(), HttpErrorKind::Timeout);
    }

    #[tokio::test]
    async fn a_server_that_does_not_answer_is_a_timeout() {
        let error = send(HttpRequestBody::empty(), async |mut stream| {
            read_request(&mut stream, 0, Duration::ZERO).await;
            sleep(Duration::from_secs(60)).await;
        })
        .await
        .unwrap_err();

        assert_eq!(error.kind(), HttpErrorKind::Timeout);
    }

    #[tokio::test]
    async fn a_download_can_take_longer_than_the_limit() {
        let response = send(HttpRequestBody::empty(), async |mut stream| {
            read_request(&mut stream, 0, Duration::ZERO).await;
            respond(&mut stream, 10).await;
            for byte in 0..10 {
                sleep(LIMIT / 4).await;
                stream.write_all(&[byte]).await.unwrap();
            }
        })
        .await
        .unwrap();

        let body = response.into_body().bytes().await.unwrap();
        assert_eq!(body, Bytes::from_iter(0..10));
    }

    #[tokio::test]
    async fn a_download_that_stops_is_a_timeout() {
        let response = send(HttpRequestBody::empty(), async |mut stream| {
            read_request(&mut stream, 0, Duration::ZERO).await;
            respond(&mut stream, 10).await;
            stream.write_all(&[1]).await.unwrap();
            sleep(Duration::from_secs(60)).await;
        })
        .await
        .unwrap();

        let error = response.into_body().bytes().await.unwrap_err();
        assert_eq!(error.kind(), HttpErrorKind::Timeout);
    }

    #[test]
    fn a_read_timeout_from_the_environment_limits_downloads() {
        let options = ClientOptions::new().with_config(ClientConfigKey::ReadTimeout, "1s");
        let client = StorageHttpClient::new(&options).unwrap();
        assert_eq!(client.download_limit, Duration::from_secs(1));
        assert_eq!(client.unresponsive_limit, Duration::from_secs(30));
    }

    #[tokio::test]
    async fn a_reader_can_pause_for_longer_than_the_limit() {
        let response = send(HttpRequestBody::empty(), async |mut stream| {
            read_request(&mut stream, 0, Duration::ZERO).await;
            respond(&mut stream, 2).await;
            stream.write_all(&[1]).await.unwrap();
            sleep(LIMIT / 4).await;
            stream.write_all(&[2]).await.unwrap();
            sleep(Duration::from_secs(60)).await;
        })
        .await
        .unwrap();

        let mut body = response.into_body();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        // the reader waits for the second byte for a moment, and then turns to something else
        assert!(timeout(LIMIT / 100, body.frame()).await.is_err());
        sleep(2 * LIMIT).await;
        let second = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!((&first[..], &second[..]), (&[1][..], &[2][..]));
    }
}
