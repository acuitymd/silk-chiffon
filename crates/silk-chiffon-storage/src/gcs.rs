//! Google Cloud Storage backend for canonical `gs://` locations.

mod streaming;

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use streaming::StreamingClient;
pub(crate) use streaming::{MAX_WRITE_CHUNK_BYTES, StreamingUpload};

use async_trait::async_trait;
use base64::{Engine, prelude::BASE64_STANDARD};
use bytes::Bytes;
use clap::Args;
use http::{HeaderName, HeaderValue, Method};
use http_body_util::BodyExt;
use object_store::{
    ClientConfigKey, ClientOptions, ObjectStore, PutPayload, StaticCredentialProvider,
    client::{HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService},
    gcp::{GcpCredential, GoogleCloudStorage, GoogleCloudStorageBuilder, GoogleConfigKey},
};
use url::Url;

use crate::{
    GcsWriteCondition, OutputTarget, RetryConfig, StorageAccess, StorageBackend,
    StorageBackendBuildError,
    cloud::{endpoint_string, parse_endpoint, parse_positive_duration, validate_bucket_location},
    http_client::StorageConnector,
};

/// Non-secret Google Cloud Storage settings for one command invocation.
#[derive(Args, Default)]
#[group(id = "gcs-storage-args")]
struct GcsArgs {
    /// Override the Google Cloud Storage API endpoint.
    #[arg(
        id = "gcs-storage-endpoint",
        long = "gcs-endpoint",
        value_name = "URL",
        value_parser = parse_endpoint
    )]
    endpoint: Option<Url>,
    /// Override the GCS gRPC endpoint used for streaming uploads.
    #[arg(
        id = "gcs-storage-grpc-endpoint",
        long = "gcs-grpc-endpoint",
        value_name = "URL",
        value_parser = parse_endpoint
    )]
    grpc_endpoint: Option<Url>,
    /// Send unsigned requests without discovering credentials.
    #[arg(id = "gcs-storage-anonymous", long = "gcs-anonymous")]
    anonymous: bool,
    /// Limit how long Google Cloud Storage can be unresponsive during a request. The default is 30s, or 3m for
    /// a streaming upload.
    #[arg(
        id = "gcs-storage-request-timeout",
        long = "gcs-request-timeout",
        value_name = "DURATION",
        value_parser = parse_positive_duration
    )]
    request_timeout: Option<Duration>,
    #[arg(skip)]
    streaming_client: OnceLock<StreamingClient>,
}

/// Builds the feature-selected Google Cloud Storage backend.
///
/// Credentials remain in the upstream Application Default Credentials and
/// environment discovery chain. The command contributes only non-secret
/// endpoint, anonymous-access, and request-timeout settings.
///
/// # Errors
///
/// Returns [`StorageBackendBuildError`] if the built-in definition violates
/// storage-backend invariants.
pub fn backend() -> Result<StorageBackend, StorageBackendBuildError> {
    StorageBackend::with_args::<GcsArgs>()
        .name("gcs")
        .schemes(["gs"])
        .access(StorageAccess::ReadWrite)
        .location_validator(validate_location)
        .object_store_creator(create_object_store)
        .gcs_streaming_target(prepare_streaming_upload)
        .shared_retries()
        .build()
}

fn validate_location(location: &crate::Location, _settings: &GcsArgs) -> anyhow::Result<()> {
    validate_bucket_location(location)
}

fn create_object_store(
    store_url: &Url,
    settings: &GcsArgs,
    retry: Option<&RetryConfig>,
) -> anyhow::Result<Arc<dyn ObjectStore>> {
    Ok(Arc::new(build_store(store_url, settings, retry)?))
}

fn build_store(
    store_url: &Url,
    settings: &GcsArgs,
    retry: Option<&RetryConfig>,
) -> anyhow::Result<GoogleCloudStorage> {
    let bucket = store_url
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("Google Cloud Storage URL requires a bucket"))?;
    let mut builder = GoogleCloudStorageBuilder::from_env()
        .with_bucket_name(bucket)
        .with_http_connector(UploadChecksumConnector::default());

    if let Some(endpoint) = &settings.endpoint {
        builder = builder.with_base_url(&endpoint_string(endpoint));
    }
    if settings.anonymous {
        builder = builder.with_skip_signature(true).with_credentials(Arc::new(
            StaticCredentialProvider::new(GcpCredential {
                bearer: String::new(),
            }),
        ));
    }
    if let Some(timeout) = settings.request_timeout {
        builder = builder.with_config(
            object_store::gcp::GoogleConfigKey::Client(ClientConfigKey::Timeout),
            humantime::format_duration(timeout).to_string(),
        );
    }
    if let Some(retry) = retry {
        builder = builder.with_retry(retry.clone());
    }

    Ok(builder.build()?)
}

fn prepare_streaming_upload(
    target: &OutputTarget,
    condition: GcsWriteCondition,
    settings: &GcsArgs,
) -> anyhow::Result<StreamingUpload> {
    let client = if let Some(client) = settings.streaming_client.get() {
        client
    } else {
        let endpoint = match &settings.grpc_endpoint {
            Some(endpoint) => endpoint_string(endpoint),
            None if settings.endpoint.is_some()
                || GoogleCloudStorageBuilder::from_env()
                    .get_config_value(&GoogleConfigKey::BaseUrl)
                    .is_some() =>
            {
                anyhow::bail!(
                    "The HTTP endpoint override does not apply to gRPC. Set --gcs-grpc-endpoint for streaming uploads"
                )
            }
            None => "https://storage.googleapis.com".to_owned(),
        };
        let credentials = if settings.anonymous {
            None
        } else {
            let store = build_store(target.store_url(), settings, None)?;
            Some(Arc::clone(store.credentials()))
        };
        let client = StreamingClient::new(endpoint, credentials, settings.request_timeout)?;
        settings.streaming_client.get_or_init(|| client)
    };
    StreamingUpload::new(client.clone(), target, condition)
}

const GOOG_HASH: HeaderName = HeaderName::from_static("x-goog-hash");
const GOOG_COPY_SOURCE: HeaderName = HeaderName::from_static("x-goog-copy-source");

/// Sends a CRC-32C of every upload body, so Cloud Storage rejects bytes that changed after we sent
/// them.
///
/// object_store sends no checksum to Cloud Storage, and its multipart part requests take no
/// headers, so the checksum is added to each request here instead. TLS already protects the
/// bytes on the wire; this check also covers the HTTP stack after the checksum and Cloud
/// Storage's side before the bytes are stored.
#[derive(Debug, Default)]
struct UploadChecksumConnector(StorageConnector);

impl HttpConnector for UploadChecksumConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(UploadChecksumService(
            self.0.connect(options)?,
        )))
    }
}

#[derive(Debug)]
struct UploadChecksumService(HttpClient);

#[async_trait]
impl HttpService for UploadChecksumService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let request = if carries_upload_bytes(&request) {
            with_crc32c(request).await?
        } else {
            request
        };
        self.0.execute(request).await
    }
}

/// Object puts and multipart part puts are the only PUT requests with a body. A server-side copy
/// is a PUT whose body is empty.
fn carries_upload_bytes(request: &HttpRequest) -> bool {
    request.method() == Method::PUT
        && !request.headers().contains_key(GOOG_COPY_SOURCE)
        && request.body().content_length() > 0
}

async fn with_crc32c(request: HttpRequest) -> Result<HttpRequest, HttpError> {
    let (mut parts, mut body) = request.into_parts();
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut crc = 0;
    while let Some(frame) = body.frame().await {
        if let Ok(chunk) = frame?.into_data() {
            crc = crc32c::crc32c_append(crc, &chunk);
            chunks.push(chunk);
        }
    }
    let value = format!("crc32c={}", BASE64_STANDARD.encode(crc.to_be_bytes()));
    parts.headers.insert(
        GOOG_HASH,
        HeaderValue::from_str(&value).expect("base64 is a valid header value"),
    );
    Ok(HttpRequest::from_parts(
        parts,
        chunks.into_iter().collect::<PutPayload>().into(),
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use object_store::client::HttpRequestBody;

    use super::*;

    #[derive(Clone, Debug, Default)]
    struct Recorder(Arc<Mutex<Vec<(http::HeaderMap, Bytes)>>>);

    #[async_trait]
    impl HttpService for Recorder {
        async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let (parts, body) = request.into_parts();
            let body = body.collect().await?.to_bytes();
            self.0.lock().unwrap().push((parts.headers, body));
            Ok(HttpResponse::new(Bytes::new().into()))
        }
    }

    async fn send(
        method: Method,
        headers: &[(&str, &str)],
        body: HttpRequestBody,
    ) -> (Option<String>, Bytes) {
        let recorder = Recorder::default();
        let service = UploadChecksumService(HttpClient::new(recorder.clone()));
        let mut request = HttpRequest::new(body);
        *request.method_mut() = method;
        for (name, value) in headers {
            request.headers_mut().insert(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        service.call(request).await.unwrap();
        let (headers, body) = recorder.0.lock().unwrap().pop().unwrap();
        let hash = headers
            .get(GOOG_HASH)
            .map(|value| value.to_str().unwrap().to_owned());
        (hash, body)
    }

    #[tokio::test]
    async fn upload_bodies_carry_their_crc32c() {
        let payload: PutPayload = [Bytes::from_static(b"1234"), Bytes::from_static(b"56789")]
            .into_iter()
            .collect();
        let (hash, body) = send(Method::PUT, &[], payload.into()).await;

        // CRC-32C of "123456789" is 0xe3069283.
        assert_eq!(hash.as_deref(), Some("crc32c=4waSgw=="));
        assert_eq!(body, Bytes::from_static(b"123456789"));
    }

    #[tokio::test]
    async fn other_requests_are_unchanged() {
        let xml = Bytes::from_static(b"<CompleteMultipartUpload/>");
        let (hash, body) = send(Method::POST, &[], xml.clone().into()).await;
        assert_eq!(hash, None);
        assert_eq!(body, xml);

        let (hash, _) = send(
            Method::PUT,
            &[("x-goog-copy-source", "bucket/source")],
            Bytes::new().into(),
        )
        .await;
        assert_eq!(hash, None);
    }
}
