//! Time limits that count only the time in which the server does nothing.

use std::{
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use thiserror::Error;
use tokio::{sync::Notify, time::sleep};

/// How much of an upload the transport takes at a time. Large messages and parts would otherwise show
/// no progress on a slow network.
const FRAME_BYTES: usize = 64 * 1024;

#[derive(Debug, Error)]
#[error("the server did not respond for {0:?}")]
pub(crate) struct Unresponsive(pub(crate) Duration);

/// The progress of one upload.
#[derive(Clone, Debug, Default)]
pub(crate) struct UploadProgress(Arc<Notify>);

impl UploadProgress {
    /// Reports each piece of `body` that the transport takes.
    pub(crate) fn track<B>(&self, body: B) -> UploadBody<B> {
        UploadBody {
            body,
            rest: Bytes::new(),
            progress: self.clone(),
        }
    }

    /// Waits for `operation`, unless the upload makes no progress for as long as `limit`.
    pub(crate) async fn wait<T>(
        &self,
        limit: Duration,
        operation: impl Future<Output = T>,
    ) -> Result<T, Unresponsive> {
        let mut operation = pin!(operation);
        loop {
            tokio::select! {
                biased;
                output = &mut operation => return Ok(output),
                () = self.0.notified() => {}
                () = sleep(limit) => return Err(Unresponsive(limit)),
            }
        }
    }
}

pub(crate) struct UploadBody<B> {
    body: B,
    /// What the transport did not take yet of the last frame of `body`.
    rest: Bytes,
    progress: UploadProgress,
}

impl<B: Body<Data = Bytes> + Unpin> Body for UploadBody<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        if self.rest.is_empty() {
            match ready!(Pin::new(&mut self.body).poll_frame(cx)) {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => self.rest = data,
                    Err(trailers) => return Poll::Ready(Some(Ok(trailers))),
                },
                end => return Poll::Ready(end),
            }
        }
        self.progress.0.notify_one();
        let length = self.rest.len().min(FRAME_BYTES);
        Poll::Ready(Some(Ok(Frame::data(self.rest.split_to(length)))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let rest = self.rest.len() as u64;
        let body = self.body.size_hint();
        let mut hint = SizeHint::new();
        hint.set_lower(body.lower() + rest);
        if let Some(upper) = body.upper() {
            hint.set_upper(upper + rest);
        }
        hint
    }
}
