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
use tokio::{
    sync::Notify,
    time::{Instant, sleep},
};

#[derive(Debug, Error)]
#[error("the server did not respond for {0:?}")]
pub(crate) struct Unresponsive(pub(crate) Duration);

/// The progress of one upload.
#[derive(Clone, Debug, Default)]
pub(crate) struct UploadProgress(Arc<Notify>);

impl UploadProgress {
    /// Reports each piece of `body` that the transport takes. No piece is larger than `piece_bytes`,
    /// because a large message or part would otherwise show no progress on a slow network.
    pub(crate) fn track<B>(&self, body: B, piece_bytes: usize) -> UploadBody<B> {
        UploadBody {
            body,
            piece_bytes,
            rest: Bytes::new(),
            progress: self.clone(),
        }
    }

    /// Waits for `operation`, unless the upload makes no progress for as long as `limit`.
    ///
    /// The transport and the system can hold several MiB that the server did not get yet, and nothing
    /// reports when they send it. On a slow network that can take longer than `limit`. How long the upload
    /// took so far shows how slow the network is, so the wait can be up to twice as long as that.
    pub(crate) async fn wait<T>(
        &self,
        limit: Duration,
        operation: impl Future<Output = T>,
    ) -> Result<T, Unresponsive> {
        let started = Instant::now();
        let mut operation = pin!(operation);
        loop {
            let limit = limit.max(started.elapsed() * 2);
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
    piece_bytes: usize,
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
        let length = self.rest.len().min(self.piece_bytes);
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

#[cfg(test)]
mod tests {
    use std::future::pending;

    use http_body_util::{BodyExt, Full};

    use super::*;

    const LIMIT: Duration = Duration::from_secs(30);

    /// Uploads four pieces in 80 seconds, and then waits for `answer`.
    async fn slow_upload(answer: impl Future<Output = ()>) -> Result<(), Unresponsive> {
        let progress = UploadProgress::default();
        let mut body = progress.track(Full::new(Bytes::from_static(b"four")), 1);
        let upload = async {
            while body.frame().await.is_some() {
                sleep(Duration::from_secs(20)).await;
            }
            answer.await;
        };
        progress.wait(LIMIT, upload).await
    }

    #[tokio::test(start_paused = true)]
    async fn the_end_of_a_slow_upload_can_stay_in_the_buffers_for_longer_than_the_limit() {
        slow_upload(async { sleep(LIMIT * 2).await }).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_upload_does_not_wait_forever() {
        slow_upload(pending()).await.unwrap_err();
    }
}
