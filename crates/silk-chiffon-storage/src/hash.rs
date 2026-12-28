//! Sizes and digests of the bytes an object upload writes.

use std::sync::Arc;

use bytes::Bytes;
use clap::ValueEnum;
use md5::Md5;
use sha1::Sha1;
use sha2::{Digest, Sha256};
use tokio::{
    sync::{OwnedSemaphorePermit, mpsc},
    task::{self, JoinError},
};
use tokio_util::task::AbortOnDropHandle;
use url::Url;

/// A digest an object upload can compute over every byte it writes.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, ValueEnum)]
pub enum HashAlgorithm {
    /// MD5, 16 bytes.
    Md5,
    /// CRC-32C, 4 bytes. Google Cloud Storage keeps one for every object.
    Crc32c,
    /// SHA-1, 20 bytes.
    Sha1,
    /// SHA-256, 32 bytes.
    Sha256,
}

impl HashAlgorithm {
    /// Every algorithm, in declaration order: md5, crc32c, sha1, sha256.
    pub const ALL: [Self; 4] = [Self::Md5, Self::Crc32c, Self::Sha1, Self::Sha256];

    /// Returns the lowercase name used on the command line and in reports.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Md5 => "md5",
            Self::Crc32c => "crc32c",
            Self::Sha1 => "sha1",
            Self::Sha256 => "sha256",
        }
    }

    const fn bit(self) -> u8 {
        1 << self as u8
    }
}

/// The digests to compute for each uploaded object.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct HashAlgorithms(u8);

impl HashAlgorithms {
    /// Selects no algorithm.
    pub const NONE: Self = Self(0);

    /// Returns whether `algorithm` is selected.
    pub const fn contains(self, algorithm: HashAlgorithm) -> bool {
        self.0 & algorithm.bit() != 0
    }

    /// Returns whether no algorithm is selected.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Returns the selected algorithms in declaration order.
    pub fn iter(self) -> impl Iterator<Item = HashAlgorithm> {
        HashAlgorithm::ALL
            .into_iter()
            .filter(move |algorithm| self.contains(*algorithm))
    }
}

impl FromIterator<HashAlgorithm> for HashAlgorithms {
    fn from_iter<I: IntoIterator<Item = HashAlgorithm>>(algorithms: I) -> Self {
        Self(
            algorithms
                .into_iter()
                .fold(0, |bits, algorithm| bits | algorithm.bit()),
        )
    }
}

/// Lowercase hexadecimal digests of one object, in [`HashAlgorithm`] declaration order.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ObjectDigests(Vec<(HashAlgorithm, String)>);

impl ObjectDigests {
    /// Returns each computed digest with its algorithm, in declaration order.
    pub fn iter(&self) -> impl Iterator<Item = (HashAlgorithm, &str)> {
        self.0
            .iter()
            .map(|(algorithm, digest)| (*algorithm, digest.as_str()))
    }

    /// Returns the digest computed with `algorithm`, if it was selected.
    pub fn get(&self, algorithm: HashAlgorithm) -> Option<&str> {
        self.iter()
            .find_map(|(computed, digest)| (computed == algorithm).then_some(digest))
    }

    /// Returns whether no digest was computed.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl FromIterator<(HashAlgorithm, String)> for ObjectDigests {
    fn from_iter<I: IntoIterator<Item = (HashAlgorithm, String)>>(digests: I) -> Self {
        let mut digests: Vec<_> = digests.into_iter().collect();
        digests.sort_by_key(|(algorithm, _)| *algorithm);
        Self(digests)
    }
}

/// Values supplied by GCS in the upload completion response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GcsUploadInfo {
    /// Exact object generation, when the response included one.
    pub generation: Option<String>,
    /// Entity tag, when the response included one.
    pub etag: Option<String>,
}

/// One object an upload made durable, with the size and digests of the bytes it wrote.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UploadedObject {
    url: Url,
    bytes_written: u64,
    digests: ObjectDigests,
    gcs: Option<GcsUploadInfo>,
}

impl UploadedObject {
    /// Describes one durable object.
    pub fn new(url: Url, bytes_written: u64, digests: ObjectDigests) -> Self {
        Self {
            url,
            bytes_written,
            digests,
            gcs: None,
        }
    }

    pub(crate) fn with_gcs_info(mut self, info: GcsUploadInfo) -> Self {
        self.gcs = Some(info);
        self
    }

    /// Returns values reported by GCS for this exact upload.
    pub fn gcs_info(&self) -> Option<&GcsUploadInfo> {
        self.gcs.as_ref()
    }

    /// Returns the object's canonical URL.
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Returns the object's size in bytes.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Returns the digests selected for the upload.
    pub fn digests(&self) -> &ObjectDigests {
        &self.digests
    }
}

/// Running size and selected digests of one object's bytes, fed in write order.
///
/// Each selected digest has its own lane: a task that takes the object's
/// segments in write order and hashes them on Tokio's blocking pool. The
/// digests run in parallel with each other and with the upload, and no runtime
/// worker waits on them. A lane keeps every segment it is given, and every part
/// slot passed to [`Self::hold`], until it has hashed everything queued before
/// it, so a part stays counted against its slot until it is both uploaded and
/// hashed.
#[derive(Default)]
pub(crate) struct ObjectHasher {
    algorithms: HashAlgorithms,
    bytes: u64,
    lanes: Vec<Lane>,
}

impl ObjectHasher {
    pub(crate) fn new(algorithms: HashAlgorithms) -> Self {
        Self {
            algorithms,
            bytes: 0,
            lanes: Vec::new(),
        }
    }

    /// Counts `segment` and queues it for every lane.
    pub(crate) fn update(&mut self, segment: &Bytes) {
        self.bytes += segment.len() as u64;
        if self.algorithms.is_empty() {
            return;
        }
        if self.lanes.is_empty() {
            self.lanes = self.algorithms.iter().map(Lane::start).collect();
        }
        for lane in &self.lanes {
            lane.send(LaneItem::Segment(segment.clone()));
        }
    }

    /// Keeps `slot` until every lane has hashed the bytes queued before it.
    pub(crate) fn hold(&self, slot: &Arc<OwnedSemaphorePermit>) {
        for lane in &self.lanes {
            lane.send(LaneItem::Hold(Arc::clone(slot)));
        }
    }

    /// Waits for every lane and describes the object.
    pub(crate) async fn finish(self, url: Url) -> Result<UploadedObject, JoinError> {
        let mut digests = Vec::with_capacity(self.lanes.len());
        if self.lanes.is_empty() {
            digests.extend(
                self.algorithms
                    .iter()
                    .map(|algorithm| (algorithm, RunningDigest::new(algorithm).finish())),
            );
        }
        for lane in self.lanes {
            digests.push((lane.algorithm, lane.finish().await?));
        }
        Ok(UploadedObject::new(
            url,
            self.bytes,
            digests.into_iter().collect(),
        ))
    }
}

/// Segments a lane hashes per trip to the blocking pool, at most.
const LANE_BATCH: usize = 64;

struct Lane {
    algorithm: HashAlgorithm,
    // unbounded: every item is memory the upload already holds and counts
    items: mpsc::UnboundedSender<LaneItem>,
    task: AbortOnDropHandle<Result<String, JoinError>>,
}

enum LaneItem {
    Segment(Bytes),
    Hold(
        #[expect(dead_code, reason = "kept only so dropping it releases the slot")]
        Arc<OwnedSemaphorePermit>,
    ),
}

impl Lane {
    fn start(algorithm: HashAlgorithm) -> Self {
        let (items, receiver) = mpsc::unbounded_channel();
        Self {
            algorithm,
            items,
            task: AbortOnDropHandle::new(tokio::spawn(run_lane(
                RunningDigest::new(algorithm),
                receiver,
            ))),
        }
    }

    fn send(&self, item: LaneItem) {
        // a lane stops early only when its task failed, which finish reports
        let _ = self.items.send(item);
    }

    async fn finish(self) -> Result<String, JoinError> {
        drop(self.items);
        self.task.await?
    }
}

async fn run_lane(
    mut digest: RunningDigest,
    mut items: mpsc::UnboundedReceiver<LaneItem>,
) -> Result<String, JoinError> {
    let mut batch = Vec::with_capacity(LANE_BATCH);
    while items.recv_many(&mut batch, LANE_BATCH).await > 0 {
        (digest, batch) = task::spawn_blocking(move || {
            // each item drops once hashed, so a hold is released only after
            // everything queued before it
            for item in batch.drain(..) {
                if let LaneItem::Segment(segment) = item {
                    digest.update(&segment);
                }
            }
            (digest, batch)
        })
        .await?;
    }
    Ok(digest.finish())
}

enum RunningDigest {
    Md5(Md5),
    Crc32c(u32),
    Sha1(Sha1),
    Sha256(Sha256),
}

impl RunningDigest {
    fn new(algorithm: HashAlgorithm) -> Self {
        match algorithm {
            HashAlgorithm::Md5 => Self::Md5(Md5::new()),
            HashAlgorithm::Crc32c => Self::Crc32c(0),
            HashAlgorithm::Sha1 => Self::Sha1(Sha1::new()),
            HashAlgorithm::Sha256 => Self::Sha256(Sha256::new()),
        }
    }

    fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Md5(md5) => md5.update(bytes),
            Self::Crc32c(crc) => *crc = crc32c::crc32c_append(*crc, bytes),
            Self::Sha1(sha1) => sha1.update(bytes),
            Self::Sha256(sha256) => sha256.update(bytes),
        }
    }

    fn finish(self) -> String {
        match self {
            Self::Md5(md5) => hex(&md5.finalize()),
            Self::Crc32c(crc) => hex(&crc.to_be_bytes()),
            Self::Sha1(sha1) => hex(&sha1.finalize()),
            Self::Sha256(sha256) => hex(&sha256.finalize()),
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                DIGITS[usize::from(byte >> 4)],
                DIGITS[usize::from(byte & 0xf)],
            ]
        })
        .map(char::from)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn digests_match_reference_values_across_chunks() {
        let mut hasher = ObjectHasher::new(HashAlgorithm::ALL.into_iter().collect());
        for chunk in [b"1234".as_slice(), b"5", b"6789"] {
            hasher.update(&Bytes::from_static(chunk));
        }
        let object = hasher
            .finish(Url::parse("file:///out.bin").unwrap())
            .await
            .unwrap();

        assert_eq!(object.bytes_written(), 9);
        let digests: Vec<_> = object.digests().iter().collect();
        assert_eq!(
            digests,
            [
                (HashAlgorithm::Md5, "25f9e794323b453885f5181f1b624d0b"),
                (HashAlgorithm::Crc32c, "e3069283"),
                (
                    HashAlgorithm::Sha1,
                    "f7c3bc1d808e04732adf679965ccc34ca7ae3441"
                ),
                (
                    HashAlgorithm::Sha256,
                    "15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225"
                ),
            ]
        );
    }

    #[tokio::test]
    async fn unselected_digests_are_absent() {
        let mut hasher = ObjectHasher::new([HashAlgorithm::Sha1].into_iter().collect());
        hasher.update(&Bytes::from_static(b"abc"));
        let object = hasher
            .finish(Url::parse("file:///out.bin").unwrap())
            .await
            .unwrap();

        assert_eq!(object.bytes_written(), 3);
        assert_eq!(object.digests().get(HashAlgorithm::Md5), None);
        assert_eq!(
            object.digests().get(HashAlgorithm::Sha1),
            Some("a9993e364706816aba3e25717850c26c9cd0d89d")
        );
    }
}
