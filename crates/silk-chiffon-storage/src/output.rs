//! Policies applied before a format opens one output sink.

use crate::HashAlgorithms;

/// How target preparation treats an object observed before writing begins.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExistingOutput {
    /// Permit an object observed at the target.
    Allow,
    /// Reject an object observed by the advisory metadata request.
    RejectIfObserved,
}

/// The precondition for a streaming GCS write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GcsWriteCondition {
    /// Permit replacement regardless of the live generation.
    Unconditional,
    /// Replace the specified live generation, or create if the value is zero.
    GenerationMatch(i64),
}

/// Storage and backend policy for preparing one output target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OutputPreparation {
    existing_output: ExistingOutput,
    create_parent_directories: bool,
    hashes: HashAlgorithms,
    gcs_streaming: Option<GcsWriteCondition>,
}

impl OutputPreparation {
    /// Creates the policy for one target preparation request.
    pub const fn new(existing_output: ExistingOutput, create_parent_directories: bool) -> Self {
        Self {
            existing_output,
            create_parent_directories,
            hashes: HashAlgorithms::NONE,
            gcs_streaming: None,
        }
    }

    /// Selects the digests the target's upload computes over the bytes it writes.
    pub const fn with_hashes(mut self, hashes: HashAlgorithms) -> Self {
        self.hashes = hashes;
        self
    }

    /// Selects a streaming GCS write whose precondition supersedes the advisory existence check.
    pub const fn with_gcs_streaming(mut self, condition: GcsWriteCondition) -> Self {
        self.gcs_streaming = Some(condition);
        self
    }

    /// Returns the condition if this write uses the GCS streaming protocol.
    pub const fn gcs_streaming(self) -> Option<GcsWriteCondition> {
        self.gcs_streaming
    }

    /// Returns the advisory external-object policy.
    pub const fn existing_output(self) -> ExistingOutput {
        self.existing_output
    }

    /// Returns whether a backend should create missing parent directories.
    pub const fn create_parent_directories(self) -> bool {
        self.create_parent_directories
    }

    /// Returns the digests the target's upload computes.
    pub const fn hashes(self) -> HashAlgorithms {
        self.hashes
    }
}
