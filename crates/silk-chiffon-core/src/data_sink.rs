use anyhow::Result;
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use silk_chiffon_storage::{PreparedOutputTarget, UploadedObject};
use url::Url;

/// Command-scoped format state that opens one or more output sinks.
///
/// A format binds its parsed CLI settings and shared resources once, after the
/// input plan has been validated. Partitioned output can then open many
/// [`DataSink`] values without rebuilding that state for each file.
#[async_trait]
pub trait SinkBinding: Send + Sync {
    /// Returns the Arrow schema a reader sees for the projected input schema.
    /// Formats that coerce types when writing override this for output reports.
    fn output_schema(&self, projected_schema: SchemaRef) -> Result<SchemaRef> {
        Ok(projected_schema)
    }

    /// Opens a sink for one prepared output target and its projected schema.
    async fn open_sink(
        &self,
        target: PreparedOutputTarget,
        schema: SchemaRef,
    ) -> Result<Box<dyn DataSink>>;
}

/// A single-owner, format-independent writer for one logical output.
///
/// Writing and completion are separate because a sink may buffer encoded data,
/// upload parts, or write a format footer after its last input batch.
/// Sinks can move between tasks, but callers write through one mutable owner.
#[async_trait]
pub trait DataSink: Send {
    /// Writes every batch in a DataFusion stream without completing the sink.
    ///
    /// On failure, the input stream is dropped before this method returns. That starts upstream
    /// execution cancellation before the caller awaits sink cleanup.
    async fn write_stream(&mut self, mut stream: SendableRecordBatchStream) -> Result<()> {
        while let Some(batch) = stream.next().await {
            self.write_batch(batch?).await?;
        }
        Ok(())
    }

    /// Writes one batch without completing the sink.
    async fn write_batch(&mut self, batch: RecordBatch) -> Result<()>;

    /// Completes the output and reports the durable objects it produced.
    async fn finish(self: Box<Self>) -> Result<SinkCompletion>;

    /// Cancels an unfinished output and awaits its cleanup.
    async fn abort(self: Box<Self>) -> Result<()>;
}

/// Durable objects and row count produced by one completed sink.
///
/// Construction requires one object because a successful file sink must
/// identify at least one durable output. Additional objects let a format
/// report a multi-object completion without inventing per-object row counts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SinkCompletion {
    durable_objects: Vec<UploadedObject>,
    rows_written: u64,
}

impl SinkCompletion {
    /// Creates a completion with its required first durable object.
    pub fn new(
        first_durable_object: UploadedObject,
        additional_durable_objects: impl IntoIterator<Item = UploadedObject>,
        rows_written: u64,
    ) -> Self {
        let mut durable_objects = vec![first_durable_object];
        durable_objects.extend(additional_durable_objects);
        Self {
            durable_objects,
            rows_written,
        }
    }

    /// Returns every durable object produced by this logical sink, with its size and digests.
    pub fn durable_objects(&self) -> &[UploadedObject] {
        &self.durable_objects
    }

    /// Returns the location of every durable object produced by this logical sink.
    pub fn durable_locations(&self) -> impl Iterator<Item = &Url> {
        self.durable_objects.iter().map(UploadedObject::url)
    }

    /// Returns the number of rows accepted by this logical sink.
    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }
}
