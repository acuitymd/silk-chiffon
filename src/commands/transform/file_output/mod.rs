mod partition_runs;
mod report;
mod target_template;

use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    fmt,
    num::NonZeroUsize,
    sync::Arc,
};

use anyhow::{Context, Result, anyhow};
use arrow::{array::RecordBatch, datatypes::SchemaRef};
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::StreamExt;
use lru::LruCache;
use silk_chiffon_core::{
    DataSink, SinkBinding, SinkBindingConfig, SinkCompletion, TransformBinding, TransformBindings,
};
use silk_chiffon_storage::{
    ExistingOutput, HashAlgorithms, LocationInput, OutputPreparation, PreparedOutputTarget,
    StorageSession, UploadedObject, redact_passwords,
};
use tokio::task::JoinSet;

use crate::{PartitionStrategy, commands::transform::projection::project_stream};

use partition_runs::{
    PartitionRunStream, PartitionValues, partition_key, partition_values_equal,
    validate_partition_columns_primitive,
};
pub(super) use report::FileOutputReport;
use report::{CompletedFileOutput, ReportedSchema, partition_field_values, validate_schema_depth};
use target_template::OutputTargetTemplate;

pub(super) enum FileOutputRequest {
    Exact {
        target: String,
        exclude_columns: Vec<String>,
        create_dirs: bool,
        overwrite: bool,
        hashes: HashAlgorithms,
    },
    Template {
        pattern: String,
        partition_fields: Vec<String>,
        strategy: PartitionStrategy,
        max_open_partitions: Option<usize>,
        memory_budget: usize,
        exclude_columns: Vec<String>,
        create_dirs: bool,
        overwrite: bool,
        hashes: HashAlgorithms,
    },
}

/// Binds file output behavior after the final plan and budgets are known.
pub(super) struct FileOutputBinder<'a> {
    storage: &'a StorageSession,
    formats: &'a TransformBindings,
    explicit_format: Option<&'a str>,
}

impl<'a> FileOutputBinder<'a> {
    pub(super) fn new(
        storage: &'a StorageSession,
        formats: &'a TransformBindings,
        explicit_format: Option<&'a str>,
    ) -> Self {
        Self {
            storage,
            formats,
            explicit_format,
        }
    }

    pub(super) async fn bind(
        &self,
        target: FileOutputRequest,
        sink_config: &SinkBindingConfig,
        output_schema: &SchemaRef,
    ) -> Result<BoundFileOutput> {
        match target {
            FileOutputRequest::Exact {
                target: reference,
                exclude_columns,
                create_dirs,
                overwrite,
                hashes,
            } => {
                validate_excluded_columns(output_schema, &exclude_columns)?;
                let location = LocationInput::parse(&reference).with_context(|| {
                    let reference = redact_passwords(&reference);
                    format!("while parsing exact file output {reference:?}")
                })?;
                let target = self
                    .storage
                    .prepare_output_target(
                        &location,
                        &output_preparation(overwrite, create_dirs, hashes),
                    )
                    .await
                    .with_context(|| format!("while preparing exact file output {reference:?}"))?;
                let format = self.format_for_target(&target, &reference)?;
                let sink_binding =
                    Arc::from(format.bind_sink(sink_config).await.with_context(|| {
                        format!("while binding format for exact file output {reference:?}")
                    })?);
                Ok(BoundFileOutput::Exact {
                    reference,
                    target,
                    sink_binding,
                    exclude_columns,
                })
            }
            FileOutputRequest::Template {
                pattern,
                partition_fields,
                strategy,
                max_open_partitions,
                memory_budget,
                exclude_columns,
                create_dirs,
                overwrite,
                hashes,
            } => {
                validate_excluded_columns(output_schema, &exclude_columns)?;
                validate_partition_columns_primitive(output_schema, &partition_fields)?;
                if partition_fields.iter().any(|field| field == "file_number") {
                    anyhow::bail!(
                        "partition field \"file_number\" is reserved for nosort-evict output templates"
                    );
                }

                let template = OutputTargetTemplate::new(pattern.clone()).with_context(|| {
                    let pattern = redact_passwords(&pattern);
                    format!("invalid file output template {pattern:?}")
                })?;
                let mut referenced_fields = template
                    .referenced_fields()
                    .with_context(|| format!("invalid file output template {pattern:?}"))?;
                if strategy == PartitionStrategy::NosortEvict {
                    template.require_file_number()?;
                    referenced_fields.remove("file_number");
                } else if referenced_fields.contains("file_number") {
                    anyhow::bail!(
                        "file_number is available only with --partition-strategy=nosort-evict"
                    );
                }
                for field in referenced_fields {
                    if !partition_fields.contains(&field) {
                        anyhow::bail!(
                            "file output template field {field:?} is not selected by --by"
                        );
                    }
                }
                if max_open_partitions.is_some() && strategy != PartitionStrategy::NosortEvict {
                    anyhow::bail!(
                        "--max-open-partitions is only supported with \
                         --partition-strategy=nosort-evict"
                    );
                }
                let max_open = NonZeroUsize::new(max_open_partitions.unwrap_or(100))
                    .ok_or_else(|| anyhow!("--max-open-partitions must be at least 1"))?;
                let format = self.format_for_extension(template.static_extension(), &pattern)?;
                let sink_binding =
                    Arc::from(format.bind_sink(sink_config).await.with_context(|| {
                        format!("while binding format for partitioned file output {pattern:?}")
                    })?);
                Ok(BoundFileOutput::Partitioned {
                    writer: PartitionedOutputWriter {
                        storage: self.storage.clone(),
                        sink_binding,
                        partition_fields,
                        template,
                        exclude_columns,
                        preparation: output_preparation(overwrite, create_dirs, hashes),
                    },
                    strategy,
                    max_open,
                    finishing_limit: FinishingSinks::limit_for(memory_budget),
                })
            }
        }
    }

    fn format_for_target<'b>(
        &'b self,
        target: &PreparedOutputTarget,
        reference: &str,
    ) -> Result<&'b TransformBinding> {
        if let Some(format) = self.explicit_format {
            return self
                .formats
                .get(format)
                .ok_or_else(|| anyhow!("format is not registered: {format}"));
        }
        self.format_for_extension(target.object_path().extension(), reference)
    }

    fn format_for_extension(
        &self,
        extension: Option<&str>,
        target: &str,
    ) -> Result<&TransformBinding> {
        if let Some(format) = self.explicit_format {
            return self
                .formats
                .get(format)
                .ok_or_else(|| anyhow!("format is not registered: {format}"));
        }
        extension
            .and_then(|extension| self.formats.by_extension(extension))
            .ok_or_else(|| {
                anyhow!(
                    "Could not detect format from path {target:?}. Use \
                     --file-format to specify explicitly."
                )
            })
    }
}

pub(super) enum BoundFileOutput {
    Exact {
        reference: String,
        target: PreparedOutputTarget,
        sink_binding: Arc<dyn SinkBinding>,
        exclude_columns: Vec<String>,
    },
    Partitioned {
        writer: PartitionedOutputWriter,
        strategy: PartitionStrategy,
        max_open: NonZeroUsize,
        finishing_limit: usize,
    },
}

impl BoundFileOutput {
    pub(super) async fn write(
        self,
        stream: SendableRecordBatchStream,
        include_schema: bool,
    ) -> std::result::Result<FileOutputReport, FileOutputFailure> {
        let schema;
        let mut result = match self {
            Self::Exact {
                reference,
                target,
                sink_binding,
                exclude_columns,
            } => {
                let stream = match projection_indices_excluding(&stream.schema(), &exclude_columns)
                {
                    Some(indices) => project_stream(stream, indices)
                        .map_err(|error| FileOutputFailure::before_writes(error.into()))?,
                    None => stream,
                };
                schema = include_schema
                    .then(|| resolve_reported_schema(sink_binding.as_ref(), stream.schema()))
                    .transpose()
                    .map_err(FileOutputFailure::before_writes)?;
                write_exact(reference, target, sink_binding, stream).await
            }
            Self::Partitioned {
                writer,
                strategy,
                max_open,
                finishing_limit,
            } => {
                let projection = PartitionProjection::new(
                    &stream.schema(),
                    &writer.partition_fields,
                    &writer.exclude_columns,
                )
                .map_err(FileOutputFailure::before_writes)?;
                schema = include_schema
                    .then(|| {
                        resolve_reported_schema(
                            writer.sink_binding.as_ref(),
                            Arc::clone(&projection.projected_schema),
                        )
                    })
                    .transpose()
                    .map_err(FileOutputFailure::before_writes)?;
                match strategy {
                    PartitionStrategy::SortSingle => {
                        writer
                            .write_sort_single(stream, projection, finishing_limit)
                            .await
                    }
                    PartitionStrategy::NosortMulti => {
                        writer.write_nosort_multi(stream, projection).await
                    }
                    PartitionStrategy::NosortEvict => {
                        writer
                            .write_nosort_evict(stream, projection, max_open)
                            .await
                    }
                }
            }
        };

        let report = match &mut result {
            Ok(report) => report,
            Err(failure) => &mut failure.report,
        };
        report.schema = schema;
        result
    }
}

fn resolve_reported_schema(
    sink_binding: &dyn SinkBinding,
    projected_schema: SchemaRef,
) -> Result<ReportedSchema> {
    validate_schema_depth(&projected_schema)?;
    let schema = sink_binding.output_schema(projected_schema)?;
    ReportedSchema::from_arrow(&schema)
}

pub(super) struct FileOutputFailure {
    primary: anyhow::Error,
    report: FileOutputReport,
}

impl FileOutputFailure {
    fn before_writes(primary: anyhow::Error) -> Self {
        Self::new(primary, Vec::new(), Vec::new())
    }

    fn new(
        primary: anyhow::Error,
        completed: Vec<CompletedFileOutput>,
        cleanup_errors: Vec<anyhow::Error>,
    ) -> Self {
        let primary = cleanup_errors
            .into_iter()
            .fold(primary, |primary, cleanup| {
                super::with_cleanup_error(primary, cleanup)
            });
        Self {
            primary,
            report: FileOutputReport::new(completed),
        }
    }

    pub(super) fn report(&self) -> &FileOutputReport {
        &self.report
    }
}

impl fmt::Debug for FileOutputFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FileOutputFailure")
            .field("primary", &self.primary)
            .field("report", &self.report)
            .finish()
    }
}

impl fmt::Display for FileOutputFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "file output failed after {} completed output(s): {:#}",
            self.report.outputs().len(),
            self.primary
        )
    }
}

impl std::error::Error for FileOutputFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}

async fn write_exact(
    reference: String,
    target: PreparedOutputTarget,
    sink_binding: Arc<dyn SinkBinding>,
    stream: SendableRecordBatchStream,
) -> std::result::Result<FileOutputReport, FileOutputFailure> {
    let mut sink = sink_binding
        .open_sink(target, Arc::clone(&stream.schema()))
        .await
        .with_context(|| format!("while opening exact file output {reference:?}"))
        .map_err(FileOutputFailure::before_writes)?;
    if let Err(primary) = sink
        .write_stream(stream)
        .await
        .with_context(|| format!("while writing exact file output {reference:?}"))
    {
        let cleanup = sink.abort().await.err().into_iter().collect();
        return Err(FileOutputFailure::new(primary, Vec::new(), cleanup));
    }
    let completion = sink
        .finish()
        .await
        .with_context(|| format!("while completing exact file output {reference:?}"))
        .map_err(|error| FileOutputFailure::new(error, Vec::new(), Vec::new()))?;
    Ok(FileOutputReport::new(vec![completed_output(
        &completion,
        Vec::new(),
    )]))
}

struct OpenFileSink {
    target: String,
    sink: Box<dyn DataSink>,
    partition_values: PartitionValues,
}

impl OpenFileSink {
    async fn write_batch(&mut self, batch: RecordBatch) -> Result<()> {
        self.sink
            .write_batch(batch)
            .await
            .with_context(|| format!("while writing partitioned file output {:?}", self.target))
    }
}

pub(super) struct PartitionedOutputWriter {
    storage: StorageSession,
    sink_binding: Arc<dyn SinkBinding>,
    partition_fields: Vec<String>,
    template: OutputTargetTemplate,
    exclude_columns: Vec<String>,
    preparation: OutputPreparation,
}

impl PartitionedOutputWriter {
    async fn write_sort_single(
        &self,
        stream: SendableRecordBatchStream,
        context: PartitionProjection,
        finishing_limit: usize,
    ) -> std::result::Result<FileOutputReport, FileOutputFailure> {
        let mut partitioned = PartitionRunStream::new(stream, self.partition_fields.clone());
        let mut current: Option<OpenFileSink> = None;
        let mut finishing =
            FinishingSinks::new(Arc::from(self.partition_fields.clone()), finishing_limit);

        while let Some(item) = partitioned.next().await {
            let run = match item {
                Ok(run) => run,
                Err(primary) => {
                    let cleanup = self.abort_all(current.take().into_iter().collect()).await;
                    return Err(finishing.fail(primary, cleanup).await);
                }
            };
            let values = run.values;
            let batch = run.batch;
            let changed = current
                .as_ref()
                .is_some_and(|open| !partition_values_equal(&open.partition_values, &values));
            if changed {
                let open = current.take().expect("checked above");
                if let Err(primary) = finishing.start(open).await {
                    return Err(finishing.fail(primary, Vec::new()).await);
                }
            }
            if current.is_none() {
                current = match self.open(&values, &context.projected_schema, None).await {
                    Ok(open) => Some(open),
                    Err(primary) => return Err(finishing.fail(primary, Vec::new()).await),
                };
            }
            let projected = match context.project_batch(batch) {
                Ok(batch) => batch,
                Err(primary) => {
                    let cleanup = self.abort_all(current.take().into_iter().collect()).await;
                    return Err(finishing.fail(primary, cleanup).await);
                }
            };
            if let Err(primary) = current
                .as_mut()
                .expect("current partition has an open sink")
                .write_batch(projected)
                .await
            {
                let cleanup = self.abort_all(current.take().into_iter().collect()).await;
                return Err(finishing.fail(primary, cleanup).await);
            }
        }
        if let Some(open) = current
            && let Err(primary) = finishing.start(open).await
        {
            return Err(finishing.fail(primary, Vec::new()).await);
        }
        finishing.finish().await
    }

    async fn write_nosort_multi(
        &self,
        stream: SendableRecordBatchStream,
        context: PartitionProjection,
    ) -> std::result::Result<FileOutputReport, FileOutputFailure> {
        let mut partitioned = PartitionRunStream::new(stream, self.partition_fields.clone());
        let mut open = HashMap::<String, OpenFileSink>::new();

        while let Some(item) = partitioned.next().await {
            let run = match item {
                Ok(run) => run,
                Err(primary) => {
                    let cleanup = self.abort_all(open.into_values().collect()).await;
                    return Err(FileOutputFailure::new(primary, Vec::new(), cleanup));
                }
            };
            let values = run.values;
            let batch = run.batch;
            let key = partition_key(&values, &context.field_order);
            let sink = match open.entry(key) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let new_sink = match self.open(&values, &context.projected_schema, None).await {
                        Ok(sink) => sink,
                        Err(primary) => {
                            let cleanup = self.abort_all(open.into_values().collect()).await;
                            return Err(FileOutputFailure::new(primary, Vec::new(), cleanup));
                        }
                    };
                    entry.insert(new_sink)
                }
            };
            let projected = match context.project_batch(batch) {
                Ok(batch) => batch,
                Err(primary) => {
                    let cleanup = self.abort_all(open.into_values().collect()).await;
                    return Err(FileOutputFailure::new(primary, Vec::new(), cleanup));
                }
            };
            if let Err(primary) = sink.write_batch(projected).await {
                let cleanup = self.abort_all(open.into_values().collect()).await;
                return Err(FileOutputFailure::new(primary, Vec::new(), cleanup));
            }
        }

        let mut remaining: Vec<_> = open.into_values().collect();
        remaining.sort_by(|left, right| left.target.cmp(&right.target));
        let mut completed = Vec::new();
        while !remaining.is_empty() {
            let sink = remaining.remove(0);
            match self.finish(sink).await {
                Ok(output) => completed.push(output),
                Err(primary) => {
                    let cleanup = self.abort_all(remaining).await;
                    return Err(FileOutputFailure::new(primary, completed, cleanup));
                }
            }
        }
        Ok(FileOutputReport::new(completed))
    }

    async fn write_nosort_evict(
        &self,
        stream: SendableRecordBatchStream,
        context: PartitionProjection,
        max_open: NonZeroUsize,
    ) -> std::result::Result<FileOutputReport, FileOutputFailure> {
        let mut partitioned = PartitionRunStream::new(stream, self.partition_fields.clone());
        let mut open = LruCache::<String, OpenFileSink>::new(max_open);
        let mut file_numbers = HashMap::<String, usize>::new();
        let mut completed = Vec::new();

        while let Some(item) = partitioned.next().await {
            let run = match item {
                Ok(run) => run,
                Err(primary) => {
                    let cleanup = self
                        .abort_all(open.into_iter().map(|(_, sink)| sink).collect())
                        .await;
                    return Err(FileOutputFailure::new(primary, completed, cleanup));
                }
            };
            let values = run.values;
            let batch = run.batch;
            let key = partition_key(&values, &context.field_order);
            if !open.contains(&key) {
                if open.len() == max_open.get() {
                    let (_, evicted) = open.pop_lru().expect("a full cache has a victim");
                    match self.finish(evicted).await {
                        Ok(output) => completed.push(output),
                        Err(primary) => {
                            let cleanup = self
                                .abort_all(open.into_iter().map(|(_, sink)| sink).collect())
                                .await;
                            return Err(FileOutputFailure::new(primary, completed, cleanup));
                        }
                    }
                }

                let file_number = *file_numbers.get(&key).unwrap_or(&0);
                let new_sink = match self
                    .open(&values, &context.projected_schema, Some(file_number))
                    .await
                {
                    Ok(sink) => sink,
                    Err(primary) => {
                        let cleanup = self
                            .abort_all(open.into_iter().map(|(_, sink)| sink).collect())
                            .await;
                        return Err(FileOutputFailure::new(primary, completed, cleanup));
                    }
                };
                file_numbers.insert(key.clone(), file_number + 1);
                open.put(key.clone(), new_sink);
            }
            let projected = match context.project_batch(batch) {
                Ok(batch) => batch,
                Err(primary) => {
                    let cleanup = self
                        .abort_all(open.into_iter().map(|(_, sink)| sink).collect())
                        .await;
                    return Err(FileOutputFailure::new(primary, completed, cleanup));
                }
            };
            if let Err(primary) = open
                .get_mut(&key)
                .expect("the current partition has an open sink")
                .write_batch(projected)
                .await
            {
                let cleanup = self
                    .abort_all(open.into_iter().map(|(_, sink)| sink).collect())
                    .await;
                return Err(FileOutputFailure::new(primary, completed, cleanup));
            }
        }

        let mut remaining: Vec<_> = open.into_iter().map(|(_, sink)| sink).collect();
        remaining.sort_by(|left, right| left.target.cmp(&right.target));
        while !remaining.is_empty() {
            let sink = remaining.remove(0);
            match self.finish(sink).await {
                Ok(output) => completed.push(output),
                Err(primary) => {
                    let cleanup = self.abort_all(remaining).await;
                    return Err(FileOutputFailure::new(primary, completed, cleanup));
                }
            }
        }
        Ok(FileOutputReport::new(completed))
    }

    async fn open(
        &self,
        values: &PartitionValues,
        schema: &SchemaRef,
        file_number: Option<usize>,
    ) -> Result<OpenFileSink> {
        let location = self.template.render(values, file_number)?;
        let target = self
            .storage
            .prepare_output_target(&location, &self.preparation)
            .await
            .context("while preparing partitioned file output")?;
        let reference = target.url().to_string();
        let sink = self
            .sink_binding
            .open_sink(target, Arc::clone(schema))
            .await
            .with_context(|| format!("while opening partitioned file output {reference:?}"))?;
        Ok(OpenFileSink {
            target: reference,
            sink,
            partition_values: values.clone(),
        })
    }

    async fn finish(&self, open: OpenFileSink) -> Result<CompletedFileOutput> {
        finish_sink(open, &self.partition_fields).await
    }

    async fn abort_all(&self, mut open: Vec<OpenFileSink>) -> Vec<anyhow::Error> {
        open.sort_by(|left, right| left.target.cmp(&right.target));
        let mut errors = Vec::new();
        for sink in open {
            let target = sink.target.clone();
            if let Err(error) = sink
                .sink
                .abort()
                .await
                .with_context(|| format!("while aborting partitioned file output {target:?}"))
            {
                errors.push(error);
            }
        }
        errors
    }
}

async fn finish_sink(
    open: OpenFileSink,
    partition_fields: &[String],
) -> Result<CompletedFileOutput> {
    let OpenFileSink {
        target,
        sink,
        partition_values,
    } = open;
    let fields = partition_field_values(&partition_values, partition_fields);
    Ok(completed_output(
        &sink
            .finish()
            .await
            .with_context(|| format!("while completing partitioned file output {target:?}"))?,
        fields,
    ))
}

/// Sinks that have received their last batch and are completing.
///
/// Completing a file means encoding what it still buffers, writing its footer,
/// and closing it. With hundreds of small files that wait is most of the work,
/// so the sorted writer hands each finished sink here and goes on to the next
/// partition. The report sorts outputs by location, so the order they finish
/// in doesn't reach it.
///
/// Each sink completing keeps its own buffers until it is done, as an open sink
/// does, so as many of them as [`Self::limit_for`] allows are in memory at once
/// beside the one being written. With that many completing, the writer waits for
/// whichever finishes first, so a large file still completing does not hold up
/// the small files written after it.
struct FinishingSinks {
    partition_fields: Arc<[String]>,
    limit: usize,
    tasks: JoinSet<Result<CompletedFileOutput>>,
    completed: Vec<CompletedFileOutput>,
}

impl FinishingSinks {
    /// How many sinks may complete at once within `memory_budget`.
    ///
    /// A completing sink still holds its last rows, up to a Parquet row group,
    /// outside the memory pool, and the formats size its buffers as if it were
    /// the only sink open. A sorting transform's pool takes three quarters of
    /// the budget, so the sinks share the last quarter. A default row group of
    /// 1,048,576 rows of 200 bytes is 200 MiB, so each 256 MiB of that quarter
    /// allows one: 1 at 1 GiB, 4 at 4 GiB, and 16 from 16 GiB up.
    fn limit_for(memory_budget: usize) -> usize {
        (memory_budget / 4 / (256 * 1024 * 1024)).clamp(1, 16)
    }

    fn new(partition_fields: Arc<[String]>, limit: usize) -> Self {
        Self {
            partition_fields,
            limit,
            tasks: JoinSet::new(),
            completed: Vec::new(),
        }
    }

    /// Starts completing a sink, waiting first for any one of them to finish if
    /// the limit is reached. Returns that sink's error.
    async fn start(&mut self, open: OpenFileSink) -> Result<()> {
        let room = if self.tasks.len() >= self.limit {
            self.join_next().await
        } else {
            Ok(())
        };
        let partition_fields = Arc::clone(&self.partition_fields);
        self.tasks
            .spawn(async move { finish_sink(open, &partition_fields).await });
        room
    }

    async fn join_next(&mut self) -> Result<()> {
        let Some(joined) = self.tasks.join_next().await else {
            return Ok(());
        };
        let output = joined.context("a file output task stopped early")??;
        self.completed.push(output);
        Ok(())
    }

    /// Waits for every sink and reports the outputs.
    async fn finish(mut self) -> std::result::Result<FileOutputReport, FileOutputFailure> {
        while !self.tasks.is_empty() {
            if let Err(primary) = self.join_next().await {
                return Err(self.fail(primary, Vec::new()).await);
            }
        }
        Ok(FileOutputReport::new(self.completed))
    }

    /// Builds the failure for `primary`. Sinks already completing run to the
    /// end first, so the failure reports every output that became durable.
    async fn fail(
        mut self,
        primary: anyhow::Error,
        mut cleanup: Vec<anyhow::Error>,
    ) -> FileOutputFailure {
        while !self.tasks.is_empty() {
            if let Err(error) = self.join_next().await {
                cleanup.push(error);
            }
        }
        FileOutputFailure::new(primary, self.completed, cleanup)
    }
}

struct PartitionProjection {
    field_order: Vec<String>,
    projected_indices: Option<Vec<usize>>,
    projected_schema: SchemaRef,
}

impl PartitionProjection {
    fn new(schema: &SchemaRef, fields: &[String], exclude_columns: &[String]) -> Result<Self> {
        validate_partition_columns_primitive(schema, fields)?;
        validate_excluded_columns(schema, exclude_columns)?;
        let projected_indices = projection_indices_excluding(schema, exclude_columns);
        let projected_schema = match &projected_indices {
            Some(indices) => Arc::new(schema.project(indices)?),
            None => Arc::clone(schema),
        };
        Ok(Self {
            field_order: fields.to_vec(),
            projected_indices,
            projected_schema,
        })
    }

    fn project_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        match &self.projected_indices {
            Some(indices) => Ok(batch.project(indices)?),
            None => Ok(batch),
        }
    }
}

fn output_preparation(
    overwrite: bool,
    create_dirs: bool,
    hashes: HashAlgorithms,
) -> OutputPreparation {
    OutputPreparation::new(
        if overwrite {
            ExistingOutput::Allow
        } else {
            ExistingOutput::RejectIfObserved
        },
        create_dirs,
    )
    .with_hashes(hashes)
}

fn completed_output(
    completion: &SinkCompletion,
    partition_fields: Vec<report::PartitionFieldValue>,
) -> CompletedFileOutput {
    let objects = completion.durable_objects();
    // A digest describes one object, and every file format writes exactly one per output.
    let hashes = match objects {
        [object] => object
            .digests()
            .iter()
            .map(|(algorithm, digest)| (algorithm.name(), digest.to_owned()))
            .collect(),
        _ => BTreeMap::new(),
    };
    CompletedFileOutput {
        durable_locations: completion
            .durable_locations()
            .map(ToString::to_string)
            .collect(),
        rows_written: completion.rows_written(),
        bytes_written: objects.iter().map(UploadedObject::bytes_written).sum(),
        hashes,
        partition_fields,
    }
}

fn validate_excluded_columns(schema: &SchemaRef, exclude_columns: &[String]) -> Result<()> {
    for column in exclude_columns {
        schema
            .column_with_name(column)
            .ok_or_else(|| anyhow!("Column {column:?} not found in schema"))?;
    }
    Ok(())
}

fn projection_indices_excluding(
    schema: &SchemaRef,
    exclude_columns: &[String],
) -> Option<Vec<usize>> {
    (!exclude_columns.is_empty()).then(|| {
        (0..schema.fields().len())
            .filter(|index| !exclude_columns.contains(schema.field(*index).name()))
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use arrow::{
        array::StringArray,
        datatypes::{DataType, Field, Schema},
    };
    use async_trait::async_trait;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::stream;

    use super::*;
    use silk_chiffon_storage::ObjectDigests;
    use silk_chiffon_test_support::prepared_local_output_target;

    struct FailingSinkBinding {
        aborts: Arc<AtomicUsize>,
    }

    struct FailingSink {
        aborts: Arc<AtomicUsize>,
    }

    #[derive(Default)]
    struct ScriptedState {
        events: Vec<String>,
        active: usize,
        maximum_active: usize,
        fail_open: Option<String>,
        fail_finish: Option<String>,
        fail_abort: Option<String>,
        hold_finish: Option<(String, Arc<tokio::sync::Notify>)>,
    }

    struct ScriptedSinkBinding {
        state: Arc<Mutex<ScriptedState>>,
    }

    struct ScriptedSink {
        target: String,
        target_url: url::Url,
        rows_written: u64,
        state: Arc<Mutex<ScriptedState>>,
    }

    #[async_trait]
    impl SinkBinding for FailingSinkBinding {
        async fn open_sink(
            &self,
            _handle: PreparedOutputTarget,
            _schema: SchemaRef,
        ) -> Result<Box<dyn DataSink>> {
            Ok(Box::new(FailingSink {
                aborts: Arc::clone(&self.aborts),
            }))
        }
    }

    #[async_trait]
    impl DataSink for FailingSink {
        async fn write_batch(&mut self, _batch: RecordBatch) -> Result<()> {
            Err(anyhow!("primary write failure"))
        }

        async fn finish(self: Box<Self>) -> Result<SinkCompletion> {
            unreachable!("a failed sink is aborted instead of finished")
        }

        async fn abort(self: Box<Self>) -> Result<()> {
            self.aborts.fetch_add(1, Ordering::SeqCst);
            Err(anyhow!("cleanup failure"))
        }
    }

    #[async_trait]
    impl SinkBinding for ScriptedSinkBinding {
        async fn open_sink(
            &self,
            target: PreparedOutputTarget,
            _schema: SchemaRef,
        ) -> Result<Box<dyn DataSink>> {
            let target_url = target.url().clone();
            let reference = target
                .url()
                .path_segments()
                .and_then(|mut segments| segments.next_back())
                .expect("test target has a filename")
                .to_owned();
            let mut state = self.state.lock().unwrap();
            state.events.push(format!("open:{reference}"));
            if state.fail_open.as_ref() == Some(&reference) {
                return Err(anyhow!("scripted open failure for {reference}"));
            }
            state.active += 1;
            state.maximum_active = state.maximum_active.max(state.active);
            drop(state);
            Ok(Box::new(ScriptedSink {
                target: reference,
                target_url,
                rows_written: 0,
                state: Arc::clone(&self.state),
            }))
        }
    }

    #[async_trait]
    impl DataSink for ScriptedSink {
        async fn write_batch(&mut self, batch: RecordBatch) -> Result<()> {
            self.rows_written += batch.num_rows() as u64;
            self.state
                .lock()
                .unwrap()
                .events
                .push(format!("write:{}", self.target));
            Ok(())
        }

        async fn finish(self: Box<Self>) -> Result<SinkCompletion> {
            let held = self.state.lock().unwrap().hold_finish.clone();
            if let Some((target, release)) = held
                && target == self.target
            {
                release.notified().await;
            }
            let mut state = self.state.lock().unwrap();
            state.events.push(format!("finish:{}", self.target));
            state.active -= 1;
            if state.fail_finish.as_ref() == Some(&self.target) {
                return Err(anyhow!("scripted finish failure for {}", self.target));
            }
            drop(state);
            Ok(SinkCompletion::new(
                UploadedObject::new(self.target_url, 0, ObjectDigests::default()),
                [],
                self.rows_written,
            ))
        }

        async fn abort(self: Box<Self>) -> Result<()> {
            let mut state = self.state.lock().unwrap();
            state.events.push(format!("abort:{}", self.target));
            state.active -= 1;
            if state.fail_abort.as_ref() == Some(&self.target) {
                return Err(anyhow!("scripted abort failure for {}", self.target));
            }
            Ok(())
        }
    }

    fn partition_stream(values: &[&str]) -> SendableRecordBatchStream {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "category",
            DataType::Utf8,
            false,
        )]));
        let batches = values
            .iter()
            .map(|value| {
                Ok(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(StringArray::from(vec![*value]))],
                )
                .unwrap())
            })
            .collect::<Vec<datafusion::error::Result<_>>>();
        Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(batches)))
    }

    fn scripted_partition_writer(
        pattern: &std::path::Path,
        state: Arc<Mutex<ScriptedState>>,
        strategy: PartitionStrategy,
        limit: usize,
    ) -> BoundFileOutput {
        BoundFileOutput::Partitioned {
            writer: PartitionedOutputWriter {
                storage: silk_chiffon_test_support::local_storage_session(),
                sink_binding: Arc::new(ScriptedSinkBinding { state }),
                partition_fields: vec!["category".to_owned()],
                template: OutputTargetTemplate::new(pattern.to_string_lossy().into_owned())
                    .unwrap(),
                exclude_columns: Vec::new(),
                preparation: OutputPreparation::new(ExistingOutput::Allow, false),
            },
            strategy,
            max_open: NonZeroUsize::new(limit).unwrap(),
            finishing_limit: limit,
        }
    }

    #[tokio::test]
    async fn exact_write_failure_awaits_abort_and_retains_cleanup_context() {
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("output.arrow");
        let target = prepared_local_output_target(&path);
        let schema = Arc::new(arrow::datatypes::Schema::empty());
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::iter([Ok(batch)]),
        ));
        let aborts = Arc::new(AtomicUsize::new(0));

        let failure = write_exact(
            path.to_string_lossy().into_owned(),
            target,
            Arc::new(FailingSinkBinding {
                aborts: Arc::clone(&aborts),
            }),
            stream,
        )
        .await
        .unwrap_err();

        assert_eq!(aborts.load(Ordering::SeqCst), 1);
        assert!(failure.report().outputs().is_empty());
        let message = failure.to_string();
        assert!(message.contains("primary write failure"), "{message}");
        assert!(message.contains("cleanup failure"), "{message}");
    }

    #[tokio::test]
    async fn sort_single_reports_outputs_in_partition_order() {
        let temporary = tempfile::tempdir().unwrap();
        let pattern = temporary.path().join("{{category}}.arrow");
        let state = Arc::new(Mutex::new(ScriptedState::default()));
        let writer = scripted_partition_writer(
            &pattern,
            Arc::clone(&state),
            PartitionStrategy::SortSingle,
            16,
        );

        // more partitions than may finish at once, so the writer has to wait
        // for one of them before it starts another
        let names: Vec<String> = (0..40).map(|index| format!("p{index:02}")).collect();
        let values: Vec<&str> = names.iter().flat_map(|name| [name.as_str(); 2]).collect();
        let report = writer
            .write(partition_stream(&values), false)
            .await
            .unwrap();

        let reported: Vec<String> = report
            .outputs()
            .iter()
            .map(|output| {
                let location = &output.durable_locations[0];
                location[location.rfind('/').unwrap() + 1..].to_owned()
            })
            .collect();
        let expected: Vec<String> = names.iter().map(|name| format!("{name}.arrow")).collect();
        assert_eq!(reported, expected);
        assert!(
            report
                .outputs()
                .iter()
                .all(|output| output.rows_written == 2)
        );
        assert_eq!(state.lock().unwrap().active, 0);
    }

    #[tokio::test]
    async fn sort_single_slow_sink_does_not_hold_up_later_partitions() {
        let temporary = tempfile::tempdir().unwrap();
        let pattern = temporary.path().join("{{category}}.arrow");
        let release = Arc::new(tokio::sync::Notify::new());
        let state = Arc::new(Mutex::new(ScriptedState {
            hold_finish: Some(("a.arrow".to_owned(), Arc::clone(&release))),
            ..ScriptedState::default()
        }));
        let writer = scripted_partition_writer(
            &pattern,
            Arc::clone(&state),
            PartitionStrategy::SortSingle,
            2,
        );
        let names = ["a", "b", "c", "d", "e", "f"];
        let write =
            tokio::spawn(
                async move { writer.write(partition_stream(&names), false).await.unwrap() },
            );

        // two may finish at once, and `a` is one of them until it is released
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !state
                .lock()
                .unwrap()
                .events
                .contains(&"finish:f.arrow".to_owned())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("later partitions finish while the first is still completing");
        release.notify_one();
        let report = write.await.unwrap();

        let reported: Vec<&str> = report
            .outputs()
            .iter()
            .map(|output| {
                let location = &output.durable_locations[0];
                &location[location.rfind('/').unwrap() + 1..]
            })
            .collect();
        assert_eq!(
            reported,
            [
                "a.arrow", "b.arrow", "c.arrow", "d.arrow", "e.arrow", "f.arrow"
            ]
        );
    }

    #[tokio::test]
    async fn sort_single_finish_failure_still_reports_the_outputs_that_completed() {
        let temporary = tempfile::tempdir().unwrap();
        let pattern = temporary.path().join("{{category}}.arrow");
        let state = Arc::new(Mutex::new(ScriptedState {
            fail_finish: Some("b.arrow".to_owned()),
            ..ScriptedState::default()
        }));
        let writer = scripted_partition_writer(
            &pattern,
            Arc::clone(&state),
            PartitionStrategy::SortSingle,
            16,
        );

        let failure = writer
            .write(partition_stream(&["a", "b", "c"]), true)
            .await
            .unwrap_err();

        let message = failure.to_string();
        assert!(
            message.contains("scripted finish failure for b.arrow"),
            "{message}"
        );
        // `c` was already written when `b` failed, so it is completed and reported
        assert!(failure.report().schema.is_some());
        let reported: Vec<&str> = failure
            .report()
            .outputs()
            .iter()
            .map(|output| {
                let location = &output.durable_locations[0];
                &location[location.rfind('/').unwrap() + 1..]
            })
            .collect();
        assert_eq!(reported, ["a.arrow", "c.arrow"]);
        assert_eq!(state.lock().unwrap().active, 0);
    }

    #[test]
    fn finishing_limit_follows_the_memory_budget() {
        const GIB: usize = 1024 * 1024 * 1024;
        assert_eq!(FinishingSinks::limit_for(64 * GIB), 16);
        assert_eq!(FinishingSinks::limit_for(16 * GIB), 16);
        assert_eq!(FinishingSinks::limit_for(4 * GIB), 4);
        assert_eq!(FinishingSinks::limit_for(GIB), 1);
        assert_eq!(FinishingSinks::limit_for(100 * 1024 * 1024), 1);
    }

    #[tokio::test]
    async fn nosort_multi_open_failure_aborts_every_previously_open_sink() {
        let temporary = tempfile::tempdir().unwrap();
        let pattern = temporary.path().join("{{category}}.arrow");
        let state = Arc::new(Mutex::new(ScriptedState {
            fail_open: Some("b.arrow".to_owned()),
            ..ScriptedState::default()
        }));
        let writer = scripted_partition_writer(
            &pattern,
            Arc::clone(&state),
            PartitionStrategy::NosortMulti,
            1,
        );

        let failure = writer
            .write(partition_stream(&["a", "b"]), false)
            .await
            .unwrap_err();

        assert!(
            failure
                .to_string()
                .contains("scripted open failure for b.arrow")
        );
        assert!(failure.report().outputs().is_empty());
        let state = state.lock().unwrap();
        assert_eq!(state.active, 0);
        assert_eq!(
            state.events,
            [
                "open:a.arrow",
                "write:a.arrow",
                "open:b.arrow",
                "abort:a.arrow"
            ]
        );
    }

    #[tokio::test]
    async fn nosort_multi_finish_failure_reports_completed_and_aborts_remaining_in_order() {
        let temporary = tempfile::tempdir().unwrap();
        let pattern = temporary.path().join("{{category}}.arrow");
        let state = Arc::new(Mutex::new(ScriptedState {
            fail_finish: Some("b.arrow".to_owned()),
            fail_abort: Some("c.arrow".to_owned()),
            ..ScriptedState::default()
        }));
        let writer = scripted_partition_writer(
            &pattern,
            Arc::clone(&state),
            PartitionStrategy::NosortMulti,
            1,
        );

        let failure = writer
            .write(partition_stream(&["c", "a", "b"]), false)
            .await
            .unwrap_err();

        let message = failure.to_string();
        assert!(
            message.contains("scripted finish failure for b.arrow"),
            "{message}"
        );
        assert!(
            message.contains("scripted abort failure for c.arrow"),
            "{message}"
        );
        assert_eq!(failure.report().outputs().len(), 1);
        assert!(failure.report().outputs()[0].durable_locations[0].ends_with("/a.arrow"));
        let state = state.lock().unwrap();
        assert_eq!(state.active, 0);
        assert_eq!(
            state
                .events
                .iter()
                .filter(|event| event.starts_with("finish:") || event.starts_with("abort:"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["finish:a.arrow", "finish:b.arrow", "abort:c.arrow"]
        );
    }

    #[tokio::test]
    async fn nosort_evict_finishes_before_replacement_and_numbers_reopened_partitions() {
        let temporary = tempfile::tempdir().unwrap();
        let pattern = temporary.path().join("{{category}}_{{file_number}}.arrow");
        let state = Arc::new(Mutex::new(ScriptedState::default()));
        let writer = scripted_partition_writer(
            &pattern,
            Arc::clone(&state),
            PartitionStrategy::NosortEvict,
            1,
        );

        let report = writer
            .write(partition_stream(&["a", "b", "a"]), false)
            .await
            .unwrap();

        assert_eq!(report.outputs().len(), 3);
        assert_eq!(
            report
                .outputs()
                .iter()
                .map(|output| output.rows_written)
                .sum::<u64>(),
            3
        );
        let state = state.lock().unwrap();
        assert_eq!(state.active, 0);
        assert_eq!(state.maximum_active, 1);
        assert_eq!(
            state.events,
            [
                "open:a_0.arrow",
                "write:a_0.arrow",
                "finish:a_0.arrow",
                "open:b_0.arrow",
                "write:b_0.arrow",
                "finish:b_0.arrow",
                "open:a_1.arrow",
                "write:a_1.arrow",
                "finish:a_1.arrow",
            ]
        );
    }
}
