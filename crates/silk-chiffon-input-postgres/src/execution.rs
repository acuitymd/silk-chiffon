//! The DataFusion plan that reads a Postgres source.

use std::{fmt, sync::Arc};

use anyhow::Result;
use arrow::array::RecordBatch;
use datafusion::{
    common::{DataFusionError, project_schema, tree_node::TreeNodeRecursion},
    execution::{
        SendableRecordBatchStream, TaskContext,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
        display::ProjectSchemaDisplay,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
};
use futures::stream;

use crate::{
    copy_stream::{CopyRow, CopyRows},
    decode::{BatchBuilder, BatchLimits},
    describe::DescribedSource,
    session::Session,
    tasks::{TaskQueue, Tasks},
};

/// The builders can hold twice as much, because they double their buffers.
pub(crate) const BATCH_BYTES: usize = 4 << 20;

pub(crate) struct PostgresReadExec {
    /// One for each partition.
    sessions: Vec<Arc<Session>>,
    queue: TaskQueue,
    source: Arc<DescribedSource>,
    /// The columns of `source` to return. `None` returns all of them.
    projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl PostgresReadExec {
    /// Creates a plan with a partition for each of `sessions`.
    ///
    /// The partitions share `tasks`, which return the columns of `source`.
    pub(crate) fn new(
        sessions: Vec<Arc<Session>>,
        tasks: Tasks,
        source: Arc<DescribedSource>,
        projection: Option<&[usize]>,
    ) -> datafusion::common::Result<Self> {
        let schema = project_schema(&source.schema, projection)?;
        let partitions = sessions.len();
        Ok(Self {
            sessions,
            queue: TaskQueue::new(tasks),
            source,
            projection: projection.map(<[usize]>::to_vec),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }
}

impl ExecutionPlan for PostgresReadExec {
    fn name(&self) -> &str {
        "PostgresReadExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    /// Returns a plan whose partitions read the source again on the same sessions.
    ///
    /// A recursive query runs a plan once for each round and calls this before every one. With the
    /// queue of the round before, which is empty, the plan would return no rows and no error.
    fn reset_state(self: Arc<Self>) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            sessions: self.sessions.clone(),
            queue: self.queue.refilled(),
            source: Arc::clone(&self.source),
            projection: self.projection.clone(),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let limits = BatchLimits {
            rows: context.session_config().batch_size(),
            bytes: BATCH_BYTES,
        };
        let schema = Arc::clone(&self.source.schema);
        let reader = BatchReader {
            session: Arc::clone(&self.sessions[partition]),
            queue: self.queue.clone(),
            source: Arc::clone(&self.source),
            copy: None,
            builder: BatchBuilder::new(schema, &self.source.types, limits),
            projection: self.projection.clone(),
            reservation: MemoryConsumer::new(self.name()).register(context.memory_pool()),
        };
        let batches = stream::try_unfold(reader, |mut reader| async move {
            let batch = reader.next_batch().await?;
            Ok(batch.map(|batch| (batch, reader)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }
}

/// Reads the tasks of one partition.
struct BatchReader {
    session: Arc<Session>,
    queue: TaskQueue,
    source: Arc<DescribedSource>,
    /// The COPY of the last task that this partition took.
    copy: Option<CopyRows>,
    builder: BatchBuilder,
    projection: Option<Vec<usize>>,
    reservation: MemoryReservation,
}

impl BatchReader {
    /// Returns the next batch, whose memory stays reserved until the next call.
    async fn next_batch(&mut self) -> datafusion::common::Result<Option<RecordBatch>> {
        let batch = loop {
            self.reservation
                .try_resize(self.builder.allocated_bytes())?;
            let Some(row) = self.next_row().await.map_err(external_error)? else {
                break self.builder.finish().map_err(external_error)?;
            };
            let batch = self.builder.append(&row.fields()).map_err(external_error)?;
            if batch.is_some() {
                // the builder already has the first row of the next batch
                self.reservation.try_grow(self.builder.allocated_bytes())?;
                break batch;
            }
        };
        match (batch, &self.projection) {
            (Some(batch), Some(projection)) => Ok(Some(batch.project(projection)?)),
            (batch, _) => Ok(batch),
        }
    }

    /// Returns the next row, and takes tasks from the queue until it is empty.
    async fn next_row(&mut self) -> Result<Option<CopyRow>> {
        loop {
            if let Some(copy) = &mut self.copy
                && let Some(row) = copy.next().await?
            {
                return Ok(Some(row));
            }
            let Some(task) = self.queue.take() else {
                return Ok(None);
            };
            let session = Arc::clone(&self.session);
            self.copy = Some(CopyRows::start(session, &task, &self.source.types).await?);
        }
    }
}

pub(crate) fn external_error(error: impl Into<anyhow::Error>) -> DataFusionError {
    DataFusionError::External(error.into().into())
}

impl DisplayAs for PostgresReadExec {
    fn fmt_as(
        &self,
        _display_type: DisplayFormatType,
        formatter: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        let schema = self.schema();
        let columns = ProjectSchemaDisplay(&schema);
        write!(
            formatter,
            "PostgresReadExec: connections={}, tasks={}, projection={columns}",
            self.sessions.len(),
            self.queue.tasks().count(),
        )
    }
}

// a task can contain private names and literals
impl fmt::Debug for PostgresReadExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresReadExec")
            .field("projection", &self.projection)
            .finish_non_exhaustive()
    }
}
