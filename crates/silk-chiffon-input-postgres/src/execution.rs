//! The DataFusion plan that reads a Postgres source.

use std::{fmt, sync::Arc};

use anyhow::Result;
use arrow::{array::RecordBatch, datatypes::SchemaRef};
use datafusion::{
    common::{DataFusionError, tree_node::TreeNodeRecursion},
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
use tokio_postgres::types::Type;

use crate::{
    copy_stream::{CopyRow, CopyRows},
    decode::{BatchBuilder, BatchLimits},
    session::Session,
    tasks::{TaskQueue, Tasks},
};

/// The builders can hold twice as much, because they double their buffers.
pub(crate) const BATCH_BYTES: usize = 4 << 20;

pub(crate) struct PostgresReadExec {
    /// One for each partition.
    sessions: Vec<Arc<Session>>,
    queue: TaskQueue,
    /// The Postgres type of each column.
    types: Arc<[Type]>,
    /// How many filters the tasks apply.
    filters: usize,
    properties: Arc<PlanProperties>,
}

impl PostgresReadExec {
    /// Creates a plan with a partition for each of `sessions`.
    ///
    /// The partitions share `tasks`, which return columns of `types`. `schema` has their Arrow fields.
    pub(crate) fn new(
        sessions: Vec<Arc<Session>>,
        tasks: Tasks,
        schema: SchemaRef,
        types: Arc<[Type]>,
        filters: usize,
    ) -> Self {
        let partitions = sessions.len();
        Self {
            sessions,
            queue: TaskQueue::new(tasks),
            types,
            filters,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        }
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
            types: Arc::clone(&self.types),
            filters: self.filters,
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
        let reader = BatchReader {
            session: Arc::clone(&self.sessions[partition]),
            queue: self.queue.clone(),
            types: Arc::clone(&self.types),
            copy: None,
            builder: BatchBuilder::new(self.schema(), &self.types, limits),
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
    types: Arc<[Type]>,
    /// The COPY of the last task that this partition took.
    copy: Option<CopyRows>,
    builder: BatchBuilder,
    reservation: MemoryReservation,
}

impl BatchReader {
    /// Returns the next batch, whose memory stays reserved until the next call.
    async fn next_batch(&mut self) -> datafusion::common::Result<Option<RecordBatch>> {
        loop {
            self.reservation
                .try_resize(self.builder.allocated_bytes())?;
            let Some(row) = self.next_row().await.map_err(external_error)? else {
                return self.builder.finish().map_err(external_error);
            };
            let batch = self.builder.append(&row.fields()).map_err(external_error)?;
            if batch.is_some() {
                // the builder already has the first row of the next batch
                self.reservation.try_grow(self.builder.allocated_bytes())?;
                return Ok(batch);
            }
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
            self.copy = Some(CopyRows::start(session, &task, &self.types).await?);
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
            "PostgresReadExec: connections={}, tasks={}, filters={}, projection={columns}",
            self.sessions.len(),
            self.queue.tasks().count(),
            self.filters,
        )
    }
}

// a task can contain private names and literals
impl fmt::Debug for PostgresReadExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresReadExec")
            .field("connections", &self.sessions.len())
            .field("filters", &self.filters)
            .finish_non_exhaustive()
    }
}
