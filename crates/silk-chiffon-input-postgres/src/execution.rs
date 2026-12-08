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
use futures::{TryFutureExt, stream};
use tokio_postgres::types::Type;

use crate::{
    copy_stream::{CopyRow, CopyRows},
    decode::{BatchBuilder, BatchLimits},
    session::Session,
    snapshot::SourceSnapshot,
    tasks::{TaskQueue, Tasks},
};

/// The builders can hold twice as much, because they double their buffers.
pub(crate) const BATCH_BYTES: usize = 4 << 20;

pub(crate) struct PostgresReadExec {
    /// The session of the first partition.
    session: Arc<Session>,
    /// Opens the sessions of the other partitions when they start.
    snapshot: Arc<SourceSnapshot>,
    queue: TaskQueue,
    /// The Postgres type of each column.
    types: Arc<[Type]>,
    /// How many filters the tasks apply.
    filters: usize,
    properties: Arc<PlanProperties>,
}

impl PostgresReadExec {
    /// Creates a plan whose partitions share `tasks`.
    ///
    /// The first partition reads with `session`. If there are others, `snapshot` was exported. The tasks
    /// return columns of `types`, and `schema` has their Arrow fields.
    pub(crate) fn new(
        session: Arc<Session>,
        snapshot: Arc<SourceSnapshot>,
        partitions: usize,
        tasks: Tasks,
        schema: SchemaRef,
        types: Arc<[Type]>,
        filters: usize,
    ) -> Self {
        Self {
            session,
            snapshot,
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

    /// Returns a plan whose partitions read the source again.
    ///
    /// A recursive query runs a plan once for each round and calls this before every one. With the
    /// queue of the round before, which is empty, the plan would return no rows and no error.
    fn reset_state(self: Arc<Self>) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            session: Arc::clone(&self.session),
            snapshot: Arc::clone(&self.snapshot),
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
        let first_session = (partition == 0).then(|| Arc::clone(&self.session));
        let snapshot = Arc::clone(&self.snapshot);
        let queue = self.queue.clone();
        let types = Arc::clone(&self.types);
        let builder = BatchBuilder::new(self.schema(), &self.types, limits);
        let reservation = MemoryConsumer::new(self.name()).register(context.memory_pool());
        let batches = async move {
            let session = match first_session {
                Some(session) => Some(session),
                None => {
                    let session = snapshot.open_extra(&queue).await;
                    session.map_err(external_error)?.map(Arc::new)
                }
            };
            let reader = BatchReader {
                session,
                queue,
                types,
                copy: None,
                builder,
                reservation,
            };
            Ok(stream::try_unfold(reader, |mut reader| async move {
                let batch = reader.next_batch().await?;
                Ok(batch.map(|batch| (batch, reader)))
            }))
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches.try_flatten_stream(),
        )))
    }
}

/// Reads the tasks of one partition.
struct BatchReader {
    /// `None` if the partition got no connection, and after its last task.
    session: Option<Arc<Session>>,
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
        while let Some(session) = &self.session {
            if let Some(copy) = &mut self.copy
                && let Some(row) = copy.next().await?
            {
                return Ok(Some(row));
            }
            if let Some(task) = self.queue.take() {
                let session = Arc::clone(session);
                self.copy = Some(CopyRows::start(session, &task, &self.types).await?);
            } else {
                self.copy = None;
                // The plan has the session of the first partition too, and can read with it again. Any
                // other one closes before the stream ends, so that the next read can use its connection.
                if let Some(session) = self.session.take().and_then(Arc::into_inner) {
                    session.close().await;
                }
            }
        }
        Ok(None)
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
            "PostgresReadExec: max_connections={}, tasks={}, filters={}, projection={columns}",
            self.properties.partitioning.partition_count(),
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
            .field(
                "partitions",
                &self.properties.partitioning.partition_count(),
            )
            .field("filters", &self.filters)
            .finish_non_exhaustive()
    }
}
