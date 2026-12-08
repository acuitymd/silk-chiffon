//! The DataFusion plan that reads a Postgres source.

use std::{fmt, sync::Arc};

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
use futures::{TryStreamExt, stream};

use crate::{
    copy_stream::CopyRows,
    decode::{BatchBuilder, BatchLimits},
    describe::DescribedSource,
    session::Session,
};

/// The builders can hold twice as much, because they double their buffers.
pub(crate) const BATCH_BYTES: usize = 4 << 20;

pub(crate) struct PostgresReadExec {
    session: Arc<Session>,
    task: Arc<str>,
    source: Arc<DescribedSource>,
    /// The columns of `source` to return. `None` returns all of them.
    projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl PostgresReadExec {
    /// Creates a plan that reads the rows of `task` in one partition.
    ///
    /// `task` is a SQL statement that returns the columns of `source`, and `session` runs it.
    pub(crate) fn new(
        session: Arc<Session>,
        task: Arc<str>,
        source: Arc<DescribedSource>,
        projection: Option<&[usize]>,
    ) -> datafusion::common::Result<Self> {
        let schema = project_schema(&source.schema, projection)?;
        Ok(Self {
            session,
            task,
            source,
            projection: projection.map(<[usize]>::to_vec),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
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

    /// Every call reads the source again, because a recursive query calls this once for each round.
    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let limits = BatchLimits {
            rows: context.session_config().batch_size(),
            bytes: BATCH_BYTES,
        };
        let schema = Arc::clone(&self.source.schema);
        let builder = BatchBuilder::new(schema, &self.source.types, limits);
        let reservation = MemoryConsumer::new(self.name()).register(context.memory_pool());

        let session = Arc::clone(&self.session);
        let task = Arc::clone(&self.task);
        let source = Arc::clone(&self.source);
        let projection = self.projection.clone();
        let batches = async move {
            let rows = CopyRows::start(session, &task, &source.types)
                .await
                .map_err(external_error)?;
            let reader = BatchReader {
                rows,
                builder,
                projection,
                reservation,
            };
            let batches = stream::try_unfold(reader, |mut reader| async move {
                let batch = reader.next_batch().await?;
                Ok(batch.map(|batch| (batch, reader)))
            });
            Ok::<_, DataFusionError>(batches)
        };
        let batches = stream::once(batches).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }
}

struct BatchReader {
    rows: CopyRows,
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
            let Some(row) = self.rows.next().await.map_err(external_error)? else {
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
        write!(formatter, "PostgresReadExec: projection={columns}")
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
