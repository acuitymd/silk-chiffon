//! Native DataFusion input-provider creation.
//!
//! Core owns exact-file metadata preparation and structural validation. This
//! module contributes Parquet's native `FileFormat`, preserving one shared
//! implementation for the same lifecycle across native formats.
//!
//! [`IntervalFormat`] wraps that format to read the months of INTERVAL columns,
//! which the `parquet` crate drops. For a file with such a column:
//!
//! 1. [`IntervalFormat`] gives the column the type from [`interval::read_schema`].
//! 2. [`IntervalReader`] hides the INTERVAL type from the `parquet` crate, which
//!    then returns the column's bytes.
//! 3. [`IntervalAdapter`] wraps each use of the column in a [`DecodeInterval`],
//!    which turns the bytes into intervals.
//!
//! The wrapper does not change filters and projections on other columns, so
//! DataFusion still prunes with them.
//!
//! The wrapper can go once the `parquet` crate reads all three parts of an INTERVAL:
//! <https://github.com/apache/arrow-rs/issues/12571>.

use std::{
    fmt,
    hash::{Hash, Hasher},
    ops::Range,
    sync::Arc,
};

use anyhow::Result;
use arrow::{
    array::RecordBatch,
    datatypes::{FieldRef, Schema, SchemaRef},
};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::{
    catalog::{Session, TableProvider},
    common::{
        Result as DataFusionResult, Statistics, internal_datafusion_err,
        tree_node::{Transformed, TransformedResult, TreeNode},
    },
    datasource::{
        file_format::{
            FileFormat, FileMeta, file_compression_type::FileCompressionType,
            parquet::ParquetFormat,
        },
        listing::PartitionedFile,
        physical_plan::{
            FileScanConfig, FileScanConfigBuilder, FileSource, ParquetFileReaderFactory,
            ParquetSource, parquet::metadata::DFParquetMetadata,
        },
        source::DataSourceExec,
        table_schema::TableSchema,
    },
    logical_expr::ColumnarValue,
    physical_expr::{LexOrdering, PhysicalExpr, expressions::Column},
    physical_expr_adapter::{
        DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
    },
    physical_plan::{ExecutionPlan, metrics::ExecutionPlanMetricsSet},
    prelude::SessionContext,
};
use futures::future::BoxFuture;
use object_store::{ObjectMeta, ObjectStore};
use parquet::{
    arrow::{arrow_reader::ArrowReaderOptions, async_reader::AsyncFileReader},
    errors::Result as ParquetResult,
    file::metadata::ParquetMetaData,
};
use silk_chiffon_core::FileInputGroup;

use crate::interval;

pub(crate) async fn create_provider(
    group: &FileInputGroup,
    session: &SessionContext,
) -> Result<Arc<dyn TableProvider>> {
    let format = IntervalFormat(ParquetFormat::new());
    group.create_table_provider(session, Arc::new(format)).await
}

#[derive(Debug)]
struct IntervalFormat(ParquetFormat);

#[async_trait]
impl FileFormat for IntervalFormat {
    fn get_ext(&self) -> String {
        self.0.get_ext()
    }

    fn get_ext_with_compression(
        &self,
        compression: &FileCompressionType,
    ) -> DataFusionResult<String> {
        self.0.get_ext_with_compression(compression)
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        self.0.compression_type()
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> DataFusionResult<SchemaRef> {
        let schema = self.0.infer_schema(state, store, objects).await?;
        if !interval::schema_contains_interval(&schema) {
            return Ok(schema);
        }
        let mut embeds_arrow_schema = true;
        for object in objects {
            // inferring the schema has just cached this
            let cache = state.runtime_env().cache_manager.get_file_metadata_cache();
            let metadata = DFParquetMetadata::new(store.as_ref(), object)
                .with_file_metadata_cache(Some(cache))
                .fetch_metadata()
                .await?;
            embeds_arrow_schema &=
                interval::embeds_arrow_schema(metadata.file_metadata().key_value_metadata());
        }
        Ok(Arc::new(interval::read_schema(
            &schema,
            embeds_arrow_schema,
        )))
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> DataFusionResult<Statistics> {
        self.0.infer_stats(state, store, table_schema, object).await
    }

    async fn infer_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> DataFusionResult<Option<LexOrdering>> {
        self.0
            .infer_ordering(state, store, table_schema, object)
            .await
    }

    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> DataFusionResult<FileMeta> {
        self.0
            .infer_stats_and_ordering(state, store, table_schema, object)
            .await
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        config: FileScanConfig,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !interval::schema_contains_interval(config.file_schema()) {
            return self.0.create_physical_plan(state, config).await;
        }
        let adapters = config
            .expr_adapter_factory
            .clone()
            .unwrap_or_else(|| Arc::new(DefaultPhysicalExprAdapterFactory));
        let config = FileScanConfigBuilder::from(config)
            .with_expr_adapter(Some(Arc::new(IntervalAdapterFactory(adapters))))
            .build();
        let plan = self.0.create_physical_plan(state, config).await?;

        let (config, source) = plan
            .downcast_ref::<DataSourceExec>()
            .and_then(DataSourceExec::downcast_to_file_source::<ParquetSource>)
            .ok_or_else(|| internal_datafusion_err!("a Parquet input is not a Parquet scan"))?;
        let readers = source
            .parquet_file_reader_factory()
            .cloned()
            .ok_or_else(|| internal_datafusion_err!("a Parquet scan has no file readers"))?;
        let source = source
            .clone()
            .with_parquet_file_reader_factory(Arc::new(IntervalReaderFactory(readers)));
        let config = FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(source))
            .build();
        Ok(DataSourceExec::from_data_source(config))
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        self.0.file_source(table_schema)
    }
}

#[derive(Debug)]
struct IntervalReaderFactory(Arc<dyn ParquetFileReaderFactory>);

impl ParquetFileReaderFactory for IntervalReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> DataFusionResult<Box<dyn AsyncFileReader + Send>> {
        let reader = self
            .0
            .create_reader(partition_index, file, metadata_size_hint, metrics)?;
        Ok(Box::new(IntervalReader(reader)))
    }
}

struct IntervalReader(Box<dyn AsyncFileReader + Send>);

impl AsyncFileReader for IntervalReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.0.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.0.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            let metadata = self.0.get_metadata(options).await?;
            Ok(Arc::new(interval::without_interval_types(&metadata)?))
        })
    }
}

#[derive(Debug)]
struct IntervalAdapterFactory(Arc<dyn PhysicalExprAdapterFactory>);

impl PhysicalExprAdapterFactory for IntervalAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> DataFusionResult<Arc<dyn PhysicalExprAdapter>> {
        let stored_schema = Arc::new(interval::as_stored(&logical_file_schema));
        Ok(Arc::new(IntervalAdapter {
            inner: self.0.create(stored_schema, physical_file_schema)?,
            logical_file_schema,
        }))
    }
}

#[derive(Debug)]
struct IntervalAdapter {
    inner: Arc<dyn PhysicalExprAdapter>,
    logical_file_schema: SchemaRef,
}

impl PhysicalExprAdapter for IntervalAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        let decode = |expr: Arc<dyn PhysicalExpr>| {
            let Some(column) = expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expr));
            };
            let field = self.logical_file_schema.field_with_name(column.name())?;
            if !interval::contains_interval(field.data_type()) {
                return Ok(Transformed::no(expr));
            }
            let field = Arc::new(field.clone());
            let decoded = DecodeInterval {
                stored: expr,
                field,
            };
            Ok(Transformed::yes(Arc::new(decoded) as _))
        };
        self.inner.rewrite(expr)?.transform_up(decode).data()
    }
}

/// Turns the stored bytes of a column into the intervals that `field` has.
#[derive(Debug, Eq)]
struct DecodeInterval {
    stored: Arc<dyn PhysicalExpr>,
    field: FieldRef,
}

// a derived `PartialEq` does not compile with an `Arc<dyn PhysicalExpr>` field
impl PartialEq for DecodeInterval {
    fn eq(&self, other: &Self) -> bool {
        self.stored.eq(&other.stored) && self.field == other.field
    }
}

impl Hash for DecodeInterval {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.stored.hash(state);
        self.field.hash(state);
    }
}

impl fmt::Display for DecodeInterval {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "decode_interval({})", self.stored)
    }
}

impl PhysicalExpr for DecodeInterval {
    fn return_field(&self, _input_schema: &Schema) -> DataFusionResult<FieldRef> {
        Ok(Arc::clone(&self.field))
    }

    fn evaluate(&self, batch: &RecordBatch) -> DataFusionResult<ColumnarValue> {
        let stored = self.stored.evaluate(batch)?.into_array(batch.num_rows())?;
        let intervals = interval::convert(&stored, self.field.data_type(), self.field.name())
            .map_err(|error| error.into_boxed_dyn_error())?;
        Ok(ColumnarValue::Array(intervals))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.stored]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self {
            stored: children.swap_remove(0),
            field: Arc::clone(&self.field),
        }))
    }

    fn fmt_sql(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.stored.fmt_sql(formatter)
    }
}
