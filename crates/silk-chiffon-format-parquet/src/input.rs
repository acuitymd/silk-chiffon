//! Native DataFusion input-provider creation.
//!
//! Core owns exact-file metadata preparation and structural validation. This
//! module contributes only Parquet's native `FileFormat`, preserving one
//! shared implementation for the same lifecycle across native formats.

use std::sync::Arc;

use anyhow::Result;
use arrow::{compute::SortOptions, datatypes::SchemaRef};
use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    common::{DataFusionError, Statistics},
    datasource::{
        file_format::{
            FileFormat, FileMeta, file_compression_type::FileCompressionType,
            parquet::ParquetFormat,
        },
        physical_plan::{FileScanConfig, FileSinkConfig, FileSource, parquet::metadata},
        table_schema::TableSchema,
    },
    physical_expr::{LexOrdering, LexRequirement, PhysicalSortExpr, expressions::Column},
    physical_plan::ExecutionPlan,
    prelude::SessionContext,
};
use object_store::{ObjectMeta, ObjectStore};
use silk_chiffon_core::FileInputGroup;

use crate::file_order::{self, SortedColumn};

pub(crate) async fn create_provider(
    group: &FileInputGroup,
    session: &SessionContext,
) -> Result<Arc<dyn TableProvider>> {
    group
        .create_table_provider(session, Arc::new(FileOrderFormat(ParquetFormat::new())))
        .await
}

/// DataFusion's Parquet format, which also takes the order of a file that silk-chiffon wrote from its
/// [`file_order`] metadata.
#[derive(Debug)]
struct FileOrderFormat(ParquetFormat);

impl FileOrderFormat {
    async fn file_order(
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: &SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::common::Result<Option<LexOrdering>> {
        // the Parquet format put the footer in this cache a moment ago
        let footer = metadata::DFParquetMetadata::new(store.as_ref(), object)
            .with_file_metadata_cache(Some(
                state.runtime_env().cache_manager.get_file_metadata_cache(),
            ))
            .fetch_metadata()
            .await?;
        let Some(value) = footer
            .file_metadata()
            .key_value_metadata()
            .into_iter()
            .flatten()
            .find(|entry| entry.key == file_order::KEY)
            .and_then(|entry| entry.value.as_deref())
        else {
            return Ok(None);
        };
        let columns: Vec<SortedColumn> = serde_json::from_str(value).map_err(|error| {
            DataFusionError::Execution(format!("invalid {} metadata: {error}", file_order::KEY))
        })?;
        let mut ordering = Vec::new();
        for column in columns {
            let Ok(index) = table_schema.index_of(&column.column) else {
                break;
            };
            let options = SortOptions {
                descending: column.descending,
                nulls_first: column.nulls_first,
            };
            let expression = Arc::new(Column::new(&column.column, index));
            ordering.push(PhysicalSortExpr::new(expression, options));
        }
        Ok(LexOrdering::new(ordering))
    }
}

#[async_trait]
impl FileFormat for FileOrderFormat {
    fn get_ext(&self) -> String {
        self.0.get_ext()
    }

    fn get_ext_with_compression(
        &self,
        compression: &FileCompressionType,
    ) -> datafusion::common::Result<String> {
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
    ) -> datafusion::common::Result<SchemaRef> {
        self.0.infer_schema(state, store, objects).await
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::common::Result<Statistics> {
        self.0.infer_stats(state, store, table_schema, object).await
    }

    async fn infer_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::common::Result<Option<LexOrdering>> {
        match Self::file_order(state, store, &table_schema, object).await? {
            Some(ordering) => Ok(Some(ordering)),
            None => {
                self.0
                    .infer_ordering(state, store, table_schema, object)
                    .await
            }
        }
    }

    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::common::Result<FileMeta> {
        let mut meta = self
            .0
            .infer_stats_and_ordering(state, store, Arc::clone(&table_schema), object)
            .await?;
        if let Some(ordering) = Self::file_order(state, store, &table_schema, object).await? {
            meta.ordering = Some(ordering);
        }
        Ok(meta)
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.0.create_physical_plan(state, conf).await
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.0
            .create_writer_physical_plan(input, state, conf, order_requirements)
            .await
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        self.0.file_source(table_schema)
    }
}
