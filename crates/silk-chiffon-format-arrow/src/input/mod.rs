use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Weak},
};

use crate::variant::IpcVariant;
use anyhow::{Context, Result};
use arrow::{
    buffer::Buffer,
    datatypes::SchemaRef,
    ipc::{
        Block, MetadataVersion,
        convert::try_fb_to_schema,
        reader::{FileDecoder, StreamDecoder},
    },
    record_batch::RecordBatch,
};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::apply_expression_roots;
use datafusion::{
    catalog::{Session, TableProvider},
    common::{
        ColumnStatistics, Statistics, internal_datafusion_err, stats::Precision,
        utils::memory::get_record_batch_memory_size,
    },
    datasource::{
        file_format::{FileFormat, FileMeta, file_compression_type::FileCompressionType},
        listing::PartitionedFile,
        physical_plan::{FileOpenFuture, FileOpener, FileScanConfig, FileSinkConfig, FileSource},
        source::DataSourceExec,
        table_schema::TableSchema,
    },
    execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    physical_expr::LexRequirement,
    physical_plan::{ExecutionPlan, metrics::ExecutionPlanMetricsSet, projection::ProjectionExprs},
    prelude::SessionContext,
};
use datafusion_datasource::{
    file_groups::{FileGroup, FileGroupPartitioner},
    projection::{ProjectionOpener, SplitProjection},
};
use futures::TryStreamExt;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parking_lot::Mutex;
use silk_chiffon_core::{
    CanonicalInputUrl, ExactFileTableProviderBuilder, FileInputGroup,
    schemas_match_ignoring_metadata,
};
use tokio::sync::OnceCell;

const SAMPLE_ROWS: usize = 100_000;
pub(crate) const MAX_IPC_SAFETY_BYTES: u64 = 512 * 1024 * 1024;

pub(crate) async fn create_provider(
    group: &FileInputGroup,
    session: &SessionContext,
) -> Result<Arc<dyn TableProvider>> {
    let variant = IpcVariant::parse(group.variant())?;
    let store_url = group.object_store_url().clone();
    let files = group.files().to_vec();
    let store = session.runtime_env().object_store(&store_url)?;
    let active_file_layouts = Arc::new(ActiveFileLayouts::default());
    let memory_pool = Arc::clone(&session.runtime_env().memory_pool);
    let format = Arc::new(IpcFileFormat {
        variant,
        active_file_layouts,
        memory_pool: Arc::clone(&memory_pool),
    });
    let representative = group.representative();
    let representative_meta = &representative.object_meta;
    let representative_url = representative
        .extension::<CanonicalInputUrl>()
        .expect("prepared input files retain their canonical URL")
        .url()
        .as_str();
    let schema = match variant {
        IpcVariant::File => {
            let lease = format.active_file_layouts.lease(representative_meta);
            Ok::<_, datafusion::common::DataFusionError>(Arc::clone(
                &lease
                    .get_or_try_init(|| {
                        read_file_layout(
                            &store,
                            representative_meta,
                            Arc::clone(&memory_pool),
                            representative_url,
                        )
                    })
                    .await?
                    .schema,
            ))
        }
        IpcVariant::Stream => {
            infer_stream_schema(&store, representative_meta, representative_url).await
        }
    }
    .with_context(|| {
        format!("while inferring Arrow schema from representative {representative_url}")
    })?;
    let statistics = match sample_statistics(
        variant,
        &store,
        representative,
        &schema,
        files.iter().try_fold(0_u64, |total, file| {
            total
                .checked_add(file.object_meta.size)
                .context("Arrow input size overflow")
        })?,
        files.len() == 1,
        memory_pool,
    )
    .await
    .with_context(|| format!("while sampling Arrow representative {representative_url}"))?
    {
        SampleStatistics::Available(statistics) => statistics,
        SampleStatistics::Unavailable => Statistics::new_unknown(&schema),
    };
    ExactFileTableProviderBuilder::new()
        .object_store_url(store_url)
        .schema(schema)
        .files(files)
        .statistics(statistics)
        .output_ordering(Vec::new())
        .format(format)
        .build()
        .map_err(Into::into)
}

#[derive(Debug)]
struct IpcFileFormat {
    variant: IpcVariant,
    active_file_layouts: Arc<ActiveFileLayouts>,
    memory_pool: Arc<dyn MemoryPool>,
}

#[async_trait]
impl FileFormat for IpcFileFormat {
    fn get_ext(&self) -> String {
        "arrow".to_owned()
    }

    fn get_ext_with_compression(
        &self,
        compression: &FileCompressionType,
    ) -> datafusion::common::Result<String> {
        if compression.is_compressed() {
            return Err(internal_datafusion_err!(
                "Arrow IPC does not support file-level compression"
            ));
        }
        Ok(self.get_ext())
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    async fn infer_schema(
        &self,
        _state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> datafusion::common::Result<SchemaRef> {
        let object = objects.first().ok_or_else(|| {
            internal_datafusion_err!("Arrow schema inference requires one object")
        })?;
        match self.variant {
            IpcVariant::File => {
                let lease = self.active_file_layouts.lease(object);
                let memory_pool = Arc::clone(&self.memory_pool);
                let identity = object.location.to_string();
                Ok(Arc::clone(
                    &lease
                        .get_or_try_init(|| read_file_layout(store, object, memory_pool, &identity))
                        .await?
                        .schema,
                ))
            }
            IpcVariant::Stream => {
                let identity = object.location.to_string();
                infer_stream_schema(store, object, &identity).await
            }
        }
    }

    async fn infer_stats(
        &self,
        _state: &dyn Session,
        _store: &Arc<dyn ObjectStore>,
        schema: SchemaRef,
        _object: &ObjectMeta,
    ) -> datafusion::common::Result<Statistics> {
        Ok(Statistics::new_unknown(&schema))
    }

    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        schema: SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::common::Result<FileMeta> {
        Ok(FileMeta::new(
            self.infer_stats(state, store, schema, object).await?,
        ))
    }

    async fn create_physical_plan(
        &self,
        _state: &dyn Session,
        config: FileScanConfig,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(DataSourceExec::from_data_source(config))
    }

    async fn create_writer_physical_plan(
        &self,
        _input: Arc<dyn ExecutionPlan>,
        _state: &dyn Session,
        _config: FileSinkConfig,
        _ordering: Option<LexRequirement>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Err(datafusion::common::DataFusionError::NotImplemented(
            "IpcFileFormat is input-only".to_owned(),
        ))
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(IpcFileSource {
            variant: self.variant,
            table_schema: table_schema.clone(),
            projection: SplitProjection::unprojected(&table_schema),
            metrics: ExecutionPlanMetricsSet::new(),
            active_file_layouts: Arc::clone(&self.active_file_layouts),
            memory_pool: Arc::clone(&self.memory_pool),
        })
    }
}

#[derive(Clone)]
struct IpcFileSource {
    variant: IpcVariant,
    table_schema: TableSchema,
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
    active_file_layouts: Arc<ActiveFileLayouts>,
    memory_pool: Arc<dyn MemoryPool>,
}

impl FileSource for IpcFileSource {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }

    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        _config: &FileScanConfig,
        _partition: usize,
    ) -> datafusion::common::Result<Arc<dyn FileOpener>> {
        let projection = Some(self.projection.file_indices.clone());
        let opener: Arc<dyn FileOpener> = Arc::new(IpcFileOpener {
            variant: self.variant,
            object_store,
            projection,
            expected_schema: Arc::clone(self.table_schema.file_schema()),
            active_file_layouts: Arc::clone(&self.active_file_layouts),
            memory_pool: Arc::clone(&self.memory_pool),
        });
        ProjectionOpener::try_new(
            self.projection.clone(),
            opener,
            self.table_schema.file_schema(),
        )
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, _batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(self.clone())
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> datafusion::common::Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        source.projection = SplitProjection::new(
            self.table_schema.file_schema(),
            &source.projection.source.try_merge(projection)?,
        );
        Ok(Some(Arc::new(source)))
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &str {
        match self.variant {
            IpcVariant::File => "arrow",
            IpcVariant::Stream => "arrow_stream",
        }
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        repartition_file_min_size: usize,
        output_ordering: Option<datafusion::physical_expr::LexOrdering>,
        config: &FileScanConfig,
    ) -> datafusion::common::Result<Option<FileScanConfig>> {
        let file_groups = match self.variant {
            IpcVariant::File => FileGroupPartitioner::new()
                .with_target_partitions(target_partitions)
                .with_repartition_file_min_size(repartition_file_min_size)
                .with_preserve_order_within_groups(output_ordering.is_some())
                .repartition_file_groups(&config.file_groups),
            IpcVariant::Stream if output_ordering.is_none() => {
                repartition_whole_files(&config.file_groups, target_partitions)
            }
            IpcVariant::Stream => None,
        };
        Ok(file_groups.map(|file_groups| {
            let mut config = config.clone();
            config.file_groups = file_groups;
            config
        }))
    }

    fn supports_repartitioning(&self) -> bool {
        self.variant == IpcVariant::File
    }
}

fn repartition_whole_files(
    file_groups: &[FileGroup],
    target_partitions: usize,
) -> Option<Vec<FileGroup>> {
    let mut files = file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .cloned()
        .collect::<Vec<_>>();
    let group_count = target_partitions.min(files.len());
    if group_count <= file_groups.len() {
        return None;
    }

    files.sort_by(|left, right| {
        right
            .object_meta
            .size
            .cmp(&left.object_meta.size)
            .then_with(|| left.path().cmp(right.path()))
    });
    let mut groups = (0..group_count)
        .map(|_| (0_u64, Vec::new()))
        .collect::<Vec<_>>();
    for file in files {
        let index = groups
            .iter()
            .enumerate()
            .min_by_key(|(index, (size, files))| (*size, files.len(), *index))
            .map(|(index, _)| index)
            .expect("a positive group count creates at least one group");
        groups[index].0 = groups[index].0.saturating_add(file.object_meta.size);
        groups[index].1.push(file);
    }
    Some(
        groups
            .into_iter()
            .map(|(_, files)| FileGroup::new(files))
            .collect(),
    )
}

struct IpcFileOpener {
    variant: IpcVariant,
    object_store: Arc<dyn ObjectStore>,
    projection: Option<Vec<usize>>,
    expected_schema: SchemaRef,
    active_file_layouts: Arc<ActiveFileLayouts>,
    memory_pool: Arc<dyn MemoryPool>,
}

impl FileOpener for IpcFileOpener {
    fn open(&self, file: PartitionedFile) -> datafusion::common::Result<FileOpenFuture> {
        let canonical_url = file
            .extension::<CanonicalInputUrl>()
            .expect("registered input files retain their canonical URL")
            .url()
            .to_string();
        let store = Arc::clone(&self.object_store);
        let projection = self.projection.clone();
        let expected_schema = Arc::clone(&self.expected_schema);
        let active_file_layouts = Arc::clone(&self.active_file_layouts);
        let memory_pool = Arc::clone(&self.memory_pool);
        let variant = self.variant;
        Ok(Box::pin(async move {
            let read_url = canonical_url.clone();
            let stream = match variant {
                IpcVariant::File => {
                    open_file(
                        store,
                        file,
                        read_url,
                        projection,
                        expected_schema,
                        active_file_layouts,
                        memory_pool,
                    )
                    .await
                }
                IpcVariant::Stream => {
                    open_stream(
                        store,
                        file,
                        read_url,
                        projection,
                        expected_schema,
                        memory_pool,
                    )
                    .await
                }
            }
            .map_err(|source| canonical_arrow_error(&canonical_url, &source))?;
            let stream_url = canonical_url.clone();
            Ok(
                Box::pin(stream.map_err(move |source| canonical_arrow_error(&stream_url, &source)))
                    as futures::stream::BoxStream<'static, _>,
            )
        }))
    }
}

fn canonical_arrow_error(
    canonical_url: &str,
    source: &datafusion::common::DataFusionError,
) -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::Execution(format!(
        "while reading input {canonical_url}: {source}"
    ))
}

async fn open_file(
    store: Arc<dyn ObjectStore>,
    file: PartitionedFile,
    canonical_url: String,
    projection: Option<Vec<usize>>,
    expected_schema: SchemaRef,
    active_file_layouts: Arc<ActiveFileLayouts>,
    memory_pool: Arc<dyn MemoryPool>,
) -> datafusion::common::Result<
    futures::stream::BoxStream<'static, datafusion::common::Result<RecordBatch>>,
> {
    let lease = active_file_layouts.lease(&file.object_meta);
    let layout_memory_pool = Arc::clone(&memory_pool);
    let layout = Arc::clone(
        lease
            .get_or_try_init(|| {
                read_file_layout(
                    &store,
                    &file.object_meta,
                    layout_memory_pool,
                    &canonical_url,
                )
            })
            .await?,
    );
    if !schemas_match_ignoring_metadata(&expected_schema, &layout.schema) {
        return Err(datafusion::common::DataFusionError::Execution(format!(
            "Arrow input schema mismatch for {}: expected {expected_schema:?}, got {:?}",
            canonical_url, layout.schema
        )));
    }
    let blocks = layout
        .record_batches
        .iter()
        .copied()
        .filter(|block| {
            file.range
                .as_ref()
                .is_none_or(|range| block.offset() >= range.start && block.offset() < range.end)
        })
        .collect::<Vec<_>>();
    let stream = async_stream::try_stream! {
        let _lease = lease;
        let reservation = MemoryConsumer::new("Arrow IPC file reader").register(&memory_pool);
        let mut decoder = FileDecoder::new(Arc::clone(&layout.schema), layout.version);
        if let Some(projection) = projection {
            decoder = decoder.with_projection(projection);
        }
        let mut dictionary_bytes = 0usize;
        for block in &layout.dictionaries {
            dictionary_bytes = dictionary_bytes
                .checked_add(block_size(block)?)
                .ok_or_else(|| internal_datafusion_err!("Arrow IPC dictionary size overflows"))?;
            reservation.try_resize(dictionary_bytes)?;
            let data = read_block(&store, &file.object_meta.location, block).await?;
            decoder.read_dictionary(block, &Buffer::from(data))?;
        }
        for block in blocks {
            let block_bytes = block_size(&block)?;
            reservation.try_resize(
                dictionary_bytes
                    .checked_add(block_bytes)
                    .ok_or_else(|| internal_datafusion_err!("Arrow IPC reader size overflows"))?,
            )?;
            let bytes = read_block(&store, &file.object_meta.location, &block).await?;
            if let Some(batch) = decoder.read_record_batch(&block, &Buffer::from(bytes))? {
                reservation.try_resize(
                    dictionary_bytes
                        .checked_add(get_record_batch_memory_size(&batch))
                        .ok_or_else(|| internal_datafusion_err!("Arrow IPC batch size overflows"))?,
                )?;
                yield batch;
            }
            reservation.try_resize(dictionary_bytes)?;
        }
    };
    Ok(Box::pin(stream))
}

async fn open_stream(
    store: Arc<dyn ObjectStore>,
    file: PartitionedFile,
    canonical_url: String,
    projection: Option<Vec<usize>>,
    expected_schema: SchemaRef,
    memory_pool: Arc<dyn MemoryPool>,
) -> datafusion::common::Result<
    futures::stream::BoxStream<'static, datafusion::common::Result<RecordBatch>>,
> {
    if file.range.is_some() {
        return Err(internal_datafusion_err!(
            "Arrow IPC streams do not support byte-range partitions"
        ));
    }
    let input = store.get(&file.object_meta.location).await?.into_stream();
    let stream = async_stream::try_stream! {
        let reservation = MemoryConsumer::new("Arrow IPC stream reader").register(&memory_pool);
        let mut input = input;
        let mut decoder = StreamDecoder::new();
        let mut schema_checked = false;
        while let Some(chunk) = input.try_next().await? {
            reservation.try_resize(chunk.len())?;
            let mut buffer = Buffer::from(chunk);
            while !buffer.is_empty() {
                let batch = decoder.decode(&mut buffer)?;
                if !schema_checked && let Some(schema) = decoder.schema() {
                    if !schemas_match_ignoring_metadata(&expected_schema, &schema) {
                        Err(datafusion::common::DataFusionError::Execution(format!(
                            "Arrow input schema mismatch for {}: expected {expected_schema:?}, got {schema:?}",
                            canonical_url
                        )))?;
                    }
                    schema_checked = true;
                }
                if let Some(batch) = batch {
                    let batch = if let Some(projection) = &projection {
                        batch.project(projection)?
                    } else {
                        batch
                    };
                    reservation.try_resize(
                        reservation
                            .size()
                            .checked_add(get_record_batch_memory_size(&batch))
                            .ok_or_else(|| internal_datafusion_err!("Arrow IPC stream batch size overflows"))?,
                    )?;
                    yield batch;
                    reservation.try_resize(buffer.len())?;
                }
            }
            reservation.free();
        }
        decoder.finish()?;
    };
    Ok(Box::pin(stream))
}

#[derive(Debug)]
pub(crate) struct FileLayout {
    pub(crate) schema: SchemaRef,
    pub(crate) version: MetadataVersion,
    pub(crate) dictionaries: Vec<Block>,
    pub(crate) record_batches: Vec<Block>,
    _reservation: MemoryReservation,
}

pub(crate) async fn read_file_layout(
    store: &Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    memory_pool: Arc<dyn MemoryPool>,
    identity: &str,
) -> datafusion::common::Result<Arc<FileLayout>> {
    if object.size < 10 {
        return Err(datafusion::common::DataFusionError::Execution(format!(
            "Arrow IPC file {} is shorter than its trailer",
            identity
        )));
    }
    let trailer = store
        .get_range(&object.location, object.size - 10..object.size)
        .await?;
    let footer_len = arrow::ipc::reader::read_footer_length(
        trailer
            .as_ref()
            .try_into()
            .map_err(|_| internal_datafusion_err!("Arrow IPC trailer has the wrong length"))?,
    )?;
    let footer_len = u64::try_from(footer_len)
        .map_err(|_| internal_datafusion_err!("Arrow IPC footer length is invalid"))?;
    if footer_len + 10 > object.size {
        return Err(datafusion::common::DataFusionError::Execution(format!(
            "Arrow IPC footer length {footer_len} is invalid for {}",
            identity
        )));
    }
    if footer_len > MAX_IPC_SAFETY_BYTES {
        return Err(datafusion::common::DataFusionError::Execution(format!(
            "Arrow IPC footer exceeds the 512 MiB safety bound for {identity}"
        )));
    }
    let reservation = MemoryConsumer::new("Arrow IPC file layout").register(&memory_pool);
    reservation.try_resize(
        usize::try_from(footer_len)
            .map_err(|_| internal_datafusion_err!("Arrow IPC footer length exceeds usize"))?,
    )?;
    let footer_bytes = store
        .get_range(
            &object.location,
            object.size - 10 - footer_len..object.size - 10,
        )
        .await?;
    let footer = arrow::ipc::root_as_footer(&footer_bytes)
        .map_err(|error| datafusion::common::DataFusionError::Execution(error.to_string()))?;
    let schema =
        Arc::new(try_fb_to_schema(footer.schema().ok_or_else(|| {
            internal_datafusion_err!("Arrow IPC footer has no schema")
        })?)?);
    let version = footer.version();
    let dictionary_blocks = footer
        .dictionaries()
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    let record_batches = footer
        .recordBatches()
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    validate_blocks(
        object,
        identity,
        dictionary_blocks.iter().chain(&record_batches),
    )?;
    Ok(Arc::new(FileLayout {
        schema,
        version,
        dictionaries: dictionary_blocks,
        record_batches,
        _reservation: reservation,
    }))
}

fn validate_blocks<'a>(
    object: &ObjectMeta,
    identity: &str,
    blocks: impl Iterator<Item = &'a Block>,
) -> datafusion::common::Result<()> {
    for block in blocks {
        let offset = u64::try_from(block.offset())
            .map_err(|_| internal_datafusion_err!("Arrow IPC block offset is negative"))?;
        let metadata = u64::try_from(block.metaDataLength())
            .map_err(|_| internal_datafusion_err!("Arrow IPC metadata length is negative"))?;
        let body = u64::try_from(block.bodyLength())
            .map_err(|_| internal_datafusion_err!("Arrow IPC body length is negative"))?;
        let end = offset
            .checked_add(metadata)
            .and_then(|end| end.checked_add(body))
            .ok_or_else(|| internal_datafusion_err!("Arrow IPC block range overflows"))?;
        if end > object.size {
            return Err(internal_datafusion_err!(
                "Arrow IPC block range {offset}..{end} exceeds object size {} for {identity}",
                object.size
            ));
        }
    }
    Ok(())
}

pub(crate) async fn read_block(
    store: &Arc<dyn ObjectStore>,
    location: &object_store::path::Path,
    block: &Block,
) -> datafusion::common::Result<Bytes> {
    let start = u64::try_from(block.offset())
        .map_err(|_| internal_datafusion_err!("Arrow IPC block offset is negative"))?;
    let length = u64::try_from(block_size(block)?)
        .map_err(|_| internal_datafusion_err!("Arrow IPC block length exceeds u64"))?;
    Ok(store.get_range(location, start..start + length).await?)
}

pub(crate) fn block_size(block: &Block) -> datafusion::common::Result<usize> {
    let metadata = usize::try_from(block.metaDataLength())
        .map_err(|_| internal_datafusion_err!("Arrow IPC metadata length is negative"))?;
    let body = usize::try_from(block.bodyLength())
        .map_err(|_| internal_datafusion_err!("Arrow IPC body length is negative"))?;
    metadata
        .checked_add(body)
        .ok_or_else(|| internal_datafusion_err!("Arrow IPC block length overflows"))
}

fn reserve_sample_block(
    reservation: &MemoryReservation,
    block: &Block,
) -> Result<SampleReservation> {
    let metadata =
        u64::try_from(block.metaDataLength()).context("Arrow IPC metadata length is negative")?;
    let body = u64::try_from(block.bodyLength()).context("Arrow IPC body length is negative")?;
    let size = metadata
        .checked_add(body)
        .context("Arrow IPC sample block size overflow")?;
    if size > MAX_IPC_SAFETY_BYTES {
        return Ok(SampleReservation::SafetyBoundExceeded);
    }
    reservation.try_resize(usize::try_from(size)?)?;
    Ok(SampleReservation::Reserved)
}

async fn infer_stream_schema(
    store: &Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    identity: &str,
) -> datafusion::common::Result<SchemaRef> {
    let mut decoder = StreamDecoder::new();
    let mut offset = 0;
    loop {
        match read_stream_message(store, object, offset, identity).await? {
            StreamMessageRead::Message(message) => {
                offset = message.end;
                let mut buffer = Buffer::from(message.bytes);
                let _ = decoder.decode(&mut buffer)?;
                if let Some(schema) = decoder.schema() {
                    return Ok(schema);
                }
            }
            StreamMessageRead::End => break,
            StreamMessageRead::SafetyBoundExceeded => {
                return Err(datafusion::common::DataFusionError::Execution(format!(
                    "Arrow IPC message exceeds the 512 MiB safety bound for {identity}"
                )));
            }
        }
    }
    Err(datafusion::common::DataFusionError::Execution(format!(
        "Arrow IPC stream {} ended before its schema",
        identity
    )))
}

async fn sample_statistics(
    variant: IpcVariant,
    store: &Arc<dyn ObjectStore>,
    representative_file: &PartitionedFile,
    schema: &SchemaRef,
    selected_encoded_bytes: u64,
    single_object: bool,
    memory_pool: Arc<dyn MemoryPool>,
) -> Result<SampleStatistics> {
    let representative = &representative_file.object_meta;
    let identity = representative_file
        .extension::<CanonicalInputUrl>()
        .map_or_else(
            || representative.location.to_string(),
            |input| input.url().to_string(),
        );
    let reservation =
        MemoryConsumer::new("Arrow IPC representative sampling").register(&memory_pool);
    let mut rows = 0usize;
    let mut decoded_bytes = 0usize;
    let mut column_bytes = vec![0usize; schema.fields().len()];
    let mut represented_encoded_bytes = 0u64;
    let mut reached_eof = true;
    match variant {
        IpcVariant::File => {
            let layout =
                read_file_layout(store, representative, Arc::clone(&memory_pool), &identity)
                    .await?;
            let mut decoder = FileDecoder::new(Arc::clone(&layout.schema), layout.version);
            for block in &layout.dictionaries {
                if reserve_sample_block(&reservation, block)?
                    == SampleReservation::SafetyBoundExceeded
                {
                    return Ok(SampleStatistics::Unavailable);
                }
                let data = read_block(store, &representative.location, block).await?;
                represented_encoded_bytes = represented_encoded_bytes
                    .checked_add(u64::try_from(data.len())?)
                    .context("Arrow sample byte count overflow")?;
                decoder.read_dictionary(block, &Buffer::from(data.clone()))?;
                reservation.free();
            }
            for (index, block) in layout.record_batches.iter().enumerate() {
                if reserve_sample_block(&reservation, block)?
                    == SampleReservation::SafetyBoundExceeded
                {
                    return Ok(SampleStatistics::Unavailable);
                }
                let data = read_block(store, &representative.location, block).await?;
                represented_encoded_bytes = represented_encoded_bytes
                    .checked_add(u64::try_from(data.len())?)
                    .context("Arrow sample byte count overflow")?;
                if let Some(batch) = decoder.read_record_batch(block, &Buffer::from(data))? {
                    reservation.try_resize(
                        reservation
                            .size()
                            .checked_add(get_record_batch_memory_size(&batch))
                            .context("Arrow sample reservation size overflow")?,
                    )?;
                    let target_reached =
                        record_sample(&batch, &mut rows, &mut decoded_bytes, &mut column_bytes)?;
                    if target_reached {
                        reached_eof = index + 1 == layout.record_batches.len();
                    }
                }
                reservation.free();
                if rows >= SAMPLE_ROWS {
                    break;
                }
            }
        }
        IpcVariant::Stream => {
            let mut decoder = StreamDecoder::new();
            let mut offset = 0;
            loop {
                let message =
                    match read_stream_message(store, representative, offset, &identity).await? {
                        StreamMessageRead::Message(message) => message,
                        StreamMessageRead::End => break,
                        StreamMessageRead::SafetyBoundExceeded => {
                            return Ok(SampleStatistics::Unavailable);
                        }
                    };
                offset = message.end;
                reservation.try_resize(message.bytes.len())?;
                represented_encoded_bytes = represented_encoded_bytes
                    .checked_add(u64::try_from(message.bytes.len())?)
                    .context("Arrow sample byte count overflow")?;
                let mut buffer = Buffer::from(message.bytes);
                while !buffer.is_empty() {
                    if let Some(batch) = decoder.decode(&mut buffer)? {
                        reservation.try_resize(
                            reservation
                                .size()
                                .checked_add(get_record_batch_memory_size(&batch))
                                .context("Arrow sample reservation size overflow")?,
                        )?;
                        record_sample(&batch, &mut rows, &mut decoded_bytes, &mut column_bytes)?;
                    }
                }
                reservation.free();
                if rows >= SAMPLE_ROWS {
                    reached_eof = offset >= representative.size;
                    break;
                }
            }
            if reached_eof {
                decoder.finish()?;
            }
        }
    }
    if rows == 0 || represented_encoded_bytes == 0 {
        return Ok(SampleStatistics::Unavailable);
    }
    let exact = single_object && reached_eof;
    let estimate = |sample| {
        sample_estimate(
            sample,
            selected_encoded_bytes,
            represented_encoded_bytes,
            exact,
        )
    };
    let precision = |value| {
        if exact {
            Precision::Exact(value)
        } else {
            Precision::Inexact(value)
        }
    };
    let column_statistics = column_bytes
        .into_iter()
        .map(|bytes| {
            Ok(ColumnStatistics {
                byte_size: precision(estimate(bytes)?),
                ..ColumnStatistics::new_unknown()
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(SampleStatistics::Available(Statistics {
        num_rows: precision(estimate(rows)?),
        total_byte_size: precision(estimate(decoded_bytes)?),
        column_statistics,
    }))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SampleReservation {
    Reserved,
    SafetyBoundExceeded,
}

enum SampleStatistics {
    Available(Statistics),
    Unavailable,
}

pub(crate) struct StreamMessage {
    pub(crate) bytes: Bytes,
    pub(crate) end: u64,
}

pub(crate) enum StreamMessageRead {
    End,
    Message(StreamMessage),
    SafetyBoundExceeded,
}

pub(crate) async fn read_stream_message(
    store: &Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    offset: u64,
    identity: &str,
) -> datafusion::common::Result<StreamMessageRead> {
    if offset == object.size {
        return Ok(StreamMessageRead::End);
    }
    if object.size.saturating_sub(offset) < 4 {
        return Err(internal_datafusion_err!(
            "Arrow IPC stream {} ends inside a message header",
            identity
        ));
    }
    let first = store
        .get_range(&object.location, offset..offset + 4)
        .await?;
    let first = u32::from_le_bytes(first.as_ref().try_into().map_err(|_| {
        internal_datafusion_err!("Arrow IPC stream message header has the wrong length")
    })?);
    let (header_len, metadata_len) = if first == u32::MAX {
        if object.size.saturating_sub(offset) < 8 {
            return Err(internal_datafusion_err!(
                "Arrow IPC stream {} ends after a continuation marker",
                identity
            ));
        }
        let length = store
            .get_range(&object.location, offset + 4..offset + 8)
            .await?;
        (
            8_u64,
            u64::from(u32::from_le_bytes(length.as_ref().try_into().map_err(
                |_| internal_datafusion_err!("Arrow IPC stream message length is malformed"),
            )?)),
        )
    } else {
        (4_u64, u64::from(first))
    };
    if metadata_len == 0 {
        let end = offset + header_len;
        let bytes = store.get_range(&object.location, offset..end).await?;
        return Ok(StreamMessageRead::Message(StreamMessage { bytes, end }));
    }
    let metadata_start = offset
        .checked_add(header_len)
        .ok_or_else(|| internal_datafusion_err!("Arrow IPC stream range overflows"))?;
    let metadata_end = metadata_start
        .checked_add(metadata_len)
        .ok_or_else(|| internal_datafusion_err!("Arrow IPC stream range overflows"))?;
    if metadata_end > object.size {
        return Err(internal_datafusion_err!(
            "Arrow IPC stream {} ends inside message metadata",
            identity
        ));
    }
    if metadata_len > MAX_IPC_SAFETY_BYTES {
        return Ok(StreamMessageRead::SafetyBoundExceeded);
    }
    let metadata = store
        .get_range(&object.location, metadata_start..metadata_end)
        .await?;
    let message = arrow::ipc::root_as_message(&metadata)
        .map_err(|error| datafusion::common::DataFusionError::Execution(error.to_string()))?;
    let body_len = u64::try_from(message.bodyLength())
        .map_err(|_| internal_datafusion_err!("Arrow IPC stream body length is negative"))?;
    let end = metadata_end
        .checked_add(body_len)
        .ok_or_else(|| internal_datafusion_err!("Arrow IPC stream range overflows"))?;
    if end > object.size {
        return Err(internal_datafusion_err!(
            "Arrow IPC stream {} ends inside a message body",
            identity
        ));
    }
    if end - offset > MAX_IPC_SAFETY_BYTES {
        return Ok(StreamMessageRead::SafetyBoundExceeded);
    }
    let bytes = store.get_range(&object.location, offset..end).await?;
    Ok(StreamMessageRead::Message(StreamMessage { bytes, end }))
}

fn record_sample(
    batch: &RecordBatch,
    rows: &mut usize,
    decoded_bytes: &mut usize,
    column_bytes: &mut [usize],
) -> Result<bool> {
    *rows = rows
        .checked_add(batch.num_rows())
        .context("Arrow sample row count overflow")?;
    *decoded_bytes = decoded_bytes
        .checked_add(batch.get_array_memory_size())
        .context("Arrow sample decoded byte count overflow")?;
    for (total, column) in column_bytes.iter_mut().zip(batch.columns()) {
        *total = total
            .checked_add(column.get_array_memory_size())
            .context("Arrow sample column byte count overflow")?;
    }
    Ok(*rows >= SAMPLE_ROWS)
}

fn scale(sample: usize, total: u64, represented: u64) -> Result<usize> {
    let numerator = u128::try_from(sample)?
        .checked_mul(u128::from(total))
        .context("Arrow statistics scaling overflow")?;
    let estimate = numerator.div_ceil(u128::from(represented));
    usize::try_from(estimate).context("Arrow statistics estimate exceeds usize")
}

fn sample_estimate(sample: usize, total: u64, represented: u64, exact: bool) -> Result<usize> {
    if exact {
        Ok(sample)
    } else {
        scale(sample, total, represented)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ObjectIdentity {
    location: String,
    size: u64,
    last_modified: i64,
    e_tag: Option<String>,
    version: Option<String>,
}

impl From<&ObjectMeta> for ObjectIdentity {
    fn from(meta: &ObjectMeta) -> Self {
        Self {
            location: meta.location.to_string(),
            size: meta.size,
            last_modified: meta.last_modified.timestamp_nanos_opt().unwrap_or(i64::MAX),
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
        }
    }
}

type LayoutCell = OnceCell<Arc<FileLayout>>;

#[derive(Default)]
struct ActiveFileLayouts {
    entries: Mutex<HashMap<ObjectIdentity, Weak<LayoutCell>>>,
}

impl fmt::Debug for ActiveFileLayouts {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActiveFileLayouts")
            .field("entries", &self.entries.lock().len())
            .finish()
    }
}

impl ActiveFileLayouts {
    fn lease(&self, meta: &ObjectMeta) -> Arc<LayoutCell> {
        let identity = ObjectIdentity::from(meta);
        let mut entries = self.entries.lock();
        entries.retain(|_, entry| entry.strong_count() > 0);
        if let Some(lease) = entries.get(&identity).and_then(Weak::upgrade) {
            return lease;
        }
        let lease = Arc::new(OnceCell::new());
        entries.insert(identity, Arc::downgrade(&lease));
        lease
    }
}

#[cfg(test)]
mod tests {
    use std::{io, sync::Mutex as StdMutex};

    use arrow::{
        array::{Array, ArrayRef, Int64Array, NullArray, StringArray, StringDictionaryBuilder},
        datatypes::{DataType, Field, Int32Type, Schema},
        ipc::writer::FileWriter,
    };
    use datafusion::{
        common::stats::Precision,
        execution::{memory_pool::GreedyMemoryPool, object_store::ObjectStoreUrl},
        physical_plan::metrics::ExecutionPlanMetricsSet,
    };
    use futures::{StreamExt, stream, stream::BoxStream};
    use object_store::{
        Attributes, CopyOptions, Extensions, GetOptions, GetRange, GetResult, GetResultPayload,
        ListResult, MultipartUpload, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
        PutResult, Result as StoreResult, memory::InMemory, path::Path as ObjectPath,
    };
    use silk_chiffon_core::FormatInputVariant;
    use tokio::sync::Notify;

    use super::*;

    #[derive(Debug)]
    struct TrailerOnlyStore {
        inner: InMemory,
        object: ObjectMeta,
        trailer: Bytes,
        ranges: StdMutex<Vec<std::ops::Range<u64>>>,
    }

    impl fmt::Display for TrailerOnlyStore {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("TrailerOnlyStore")
        }
    }

    #[async_trait]
    impl ObjectStore for TrailerOnlyStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            options: PutOptions,
        ) -> StoreResult<PutResult> {
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            options: PutMultipartOptions,
        ) -> StoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> StoreResult<GetResult> {
            if location != &self.object.location {
                return self.inner.get_opts(location, options).await;
            }
            let GetRange::Bounded(range) = options.range.unwrap() else {
                return Err(object_store::Error::Generic {
                    store: "trailer-only",
                    source: Box::new(io::Error::other("expected one bounded range")),
                });
            };
            self.ranges.lock().unwrap().push(range.clone());
            if range != (self.object.size - 10..self.object.size) {
                return Err(object_store::Error::Generic {
                    store: "trailer-only",
                    source: Box::new(io::Error::other("footer payload must not be read")),
                });
            }
            Ok(GetResult {
                payload: GetResultPayload::Stream(
                    stream::once(std::future::ready(Ok(self.trailer.clone()))).boxed(),
                ),
                meta: self.object.clone(),
                range,
                attributes: Attributes::new(),
                extensions: Extensions::new(),
            })
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, StoreResult<ObjectPath>>,
        ) -> BoxStream<'static, StoreResult<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> StoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> StoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn batch(rows: usize) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("value", DataType::Null, true)])),
            vec![Arc::new(NullArray::new(rows))],
        )
        .unwrap()
    }

    fn sample_batch(batch: &RecordBatch, rows: &mut usize) -> bool {
        record_sample(batch, rows, &mut 0, &mut [0]).unwrap()
    }

    fn object(location: &str, size: u64) -> ObjectMeta {
        ObjectMeta {
            location: location.into(),
            last_modified: chrono::Utc::now(),
            size,
            e_tag: None,
            version: None,
        }
    }

    fn source(variant: IpcVariant) -> IpcFileSource {
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Null, true)]));
        let table_schema = TableSchema::from(schema);
        IpcFileSource {
            variant,
            table_schema: table_schema.clone(),
            projection: SplitProjection::unprojected(&table_schema),
            metrics: ExecutionPlanMetricsSet::new(),
            active_file_layouts: Arc::new(ActiveFileLayouts::default()),
            memory_pool: Arc::new(GreedyMemoryPool::new(usize::MAX)),
        }
    }

    fn scan_config(source: &IpcFileSource, files: Vec<PartitionedFile>) -> FileScanConfig {
        datafusion::datasource::physical_plan::FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source.clone()),
        )
        .with_file_group(FileGroup::new(files))
        .build()
    }

    async fn stored_bytes(location: &str, bytes: Vec<u8>) -> (Arc<dyn ObjectStore>, ObjectMeta) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta = object(location, u64::try_from(bytes.len()).unwrap());
        store
            .put(&meta.location, Bytes::from(bytes).into())
            .await
            .unwrap();
        (store, meta)
    }

    #[test]
    fn sample_scaling_rounds_up() {
        assert_eq!(scale(3, 5, 2).unwrap(), 8);
    }

    #[test]
    fn complete_single_file_samples_are_not_scaled_by_container_overhead() {
        assert_eq!(sample_estimate(3, 1_000, 500, true).unwrap(), 3);
        assert_eq!(sample_estimate(3, 1_000, 500, false).unwrap(), 6);
    }

    #[test]
    fn sampling_stops_at_the_row_target_after_recording_the_complete_batch() {
        let mut rows = 0;
        assert!(sample_batch(&batch(SAMPLE_ROWS), &mut rows));
        assert_eq!(rows, SAMPLE_ROWS);

        let mut rows = 0;
        assert!(!sample_batch(&batch(SAMPLE_ROWS - 1), &mut rows));
        assert!(sample_batch(&batch(2), &mut rows));
        assert_eq!(rows, SAMPLE_ROWS + 1);

        let mut rows = 0;
        assert!(sample_batch(&batch(SAMPLE_ROWS * 2), &mut rows));
        assert_eq!(rows, SAMPLE_ROWS * 2);
    }

    #[test]
    fn oversized_message_makes_sampling_unavailable_without_reserving_it() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let reservation = MemoryConsumer::new("test").register(&pool);
        let metadata = MAX_IPC_SAFETY_BYTES / 2 + 1;
        let body = MAX_IPC_SAFETY_BYTES / 2;
        let block = Block::new(
            0,
            i32::try_from(metadata).unwrap(),
            i64::try_from(body).unwrap(),
        );
        let outcome = reserve_sample_block(&reservation, &block).unwrap();

        assert_eq!(outcome, SampleReservation::SafetyBoundExceeded);
        assert_eq!(reservation.size(), 0);
    }

    #[test]
    fn arrow_variants_reject_unknown_detector_output() {
        let error =
            IpcVariant::parse(&FormatInputVariant::named("unknown", "unknown")).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("unknown Arrow IPC input variant")
        );
    }

    #[tokio::test]
    async fn arrow_file_format_declares_its_input_contract() {
        let format = IpcFileFormat {
            variant: IpcVariant::File,
            active_file_layouts: Arc::new(ActiveFileLayouts::default()),
            memory_pool: Arc::new(GreedyMemoryPool::new(usize::MAX)),
        };
        let session = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let schema = batch(1).schema();

        assert_eq!(format.get_ext(), "arrow");
        assert_eq!(
            format
                .get_ext_with_compression(&FileCompressionType::UNCOMPRESSED)
                .unwrap(),
            "arrow"
        );
        assert!(
            format
                .get_ext_with_compression(&FileCompressionType::GZIP)
                .unwrap_err()
                .to_string()
                .contains("does not support file-level compression")
        );
        assert_eq!(format.compression_type(), None);
        assert!(
            format
                .infer_schema(&session.state(), &store, &[])
                .await
                .unwrap_err()
                .to_string()
                .contains("requires one object")
        );
        let statistics = format
            .infer_stats(
                &session.state(),
                &store,
                Arc::clone(&schema),
                &object("one.arrow", 1),
            )
            .await
            .unwrap();
        assert_eq!(statistics.num_rows, Precision::Absent);
        let metadata = format
            .infer_stats_and_ordering(&session.state(), &store, schema, &object("one.arrow", 1))
            .await
            .unwrap();
        assert_eq!(metadata.statistics.num_rows, Precision::Absent);
        assert!(metadata.ordering.is_none());
    }

    #[test]
    fn arrow_sources_distinguish_seekable_files_from_whole_streams() {
        let file = source(IpcVariant::File);
        let stream = source(IpcVariant::Stream);

        assert_eq!(file.file_type(), "arrow");
        assert!(file.supports_repartitioning());
        assert_eq!(stream.file_type(), "arrow_stream");
        assert!(!stream.supports_repartitioning());
    }

    #[test]
    fn active_file_debug_reports_only_live_layouts() {
        let registry = ActiveFileLayouts::default();
        let _lease = registry.lease(&object("one.arrow", 1));

        assert_eq!(format!("{registry:?}"), "ActiveFileLayouts { entries: 1 }");
    }

    #[test]
    fn active_file_registry_prunes_dead_leases() {
        let registry = ActiveFileLayouts::default();
        let meta = object("one.arrow", 1);
        drop(registry.lease(&meta));
        let other = object("two.arrow", 1);
        let _lease = registry.lease(&other);
        assert_eq!(registry.entries.lock().len(), 1);
    }

    #[test]
    fn active_file_registry_does_not_grow_with_completed_files() {
        let registry = ActiveFileLayouts::default();
        for index in 0..10_000 {
            drop(registry.lease(&object(&format!("{index}.arrow"), 1)));
        }
        let _live = registry.lease(&object("live.arrow", 1));

        assert_eq!(registry.entries.lock().len(), 1);
    }

    #[test]
    fn stream_repartitioning_distributes_whole_files() {
        let source = source(IpcVariant::Stream);
        let files = (0..6)
            .map(|index| PartitionedFile::new(format!("{index}.arrow"), index + 1))
            .collect::<Vec<_>>();
        let config = scan_config(&source, files);

        let repartitioned = source
            .repartitioned(3, usize::MAX, None, &config)
            .unwrap()
            .unwrap();

        assert_eq!(repartitioned.file_groups.len(), 3);
        assert_eq!(
            repartitioned
                .file_groups
                .iter()
                .map(FileGroup::len)
                .sum::<usize>(),
            6
        );
        assert!(
            repartitioned
                .file_groups
                .iter()
                .flat_map(FileGroup::iter)
                .all(|file| file.range.is_none())
        );
    }

    #[test]
    fn stream_repartitioning_preserves_required_order_and_existing_groups() {
        let source = source(IpcVariant::Stream);
        let files = (0..3)
            .map(|index| PartitionedFile::new(format!("{index}.arrow"), index + 1))
            .collect::<Vec<_>>();
        let config = scan_config(&source, files);
        let ordering = [datafusion::physical_expr::PhysicalSortExpr::new_default(
            Arc::new(datafusion::physical_expr::expressions::Column::new(
                "value", 0,
            )),
        )]
        .into();

        assert!(
            source
                .repartitioned(1, usize::MAX, None, &config)
                .unwrap()
                .is_none()
        );
        assert!(
            source
                .repartitioned(3, usize::MAX, Some(ordering), &config)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn file_repartitioning_splits_seekable_inputs_into_byte_ranges() {
        let source = source(IpcVariant::File);
        let config = scan_config(
            &source,
            vec![PartitionedFile::new("large.arrow", 1_000_000)],
        );

        let repartitioned = source
            .repartitioned(4, 0, None, &config)
            .unwrap()
            .expect("a seekable file should be split");

        assert_eq!(repartitioned.file_groups.len(), 4);
        assert!(
            repartitioned
                .file_groups
                .iter()
                .flat_map(FileGroup::iter)
                .all(|file| file.range.is_some())
        );
    }

    #[tokio::test]
    async fn malformed_representative_samples_are_not_downgraded_to_unknown_statistics() {
        let batch = batch(1);
        let mut bytes = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema().as_ref())
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        bytes.pop();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let location: object_store::path::Path = "malformed.arrow".into();
        store
            .put(&location, Bytes::from(bytes.clone()).into())
            .await
            .unwrap();
        let object = object("malformed.arrow", u64::try_from(bytes.len()).unwrap());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));

        let error = sample_statistics(
            IpcVariant::Stream,
            &store,
            &PartitionedFile::new_from_meta(object.clone()),
            &batch.schema(),
            object.size,
            true,
            pool,
        )
        .await
        .err()
        .expect("malformed input must fail sampling");

        let message = format!("{error:#}");
        assert!(
            message.contains("Arrow IPC stream malformed.arrow ends"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn cancelled_or_failed_layout_initialization_is_retryable() {
        use std::future::pending;

        fn layout() -> Arc<FileLayout> {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
            Arc::new(FileLayout {
                schema: Arc::new(Schema::empty()),
                version: MetadataVersion::V5,
                dictionaries: Vec::new(),
                record_batches: Vec::new(),
                _reservation: MemoryConsumer::new("test layout").register(&pool),
            })
        }

        let cell = Arc::new(LayoutCell::new());
        let failed = cell
            .get_or_try_init(|| async {
                Err::<Arc<FileLayout>, _>(internal_datafusion_err!("failed initialization"))
            })
            .await;
        assert!(failed.is_err());
        assert!(cell.get().is_none());
        assert!(
            cell.get_or_try_init(|| async {
                Ok::<_, datafusion::common::DataFusionError>(layout())
            })
            .await
            .is_ok()
        );

        let cell = Arc::new(LayoutCell::new());
        let initializing = Arc::clone(&cell);
        let task = tokio::spawn(async move {
            initializing
                .get_or_try_init(pending::<datafusion::common::Result<Arc<FileLayout>>>)
                .await
                .map(|_| ())
        });
        tokio::task::yield_now().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(cell.get().is_none());
        assert!(
            cell.get_or_try_init(|| async {
                Ok::<_, datafusion::common::DataFusionError>(layout())
            })
            .await
            .is_ok()
        );
    }

    #[test]
    fn invalid_file_block_ranges_fail_before_object_reads() {
        let meta = object("invalid.arrow", 16);
        let cases = [
            (Block::new(-1, 0, 0), "offset is negative"),
            (Block::new(0, -1, 0), "metadata length is negative"),
            (Block::new(0, 0, -1), "body length is negative"),
            (Block::new(15, 2, 0), "exceeds object size"),
            (Block::new(i64::MAX, i32::MAX, i64::MAX), "range overflows"),
        ];

        for (block, expected) in cases {
            let error = validate_blocks(&meta, "invalid.arrow", std::iter::once(&block))
                .expect_err("invalid block must fail validation");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn truncated_stream_frames_report_the_failing_boundary() {
        let cases = [
            (vec![1, 2, 3], "ends inside a message header"),
            (
                u32::MAX.to_le_bytes().to_vec(),
                "ends after a continuation marker",
            ),
            (
                [8_u32.to_le_bytes().as_slice(), &[0, 0, 0, 0]].concat(),
                "ends inside message metadata",
            ),
        ];

        for (index, (bytes, expected)) in cases.into_iter().enumerate() {
            let location = format!("truncated-{index}.arrow");
            let (store, meta) = stored_bytes(&location, bytes).await;
            let error = match read_stream_message(&store, &meta, 0, &location).await {
                Ok(_) => panic!("truncated message must fail"),
                Err(error) => error,
            };
            assert!(error.to_string().contains(expected), "{error}");
        }

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int32,
                false,
            )])),
            vec![Arc::new(arrow::array::Int32Array::from(vec![42]))],
        )
        .unwrap();
        let mut bytes = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema().as_ref())
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let (store, meta) = stored_bytes("complete.arrow", bytes.clone()).await;
        let StreamMessageRead::Message(schema) =
            read_stream_message(&store, &meta, 0, "complete.arrow")
                .await
                .unwrap()
        else {
            panic!("the first stream message must contain the schema");
        };
        let StreamMessageRead::Message(record_batch) =
            read_stream_message(&store, &meta, schema.end, "complete.arrow")
                .await
                .unwrap()
        else {
            panic!("the second stream message must contain the batch");
        };
        bytes.truncate(usize::try_from(record_batch.end - 1).unwrap());
        let (store, meta) = stored_bytes("truncated-body.arrow", bytes).await;
        let error =
            match read_stream_message(&store, &meta, schema.end, "truncated-body.arrow").await {
                Ok(_) => panic!("a truncated body must fail"),
                Err(error) => error,
            };
        assert!(
            error.to_string().contains("ends inside a message body"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn impossible_file_footer_lengths_are_rejected() {
        let batch = batch(1);
        let mut bytes = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut bytes, batch.schema().as_ref()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let length = bytes.len();
        bytes[length - 10..length - 6]
            .copy_from_slice(&u32::try_from(length).unwrap().to_le_bytes());
        let (store, meta) = stored_bytes("bad-footer.arrow", bytes).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));

        let error = match read_file_layout(&store, &meta, pool, "bad-footer.arrow").await {
            Ok(_) => panic!("an impossible footer length must fail"),
            Err(error) => error,
        };

        assert!(error.to_string().contains("footer length"), "{error}");
    }

    #[tokio::test]
    async fn oversized_file_footers_stop_after_the_trailer_read() {
        let footer_len = MAX_IPC_SAFETY_BYTES + 1;
        let object = object("oversized-footer.arrow", footer_len + 10);
        let trailer = [
            u32::try_from(footer_len).unwrap().to_le_bytes().as_slice(),
            b"ARROW1",
        ]
        .concat();
        let store = Arc::new(TrailerOnlyStore {
            inner: InMemory::new(),
            object: object.clone(),
            trailer: Bytes::from(trailer),
            ranges: StdMutex::new(Vec::new()),
        });
        let object_store: Arc<dyn ObjectStore> = Arc::<TrailerOnlyStore>::clone(&store);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));

        let error =
            match read_file_layout(&object_store, &object, pool, "oversized-footer.arrow").await {
                Ok(_) => panic!("an oversized footer must fail"),
                Err(error) => error,
            };

        assert!(
            error.to_string().contains("512 MiB safety bound"),
            "{error}"
        );
        let ranges = store.ranges.lock().unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0], object.size - 10..object.size);
    }

    #[tokio::test]
    async fn completed_single_object_samples_are_exact_for_both_variants() {
        let batches = [batch(2), batch(3)];
        let schema = batches[0].schema();
        let mut file_bytes = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut file_bytes, schema.as_ref()).unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let mut stream_bytes = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut stream_bytes, schema.as_ref())
                    .unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }

        for (variant, location, bytes) in [
            (IpcVariant::File, "sample-file.arrow", file_bytes),
            (IpcVariant::Stream, "sample-stream.arrow", stream_bytes),
        ] {
            let (store, meta) = stored_bytes(location, bytes).await;
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
            let statistics = sample_statistics(
                variant,
                &store,
                &PartitionedFile::new_from_meta(meta.clone()),
                &schema,
                meta.size,
                true,
                pool,
            )
            .await
            .unwrap();
            let SampleStatistics::Available(statistics) = statistics else {
                panic!("small complete inputs should produce statistics");
            };

            assert_eq!(
                statistics.num_rows,
                Precision::Exact(5),
                "wrong row count for {variant:?}"
            );
            assert!(matches!(statistics.total_byte_size, Precision::Exact(_)));
        }
    }

    #[tokio::test]
    async fn the_columns_of_a_batch_share_the_memory_of_its_message() {
        let columns = (0..200).map(|index| {
            let values = Arc::new(Int64Array::from(vec![index; 1000])) as ArrayRef;
            (format!("column_{index}"), values)
        });
        let input = RecordBatch::try_from_iter(columns).unwrap();
        let schema = input.schema();
        let mut file_bytes = Vec::new();
        let mut writer = FileWriter::try_new(&mut file_bytes, schema.as_ref()).unwrap();
        writer.write(&input).unwrap();
        writer.finish().unwrap();
        drop(writer);
        let mut stream_bytes = Vec::new();
        let mut writer =
            arrow::ipc::writer::StreamWriter::try_new(&mut stream_bytes, schema.as_ref()).unwrap();
        writer.write(&input).unwrap();
        writer.finish().unwrap();
        drop(writer);

        for (variant, location, bytes) in [
            (IpcVariant::File, "wide-file.arrow", file_bytes),
            (IpcVariant::Stream, "wide-stream.arrow", stream_bytes),
        ] {
            // the message and the batch that was decoded from it, and the layout of the file
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes.len() * 3));
            let (store, meta) = stored_bytes(location, bytes).await;
            let file = PartitionedFile::new_from_meta(meta.clone());
            sample_statistics(
                variant,
                &store,
                &file,
                &schema,
                meta.size,
                true,
                Arc::clone(&pool),
            )
            .await
            .unwrap();

            let (location, schema) = (location.to_owned(), Arc::clone(&schema));
            let batches = match variant {
                IpcVariant::File => {
                    let layouts = Arc::new(ActiveFileLayouts::default());
                    open_file(store, file, location, None, schema, layouts, pool).await
                }
                IpcVariant::Stream => open_stream(store, file, location, None, schema, pool).await,
            };
            let batches = batches.unwrap().try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(batches, std::slice::from_ref(&input), "{variant:?}");
        }
    }

    #[tokio::test]
    async fn dropping_an_open_file_stream_releases_its_layout_and_memory() {
        let input = batch(3);
        let schema = input.schema();
        let mut bytes = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
            writer.write(&input).unwrap();
            writer.finish().unwrap();
        }
        let (store, meta) = stored_bytes("cancel-file.arrow", bytes).await;
        let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let memory_pool: Arc<dyn MemoryPool> = Arc::<GreedyMemoryPool>::clone(&pool);
        let active_file_layouts = Arc::new(ActiveFileLayouts::default());
        let stream = open_file(
            store,
            PartitionedFile::new_from_meta(meta.clone()),
            "cancel-file.arrow".to_owned(),
            None,
            schema,
            Arc::clone(&active_file_layouts),
            memory_pool,
        )
        .await
        .unwrap();

        assert!(pool.reserved() > 0);
        assert!(
            active_file_layouts
                .entries
                .lock()
                .get(&ObjectIdentity::from(&meta))
                .and_then(Weak::upgrade)
                .is_some()
        );
        drop(stream);

        assert_eq!(pool.reserved(), 0);
        assert!(
            active_file_layouts
                .entries
                .lock()
                .get(&ObjectIdentity::from(&meta))
                .and_then(Weak::upgrade)
                .is_none()
        );
    }

    #[tokio::test]
    async fn dropping_an_open_arrow_stream_releases_its_read_memory() {
        let input = batch(3);
        let schema = input.schema();
        let mut bytes = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
            writer.write(&input).unwrap();
            writer.finish().unwrap();
        }
        let (store, meta) = stored_bytes("cancel-stream.arrow", bytes).await;
        let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let memory_pool: Arc<dyn MemoryPool> = Arc::<GreedyMemoryPool>::clone(&pool);
        let mut stream = open_stream(
            store,
            PartitionedFile::new_from_meta(meta),
            "cancel-stream.arrow".to_owned(),
            None,
            schema,
            memory_pool,
        )
        .await
        .unwrap();

        assert!(stream.try_next().await.unwrap().is_some());
        assert!(pool.reserved() > 0);
        drop(stream);

        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn representative_sampling_stops_after_the_batch_that_crosses_the_target() {
        let batches = [batch(60_000), batch(60_000), batch(60_000)];
        let schema = batches[0].schema();
        let mut file_bytes = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut file_bytes, schema.as_ref()).unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let mut stream_bytes = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut stream_bytes, schema.as_ref())
                    .unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }

        for (variant, location, bytes) in [
            (IpcVariant::File, "prefix-file.arrow", file_bytes),
            (IpcVariant::Stream, "prefix-stream.arrow", stream_bytes),
        ] {
            let (store, meta) = stored_bytes(location, bytes).await;
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
            let statistics = sample_statistics(
                variant,
                &store,
                &PartitionedFile::new_from_meta(meta.clone()),
                &schema,
                meta.size,
                true,
                pool,
            )
            .await
            .unwrap();
            let SampleStatistics::Available(statistics) = statistics else {
                panic!("a complete sampled batch must produce statistics");
            };

            assert!(
                matches!(statistics.num_rows, Precision::Inexact(rows) if rows >= 120_000),
                "{statistics:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_stream_without_a_schema_is_rejected() {
        let (store, meta) = stored_bytes("schema-less.arrow", vec![0, 0, 0, 0]).await;

        let error = infer_stream_schema(&store, &meta, "schema-less.arrow")
            .await
            .unwrap_err();

        assert!(
            error.to_string().contains("ended before its schema"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn stream_opening_rejects_byte_range_partitions() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let schema = batch(1).schema();
        let file = PartitionedFile::new("stream.arrow", 10).with_range(0, 5);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));

        let error =
            match open_stream(store, file, "stream.arrow".to_owned(), None, schema, pool).await {
                Ok(_) => panic!("a stream range must not be opened"),
                Err(error) => error,
            };

        assert!(error.to_string().contains("do not support byte-range"));
    }

    #[tokio::test]
    async fn representative_statistics_are_inexact_for_multiple_objects() {
        let batches = [batch(2), batch(3)];
        let schema = batches[0].schema();
        let mut bytes = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let (store, meta) = stored_bytes("representative.arrow", bytes).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));

        let statistics = sample_statistics(
            IpcVariant::File,
            &store,
            &PartitionedFile::new_from_meta(meta.clone()),
            &schema,
            meta.size * 3,
            false,
            pool,
        )
        .await
        .unwrap();
        let SampleStatistics::Available(statistics) = statistics else {
            panic!("the representative should produce an estimate");
        };

        assert!(matches!(statistics.num_rows, Precision::Inexact(rows) if rows >= 5));
        assert!(matches!(statistics.total_byte_size, Precision::Inexact(_)));
    }

    #[tokio::test]
    async fn dictionary_batches_decode_once_in_each_file_range() {
        let mut dictionary = StringDictionaryBuilder::<Int32Type>::new();
        for value in ["alpha", "beta", "gamma", "delta"] {
            dictionary.append(value).unwrap();
        }
        let dictionary = Arc::new(dictionary.finish());
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            dictionary.data_type().clone(),
            false,
        )]));
        let batches = [
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(dictionary.slice(0, 2)) as Arc<dyn Array>],
            )
            .unwrap(),
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(dictionary.slice(2, 2)) as Arc<dyn Array>],
            )
            .unwrap(),
        ];
        let mut bytes = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let (store, meta) = stored_bytes("dictionary.arrow", bytes).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let layout = read_file_layout(&store, &meta, Arc::clone(&pool), "dictionary.arrow")
            .await
            .unwrap();
        assert_eq!(layout.record_batches.len(), 2);
        assert!(!layout.dictionaries.is_empty());
        let split = layout.record_batches[1].offset();
        let ranges = [(0, split), (split, i64::try_from(meta.size).unwrap())];
        let active = Arc::new(ActiveFileLayouts::default());
        let mut values = Vec::new();

        for (start, end) in ranges {
            let file = PartitionedFile::new_from_meta(meta.clone()).with_range(start, end);
            let stream = open_file(
                Arc::clone(&store),
                file,
                "dictionary.arrow".to_owned(),
                None,
                Arc::clone(&schema),
                Arc::clone(&active),
                Arc::clone(&pool),
            )
            .await
            .unwrap();
            let decoded = stream.try_collect::<Vec<_>>().await.unwrap();
            for batch in decoded {
                let column = batch.column(0);
                let dictionary = column
                    .as_any()
                    .downcast_ref::<arrow::array::DictionaryArray<Int32Type>>()
                    .unwrap();
                let strings = dictionary
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                values.extend(
                    dictionary
                        .keys()
                        .iter()
                        .flatten()
                        .map(|key| strings.value(usize::try_from(key).unwrap()).to_owned()),
                );
            }
        }

        assert_eq!(values, ["alpha", "beta", "gamma", "delta"]);

        let statistics = sample_statistics(
            IpcVariant::File,
            &store,
            &PartitionedFile::new_from_meta(meta.clone()),
            &schema,
            meta.size,
            true,
            pool,
        )
        .await
        .unwrap();
        let SampleStatistics::Available(statistics) = statistics else {
            panic!("dictionary input must produce statistics");
        };
        assert_eq!(statistics.num_rows, Precision::Exact(4));
    }

    #[tokio::test]
    async fn concurrent_layout_initialization_runs_once() {
        let cell = Arc::new(LayoutCell::new());
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let make_task = |cell: Arc<LayoutCell>| {
            let starts = Arc::clone(&starts);
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                cell.get_or_try_init(|| async move {
                    starts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    started.notify_one();
                    release.notified().await;
                    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
                    Ok::<_, datafusion::common::DataFusionError>(Arc::new(FileLayout {
                        schema: Arc::new(Schema::empty()),
                        version: MetadataVersion::V5,
                        dictionaries: Vec::new(),
                        record_batches: Vec::new(),
                        _reservation: MemoryConsumer::new("test layout").register(&pool),
                    }))
                })
                .await
                .map(Arc::clone)
            })
        };
        let first = make_task(Arc::clone(&cell));
        started.notified().await;
        let second = make_task(Arc::clone(&cell));
        tokio::task::yield_now().await;
        release.notify_waiters();

        let first = first.await.unwrap().unwrap();
        let second = second.await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
