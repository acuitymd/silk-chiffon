//! Conversion between Arrow intervals and Parquet's INTERVAL type.
//!
//! An INTERVAL is 12 bytes: three little-endian unsigned 32-bit numbers for
//! months, days, and milliseconds. The `parquet` crate cannot write
//! `Interval(MonthDayNano)`. It reads an INTERVAL as `Interval(DayTime)`, which
//! has no months, unless the file's embedded Arrow schema names another interval
//! type. It can read and write the 12 bytes as `FixedSizeBinary(12)`, so our
//! reader and writer give it that type and convert the values here.

use std::{iter, sync::Arc};

use anyhow::{Result, bail, ensure};
use arrow::{
    array::{
        Array, ArrayRef, ArrowPrimitiveType, AsArray, FixedSizeBinaryArray, PrimitiveArray,
        RecordBatch, UInt64Array, make_array,
    },
    buffer::NullBuffer,
    compute::{cast, take},
    datatypes::{
        DataType, Field, FieldRef, Fields, IntervalDayTime, IntervalDayTimeType,
        IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType,
        Schema,
    },
};
use parquet::{
    arrow::{ARROW_SCHEMA_META_KEY, parquet_to_arrow_schema},
    basic::ConvertedType,
    errors::Result as ParquetResult,
    file::metadata::{FileMetaData, KeyValue, ParquetMetaData, ParquetMetaDataBuilder},
    schema::types::{SchemaDescriptor, Type, TypePtr},
};

const STORED: DataType = DataType::FixedSizeBinary(12);
const MONTH_DAY_NANO: DataType = DataType::Interval(IntervalUnit::MonthDayNano);
const NANOS_PER_MILLI: i64 = 1_000_000;

/// The Arrow schema that reading a Parquet file returns.
pub(crate) fn arrow_schema(
    parquet_schema: &SchemaDescriptor,
    metadata: Option<&Vec<KeyValue>>,
) -> ParquetResult<Schema> {
    let schema = parquet_to_arrow_schema(parquet_schema, metadata)?;
    Ok(read_schema(&schema, embeds_arrow_schema(metadata)))
}

pub(crate) fn embeds_arrow_schema(metadata: Option<&Vec<KeyValue>>) -> bool {
    metadata
        .into_iter()
        .flatten()
        .any(|entry| entry.key == ARROW_SCHEMA_META_KEY)
}

/// Corrects the interval types in a schema that the `parquet` crate inferred.
///
/// A file with an Arrow schema keeps the types in it, because the writer that
/// chose `YearMonth` or `DayTime` filled only those parts.
pub(crate) fn read_schema(inferred: &Schema, embeds_arrow_schema: bool) -> Schema {
    map_schema(inferred, &|unit| {
        if embeds_arrow_schema {
            DataType::Interval(unit)
        } else {
            MONTH_DAY_NANO
        }
    })
}

pub(crate) fn as_stored(schema: &Schema) -> Schema {
    map_schema(schema, &|_| STORED)
}

pub(crate) fn contains_interval(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(_))
        || child_types(data_type).into_iter().any(contains_interval)
}

pub(crate) fn schema_contains_interval(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| contains_interval(field.data_type()))
}

/// The types of `ArrayData::child_data`, in order.
fn child_types(data_type: &DataType) -> Vec<&DataType> {
    match data_type {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::Map(item, _) => vec![item.data_type()],
        DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
        DataType::Dictionary(_, values) => vec![values],
        _ => Vec::new(),
    }
}

fn map_schema(schema: &Schema, map: &impl Fn(IntervalUnit) -> DataType) -> Schema {
    Schema::new_with_metadata(map_fields(schema.fields(), map), schema.metadata().clone())
}

fn map_fields(fields: &Fields, map: &impl Fn(IntervalUnit) -> DataType) -> Fields {
    fields.iter().map(|field| map_field(field, map)).collect()
}

fn map_field(field: &FieldRef, map: &impl Fn(IntervalUnit) -> DataType) -> FieldRef {
    let data_type = map_type(field.data_type(), map);
    Arc::new(Field::clone(field).with_data_type(data_type))
}

fn map_type(data_type: &DataType, map: &impl Fn(IntervalUnit) -> DataType) -> DataType {
    match data_type {
        DataType::Interval(unit) => map(*unit),
        DataType::List(item) => DataType::List(map_field(item, map)),
        DataType::LargeList(item) => DataType::LargeList(map_field(item, map)),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(map_field(item, map), *size),
        DataType::ListView(item) => DataType::ListView(map_field(item, map)),
        DataType::LargeListView(item) => DataType::LargeListView(map_field(item, map)),
        DataType::Map(entries, sorted) => DataType::Map(map_field(entries, map), *sorted),
        DataType::Struct(fields) => DataType::Struct(map_fields(fields, map)),
        // the `parquet` crate returns the stored bytes without the dictionary
        DataType::Dictionary(_, values) if contains_interval(values) => map_type(values, map),
        other => other.clone(),
    }
}

/// The columns that the writer converts before it encodes them.
pub(crate) struct IntervalColumns {
    indices: Vec<usize>,
    embeds_arrow_schema: bool,
}

impl IntervalColumns {
    pub(crate) fn new(schema: &Schema, embeds_arrow_schema: bool) -> Self {
        let stored_schema = map_schema(schema, &stored_type(embeds_arrow_schema));
        Self {
            indices: (0..schema.fields().len())
                .filter(|&index| schema.field(index) != stored_schema.field(index))
                .collect(),
            embeds_arrow_schema,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    pub(crate) fn stored_schema(&self, schema: &Schema) -> Schema {
        map_schema(schema, &stored_type(self.embeds_arrow_schema))
    }

    pub(crate) fn convert(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut fields = batch.schema().fields().to_vec();
        let mut columns = batch.columns().to_vec();
        for &index in &self.indices {
            // not from the file's schema, because nested fields that are nullable there can be
            // non-nullable in the batch
            fields[index] = map_field(&fields[index], &stored_type(self.embeds_arrow_schema));
            let field = &fields[index];
            columns[index] = convert(&columns[index], field.data_type(), field.name())?;
        }
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns,
        )?)
    }
}

/// The type that the writer gives the `parquet` crate for each interval type.
///
/// With an embedded Arrow schema, the crate round-trips `YearMonth` and `DayTime`,
/// negative values included. Without one, we read them as `MonthDayNano`, and a
/// negative value would come back as a large positive one. Storing them as bytes
/// makes negative values an error instead.
fn stored_type(embeds_arrow_schema: bool) -> impl Fn(IntervalUnit) -> DataType {
    move |unit| {
        if embeds_arrow_schema && unit != IntervalUnit::MonthDayNano {
            DataType::Interval(unit)
        } else {
            STORED
        }
    }
}

/// Converts the intervals in `array`, at any depth, to or from the stored bytes.
///
/// `to` is the type of `array` with each interval replaced by the type to convert
/// it to. Errors name `column`.
pub(crate) fn convert(array: &ArrayRef, to: &DataType, column: &str) -> Result<ArrayRef> {
    if array.data_type() == to {
        return Ok(Arc::clone(array));
    }
    if let DataType::Dictionary(_, values) = array.data_type() {
        return convert(&cast(array, values)?, to, column);
    }
    match to {
        DataType::Interval(unit) => return decode(array.as_fixed_size_binary(), *unit, column),
        &STORED => return encode(array, column),
        _ => {}
    }
    let is_struct = matches!(to, DataType::Struct(_));
    let data = if is_struct {
        array.to_data()
    } else {
        // a slice of a list array, or a null list in it, can have items that are not part of the data
        let rows = UInt64Array::from_iter_values(0..u64::try_from(array.len())?);
        take(array, &rows, None)?.to_data()
    };
    let children = iter::zip(data.child_data(), child_types(to))
        .map(|(child, to)| {
            let mut child = child.clone();
            if is_struct && child.data_type() != to {
                // a null struct can also have a value here that is not part of the data
                let nulls = NullBuffer::union(data.nulls(), child.nulls());
                child = child.into_builder().nulls(nulls).build()?;
            }
            Ok(convert(&make_array(child), to, column)?.to_data())
        })
        .collect::<Result<Vec<_>>>()?;
    let data = data.into_builder().data_type(to.clone());
    Ok(make_array(data.child_data(children).build()?))
}

fn encode(intervals: &ArrayRef, column: &str) -> Result<ArrayRef> {
    let intervals = cast(intervals, &MONTH_DAY_NANO)?;
    let intervals = intervals.as_primitive::<IntervalMonthDayNanoType>();
    let mut bytes = Vec::with_capacity(intervals.len() * 12);
    for interval in intervals {
        let interval = interval.unwrap_or_default();
        let (Ok(months), Ok(days), 0..) = (
            u32::try_from(interval.months),
            u32::try_from(interval.days),
            interval.nanoseconds,
        ) else {
            bail!(
                "column '{column}' has a negative interval, which Parquet cannot store; cast the \
                 column to text to keep it"
            );
        };
        let Ok(millis) = u32::try_from(interval.nanoseconds / NANOS_PER_MILLI) else {
            bail!(
                "column '{column}' has an interval whose time is more than {} milliseconds, \
                 which Parquet cannot store; cast the column to text to keep it",
                u32::MAX
            );
        };
        for part in [months, days, millis] {
            bytes.extend_from_slice(&part.to_le_bytes());
        }
    }
    let nulls = intervals.nulls().cloned();
    Ok(Arc::new(FixedSizeBinaryArray::try_new(
        12,
        bytes.into(),
        nulls,
    )?))
}

fn decode(stored: &FixedSizeBinaryArray, unit: IntervalUnit, column: &str) -> Result<ArrayRef> {
    match unit {
        IntervalUnit::MonthDayNano => {
            decode_as::<IntervalMonthDayNanoType>(stored, |months, days, millis| {
                let (Ok(months), Ok(days)) = (i32::try_from(months), i32::try_from(days)) else {
                    bail!(
                        "column '{column}' has an interval with more than {} months or days, \
                         which Arrow cannot hold",
                        i32::MAX
                    );
                };
                let nanos = i64::from(millis) * NANOS_PER_MILLI;
                Ok(IntervalMonthDayNano::new(months, days, nanos))
            })
        }
        // the `parquet` crate writes the bits of negative numbers for these two types
        IntervalUnit::DayTime => {
            decode_as::<IntervalDayTimeType>(stored, |months, days, millis| {
                ensure!(
                    months == 0,
                    "column '{column}' has an interval with months, but the file's Arrow schema \
                     does not give it a type that has them"
                );
                Ok(IntervalDayTime::new(
                    days.cast_signed(),
                    millis.cast_signed(),
                ))
            })
        }
        IntervalUnit::YearMonth => {
            decode_as::<IntervalYearMonthType>(stored, |months, days, millis| {
                ensure!(
                    days == 0 && millis == 0,
                    "column '{column}' has an interval with days or a time, but the file's Arrow \
                     schema does not give it a type that has them"
                );
                Ok(months.cast_signed())
            })
        }
    }
}

fn decode_as<T: ArrowPrimitiveType>(
    stored: &FixedSizeBinaryArray,
    interval: impl Fn(u32, u32, u32) -> Result<T::Native>,
) -> Result<ArrayRef> {
    let values = stored.iter().map(|bytes| {
        // the bytes of a null can be anything
        let Some(bytes) = bytes else {
            return Ok(T::Native::default());
        };
        let part = |start| {
            let mut part = [0; 4];
            part.copy_from_slice(&bytes[start..start + 4]);
            u32::from_le_bytes(part)
        };
        interval(part(0), part(4), part(8))
    });
    let values = values.collect::<Result<Vec<_>>>()?;
    let nulls = stored.nulls().cloned();
    Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls)))
}

/// The same metadata with INTERVAL columns as plain 12-byte columns, so that
/// the `parquet` crate returns their bytes.
pub(crate) fn without_interval_types(metadata: &ParquetMetaData) -> ParquetResult<ParquetMetaData> {
    let file = metadata.file_metadata();
    let schema = without_interval_type(&file.schema_descr().root_schema_ptr())?;
    let file = FileMetaData::new(
        file.version(),
        file.num_rows(),
        file.created_by().map(str::to_owned),
        file.key_value_metadata().cloned(),
        Arc::new(SchemaDescriptor::new(schema)),
        file.column_orders().cloned(),
    );
    Ok(ParquetMetaDataBuilder::new(file)
        .set_row_groups(metadata.row_groups().to_vec())
        .set_page_index(metadata.page_index().cloned())
        .build())
}

fn without_interval_type(parquet_type: &TypePtr) -> ParquetResult<TypePtr> {
    let info = parquet_type.get_basic_info();
    let id = info.has_id().then(|| info.id());
    Ok(Arc::new(match parquet_type.as_ref() {
        Type::PrimitiveType {
            physical_type,
            type_length,
            ..
        } if info.converted_type() == ConvertedType::INTERVAL => {
            Type::primitive_type_builder(info.name(), *physical_type)
                .with_repetition(info.repetition())
                .with_length(*type_length)
                .with_id(id)
                .build()?
        }
        Type::PrimitiveType { .. } => return Ok(Arc::clone(parquet_type)),
        Type::GroupType { fields, .. } => {
            let fields = fields.iter().map(without_interval_type);
            let group = Type::group_type_builder(info.name())
                .with_converted_type(info.converted_type())
                .with_logical_type(info.logical_type_ref().cloned())
                .with_id(id)
                .with_fields(fields.collect::<ParquetResult<_>>()?);
            // the root has none
            if info.has_repetition() {
                group.with_repetition(info.repetition()).build()?
            } else {
                group.build()?
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, path::Path, sync::Arc};

    use anyhow::Result;
    use arrow::{
        array::{
            ArrayRef, AsArray, DictionaryArray, FixedSizeBinaryArray, Int32Array, Int64Array,
            IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, ListArray,
            RecordBatch, StructArray,
        },
        buffer::{NullBuffer, OffsetBuffer},
        compute::concat_batches,
        datatypes::{Field, Int64Type, IntervalDayTime, IntervalMonthDayNano, SchemaRef},
    };
    use clap::{Arg, Command};
    use datafusion::prelude::{DataFrame, SessionContext};
    use parquet::{
        arrow::{ArrowWriter, arrow_writer::ArrowWriterOptions},
        file::reader::{FileReader, SerializedFileReader},
        schema::{parser::parse_message_type, types::SchemaDescriptor},
    };
    use silk_chiffon_core::{
        FormatInputVariant, FormatRegistry, InspectionOutput, NullPlacement, OpenSinkMode,
        PresentationMode, SinkBindingConfig, SortColumn, SortDirection, TransformBindings,
    };
    use silk_chiffon_storage::{InputObject, LocationInput};
    use silk_chiffon_test_support::{local_storage_session, prepared_local_output_target};
    use tempfile::tempdir;

    use super::MONTH_DAY_NANO;

    fn bindings(arguments: &[&str]) -> TransformBindings {
        let registry = FormatRegistry::builder()
            .register(crate::definition())
            .build()
            .unwrap();
        let matches = registry
            .augment_transform_args(Command::new("test").arg(Arg::new("sort_by").long("sort-by")))
            .get_matches_from(["test"].iter().chain(arguments));
        registry.bind_transform(&matches).unwrap()
    }

    /// Writes one file and returns the schema that the sink says it will have.
    async fn write(path: &Path, batch: &RecordBatch, arguments: &[&str]) -> Result<SchemaRef> {
        let ordering = batch
            .schema()
            .fields()
            .iter()
            .map(|f| SortColumn::new(f.name(), SortDirection::Ascending, NullPlacement::Last))
            .collect();
        let sinks = bindings(arguments)
            .get("parquet")
            .unwrap()
            .bind_sink(&SinkBindingConfig::new(
                NonZeroUsize::MIN,
                OpenSinkMode::OneAtATime,
                ordering,
            ))
            .await?;
        let mut sink = sinks
            .open_sink(prepared_local_output_target(path), batch.schema())
            .await?;
        sink.write_batch(batch.clone()).await?;
        sink.finish().await?;
        sinks.output_schema(batch.schema())
    }

    async fn input(path: &Path) -> InputObject {
        let url = url::Url::from_file_path(path).unwrap();
        local_storage_session()
            .lookup_input(&LocationInput::parse(url.as_str()).unwrap())
            .await
            .unwrap()
    }

    async fn open(paths: &[&Path]) -> Result<DataFrame> {
        let mut objects = Vec::new();
        for path in paths {
            objects.push(input(path).await);
        }
        let session = SessionContext::new();
        let provider = bindings(&[])
            .get("parquet")
            .unwrap()
            .create_input_provider(&objects, FormatInputVariant::new(), &session)
            .await?;
        Ok(session.read_table(provider)?)
    }

    async fn collect(frame: DataFrame) -> Result<RecordBatch> {
        let schema = Arc::clone(frame.schema().inner());
        Ok(concat_batches(&schema, &frame.collect().await?)?)
    }

    async fn read(path: &Path) -> Result<RecordBatch> {
        collect(open(&[path]).await?).await
    }

    async fn inspected_types(path: &Path) -> Vec<String> {
        let definition = crate::definition();
        let matches = definition
            .augment_inspection_args(Command::new("inspect"))
            .get_matches_from(["inspect"]);
        let output = definition
            .bind_inspection(&matches)
            .unwrap()
            .inspect(&input(path).await, PresentationMode::Json)
            .await
            .unwrap();
        let InspectionOutput::Json(output) = output else {
            panic!("expected JSON");
        };
        output["schema"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| field["data_type"].as_str().unwrap().to_owned())
            .collect()
    }

    fn spans(values: &[Option<(i32, i32, i64)>]) -> ArrayRef {
        let values = values.iter().map(|value| {
            value.map(|(months, days, nanos)| IntervalMonthDayNano::new(months, days, nanos))
        });
        Arc::new(values.collect::<IntervalMonthDayNanoArray>())
    }

    fn column(name: &str, values: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable([(name, values, true)]).unwrap()
    }

    fn ids(batch: &RecordBatch) -> Vec<i64> {
        batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    }

    /// A top-level column, a list, and a struct, whose times end in `nanos`.
    fn nested(nanos: i64) -> RecordBatch {
        let item = Arc::new(Field::new("element", MONTH_DAY_NANO, true));
        let list = ListArray::new(
            item,
            OffsetBuffer::from_lengths([2, 0, 0, 1]),
            spans(&[Some((1, 2, 3_000_000 + nanos)), None, Some((4, 5, nanos))]),
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let structs = StructArray::new(
            vec![Field::new("inner", MONTH_DAY_NANO, true)].into(),
            vec![spans(&[Some((7, 8, 9_000_000 + nanos)), None, None, None])],
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let span = spans(&[
            Some((14, 3, 4_005_000_000 + nanos)),
            None,
            Some((0, 0, nanos)),
            Some((i32::MAX, i32::MAX, i64::from(u32::MAX) * 1_000_000 + nanos)),
        ]);
        RecordBatch::try_from_iter_with_nullable([
            (
                "id",
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as _,
                true,
            ),
            ("span", span, true),
            ("list", Arc::new(list) as _, true),
            ("struct", Arc::new(structs) as _, true),
        ])
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn round_trips_to_the_millisecond() {
        let directory = tempdir().unwrap();
        for arguments in [&[][..], &["--parquet-arrow-metadata"]] {
            let path = directory
                .path()
                .join(format!("{}.parquet", arguments.len()));
            let reported = write(&path, &nested(999_999), arguments).await.unwrap();

            let read = read(&path).await.unwrap();
            assert_eq!(read, nested(0), "{arguments:?}");
            assert_eq!(reported.fields(), read.schema().fields(), "{arguments:?}");
            let types: Vec<_> = read
                .schema()
                .fields()
                .iter()
                .map(|field| field.data_type().to_string())
                .collect();
            assert_eq!(inspected_types(&path).await, types, "{arguments:?}");
        }
    }

    #[tokio::test]
    async fn duckdb_file_keeps_its_months() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/fixtures/duckdb_interval.parquet"
        );
        let read = read(Path::new(path)).await.unwrap();
        let expected = [
            Some((14, 3, 4_005_000_000)),
            Some((0, 2, 0)),
            None,
            Some((12, 0, 0)),
        ];
        assert_eq!(read.column_by_name("span").unwrap(), &spans(&expected));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn values_that_parquet_cannot_store_are_errors() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("output.parquet");
        for value in [
            (-1, 0, 0),
            (0, -1, 0),
            (0, 0, -1),
            (0, 0, (1 << 32) * 1_000_000),
        ] {
            let batch = column("wait", spans(&[Some(value)]));
            let error = write(&path, &batch, &[]).await.unwrap_err().to_string();
            assert!(error.contains("'wait'"), "{value:?}: {error}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dictionary_of_intervals_is_read_without_the_dictionary() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("output.parquet");
        let keys = Int32Array::from(vec![Some(1), None, Some(0)]);
        let values = spans(&[Some((1, 0, 0)), Some((2, 0, 0))]);
        let batch = column("wait", Arc::new(DictionaryArray::new(keys, values)));
        for arguments in [&[][..], &["--parquet-arrow-metadata"]] {
            write(&path, &batch, arguments).await.unwrap();
            let expected = spans(&[Some((2, 0, 0)), None, Some((1, 0, 0))]);
            assert_eq!(read(&path).await.unwrap().column(0), &expected);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn values_that_are_not_part_of_the_data_are_not_checked() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("output.parquet");
        let field = || Arc::new(Field::new("element", MONTH_DAY_NANO, false));
        let values = || spans(&[Some((-1, 0, 0)), Some((1, 0, 0)), Some((-1, 0, 0))]);
        let nulls = || Some(NullBuffer::from(vec![true, true, false]));
        let structs = StructArray::new(vec![field()].into(), vec![values()], nulls());
        let offsets = OffsetBuffer::from_lengths([1, 1, 1]);
        let lists = ListArray::new(field(), offsets, values(), nulls());
        let batch = RecordBatch::try_from_iter([
            ("struct", Arc::new(structs) as ArrayRef),
            ("list", Arc::new(lists)),
        ])
        .unwrap()
        .slice(1, 2);
        write(&path, &batch, &[]).await.unwrap();

        assert_eq!(read(&path).await.unwrap().columns(), batch.columns());
    }

    /// Writes one value's 12 bytes as they are. An embedded Arrow schema says that they are bytes.
    fn write_stored(path: &Path, value: [u32; 3], embeds_arrow_schema: bool) {
        let bytes = value.map(u32::to_le_bytes).concat();
        let stored = FixedSizeBinaryArray::try_from_iter([bytes].into_iter()).unwrap();
        let batch = column("wait", Arc::new(stored));
        let schema = "message schema { optional fixed_len_byte_array(12) wait (INTERVAL); }";
        let schema = parse_message_type(schema).unwrap();
        let options = ArrowWriterOptions::new()
            .with_skip_arrow_metadata(!embeds_arrow_schema)
            .with_parquet_schema(SchemaDescriptor::new(Arc::new(schema)));
        let file = std::fs::File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new_with_options(file, batch.schema(), options).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[tokio::test]
    async fn values_that_the_arrow_type_cannot_hold_are_errors() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("input.parquet");
        for (value, embeds_arrow_schema) in [
            ([1 << 31, 0, 0], false),
            ([0, 1 << 31, 0], false),
            // the `parquet` crate falls back to `DayTime`
            ([14, 3, 0], true),
        ] {
            write_stored(&path, value, embeds_arrow_schema);
            let error = read(&path).await.unwrap_err().to_string();
            assert!(error.contains("'wait'"), "{value:?}: {error}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn year_month_and_day_time_keep_their_type_only_with_an_embedded_schema() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("output.parquet");
        let day_times = |values: &[(i32, i32)]| -> ArrayRef {
            let values = values
                .iter()
                .map(|(days, ms)| Some(IntervalDayTime::new(*days, *ms)));
            Arc::new(values.collect::<IntervalDayTimeArray>())
        };
        let year_months = |months: i32| -> ArrayRef {
            Arc::new(IntervalYearMonthArray::from(vec![Some(months), None]))
        };

        for values in [year_months(-14), day_times(&[(3, 4005), (-3, -4005)])] {
            let batch = column("wait", values);
            write(&path, &batch, &["--parquet-arrow-metadata"])
                .await
                .unwrap();
            assert_eq!(read(&path).await.unwrap().column(0), batch.column(0));

            // they would be read as huge positive values
            let error = write(&path, &batch, &[]).await.unwrap_err().to_string();
            assert!(error.contains("'wait'"), "{error}");
        }
        for (values, expected) in [
            (year_months(14), spans(&[Some((14, 0, 0)), None])),
            (
                day_times(&[(3, 4005)]),
                spans(&[Some((0, 3, 4_005_000_000))]),
            ),
        ] {
            write(&path, &column("wait", values), &[]).await.unwrap();
            assert_eq!(read(&path).await.unwrap().column(0), &expected);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn files_whose_interval_types_differ_are_not_one_input() {
        let directory = tempdir().unwrap();
        let path = |name: &str| directory.path().join(name);
        let months = column("wait", spans(&[Some((14, 0, 0))]));
        let days = IntervalDayTimeArray::from(vec![IntervalDayTime::new(3, 0)]);
        let days = column("wait", Arc::new(days));
        let embedded = &["--parquet-arrow-metadata"];
        write(&path("plain"), &months, &[]).await.unwrap();
        write(&path("months"), &months, embedded).await.unwrap();
        write(&path("days"), &days, embedded).await.unwrap();

        let same = open(&[&path("plain"), &path("months")]).await.unwrap();
        let expected = spans(&[Some((14, 0, 0)), Some((14, 0, 0))]);
        assert_eq!(collect(same).await.unwrap().column(0), &expected);
        let error = open(&[&path("plain"), &path("days")]).await.unwrap_err();
        assert!(format!("{error:#}").contains("does not match"), "{error:#}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn filters_and_projections_work_beside_an_interval() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("output.parquet");
        let batch = nested(0);
        write(&path, &batch, &["--parquet-row-group-size", "2"])
            .await
            .unwrap();

        for (filter, expected) in [
            ("id > 2", vec![3, 4]),
            ("span = interval '14 months 3 days 4.005 seconds'", vec![1]),
            ("span is null", vec![2]),
            (
                "\"struct\"['inner'] > interval '6 months' and id < 4",
                vec![1],
            ),
        ] {
            let frame = open(&[&path]).await.unwrap();
            let filter = frame.parse_sql_expr(filter).unwrap();
            let frame = frame.filter(filter.clone()).unwrap();
            let whole = collect(frame.clone()).await.unwrap();
            assert_eq!(ids(&whole), expected, "{filter}");
            let without_intervals = collect(frame.select_columns(&["id"]).unwrap())
                .await
                .unwrap();
            assert_eq!(ids(&without_intervals), expected, "{filter}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_order_is_claimed_for_an_interval_or_the_columns_after_it() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("output.parquet");
        let number = |values: [i64; 2]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            ("first", number([1, 1])),
            // the same value once it is truncated
            ("span", spans(&[Some((0, 0, 1)), Some((0, 0, 2))])),
            ("last", number([2, 1])),
        ])
        .unwrap();
        write(
            &path,
            &batch,
            &["--sort-by", "first,span,last", "--parquet-sorted-metadata"],
        )
        .await
        .unwrap();

        let file = std::fs::File::open(&path).unwrap();
        let file = SerializedFileReader::new(file).unwrap();
        let row_group = file.metadata().row_group(0);
        let sorted = row_group.sorting_columns().unwrap();
        assert_eq!(sorted.iter().map(|c| c.column_idx).collect::<Vec<_>>(), [0]);
        // for the same reason, Parquet says to store no minimum or maximum
        let statistics = row_group.column(1).statistics().unwrap();
        assert_eq!(statistics.min_bytes_opt(), None);
        assert_eq!(statistics.max_bytes_opt(), None);
    }
}
