use std::sync::Arc;

use arrow::{
    array::{
        ArrayRef, BooleanBuilder, FixedSizeBinaryBuilder, GenericByteBuilder, ListArray,
        NullBufferBuilder, PrimitiveBuilder,
    },
    buffer::OffsetBuffer,
    datatypes::{
        ArrowPrimitiveType, BinaryType, ByteArrayType, DataType, Date32Type, Decimal128Type,
        Decimal256Type, Field, FieldRef, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
        IntervalMonthDayNano, IntervalMonthDayNanoType, Time64MicrosecondType,
        TimestampMicrosecondType, Utf8Type,
    },
    error::ArrowError,
};
use postgres_protocol::types::{
    array_from_sql, bool_from_sql, bytea_from_sql, date_from_sql, float4_from_sql, float8_from_sql,
    int2_from_sql, int4_from_sql, int8_from_sql, text_from_sql, time_from_sql, timestamp_from_sql,
};
use tokio_postgres::{
    fallible_iterator::FallibleIterator,
    types::{Kind, Type},
};

use super::{FieldError, numeric::numeric_from_sql};

// Postgres counts dates and timestamps from 2000-01-01
const EPOCH_DAYS: i32 = 10_957;
const DAY_MICROSECONDS: i64 = 86_400_000_000;

/// Decodes the fields of one column into an Arrow array.
pub(super) trait ColumnDecoder: Send {
    /// Appends a field, or a null.
    fn append(&mut self, field: Option<&[u8]>) -> Result<(), FieldError>;

    /// Returns the size of the decoder's buffers, including the part that is not used yet.
    fn allocated_bytes(&self) -> usize;

    /// Returns the fields appended since the last call as an array.
    fn finish(&mut self) -> Result<ArrayRef, ArrowError>;
}

/// Creates the decoder for a column of `postgres_type`, which `arrow_field` mapped to `field`.
pub(super) fn column_decoder(postgres_type: &Type, field: &Field) -> Box<dyn ColumnDecoder> {
    let data_type = field.data_type();
    match (postgres_type.kind(), data_type) {
        (Kind::Domain(base), _) => return column_decoder(base, field),
        (Kind::Array(element), DataType::List(item)) => {
            return Box::new(Lists {
                item: Arc::clone(item),
                lengths: Vec::new(),
                nulls: NullBufferBuilder::new(0),
                items: column_decoder(element, item),
            });
        }
        _ => {}
    }
    match *data_type {
        DataType::Boolean => Box::new(Booleans(BooleanBuilder::with_capacity(0))),
        DataType::Int16 => primitives::<Int16Type>(data_type, int2_from_sql),
        DataType::Int32 => primitives::<Int32Type>(data_type, int4_from_sql),
        DataType::Int64 => primitives::<Int64Type>(data_type, int8_from_sql),
        DataType::Float32 => primitives::<Float32Type>(data_type, float4_from_sql),
        DataType::Float64 => primitives::<Float64Type>(data_type, float8_from_sql),
        DataType::Decimal128(precision, scale) => {
            primitives::<Decimal128Type>(data_type, move |field| {
                numeric_from_sql::<Decimal128Type>(field, precision, scale)
            })
        }
        DataType::Decimal256(precision, scale) => {
            primitives::<Decimal256Type>(data_type, move |field| {
                numeric_from_sql::<Decimal256Type>(field, precision, scale)
            })
        }
        DataType::Date32 => primitives::<Date32Type>(data_type, date),
        DataType::Time64(_) => primitives::<Time64MicrosecondType>(data_type, time),
        DataType::Timestamp(..) => primitives::<TimestampMicrosecondType>(data_type, timestamp),
        DataType::Interval(_) => primitives::<IntervalMonthDayNanoType>(data_type, interval),
        DataType::Binary => bytes::<BinaryType>(|field| Ok(bytea_from_sql(field))),
        DataType::Utf8 if *postgres_type == Type::JSONB => bytes::<Utf8Type>(jsonb),
        DataType::Utf8 => bytes::<Utf8Type>(text_from_sql),
        DataType::FixedSizeBinary(width) => {
            Box::new(Uuids(FixedSizeBinaryBuilder::with_capacity(0, width)))
        }
        _ => unreachable!("arrow_field does not map {postgres_type} to {data_type}"),
    }
}

fn date(field: &[u8]) -> Result<i32, FieldError> {
    match date_from_sql(field)? {
        i32::MIN | i32::MAX => Err("an infinite date has no Arrow equivalent".into()),
        days => days
            .checked_add(EPOCH_DAYS)
            .ok_or_else(|| "a date is outside Arrow's range".into()),
    }
}

fn time(field: &[u8]) -> Result<i64, FieldError> {
    match time_from_sql(field)? {
        // valid in Postgres, but Arrow's times end just before midnight
        DAY_MICROSECONDS => Err("the time 24:00:00 is outside Arrow's range".into()),
        microseconds => Ok(microseconds),
    }
}

fn timestamp(field: &[u8]) -> Result<i64, FieldError> {
    match timestamp_from_sql(field)? {
        i64::MIN | i64::MAX => Err("an infinite timestamp has no Arrow equivalent".into()),
        microseconds => microseconds
            .checked_add(i64::from(EPOCH_DAYS) * DAY_MICROSECONDS)
            .ok_or_else(|| "a timestamp is outside Arrow's range".into()),
    }
}

fn interval(field: &[u8]) -> Result<IntervalMonthDayNano, FieldError> {
    let field: &[u8; 16] = field.try_into()?;
    let microseconds = int8_from_sql(&field[..8])?;
    let days = int4_from_sql(&field[8..12])?;
    let months = int4_from_sql(&field[12..])?;
    match (months, days, microseconds) {
        (i32::MIN, i32::MIN, i64::MIN) | (i32::MAX, i32::MAX, i64::MAX) => {
            Err("an infinite interval has no Arrow equivalent".into())
        }
        _ => {
            let nanoseconds = microseconds
                .checked_mul(1_000)
                .ok_or("an interval is outside Arrow's range")?;
            Ok(IntervalMonthDayNano::new(months, days, nanoseconds))
        }
    }
}

fn jsonb(field: &[u8]) -> Result<&str, FieldError> {
    match field {
        [1, text @ ..] => text_from_sql(text),
        _ => Err("unknown jsonb version".into()),
    }
}

struct Booleans(BooleanBuilder);

impl ColumnDecoder for Booleans {
    fn append(&mut self, field: Option<&[u8]>) -> Result<(), FieldError> {
        self.0.append_option(field.map(bool_from_sql).transpose()?);
        Ok(())
    }

    fn allocated_bytes(&self) -> usize {
        self.0.capacity() / 8 + self.0.validity_slice().map_or(0, <[u8]>::len)
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        Ok(Arc::new(self.0.finish()))
    }
}

struct Uuids(FixedSizeBinaryBuilder);

impl ColumnDecoder for Uuids {
    fn append(&mut self, field: Option<&[u8]>) -> Result<(), FieldError> {
        match field {
            Some(field) => self.0.append_value(field)?,
            None => self.0.append_null(),
        }
        Ok(())
    }

    fn allocated_bytes(&self) -> usize {
        self.0.capacity()
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        Ok(Arc::new(self.0.finish()))
    }
}

struct Primitives<T: ArrowPrimitiveType, F> {
    builder: PrimitiveBuilder<T>,
    decode: F,
}

fn primitives<T: ArrowPrimitiveType>(
    data_type: &DataType,
    decode: impl Fn(&[u8]) -> Result<T::Native, FieldError> + Send + 'static,
) -> Box<dyn ColumnDecoder> {
    let builder = PrimitiveBuilder::<T>::with_capacity(0).with_data_type(data_type.clone());
    Box::new(Primitives { builder, decode })
}

impl<T, F> ColumnDecoder for Primitives<T, F>
where
    T: ArrowPrimitiveType,
    F: Fn(&[u8]) -> Result<T::Native, FieldError> + Send,
{
    fn append(&mut self, field: Option<&[u8]>) -> Result<(), FieldError> {
        self.builder
            .append_option(field.map(&self.decode).transpose()?);
        Ok(())
    }

    fn allocated_bytes(&self) -> usize {
        self.builder.capacity() * size_of::<T::Native>() + self.builder.validity_capacity()
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        Ok(Arc::new(self.builder.finish()))
    }
}

struct Bytes<T: ByteArrayType, F> {
    builder: GenericByteBuilder<T>,
    decode: F,
}

fn bytes<T: ByteArrayType<Offset = i32>>(
    decode: impl Fn(&[u8]) -> Result<&T::Native, FieldError> + Send + 'static,
) -> Box<dyn ColumnDecoder> {
    let builder = GenericByteBuilder::<T>::with_capacity(0, 0);
    Box::new(Bytes { builder, decode })
}

impl<T, F> ColumnDecoder for Bytes<T, F>
where
    T: ByteArrayType<Offset = i32>,
    F: Fn(&[u8]) -> Result<&T::Native, FieldError> + Send,
{
    fn append(&mut self, field: Option<&[u8]>) -> Result<(), FieldError> {
        self.builder
            .append_option(field.map(&self.decode).transpose()?);
        Ok(())
    }

    fn allocated_bytes(&self) -> usize {
        self.builder.values_capacity()
            + self.builder.offsets_capacity() * size_of::<i32>()
            + self.builder.validity_capacity()
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        Ok(Arc::new(self.builder.finish()))
    }
}

struct Lists {
    item: FieldRef,
    lengths: Vec<usize>,
    nulls: NullBufferBuilder,
    items: Box<dyn ColumnDecoder>,
}

impl ColumnDecoder for Lists {
    fn append(&mut self, field: Option<&[u8]>) -> Result<(), FieldError> {
        let mut length = 0;
        if let Some(field) = field {
            let array = array_from_sql(field)?;
            if array.dimensions().count()? > 1 {
                return Err("arrays with more than one dimension are not supported".into());
            }
            let mut items = array.values();
            while let Some(item) = items.next()? {
                self.items.append(item)?;
                length += 1;
            }
        }
        self.lengths.push(length);
        self.nulls.append(field.is_some());
        Ok(())
    }

    fn allocated_bytes(&self) -> usize {
        self.lengths.capacity() * size_of::<usize>()
            + self.nulls.allocated_size()
            + self.items.allocated_bytes()
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        // not drain, which keeps the capacity that counts toward the next batch's byte limit
        let lengths = std::mem::take(&mut self.lengths);
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(&self.item),
            OffsetBuffer::from_lengths(lengths),
            self.items.finish()?,
            self.nulls.finish(),
        )?))
    }
}
