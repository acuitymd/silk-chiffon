use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
        FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        IntervalMonthDayNanoArray, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    },
    buffer::{NullBuffer, OffsetBuffer},
    datatypes::{Decimal128Type, Decimal256Type, IntervalMonthDayNano, Schema, i256},
    util::display::array_value_to_string,
};
use rand::{RngExt, SeedableRng, rngs::SmallRng};
use tokio_postgres::types::{Kind, Type};

use super::*;
use crate::types::arrow_field;

const UNLIMITED: BatchLimits = BatchLimits {
    rows: usize::MAX,
    bytes: 1 << 20,
};

fn builder(columns: &[(&str, Type, i32)], limits: BatchLimits) -> BatchBuilder {
    let fields = columns
        .iter()
        .map(|(name, postgres_type, type_modifier)| {
            arrow_field(name, postgres_type, *type_modifier, true).unwrap()
        })
        .collect::<Vec<_>>();
    let types = columns
        .iter()
        .map(|(_, postgres_type, _)| postgres_type.clone())
        .collect::<Vec<_>>();
    BatchBuilder::new(Arc::new(Schema::new(fields)), &types, limits)
}

fn decode_field(
    postgres_type: &Type,
    type_modifier: i32,
    field: &[u8],
) -> Result<ArrayRef, String> {
    let mut builder = builder(
        &[("value", postgres_type.clone(), type_modifier)],
        UNLIMITED,
    );
    builder
        .append(&[Some(field)])
        .map_err(|error| error.to_string())?;
    let batch = builder.finish().map_err(|error| error.to_string())?;
    Ok(Arc::clone(batch.unwrap().column(0)))
}

/// Splits binary COPY output into rows of fields.
fn copy_rows(copy: &[u8]) -> Vec<Vec<Option<&[u8]>>> {
    fn take<const N: usize>(bytes: &mut &[u8]) -> [u8; N] {
        let (head, tail) = bytes.split_first_chunk().unwrap();
        *bytes = tail;
        *head
    }

    // the signature, the flags, and the length of an empty header extension
    let mut bytes = &copy[19..];
    let mut rows = Vec::new();
    while let Ok(count) = usize::try_from(i16::from_be_bytes(take(&mut bytes))) {
        rows.push(
            (0..count)
                .map(|_| {
                    let length = usize::try_from(i32::from_be_bytes(take(&mut bytes))).ok()?;
                    let (field, rest) = bytes.split_at(length);
                    bytes = rest;
                    Some(field)
                })
                .collect(),
        );
    }
    rows
}

fn decode_copy(copy: &[u8], columns: &[(&str, Type, i32)]) -> RecordBatch {
    let mut builder = builder(columns, UNLIMITED);
    for row in copy_rows(copy) {
        assert!(builder.append(&row).unwrap().is_none());
    }
    builder.finish().unwrap().unwrap()
}

fn mood() -> Type {
    let labels = vec!["calm".to_owned(), "busy".to_owned()];
    Type::new(
        "mood".to_owned(),
        0,
        Kind::Enum(labels),
        "public".to_owned(),
    )
}

fn code() -> Type {
    let kind = Kind::Domain(Type::VARCHAR);
    Type::new("code".to_owned(), 0, kind, "public".to_owned())
}

fn array_of(element: Type) -> Type {
    let name = format!("_{}", element.name());
    Type::new(name, 0, Kind::Array(element), "public".to_owned())
}

const UUID: [u8; 16] = [
    0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11,
];

fn uuids(values: &[Option<[u8; 16]>]) -> ArrayRef {
    Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.iter().copied(), 16).unwrap(),
    )
}

#[test]
fn scalars_decode() {
    let batch = decode_copy(
        include_bytes!("fixtures/scalars.copy"),
        &[
            ("flag", Type::BOOL, -1),
            ("small", Type::INT2, -1),
            ("medium", Type::INT4, -1),
            ("large", Type::INT8, -1),
            ("narrow", Type::FLOAT4, -1),
            ("wide", Type::FLOAT8, -1),
            ("payload", Type::BYTEA, -1),
            ("label", Type::TEXT, -1),
            ("short_label", Type::VARCHAR, 14),
            ("padded", Type::BPCHAR, 8),
            ("identifier", Type::NAME, -1),
            ("feeling", mood(), -1),
            ("code", code(), -1),
            ("document", Type::JSON, -1),
            ("indexed", Type::JSONB, -1),
            ("id", Type::UUID, -1),
            ("moment", Type::TIME, -1),
            ("duration", Type::INTERVAL, -1),
        ],
    );

    let text = |first: &str, second: &str| -> ArrayRef {
        Arc::new(StringArray::from(vec![Some(first), Some(second), None]))
    };
    let expected: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        Arc::new(Int16Array::from(vec![Some(i16::MIN), Some(0), None])),
        Arc::new(Int32Array::from(vec![Some(i32::MAX), Some(0), None])),
        Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(0), None])),
        Arc::new(Float32Array::from(vec![
            Some(1.5),
            Some(f32::NEG_INFINITY),
            None,
        ])),
        Arc::new(Float64Array::from(vec![Some(f64::NAN), Some(-0.1), None])),
        Arc::new(BinaryArray::from(vec![
            Some(b"\x00\xff".as_slice()),
            Some(b""),
            None,
        ])),
        text("naïve", ""),
        text("short", ""),
        text("ab  ", "    "),
        text("someone", ""),
        text("busy", "calm"),
        text("A-1", ""),
        text(r#"{"b": 1,  "a": 2}"#, "null"),
        text(r#"{"a": 2, "b": 1}"#, "[]"),
        uuids(&[Some(UUID), Some([0; 16]), None]),
        Arc::new(Time64MicrosecondArray::from(vec![
            Some(86_399_999_999),
            Some(0),
            None,
        ])),
        Arc::new(IntervalMonthDayNanoArray::from(vec![
            Some(IntervalMonthDayNano::new(14, 3, 14_706_000_007_000)),
            Some(IntervalMonthDayNano::new(-1, 2, -1_000)),
            None,
        ])),
    ];
    for (index, expected) in expected.iter().enumerate() {
        let name = batch.schema().field(index).name().clone();
        assert_eq!(batch.column(index), expected, "{name}");
    }
}

#[test]
fn dates_and_timestamps_before_the_epochs_are_exact() {
    let batch = decode_copy(
        include_bytes!("fixtures/instants.copy"),
        &[
            ("day", Type::DATE, -1),
            ("created", Type::TIMESTAMP, -1),
            ("updated", Type::TIMESTAMPTZ, -1),
        ],
    );

    let instants = TimestampMicrosecondArray::from(vec![
        -62_135_596_800_000_000,
        -1,
        946_684_799_999_999,
        1_709_210_096_789_012,
    ]);
    let expected: [ArrayRef; 3] = [
        Arc::new(Date32Array::from(vec![-719_162, -1, 10_956, 19_782])),
        Arc::new(instants.clone()),
        Arc::new(instants.with_timezone("UTC")),
    ];
    assert_eq!(batch.columns(), expected);
}

#[test]
fn arrays_decode_to_lists() {
    let batch = decode_copy(
        include_bytes!("fixtures/lists.copy"),
        &[
            ("counts", Type::INT4_ARRAY, -1),
            ("labels", Type::TEXT_ARRAY, -1),
            ("feelings", array_of(mood()), -1),
            ("codes", array_of(code()), -1),
            ("documents", Type::JSONB_ARRAY, -1),
            ("ids", Type::UUID_ARRAY, -1),
            ("prices", Type::NUMERIC_ARRAY, 786_438),
        ],
    );

    let prices = Decimal128Array::from(vec![Some(125), None, Some(-1)])
        .with_precision_and_scale(12, 2)
        .unwrap();
    let expected: [([usize; 4], ArrayRef); 7] = [
        (
            [3, 0, 0, 1],
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3), Some(4)])),
        ),
        (
            [3, 0, 0, 1],
            Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some(""),
                Some("b"),
            ])),
        ),
        (
            [1, 0, 0, 1],
            Arc::new(StringArray::from(vec!["busy", "calm"])),
        ),
        (
            [1, 0, 0, 1],
            Arc::new(StringArray::from(vec!["A-1", "B-2"])),
        ),
        (
            [1, 0, 0, 1],
            Arc::new(StringArray::from(vec![r#"{"a": 1}"#, "[]"])),
        ),
        ([1, 0, 0, 1], uuids(&[Some(UUID), None])),
        ([2, 0, 0, 1], Arc::new(prices)),
    ];
    for (index, (lengths, items)) in expected.into_iter().enumerate() {
        let name = batch.schema().field(index).name().clone();
        let list = batch.column(index).as_list::<i32>();
        // the second row is an empty array, and the third is a null
        let nulls = NullBuffer::from(vec![true, true, false, true]);
        assert_eq!(list.nulls(), Some(&nulls), "{name}");
        assert_eq!(
            list.offsets(),
            &OffsetBuffer::from_lengths(lengths),
            "{name}"
        );
        assert_eq!(list.values(), &items, "{name}");
    }
}

#[test]
fn numerics_decode_exactly() {
    let batch = decode_copy(
        include_bytes!("fixtures/numerics.copy"),
        &[
            ("price", Type::NUMERIC, 786_438),
            ("digits_38", Type::NUMERIC, 2_490_390),
            ("digits_50", Type::NUMERIC, 3_276_814),
            ("digits_76", Type::NUMERIC, 4_980_778),
            ("hundreds", Type::NUMERIC, 329_730),
            ("millions", Type::NUMERIC, 198_654),
            ("thousandths", Type::NUMERIC, 196_617),
            ("digits_100", Type::NUMERIC, 6_553_654),
            ("digits_1000", Type::NUMERIC, 65_536_504),
            ("undeclared", Type::NUMERIC, -1),
        ],
    );

    let nines = |count| "9".repeat(count);
    let widest = format!("{}.{}", nines(38), nines(38));
    let smallest = format!("-0.{}1", "0".repeat(37));
    let digits_50 = format!("-{}.0123456789", nines(40));
    let digits_100 = format!("-{}.5", nines(26));
    let expected = [
        ["9999999999.99", "0", "-0.05"],
        ["99999999999999999999.000000000000000001", "0", "1"],
        [&digits_50, "0", "10000"],
        [&widest, "0", "0.0001"],
        ["9999900", "0", "-100"],
        ["999000000", "0", "-1000000"],
        ["0.00999", "0", "-0.00001"],
        [&digits_100, "0", "1"],
        ["0.5", "0", "-0.25"],
        [&widest, &smallest, "1"],
    ];
    for (index, expected) in expected.iter().enumerate() {
        let name = batch.schema().field(index).name().clone();
        let values = [0, 1, 2].map(|row| {
            let text = array_value_to_string(batch.column(index), row).unwrap();
            if text.contains('.') {
                let text = text.trim_end_matches('0').trim_end_matches('.');
                return text.to_owned();
            }
            text
        });
        assert_eq!(&values, expected, "{name}");
    }
}

/// Encodes a number of `10^-scale` as a Postgres `numeric`.
fn encode_numeric(negative: bool, digits: &str, scale: usize) -> Vec<u8> {
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let whole = format!("{whole:0>width$}", width = whole.len().next_multiple_of(4));
    let fraction = format!(
        "{fraction:0<width$}",
        width = fraction.len().next_multiple_of(4)
    );
    let groups = format!("{whole}{fraction}");
    let groups = groups
        .as_bytes()
        .chunks(4)
        .map(|group| str::from_utf8(group).unwrap().parse::<i16>().unwrap())
        .collect::<Vec<_>>();
    let mut weight = i16::try_from(whole.len() / 4).unwrap() - 1;
    let leading = groups.iter().take_while(|group| **group == 0).count();
    weight -= i16::try_from(leading).unwrap();
    let mut groups = &groups[leading..];
    while let [rest @ .., 0] = groups {
        groups = rest;
    }
    if groups.is_empty() {
        weight = 0;
    }
    let sign = if negative && !groups.is_empty() {
        0x4000_i16
    } else {
        0
    };
    [
        i16::try_from(groups.len()).unwrap(),
        weight,
        sign,
        i16::try_from(scale).unwrap(),
    ]
    .iter()
    .chain(groups)
    .flat_map(|word| word.to_be_bytes())
    .collect()
}

#[test]
fn random_decimals_survive_encoding_and_decoding() {
    let mut rng = SmallRng::seed_from_u64(0x5eed);
    for _ in 0..20_000 {
        let precision = rng.random_range(1..=76_usize);
        let scale = rng.random_range(0..=precision);
        let negative = rng.random_bool(0.5);
        let length = rng.random_range(1..=precision);
        let digits = (0..length)
            .map(|_| char::from(rng.random_range(b'0'..=b'9')))
            .collect::<String>();
        let sign = if negative { "-" } else { "" };
        let expected = i256::from_string(&format!("{sign}{digits}")).unwrap();

        let type_modifier = i32::try_from((precision << 16) | scale).unwrap() + 4;
        let field = encode_numeric(negative, &digits, scale);
        let decoded = decode_field(&Type::NUMERIC, type_modifier, &field).unwrap();

        let decoded = if precision <= 38 {
            i256::from_i128(decoded.as_primitive::<Decimal128Type>().value(0))
        } else {
            decoded.as_primitive::<Decimal256Type>().value(0)
        };
        assert_eq!(
            decoded, expected,
            "{sign}{digits} in numeric({precision},{scale})"
        );
    }
}

#[test]
fn values_without_an_exact_arrow_equivalent_are_errors() {
    let nan = "NaN does not fit in decimal(76, 38)";
    let infinite = "an infinite value does not fit in decimal(76, 38)";
    let too_many_digits = "a value does not fit in decimal(76, 38)";
    let infinite_date = "an infinite date has no Arrow equivalent";
    let infinite_timestamp = "an infinite timestamp has no Arrow equivalent";
    let timestamp = "a timestamp is outside Arrow's range";
    let time = "the time 24:00:00 is outside Arrow's range";
    let interval = "an interval is outside Arrow's range";
    let dimensions = "arrays with more than one dimension are not supported";
    let columns = [
        ("not_a_number", Type::NUMERIC, nan),
        ("infinite_numeric", Type::NUMERIC, infinite),
        ("negative_infinite_numeric", Type::NUMERIC, infinite),
        ("whole_digit_39", Type::NUMERIC, too_many_digits),
        ("fractional_digit_39", Type::NUMERIC, too_many_digits),
        // fastnum alone decodes these as 0 and 1 in a release build
        ("huge", Type::NUMERIC, too_many_digits),
        ("huger", Type::NUMERIC, too_many_digits),
        ("infinite_day", Type::DATE, infinite_date),
        ("negative_infinite_day", Type::DATE, infinite_date),
        ("infinite_timestamp", Type::TIMESTAMP, infinite_timestamp),
        (
            "negative_infinite_timestamp",
            Type::TIMESTAMPTZ,
            infinite_timestamp,
        ),
        ("late_timestamp", Type::TIMESTAMP, timestamp),
        ("end_of_day", Type::TIME, time),
        ("long_interval", Type::INTERVAL, interval),
        ("infinite_interval", Type::INTERVAL, interval),
        ("matrix", Type::INT4_ARRAY, dimensions),
    ];

    let row = copy_rows(include_bytes!("fixtures/unrepresentable.copy")).remove(0);
    assert_eq!(row.len(), columns.len());
    for (field, (name, postgres_type, reason)) in row.into_iter().zip(columns) {
        let error = builder(&[(name, postgres_type, -1)], UNLIMITED)
            .append(&[field])
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("cannot decode column {name:?}: {reason}")
        );
    }
}

#[test]
fn malformed_fields_are_errors() {
    for postgres_type in [
        Type::BOOL,
        Type::INT2,
        Type::INT4,
        Type::INT8,
        Type::FLOAT4,
        Type::FLOAT8,
        Type::NUMERIC,
        Type::DATE,
        Type::TIME,
        Type::TIMESTAMP,
        Type::TIMESTAMPTZ,
        Type::INTERVAL,
        Type::UUID,
        Type::JSONB,
        Type::INT4_ARRAY,
    ] {
        for length in [0, 3, 17] {
            let error = decode_field(&postgres_type, -1, &vec![0; length]);
            assert!(error.is_err(), "{length} bytes of {postgres_type}");
        }
    }
    assert!(decode_field(&Type::TEXT, -1, b"\xff").is_err());
}

#[test]
fn a_row_with_the_wrong_number_of_fields_is_an_error() {
    let columns = [("a", Type::TEXT, -1), ("b", Type::TEXT, -1)];
    for row in [vec![None; 1], vec![None; 3]] {
        assert!(matches!(
            builder(&columns, UNLIMITED).append(&row),
            Err(DecodeError::FieldCount { expected: 2, actual }) if actual == row.len()
        ));
    }
}

#[test]
fn a_batch_closes_at_the_row_limit() {
    let limits = BatchLimits {
        rows: 2,
        ..UNLIMITED
    };
    let mut builder = builder(&[("n", Type::INT4, -1)], limits);
    let mut sizes = Vec::new();
    for n in 0..5_i32 {
        let batch = builder.append(&[Some(&n.to_be_bytes())]).unwrap();
        sizes.extend(batch.map(|batch| batch.num_rows()));
    }
    sizes.extend(builder.finish().unwrap().map(|batch| batch.num_rows()));

    assert_eq!(sizes, [2, 2, 1]);
    assert!(builder.finish().unwrap().is_none());
}

#[test]
fn a_batch_closes_before_it_passes_the_byte_limit() {
    let limits = BatchLimits {
        bytes: 1_000,
        ..UNLIMITED
    };
    let mut builder = builder(&[("label", Type::TEXT, -1)], limits);
    // the long value does not fit in any batch, and it must not be lost or split
    let values = [300, 300, 300, 300, 5_000, 300, 300].map(|length| "x".repeat(length));
    let mut batches = Vec::new();
    for value in &values {
        batches.extend(builder.append(&[Some(value.as_bytes())]).unwrap());
        assert!(builder.allocated_bytes() >= value.len());
    }
    batches.extend(builder.finish().unwrap());

    let columns = batches
        .iter()
        .map(|batch| batch.column(0).as_string::<i32>())
        .collect::<Vec<_>>();
    assert!(
        columns
            .iter()
            .all(|column| column.len() == 1 || column.value_data().len() <= 1_000)
    );
    let decoded = columns
        .iter()
        .flat_map(|column| column.iter().flatten())
        .collect::<Vec<_>>();
    assert_eq!(decoded, values);
}

#[test]
fn list_batches_after_the_first_are_as_large() {
    let limits = BatchLimits {
        bytes: 1_000,
        ..UNLIMITED
    };
    let mut builder = builder(&[("counts", Type::INT4_ARRAY, -1)], limits);
    let mut sizes = Vec::new();
    while sizes.len() < 3 {
        sizes.extend(
            builder
                .append(&[None])
                .unwrap()
                .map(|batch| batch.num_rows()),
        );
    }
    assert_eq!(sizes, [sizes[0]; 3]);
}

#[test]
fn rows_without_columns_are_counted() {
    let mut builder = builder(&[], UNLIMITED);
    for _ in 0..3 {
        builder.append(&[]).unwrap();
    }
    assert_eq!(builder.finish().unwrap().unwrap().num_rows(), 3);
}
