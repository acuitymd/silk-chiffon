//! Reads from the server that `just test-postgres` starts.

use std::{
    collections::BTreeSet, env, fmt::Debug, fs, iter, os::unix::fs::PermissionsExt, process,
    sync::Arc, time::Duration,
};

use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch},
    compute::{cast, concat_batches, sort_to_indices, take_record_batch},
    datatypes::{
        DataType, Date32Type, Field, Float32Type, Float64Type, Int32Type, IntervalMonthDayNanoType,
        IntervalUnit, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
    },
    util::display::{ArrayFormatter, FormatOptions},
};
use assert_cmd::{Command, cargo};
use predicates::prelude::*;
use silk_chiffon_test_support::TestFile;
use tempfile::TempDir;
use tokio::{
    task::{JoinHandle, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_postgres::{Client, Config, NoTls, types::ToSql};

fn port() -> u16 {
    env::var("SILK_CHIFFON_TEST_POSTGRES_PORT")
        .expect("run `just test-postgres`")
        .parse()
        .unwrap()
}

fn url(path: &str) -> String {
    format!("postgres://postgres@127.0.0.1:{}/{path}", port())
}

async fn connect(database: &str) -> Client {
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(port())
        .user("postgres")
        .password("postgres")
        .dbname(database)
        .connect(NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
}

/// Returns a command that gets nothing from the environment except the password.
fn silk_chiffon() -> Command {
    let mut command = cargo::cargo_bin_cmd!("silk-chiffon");
    command.env_clear().env("PGPASSWORD", "postgres");
    command
}

/// Runs `transform` with these arguments and returns the rows of its Arrow output.
fn transform(arguments: &[&str]) -> Vec<RecordBatch> {
    let directory = TempDir::new().unwrap();
    let output = directory.path().join("output.arrow");
    silk_chiffon()
        .timeout(Duration::from_secs(120))
        .arg("transform")
        .args(arguments)
        .arg("--to")
        .arg(&output)
        .assert()
        .success();
    TestFile::read_arrow(&output)
}

fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|batch| batch["id"].as_primitive::<Int32Type>().values())
        .copied()
        .collect()
}

/// Waits until `condition` is true on the server.
async fn wait_until(admin: &Client, condition: &str) {
    let sql = format!("SELECT {condition}");
    let poll = async {
        while !admin.query_one(&sql, &[]).await.unwrap().get::<_, bool>(0) {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(30), poll)
        .await
        .unwrap_or_else(|_| panic!("still false after 30 seconds: {condition}"));
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn the_password_can_be_in_the_home_directory() {
    let home = TempDir::new().unwrap();
    let passwords = home.path().join(".pgpass");
    fs::write(&passwords, "127.0.0.1:*:postgres:postgres:postgres\n").unwrap();
    fs::set_permissions(&passwords, fs::Permissions::from_mode(0o600)).unwrap();

    silk_chiffon()
        .env_remove("PGPASSWORD")
        .env("HOME", home.path())
        .args(["transform", "--from", &url("postgres")])
        .args(["--postgres-query", "SELECT 1 AS id"])
        .arg("--to")
        .arg(home.path().join("output.arrow"))
        .assert()
        .success();
}

/// A Postgres type, the Arrow types that it becomes, and values of it that are easy to get wrong.
struct Samples {
    name: &'static str,
    postgres_type: &'static str,
    data_type: DataType,
    /// The type of the items in an array, which is usually `data_type`.
    item_type: DataType,
    extension: Option<&'static str>,
    /// What Postgres parses to get the values.
    texts: Vec<String>,
    /// The same for a value of more than 1 MB.
    large: Option<String>,
}

fn samples<T: Into<String>>(
    name: &'static str,
    postgres_type: &'static str,
    data_type: DataType,
    texts: impl IntoIterator<Item = T>,
) -> Samples {
    Samples {
        name,
        postgres_type,
        item_type: data_type.clone(),
        data_type,
        extension: None,
        texts: texts.into_iter().map(Into::into).collect(),
        large: None,
    }
}

const SAMPLE_TYPES: &str = r#"
    CREATE TYPE mood AS ENUM ('calm', '', '🎀 "very", {odd}');
    CREATE DOMAIN code AS varchar(10);
    CREATE DOMAIN price AS numeric(12,2);
    CREATE DOMAIN counts AS int[];
"#;

/// Returns every supported type except `interval`, which each format stores differently.
fn every_type(server_version: i32) -> Vec<Samples> {
    let list = |item| DataType::List(Arc::new(Field::new_list_field(item, true)));
    let timestamp = |zone| DataType::Timestamp(TimeUnit::Microsecond, zone);

    // the widest value of each sign, the ones closest to zero, and zero
    let decimals = |whole: usize, scale: usize| {
        let widest = format!("{}.{}", "9".repeat(whole), "9".repeat(scale));
        let smallest = format!("{:0<width$}1", "0.", width = scale + 1);
        let negative = [format!("-{widest}"), format!("-{smallest}")];
        negative.into_iter().chain([widest, smallest, "0".into()])
    };
    let timestamps = |zone: &str| {
        [
            format!("4714-11-24 00:00:00{zone} BC"),
            format!("0001-12-31 23:59:59.999999{zone} BC"),
            format!("0001-01-01 00:00:00{zone}"),
            format!("1969-12-31 23:59:59.999999{zone}"),
            format!("1970-01-01 00:00:00{zone}"),
            format!("2000-01-01 00:00:00{zone}"),
            format!("2024-02-29 12:34:56.789012{zone}"),
            // the last one that Arrow can hold
            format!("294247-01-10 04:00:54.775807{zone}"),
        ]
    };
    let dates = [
        "4714-11-24 BC",
        "0001-12-31 BC",
        "0001-01-01",
        "1969-12-31",
        "1970-01-01",
        "2000-01-01",
        "2024-02-29",
        "5874897-12-31",
    ];
    // A column with only NaN and one other value is left out: DataFusion 56 reads every row of such a
    // Parquet file as the other value.
    let floats = ["NaN", "-NaN", "Infinity", "-Infinity", "0", "-0", "0.1"];
    // the largest finite one, the smallest normal one, and the smallest subnormal one
    let narrow = ["3.4028235e38", "1.1754944e-38", "1e-45"];
    let wide = [
        "1.7976931348623157e308",
        "2.2250738585072014e-308",
        "5e-324",
    ];
    let with_signs = |limits: [&str; 3]| {
        let limits = limits.map(|limit| [limit.to_owned(), format!("-{limit}")]);
        let floats = floats.map(str::to_owned).into_iter();
        floats.chain(limits.into_iter().flatten())
    };

    let bytes = (0..=u8::MAX).map(|byte| format!("{byte:02x}"));
    let bytes = bytes.collect::<String>();
    // the first and last characters of 1, 2, 3, and 4 bytes in UTF-8, without NUL
    let widths = "\u{1}\u{7f}\u{80}\u{7ff}\u{800}\u{ffff}\u{10000}\u{10ffff}";
    let long = "naïve 🎀".repeat(100_000);
    let document = format!(r#"{{"text": "{long}"}}"#);

    let mut types = vec![
        samples("bool", "bool", DataType::Boolean, ["true", "false"]),
        samples("int2", "int2", DataType::Int16, ["-32768", "32767", "0"]),
        samples(
            "int4",
            "int4",
            DataType::Int32,
            ["-2147483648", "2147483647", "0"],
        ),
        samples(
            "int8",
            "int8",
            DataType::Int64,
            ["-9223372036854775808", "9223372036854775807", "0"],
        ),
        samples("float4", "float4", DataType::Float32, with_signs(narrow)),
        samples("float8", "float8", DataType::Float64, with_signs(wide)),
        samples(
            "numeric_9_2",
            "numeric(9,2)",
            DataType::Decimal128(9, 2),
            decimals(7, 2),
        ),
        samples(
            "numeric_18_4",
            "numeric(18,4)",
            DataType::Decimal128(18, 4),
            decimals(14, 4),
        ),
        samples(
            "numeric_38_18",
            "numeric(38,18)",
            DataType::Decimal128(38, 18),
            decimals(20, 18),
        ),
        samples(
            "numeric_39_0",
            "numeric(39,0)",
            DataType::Decimal256(39, 0),
            ["9".repeat(39), format!("-{}", "9".repeat(39)), "1".into()],
        ),
        samples(
            "numeric_76_38",
            "numeric(76,38)",
            DataType::Decimal256(76, 38),
            decimals(38, 38),
        ),
        samples(
            "numeric",
            "numeric",
            DataType::Decimal256(76, 38),
            decimals(38, 38),
        ),
        samples(
            "numeric_100_50",
            "numeric(100,50)",
            DataType::Decimal256(76, 50),
            decimals(26, 50),
        ),
        samples(
            "numeric_1000_500",
            "numeric(1000,500)",
            DataType::Decimal256(76, 76),
            decimals(0, 76),
        ),
        Samples {
            large: Some(format!(r"\x{}", bytes.repeat(5_000))),
            ..samples(
                "bytea",
                "bytea",
                DataType::Binary,
                [r"\x", r"\x00", &format!(r"\x{bytes}")],
            )
        },
        Samples {
            large: Some(long.clone()),
            ..samples(
                "text",
                "text",
                DataType::Utf8,
                ["", " ", "NULL", "\t\r\n\"'\\,{}", "naïve", widths],
            )
        },
        samples(
            "varchar_10",
            "varchar(10)",
            DataType::Utf8,
            ["", "short", "🎀🎀🎀🎀🎀🎀🎀🎀🎀🎀"],
        ),
        // Postgres pads these with spaces to four characters
        samples(
            "char_4",
            "char(4)",
            DataType::Utf8,
            ["", "ab", "é", "🎀🎀🎀🎀"],
        ),
        samples("bpchar", "bpchar", DataType::Utf8, ["", "ab  "]),
        samples(
            "name",
            "name",
            DataType::Utf8,
            ["", "someone", &"x".repeat(63)],
        ),
        samples(
            "mood",
            "mood",
            DataType::Utf8,
            ["calm", "", r#"🎀 "very", {odd}"#],
        ),
        samples("code", "code", DataType::Utf8, ["", "A-1"]),
        Samples {
            // Postgres does not report the precision of a domain in an array
            item_type: DataType::Decimal256(76, 38),
            ..samples(
                "price",
                "price",
                DataType::Decimal128(12, 2),
                decimals(10, 2),
            )
        },
        // an array in Postgres can start at an index other than 1, and Arrow does not store that
        samples(
            "counts",
            "counts",
            list(DataType::Int32),
            ["{}", "{1,NULL,3}", "[5:6]={-2147483648,2147483647}"],
        ),
        // a type of the catalogs, which is an array of `int2` with its own name
        samples(
            "int2vector",
            "int2vector",
            list(DataType::Int16),
            ["", "1", "-32768 32767"],
        ),
        Samples {
            extension: Some("arrow.json"),
            large: Some(document.clone()),
            ..samples(
                "json",
                "json",
                DataType::Utf8,
                [
                    "null",
                    r#""""#,
                    r#" {"b": 1.10,  "a": "\u0000", "a": 2} "#,
                    "1e400",
                ],
            )
        },
        Samples {
            extension: Some("arrow.json"),
            large: Some(document),
            ..samples(
                "jsonb",
                "jsonb",
                DataType::Utf8,
                [
                    "null",
                    r#""""#,
                    r#" {"b": 1.10,  "a": "🎀", "a": 2} "#,
                    "1e400",
                ],
            )
        },
        Samples {
            extension: Some("arrow.uuid"),
            ..samples(
                "uuid",
                "uuid",
                DataType::FixedSizeBinary(16),
                [
                    "00000000-0000-0000-0000-000000000000",
                    "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                    "ffffffff-ffff-ffff-ffff-ffffffffffff",
                ],
            )
        },
        samples("date", "date", DataType::Date32, dates),
        samples(
            "time",
            "time",
            DataType::Time64(TimeUnit::Microsecond),
            ["00:00:00", "00:00:00.000001", "23:59:59.999999"],
        ),
        samples("timestamp", "timestamp", timestamp(None), timestamps("")),
        samples(
            "timestamptz",
            "timestamptz",
            timestamp(Some("UTC".into())),
            timestamps("+00"),
        ),
    ];
    if server_version >= 150_000 {
        // Postgres 15 added scales that are negative or above the precision
        types.extend([
            samples(
                "numeric_5_minus_2",
                "numeric(5,-2)",
                DataType::Decimal128(7, 0),
                ["-9999900", "9999900", "100", "0"],
            ),
            samples(
                "numeric_3_5",
                "numeric(3,5)",
                DataType::Decimal128(5, 5),
                ["-0.00999", "0.00999", "0.00001", "0"],
            ),
        ]);
    }
    types
}

/// Returns SQL that gives `value` the form in which `print` returns it.
///
/// It compares numbers and bytes where it can, and not how Postgres and Arrow format a value.
fn print_in_postgres(data_type: &DataType) -> String {
    match data_type {
        DataType::Float32 => "encode(float4send(value), 'hex')".to_owned(),
        DataType::Float64 => "encode(float8send(value), 'hex')".to_owned(),
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => {
            format!("round(value, {scale})::text")
        }
        DataType::Binary => "encode(value, 'hex')".to_owned(),
        // a cast to text would remove the spaces at the end of a `char`
        DataType::Utf8 => "format('%s', value)".to_owned(),
        DataType::FixedSizeBinary(_) => "replace(value::text, '-', '')".to_owned(),
        DataType::Date32 => "(value - date '1970-01-01')::text".to_owned(),
        DataType::Time64(_) => "trunc(extract(epoch FROM value) * 1000000)::text".to_owned(),
        // extract(epoch FROM value) would round the last timestamp that Arrow can hold
        DataType::Timestamp(_, zone) => {
            let sql = "trunc(
                (value::date - date '1970-01-01') * 86400000000::numeric
                + extract(epoch FROM value::time) * 1000000
            )::text";
            if zone.is_some() {
                sql.replace("value", "(value AT TIME ZONE 'UTC')")
            } else {
                sql.to_owned()
            }
        }
        DataType::Interval(_) => "format(
            '%s months %s days %s us',
            extract(year FROM value) * 12 + extract(month FROM value),
            extract(day FROM value),
            trunc(
                extract(hour FROM value) * 3600000000::numeric
                + extract(minute FROM value) * 60000000
                + extract(microseconds FROM value)
            )
        )"
        .to_owned(),
        DataType::List(_) => "'{' || array_to_string(value, ',', 'NULL') || '}'".to_owned(),
        _ => "value::text".to_owned(),
    }
}

type Printed = Vec<Option<String>>;

/// Returns the values of an Arrow array as text.
fn print(array: &ArrayRef) -> Printed {
    let options = FormatOptions::new();
    let formatter = ArrayFormatter::try_new(array, &options).unwrap();
    let print_valid = |row| match array.data_type() {
        DataType::Float32 => {
            let value = array.as_primitive::<Float32Type>().value(row);
            format!("{:08x}", value.to_bits())
        }
        DataType::Float64 => {
            let value = array.as_primitive::<Float64Type>().value(row);
            format!("{:016x}", value.to_bits())
        }
        DataType::Date32 => array.as_primitive::<Date32Type>().value(row).to_string(),
        DataType::Time64(TimeUnit::Microsecond) => array
            .as_primitive::<Time64MicrosecondType>()
            .value(row)
            .to_string(),
        DataType::Timestamp(TimeUnit::Microsecond, _) => array
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .to_string(),
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let value = array.as_primitive::<IntervalMonthDayNanoType>().value(row);
            assert_eq!(value.nanoseconds % 1_000, 0);
            let microseconds = value.nanoseconds / 1_000;
            format!(
                "{} months {} days {microseconds} us",
                value.months, value.days
            )
        }
        DataType::List(_) => {
            let items = print(&array.as_list::<i32>().value(row)).into_iter();
            let items = items.map(|item| item.unwrap_or_else(|| "NULL".to_owned()));
            format!("{{{}}}", items.collect::<Vec<_>>().join(","))
        }
        // integers and decimals as digits, bytes as hex, and text as it is
        _ => formatter.value(row).to_string(),
    };
    (0..array.len())
        .map(|row| array.is_valid(row).then(|| print_valid(row)))
        .collect()
}

const SAMPLE_ROWS: i32 = 2_000;

/// Creates a table with two columns for each type: one with the values, and one with arrays of them.
///
/// There are enough rows for the encodings of the formats. The last row has the large values.
async fn create_samples(admin: &Client, table: &str, types: &[Samples]) {
    let columns = types.iter().map(|samples| {
        let (name, postgres_type) = (samples.name, samples.postgres_type);
        format!(r#""{name}" {postgres_type}, "{name}_array" {postgres_type}[]"#)
    });
    let columns = columns.collect::<Vec<_>>().join(", ");
    let create = format!("CREATE TABLE {table} (id int NOT NULL, {columns})");
    admin.batch_execute(&create).await.unwrap();

    // the second item of each array is a null
    let texts = types.iter().map(|samples| {
        let mut texts = samples.texts.iter().map(Some).collect::<Vec<_>>();
        texts.insert(1, None);
        texts
    });
    let texts = texts.collect::<Vec<_>>();
    let parameters = texts.iter().map(|texts| texts as &(dyn ToSql + Sync));
    let parameters = parameters.collect::<Vec<_>>();
    let (arrays, values) = types
        .iter()
        .zip(&texts)
        .zip(1..)
        .map(|((samples, texts), parameter)| {
            let (name, count) = (samples.name, texts.len());
            let array = format!(
                r#"${parameter}::text[]::{}[] AS "{name}""#,
                samples.postgres_type
            );
            let value = format!(
                r#"
                "{name}"[1 + id % {count}],
                CASE id % 4
                    WHEN 0 THEN "{name}"
                    WHEN 1 THEN '{{}}'
                    WHEN 2 THEN NULL
                    ELSE "{name}"[1 + id % {count}:]
                END"#
            );
            (array, value)
        })
        .unzip::<_, _, Vec<_>, Vec<_>>();
    let insert = format!(
        "
        WITH arrays AS MATERIALIZED (SELECT {})
        INSERT INTO {table} SELECT id, {} FROM arrays, generate_series(1, {SAMPLE_ROWS}) AS id
        ",
        arrays.join(", "),
        values.join(", "),
    );
    admin.execute(&insert, &parameters).await.unwrap();

    let insert = format!("INSERT INTO {table} (id) VALUES ({SAMPLE_ROWS} + 1)");
    admin.batch_execute(&insert).await.unwrap();
    for samples in types {
        let Some(large) = &samples.large else {
            continue;
        };
        assert!(large.len() > 1 << 20);
        let (name, postgres_type) = (samples.name, samples.postgres_type);
        let update = format!(
            r#"
            UPDATE {table} SET
                "{name}" = $1::text::{postgres_type},
                "{name}_array" = ARRAY[$1, NULL, $1]::text[]::{postgres_type}[]
            WHERE id > {SAMPLE_ROWS}
            "#
        );
        admin.execute(&update, &[large]).await.unwrap();
    }
}

/// The values of one type in the rows of a table, and the arrays of them.
type PrintedRows = (Printed, Vec<Option<Printed>>);

/// Returns what Postgres prints for the rows of `table`, in the order of their IDs.
async fn samples_in_postgres(admin: &Client, table: &str, types: &[Samples]) -> Vec<PrintedRows> {
    let mut printed = Vec::new();
    for samples in types {
        let name = samples.name;
        let sql = format!(
            r#"
            SELECT
                (SELECT {} FROM (SELECT "{name}" AS value) AS sample WHERE value IS NOT NULL),
                CASE WHEN "{name}_array" IS NOT NULL THEN ARRAY(
                    SELECT CASE WHEN value IS NOT NULL THEN {} END
                    FROM unnest("{name}_array") WITH ORDINALITY AS item (value, position)
                    ORDER BY position
                ) END
            FROM {table} ORDER BY id
            "#,
            print_in_postgres(&samples.data_type),
            print_in_postgres(&samples.item_type),
        );
        let rows = admin.query(&sql, &[]).await.unwrap();
        printed.push(rows.iter().map(|row| (row.get(0), row.get(1))).unzip());
    }
    printed
}

/// Checks the types of the columns in `batches`, and that their values are the ones of `expected`.
fn assert_samples(
    label: &str,
    batches: &[RecordBatch],
    types: &[Samples],
    expected: &[PrintedRows],
) {
    let batch = concat_batches(&batches[0].schema(), batches).unwrap();
    let order = sort_to_indices(&batch["id"], None, None).unwrap();
    let batch = take_record_batch(&batch, &order).unwrap();
    assert_eq!(batch.num_columns(), 1 + 2 * types.len(), "{label}");

    let mut differences = BTreeSet::new();
    let mut difference = |name: &str, expected: &dyn Debug, actual: &dyn Debug| {
        // the values can be large, so start shortly before the difference
        let [expected, actual] = [expected, actual].map(|value| format!("{value:?}"));
        let both = expected.chars().zip(actual.chars());
        let same = both.take_while(|(left, right)| left == right).count();
        let [expected, actual] = [expected, actual].map(|text| {
            let text = text.chars().skip(same.saturating_sub(20));
            text.take(100).collect::<String>()
        });
        differences.insert(format!("{name}: expected {expected}, got {actual}"));
    };
    for (samples, (expected, expected_arrays)) in types.iter().zip(expected) {
        let name = samples.name;
        let array_name = format!("{name}_array");
        let values = normalized(&batch[name]);
        let arrays = normalized(&batch[array_name.as_str()]);

        let schema = batch.schema();
        let field = schema.field_with_name(name).unwrap();
        let DataType::List(item) = arrays.data_type() else {
            panic!("{label}: {array_name} is {}", arrays.data_type());
        };
        assert_eq!(values.data_type(), &samples.data_type, "{label}: {name}");
        assert_eq!(
            item.data_type(),
            &samples.item_type,
            "{label}: {array_name}"
        );
        let extensions = [field.extension_type_name(), item.extension_type_name()];
        assert_eq!(extensions, [samples.extension; 2], "{label}: {name}");

        assert_eq!(values.len(), expected.len(), "{label}");
        for (expected, value) in expected.iter().zip(print(&values)) {
            if *expected != value {
                difference(name, expected, &value);
            }
        }
        for (expected, items) in expected_arrays.iter().zip(arrays.as_list::<i32>().iter()) {
            let items = items.map(|items| print(&items));
            if *expected != items {
                difference(&array_name, expected, &items);
            }
        }
    }
    let differences = Vec::from_iter(differences).join("\n");
    assert!(differences.is_empty(), "{label}:\n{differences}");
}

/// Casts an array from a file to the types of the Postgres input, if only their layout or names differ.
///
/// The readers return text and bytes as views, and Parquet has another name for the items of a list.
fn normalized(array: &ArrayRef) -> ArrayRef {
    fn data_type(original: &DataType) -> DataType {
        match original {
            DataType::Utf8View => DataType::Utf8,
            DataType::BinaryView => DataType::Binary,
            DataType::List(item) => {
                let data_type = data_type(item.data_type());
                let item = Field::clone(item).with_data_type(data_type);
                DataType::List(Arc::new(item.with_name(Field::LIST_FIELD_DEFAULT_NAME)))
            }
            other => other.clone(),
        }
    }
    cast(array, &data_type(array.data_type())).unwrap()
}

/// Writes the rows of a Postgres source to a file of this format, and returns what the file contains.
fn through_file(format: &str, source: &[&str]) -> Vec<RecordBatch> {
    let directory = TempDir::new().unwrap();
    let file = directory.path().join(format!("samples.{format}"));
    silk_chiffon()
        .timeout(Duration::from_secs(120))
        .arg("transform")
        .args(source)
        .arg("--to")
        .arg(&file)
        .assert()
        .success();
    transform(&["--from", file.to_str().unwrap()])
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn every_type_keeps_its_extreme_values_in_every_format() {
    let admin = connect("postgres").await;
    let sql = format!("CREATE SCHEMA every_type; SET search_path = every_type; {SAMPLE_TYPES}");
    admin.batch_execute(&sql).await.unwrap();
    let sql = "SELECT current_setting('server_version_num')::int";
    let types = every_type(admin.query_one(sql, &[]).await.unwrap().get(0));
    create_samples(&admin, "samples", &types).await;
    let expected = samples_in_postgres(&admin, "samples", &types).await;

    let table = url("postgres/every_type/samples");
    let database = url("postgres");
    let query = "SELECT * FROM every_type.samples";
    for (kind, source) in [
        ("table", vec!["--from", &table]),
        (
            "query",
            vec!["--from", &database, "--postgres-query", query],
        ),
    ] {
        for format in ["arrow", "parquet", "vortex"] {
            let batches = through_file(format, &source);
            let label = format!("{format} from a {kind}");
            assert_samples(&label, &batches, &types, &expected);
        }
    }
}

fn intervals<const N: usize>(texts: [&str; N]) -> [Samples; 1] {
    let data_type = DataType::Interval(IntervalUnit::MonthDayNano);
    [samples("interval", "interval", data_type, texts)]
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn intervals_keep_what_each_format_can_store() {
    let admin = connect("postgres").await;
    let sql = "CREATE SCHEMA intervals; SET search_path = intervals";
    admin.batch_execute(sql).await.unwrap();

    // the time of an Arrow interval has 64 bits of nanoseconds
    let limits_of_arrow = intervals([
        "2147483647 months 2147483647 days 2562047:47:16.854775",
        "-2147483648 months -2147483648 days -2562047:47:16.854775",
        "1 month -1 day 00:00:00.000001",
        "-1 month 1 day -00:00:00.000001",
        "0",
    ]);
    // the time of a Parquet interval has 32 bits of milliseconds
    let limits_of_parquet = intervals([
        "2147483647 months 2147483647 days 1193:02:47.295999",
        "1 year 2 months 3 days 04:05:06.007008",
        "00:00:00.000999",
        "1 month",
        "0",
    ]);
    let truncated = intervals([
        "2147483647 months 2147483647 days 1193:02:47.295",
        "1 year 2 months 3 days 04:05:06.007",
        "0",
        "1 month",
        "0",
    ]);
    create_samples(&admin, "arrow", &limits_of_arrow).await;
    create_samples(&admin, "parquet", &limits_of_parquet).await;
    create_samples(&admin, "truncated", &truncated).await;
    for (format, types, expected) in [
        ("arrow", limits_of_arrow, "arrow"),
        ("parquet", limits_of_parquet, "truncated"),
    ] {
        let expected = samples_in_postgres(&admin, expected, &types).await;
        let table = url(&format!("postgres/intervals/{format}"));
        let batches = through_file(format, &["--from", &table]);
        assert_samples(format, &batches, &types, &expected);
    }

    let negative = "column 'value' has a negative interval";
    let too_long = "column 'value' has an interval whose time is more than 4294967295 milliseconds";
    let no_intervals = "Vortex cannot store column 'value'";
    for (format, value, expected) in [
        ("parquet", "interval '-1 month'", negative),
        ("parquet", "interval '1 month -1 day'", negative),
        ("parquet", "interval '-00:00:00.000001'", negative),
        ("parquet", "ARRAY[interval '-1 day']", negative),
        ("parquet", "interval '1193:02:47.296'", too_long),
        ("vortex", "interval '1 day'", no_intervals),
        ("vortex", "ARRAY[interval '1 day']", no_intervals),
    ] {
        let directory = TempDir::new().unwrap();
        let output = directory.path().join(format!("output.{format}"));
        silk_chiffon()
            .timeout(Duration::from_secs(120))
            .args(["transform", "--from", &url("postgres")])
            .args(["--postgres-query", &format!("SELECT {value} AS value")])
            .arg("--to")
            .arg(&output)
            .assert()
            .failure()
            .stderr(predicate::str::contains(expected));
        assert!(!output.exists(), "{format}: {value}");
    }
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn an_unsupported_column_is_an_error_only_if_the_command_uses_it() {
    let admin = connect("postgres").await;
    let sql = "
        CREATE SCHEMA unsupported;
        CREATE TABLE unsupported.hosts AS SELECT 1 AS id, inet '10.0.0.1' AS address;
        CREATE TABLE unsupported.names AS SELECT 2 AS id, 'b' AS name;
    ";
    admin.batch_execute(sql).await.unwrap();
    let directory = TempDir::new().unwrap();
    let file = directory.path().join("addresses.parquet");
    silk_chiffon()
        .timeout(Duration::from_secs(120))
        .args(["transform", "--from", &url("postgres")])
        .args(["--postgres-query", "SELECT 2 AS id, '10.0.0.2' AS address"])
        .arg("--to")
        .arg(&file)
        .assert()
        .success();

    let hosts = url("postgres/unsupported/hosts");
    let names = url("postgres/unsupported/names");
    let file = file.to_str().unwrap();
    let query = ["--postgres-query", "TABLE unsupported.hosts"];
    let no_rows = "SELECT * FROM data LIMIT 0";
    for (source, expected_ids, errors) in [
        (
            vec!["--from", &hosts],
            vec![1],
            vec![
                vec![],
                vec!["--exclude-columns", "address"],
                vec!["--sort-by", "address"],
                vec!["--query", no_rows],
                vec!["--query", "DESCRIBE data"],
            ],
        ),
        (
            [&["--from", &url("postgres")], &query[..]].concat(),
            vec![1],
            vec![vec![], vec!["--exclude-columns", "address"]],
        ),
        // the column is text in the file
        (
            vec!["--from", &hosts, "--from", file],
            vec![1, 2],
            vec![
                vec![],
                vec!["--query", no_rows],
                vec!["--query", "SELECT address FROM data WHERE id = 2"],
            ],
        ),
        (
            vec!["--from", file, "--from", &hosts],
            vec![1, 2],
            vec![vec![], vec!["--query", no_rows]],
        ),
        // `names` does not have the column
        (
            vec!["--from", &names, "--from", &hosts],
            vec![1, 2],
            vec![vec![], vec!["--query", no_rows]],
        ),
    ] {
        let without = ["--query", "SELECT id FROM data ORDER BY id"];
        let batches = transform(&[&source[..], &without].concat());
        assert_eq!(ids(&batches), expected_ids, "{source:?}");
        assert_eq!(batches[0].num_columns(), 1, "{source:?}");

        for arguments in errors {
            let directory = TempDir::new().unwrap();
            silk_chiffon()
                .timeout(Duration::from_secs(120))
                .arg("transform")
                .args(&source)
                .args(&arguments)
                .arg("--to")
                .arg(directory.path().join("output.arrow"))
                .assert()
                .failure()
                .stderr(predicate::str::contains(
                    "column \"address\" has the unsupported type inet; \
                     cast it in --postgres-query, for example \"address\"::text",
                ));
            let files = fs::read_dir(directory.path()).unwrap().count();
            assert_eq!(files, 0, "{source:?} {arguments:?}");
        }
    }
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn a_server_error_after_many_rows_fails_the_command() {
    let directory = TempDir::new().unwrap();
    let output = directory.path().join("output.parquet");
    let query = "SELECT 1 / (100000 - id) AS id FROM generate_series(1, 100000) AS id";
    let failure = silk_chiffon()
        .args(["transform", "--from", &url("postgres")])
        .args(["--postgres-query", query])
        .arg("--to")
        .arg(&output)
        .assert()
        .failure()
        .stderr(predicate::str::contains("division by zero"));
    let stderr = String::from_utf8_lossy(&failure.get_output().stderr);
    assert_eq!(
        stderr.matches("cannot read from Postgres").count(),
        1,
        "{stderr}"
    );
    assert!(!output.exists());
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn preserving_the_input_order_keeps_the_order_of_a_query() {
    let query = "SELECT id FROM generate_series(1, 50000) AS id ORDER BY id % 7, id DESC";
    let batches = transform(&[
        "--from",
        &url("postgres"),
        "--postgres-query",
        query,
        "--preserve-input-order",
    ]);

    let mut expected = (1..=50_000).collect::<Vec<_>>();
    expected.sort_by_key(|id| (id % 7, -id));
    assert_eq!(ids(&batches), expected);
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn preserving_the_input_order_keeps_the_page_order_of_a_table() {
    let admin = connect("postgres").await;
    // more than 2,000 pages, which are three tasks
    let sql = "
        CREATE SCHEMA page_order;
        CREATE TABLE page_order.orders AS
            SELECT id FROM generate_series(1, 500000) AS id ORDER BY id % 7, id DESC;
    ";
    admin.batch_execute(sql).await.unwrap();

    // these settings make Postgres use several processes for one statement, which mixes up its rows
    let parallel = "?options=-c%20parallel_setup_cost%3D0%20-c%20parallel_tuple_cost%3D0";
    let table = url(&format!("postgres/page_order/orders{parallel}"));
    let batches = transform(&["--from", &table, "--preserve-input-order"]);

    let mut expected = (1..=500_000).collect::<Vec<_>>();
    expected.sort_by_key(|id| (id % 7, -id));
    assert!(ids(&batches) == expected, "the rows are in another order");
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn a_role_that_allows_too_few_connections_can_read_a_large_table() {
    let admin = connect("postgres").await;
    let sql = "
        CREATE SCHEMA role_limit;
        CREATE TABLE role_limit.orders AS SELECT id FROM generate_series(1, 500000) AS id;
        CREATE ROLE one_connection LOGIN PASSWORD 'postgres' CONNECTION LIMIT 1;
        CREATE ROLE two_connections LOGIN PASSWORD 'postgres' CONNECTION LIMIT 2;
        GRANT USAGE ON SCHEMA role_limit TO PUBLIC;
        GRANT SELECT ON role_limit.orders TO PUBLIC;
    ";
    admin.batch_execute(sql).await.unwrap();
    let table = |role| {
        let path = "postgres/role_limit/orders";
        format!("postgres://{role}@127.0.0.1:{}/{path}", port())
    };

    for role in ["one_connection", "two_connections"] {
        let batches = transform(&["--from", &table(role), "--target-partitions", "4"]);
        assert_orders(&batches, 500_000, 1);
    }

    // both sides of a join need a connection
    let directory = TempDir::new().unwrap();
    silk_chiffon()
        .args(["transform", "--from", &table("one_connection")])
        .args(["--query", SELF_JOIN])
        .arg("--to")
        .arg(directory.path().join("output.arrow"))
        .assert()
        .failure()
        .stderr(predicate::str::contains("too many connections for role"));
}

const SELF_JOIN: &str = "SELECT a.id FROM data AS a JOIN data AS b ON a.id = b.id";

/// Checks that these are the IDs from 1 to `last`, each `times` times and in any order.
fn assert_orders(batches: &[RecordBatch], last: i32, times: usize) {
    let mut ids = ids(batches);
    ids.sort_unstable();
    let expected = (1..=last).flat_map(|id| iter::repeat_n(id, times));
    assert!(ids.into_iter().eq(expected), "the rows are not complete");
}

/// A command that reads a table of three tasks, each of which waits at its start for an advisory lock.
struct GatedRead {
    admin: Client,
    schema: &'static str,
    command: JoinHandle<Vec<RecordBatch>>,
    /// The most connections that the command had at once.
    most_connections: JoinHandle<usize>,
}

impl GatedRead {
    /// Creates the table, locks the gate with `admin`, and starts to read the table `from` times.
    async fn start(schema: &'static str, from: usize, arguments: &[&str]) -> Self {
        let admin = connect("postgres").await;
        // one row on each of 2,500 pages
        let gate = format!("hashtext('{schema}')");
        let sql = format!(
            "
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.orders WITH (fillfactor = 10, autovacuum_enabled = off) AS
                SELECT id, repeat('x', 500) AS note FROM generate_series(1, 2500) AS id;
            CREATE POLICY gate ON {schema}.orders USING (
                CASE
                    WHEN id % 1000 <> 1 THEN true
                    WHEN pg_advisory_lock_shared({gate}) IS NOT NULL
                        THEN pg_advisory_unlock_shared({gate})
                END
            );
            ALTER TABLE {schema}.orders ENABLE ROW LEVEL SECURITY;
            CREATE ROLE {schema} LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA {schema} TO {schema};
            GRANT SELECT ON {schema}.orders TO {schema};
            SELECT pg_advisory_lock({gate});
            "
        );
        admin.batch_execute(&sql).await.unwrap();

        let table = format!(
            "postgres://{schema}@127.0.0.1:{}/postgres/{schema}/orders",
            port()
        );
        let mut command = vec!["--postgres-enable-row-security".to_owned()];
        command.extend(["--target-partitions".to_owned(), "4".to_owned()]);
        for _ in 0..from {
            command.extend(["--from".to_owned(), table.clone()]);
        }
        command.extend(arguments.iter().copied().map(str::to_owned));
        let command = spawn_blocking(move || {
            transform(&command.iter().map(String::as_str).collect::<Vec<_>>())
        });

        let running = command.abort_handle();
        let watcher = connect("postgres").await;
        let most_connections = tokio::spawn(async move {
            let sql = "SELECT pid FROM pg_stat_activity WHERE usename = $1";
            let mut most = 0;
            let mut previous = Vec::new();
            while !running.is_finished() {
                let rows = watcher.query(sql, &[&schema]).await.unwrap();
                let pids = rows.iter().map(|row| row.get(0)).collect::<Vec<i32>>();
                // the server can need a moment to notice that a connection closed
                let open = pids.iter().filter(|pid| previous.contains(*pid)).count();
                most = most.max(open);
                previous = pids;
                sleep(Duration::from_millis(20)).await;
            }
            most
        });
        Self {
            admin,
            schema,
            command,
            most_connections,
        }
    }

    /// Waits until `tasks` tasks are at the gate, and returns how many connections the command has.
    async fn connections_at_the_gate(&self, tasks: usize) -> i64 {
        let Self { admin, schema, .. } = self;
        let at_the_gate = format!(
            "(
                SELECT count(*) FROM pg_stat_activity
                WHERE usename = '{schema}' AND wait_event = 'advisory'
            ) >= {tasks}"
        );
        wait_until(admin, &at_the_gate).await;
        let sql = "SELECT count(*) FROM pg_stat_activity WHERE usename = $1";
        admin.query_one(sql, &[schema]).await.unwrap().get(0)
    }

    /// Lets the tasks at the gate continue, but not those that arrive later.
    async fn open_gate_once(&mut self) {
        let next = connect("postgres").await;
        let pid = next.query_one("SELECT pg_backend_pid()", &[]).await;
        let pid = pid.unwrap().get::<_, i32>(0);
        let lock = format!("SELECT pg_advisory_lock(hashtext('{}'))", self.schema);
        let locked = tokio::spawn(async move {
            next.batch_execute(&lock).await.unwrap();
            next
        });
        // the tasks that arrive after this lock was requested wait for it
        let is_next = format!("EXISTS (SELECT FROM pg_locks WHERE pid = {pid} AND NOT granted)");
        wait_until(&self.admin, &is_next).await;
        self.open_gate().await;
        let locked = timeout(Duration::from_secs(30), locked).await;
        self.admin = locked.expect("the tasks did not continue").unwrap();
    }

    async fn open_gate(&self) {
        let sql = format!("SELECT pg_advisory_unlock(hashtext('{}'))", self.schema);
        self.admin.batch_execute(&sql).await.unwrap();
    }

    /// Opens the gate, and returns the rows and the most connections that the command had at once.
    async fn finish(self) -> (Vec<RecordBatch>, usize) {
        self.open_gate().await;
        let batches = self.command.await.unwrap();
        (batches, self.most_connections.await.unwrap())
    }
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn two_large_tables_share_the_connection_limit() {
    let read = GatedRead::start("two_tables", 2, &[]).await;
    assert_eq!(read.connections_at_the_gate(4).await, 4);
    let (batches, most_connections) = read.finish().await;
    assert_orders(&batches, 2500, 2);
    assert!(most_connections <= 4, "{most_connections}");
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn every_table_gets_a_connection_even_above_the_limit() {
    let limit = ["--postgres-max-connections", "2"];
    let read = GatedRead::start("many_tables", 5, &limit).await;
    assert_eq!(read.connections_at_the_gate(5).await, 5);
    let (batches, most_connections) = read.finish().await;
    assert_orders(&batches, 2500, 5);
    assert!(most_connections <= 5, "{most_connections}");
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn the_second_side_of_a_self_join_uses_the_connections_of_the_first() {
    let mut read = GatedRead::start("self_join", 1, &["--query", SELF_JOIN]).await;
    // three connections read the first side, and the second already has one
    assert_eq!(read.connections_at_the_gate(3).await, 4);
    read.open_gate_once().await;
    // three connections read the second side, and the first can still have one
    assert!(read.connections_at_the_gate(3).await <= 4);
    let (batches, most_connections) = read.finish().await;
    assert_orders(&batches, 2500, 1);
    assert!(most_connections <= 4, "{most_connections}");
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn a_self_join_with_a_limit_of_one_uses_two_connections() {
    let arguments = ["--query", SELF_JOIN, "--postgres-max-connections", "1"];
    let read = GatedRead::start("narrow_join", 1, &arguments).await;
    assert_eq!(read.connections_at_the_gate(1).await, 2);
    let (batches, most_connections) = read.finish().await;
    assert_orders(&batches, 2500, 1);
    assert!(most_connections <= 2, "{most_connections}");
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn one_query_reads_every_database() {
    let admin = connect("postgres").await;
    for (database, id) in [("first_shop", 1), ("second_shop", 2)] {
        let create = format!("CREATE DATABASE {database}");
        admin.batch_execute(&create).await.unwrap();
        let fill = format!("CREATE TABLE orders AS SELECT {id} AS id");
        connect(database).await.batch_execute(&fill).await.unwrap();
    }

    let batches = transform(&[
        "--from",
        &url("first_shop"),
        "--from",
        &url("second_shop"),
        "--postgres-query",
        "SELECT id FROM orders",
        "--sort-by",
        "id",
    ]);
    assert_eq!(ids(&batches), [1, 2]);
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn a_query_stops_when_the_command_is_killed() {
    let admin = connect("postgres").await;
    let is_sleeping = "EXISTS (
        SELECT FROM pg_stat_activity
        WHERE application_name = 'killed' AND state = 'active' AND wait_event = 'PgSleep'
    )";

    let directory = TempDir::new().unwrap();
    let mut command = process::Command::new(cargo::cargo_bin!("silk-chiffon"))
        .env_clear()
        .env("PGPASSWORD", "postgres")
        .args(["transform", "--from"])
        .arg(url("postgres?options=-c%20application_name%3Dkilled"))
        .args(["--postgres-query", "SELECT 1 AS id FROM pg_sleep(300)"])
        .arg("--to")
        .arg(directory.path().join("output.arrow"))
        .spawn()
        .unwrap();
    wait_until(&admin, is_sleeping).await;
    command.kill().unwrap();
    command.wait().unwrap();
    wait_until(&admin, &format!("NOT {is_sleeping}")).await;
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn the_command_does_not_print_the_password_or_the_query() {
    let admin = connect("postgres").await;
    let sql = "CREATE ROLE private_reader LOGIN PASSWORD 'hunter2'";
    admin.batch_execute(sql).await.unwrap();

    let directory = TempDir::new().unwrap();
    let url = format!("postgres://private_reader@127.0.0.1:{}/postgres", port());
    for (query, expected) in [
        ("SELECT 1 AS id", "PostgresReadExec"),
        ("SELECT point(1, 2) AS place", "unsupported type point"),
        ("SELECT 1 AS id, 2 AS id", "more than one column"),
        ("SELECT numeric 'NaN' AS price", "NaN does not fit"),
        ("SELECT 1 AS id FROM missing", "does not exist"),
        (
            "SELECT 1 / (id - 2) AS id FROM generate_series(1, 3) AS id",
            "division by zero",
        ),
    ] {
        let output = silk_chiffon()
            .env("PGPASSWORD", "hunter2")
            .args([
                "transform",
                "--from",
                &url,
                "--explain-analyze",
                "--overwrite",
            ])
            .args(["--postgres-query", &format!("{query} -- hunter2")])
            .arg("--to")
            .arg(directory.path().join("output.arrow"))
            .output()
            .unwrap();
        let printed = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(printed.contains(expected), "{query}: {printed}");
        assert!(!printed.contains("hunter2"), "{query}: {printed}");
    }
}
