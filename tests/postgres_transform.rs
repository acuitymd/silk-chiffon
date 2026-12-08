//! Reads from the server that `just test-postgres` starts.

use std::{env, fs, iter, os::unix::fs::PermissionsExt, process, time::Duration};

use arrow::{
    array::{AsArray, RecordBatch},
    compute::cast,
    datatypes::Int32Type,
    util::display::array_value_to_string,
};
use assert_cmd::{Command, cargo};
use predicates::prelude::*;
use silk_chiffon_test_support::TestFile;
use tempfile::TempDir;
use tokio::{
    task::{JoinHandle, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_postgres::{Client, Config, NoTls};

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

const EVERY_TYPE: &str = r#"
    CREATE SCHEMA every_type;
    SET search_path = every_type;
    CREATE TYPE mood AS ENUM ('calm', 'busy');
    CREATE DOMAIN code AS varchar(10);
    CREATE TABLE samples (
        flag bool, small smallint, medium int, large bigint, narrow real, wide double precision,
        payload bytea, label text, short varchar(10), padded char(4), identifier name,
        feeling mood, code code, document json, indexed jsonb, id uuid,
        day date, moment time, created timestamp, updated timestamptz,
        price numeric(12,2), digits_50 numeric(50,10), undeclared numeric,
        counts int[], labels text[], feelings mood[], documents jsonb[], ids uuid[],
        prices numeric(12,2)[], days date[], duration interval, durations interval[]
    );
    INSERT INTO samples VALUES (
        true, -32768, 2147483647, -9223372036854775808, 1.5, -0.1,
        '\x00ff', 'naïve', 'short', 'ab', 'someone',
        'busy', 'A-1', '{"b": 1,  "a": 2}', '{"b": 1}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
        '1969-12-31', '23:59:59.999999', '2024-02-29 12:34:56.789012', '2024-02-29 12:34:56+02',
        -1234567890.12, 1234567890123456789012345678901234567890.0123456789, 0.5,
        '{1,NULL,3}', '{a,NULL,""}', '{calm}', ARRAY['{"a": 1}']::jsonb[],
        '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}', '{1.25,NULL}', '{2024-02-29}',
        '1 year 2 months 3 days 04:05:06.007', '{1 day}'
    );
    INSERT INTO samples (flag) VALUES (NULL);
"#;

/// The columns of `samples`, with their Arrow types and the values of the first row.
const SAMPLES: [(&str, &str, &str); 32] = [
    ("flag", "Boolean", "true"),
    ("small", "Int16", "-32768"),
    ("medium", "Int32", "2147483647"),
    ("large", "Int64", "-9223372036854775808"),
    ("narrow", "Float32", "1.5"),
    ("wide", "Float64", "-0.1"),
    ("payload", "Binary", "00ff"),
    ("label", "Utf8", "naïve"),
    ("short", "Utf8", "short"),
    ("padded", "Utf8", "ab  "),
    ("identifier", "Utf8", "someone"),
    ("feeling", "Utf8", "busy"),
    ("code", "Utf8", "A-1"),
    ("document", "Utf8", r#"{"b": 1,  "a": 2}"#),
    ("indexed", "Utf8", r#"{"b": 1}"#),
    (
        "id",
        "FixedSizeBinary(16)",
        "a0eebc999c0b4ef8bb6d6bb9bd380a11",
    ),
    ("day", "Date32", "1969-12-31"),
    ("moment", "Time64(µs)", "23:59:59.999999"),
    ("created", "Timestamp(µs)", "2024-02-29T12:34:56.789012"),
    ("updated", r#"Timestamp(µs, "UTC")"#, "2024-02-29T10:34:56Z"),
    ("price", "Decimal128(12, 2)", "-1234567890.12"),
    (
        "digits_50",
        "Decimal256(50, 10)",
        "1234567890123456789012345678901234567890.0123456789",
    ),
    (
        "undeclared",
        "Decimal256(76, 38)",
        "0.50000000000000000000000000000000000000",
    ),
    ("counts", "List(Int32)", "[1, , 3]"),
    ("labels", "List(Utf8)", "[a, , ]"),
    ("feelings", "List(Utf8)", "[calm]"),
    (
        "documents",
        r#"List(Utf8, metadata: {"ARROW:extension:metadata": "", "ARROW:extension:name": "arrow.json"})"#,
        r#"[{"a": 1}]"#,
    ),
    (
        "ids",
        r#"List(FixedSizeBinary(16), metadata: {"ARROW:extension:name": "arrow.uuid"})"#,
        "[a0eebc999c0b4ef8bb6d6bb9bd380a11]",
    ),
    ("prices", "List(Decimal128(12, 2))", "[1.25, ]"),
    ("days", "List(Date32)", "[2024-02-29]"),
    (
        "duration",
        "Interval(MonthDayNano)",
        "14 mons 3 days 4 hours 5 mins 6.007000000 secs",
    ),
    ("durations", "List(Interval(MonthDayNano))", "[1 days]"),
];

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn every_type_keeps_its_values_in_every_format() {
    let admin = connect("postgres").await;
    admin.batch_execute(EVERY_TYPE).await.unwrap();

    let table = url("postgres/every_type/samples");
    let database = url("postgres");
    let query = "SELECT * FROM every_type.samples";
    for source in [
        vec!["--from", &table],
        vec!["--from", &database, "--postgres-query", query],
    ] {
        let batches = transform(&source);
        let [batch] = batches.as_slice() else {
            panic!("expected one batch, got {}", batches.len());
        };
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), SAMPLES.len());
        for (index, (name, data_type, value)) in SAMPLES.into_iter().enumerate() {
            let column = batch.column(index);
            assert_eq!(batch.schema().field(index).name(), name);
            assert_eq!(column.data_type().to_string(), data_type, "{name}");
            assert_eq!(array_value_to_string(column, 0).unwrap(), value, "{name}");
            assert!(column.is_null(1), "{name}");
        }

        // Vortex cannot store intervals
        let intervals = ["duration", "durations"];
        for (format, excluded) in [("parquet", &[][..]), ("vortex", &intervals[..])] {
            let directory = TempDir::new().unwrap();
            let file = directory.path().join(format!("samples.{format}"));
            let exclude = excluded
                .iter()
                .flat_map(|column| ["--exclude-columns", column]);
            silk_chiffon()
                .arg("transform")
                .args(&source)
                .args(exclude)
                .arg("--to")
                .arg(&file)
                .assert()
                .success();

            let from_file = transform(&["--from", file.to_str().unwrap()]);
            let [from_file] = from_file.as_slice() else {
                panic!("{format}: expected one batch, got {}", from_file.len());
            };
            assert_eq!(from_file.num_columns(), SAMPLES.len() - excluded.len());
            for (index, column) in from_file.columns().iter().enumerate() {
                let (schema, expected) = (from_file.schema(), batch.column(index));
                let field = schema.field(index);
                // the readers return text and bytes as views
                let column = cast(column, expected.data_type()).unwrap();
                assert_eq!(&column, expected, "{format}: {}", field.name());
                assert_eq!(
                    field.extension_type_name(),
                    batch.schema().field(index).extension_type_name(),
                    "{format}: {}",
                    field.name()
                );
            }
        }
    }
}

#[tokio::test]
#[ignore = "needs the server from `just test-postgres`"]
async fn a_server_error_after_many_rows_fails_the_command() {
    let directory = TempDir::new().unwrap();
    let output = directory.path().join("output.parquet");
    let query = "SELECT 1 / (100000 - id) AS id FROM generate_series(1, 100000) AS id";
    silk_chiffon()
        .args(["transform", "--from", &url("postgres")])
        .args(["--postgres-query", query])
        .arg("--to")
        .arg(&output)
        .assert()
        .failure()
        .stderr(predicate::str::contains("division by zero"));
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
