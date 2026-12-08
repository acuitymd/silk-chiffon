//! The DataFusion table for a Postgres source.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Error, Result};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::{
    catalog::{Session as DataFusionSession, TableProvider},
    datasource::TableType,
    logical_expr::Expr,
    physical_plan::ExecutionPlan,
};
use postgres_protocol::escape::{escape_identifier, escape_literal};
use tokio_postgres::error::SqlState;

use crate::{
    describe::{DescribedSource, describe},
    execution::{PostgresReadExec, external_error},
    reference::{PostgresReference, Source},
    session::Session,
};

/// A table or query, and the connection that described it.
pub(crate) struct PostgresTable {
    reference: PostgresReference,
    password: Option<Vec<u8>>,
    enable_row_security: bool,
    source: Arc<DescribedSource>,
    /// Its transaction stays open until this is dropped, which keeps its snapshot and locks for every
    /// scan.
    first_session: Arc<Session>,
    first_session_has_a_scan: AtomicBool,
}

impl PostgresTable {
    /// Connects and describes the source.
    pub(crate) async fn open(
        reference: PostgresReference,
        password: Option<Vec<u8>>,
        enable_row_security: bool,
    ) -> Result<Self> {
        let session = Session::open(&reference, password.as_deref(), enable_row_security).await?;
        let source = describe(&session, &reference.source).await?;
        Ok(Self {
            reference,
            password,
            enable_row_security,
            source: Arc::new(source),
            first_session: Arc::new(session),
            first_session_has_a_scan: AtomicBool::new(false),
        })
    }

    /// Opens another session that reads the snapshot of the first one, and locks what `task` reads.
    async fn open_another_session(&self, task: &str) -> Result<Session> {
        let export = self
            .first_session
            .client
            .query_one("SELECT pg_export_snapshot()", &[]);
        let snapshot = self
            .first_session
            .run(export)
            .await
            .context("cannot export the Postgres snapshot")?;
        let session = Session::open(
            &self.reference,
            self.password.as_deref(),
            self.enable_row_security,
        )
        .await?;
        let import = format!(
            "SET TRANSACTION SNAPSHOT {}; SET LOCAL lock_timeout = '2s'",
            escape_literal(snapshot.get(0))
        );
        session
            .client
            .batch_execute(&import)
            .await
            .context("cannot import the Postgres snapshot")?;

        // A change that waits for the first session's lock also blocks this one. The first session
        // keeps its lock until the read ends, so without a limit both would wait forever.
        let explain = format!("EXPLAIN {task}");
        if let Err(error) = session.client.execute_typed(&explain, &[]).await {
            let blocked = error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE);
            return Err(Error::from(error).context(if blocked {
                "cannot read the Postgres source twice, because another session is waiting to change it, for example with TRUNCATE or ALTER TABLE; run the command again after that change"
            } else {
                "cannot read the Postgres source twice"
            }));
        }
        let reset = "SET LOCAL lock_timeout TO DEFAULT";
        session.client.batch_execute(reset).await?;
        Ok(session)
    }
}

/// Returns a SQL statement that reads the whole source.
fn whole_source(source: &Source) -> String {
    match source {
        Source::Table { schema, table } => format!(
            "SELECT * FROM {}.{}",
            escape_identifier(schema),
            escape_identifier(table)
        ),
        // a statement can end in a semicolon, but not inside COPY (...)
        Source::Query(query) => query
            .trim_end_matches(|end: char| end == ';' || end.is_ascii_whitespace())
            .to_owned(),
    }
}

#[async_trait]
impl TableProvider for PostgresTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.source.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn DataFusionSession,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let task = whole_source(&self.reference.source);
        // a connection runs one COPY at a time, and a plan can read its scans in any order
        let session = if self.first_session_has_a_scan.swap(true, Ordering::Relaxed) {
            Arc::new(
                self.open_another_session(&task)
                    .await
                    .map_err(external_error)?,
            )
        } else {
            Arc::clone(&self.first_session)
        };
        Ok(Arc::new(PostgresReadExec::new(
            session,
            task.into(),
            Arc::clone(&self.source),
            projection,
        )?))
    }
}

// the password stays out
impl fmt::Debug for PostgresTable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresTable")
            .field("reference", &self.reference)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::{
        array::{AsArray, RecordBatch},
        datatypes::{Int32Type, Int64Type},
    };
    use datafusion::{
        common::DataFusionError,
        execution::{SendableRecordBatchStream, runtime_env::RuntimeEnvBuilder},
        prelude::{DataFrame, SessionConfig, SessionContext},
    };
    use futures::{StreamExt, TryStreamExt};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        runtime::Runtime,
        time::{sleep, timeout},
    };
    use tokio_postgres::Client;

    use super::*;
    use crate::{
        execution::BATCH_BYTES,
        test_postgres::{PASSWORD, create_schema, reference},
    };

    async fn open(suffix: &str, query: Option<&str>) -> Result<PostgresTable> {
        let reference = reference("postgres", "localhost", suffix, query);
        PostgresTable::open(reference, Some(PASSWORD.to_vec()), false).await
    }

    /// Plans `sql`, in which `data` is the table, as it is in `--query`.
    async fn plan(
        context: &SessionContext,
        table: PostgresTable,
        sql: &str,
    ) -> datafusion::common::Result<DataFrame> {
        let data = context.read_table(Arc::new(table))?.into_view();
        context.register_table("data", data)?;
        context.sql(sql).await
    }

    async fn read(table: PostgresTable, sql: &str) -> datafusion::common::Result<Vec<RecordBatch>> {
        let context = SessionContext::new();
        plan(&context, table, sql).await?.collect().await
    }

    /// Returns the message and those of its sources, as the command prints them.
    fn message(error: impl Into<anyhow::Error>) -> String {
        format!("{:#}", error.into())
    }

    fn numbers(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().values())
            .copied()
            .collect()
    }

    /// Waits until `condition` is true on the server.
    async fn wait_until(admin: &Client, condition: &str) {
        let poll = async {
            let sql = format!("SELECT {condition}");
            while !admin.query_one(&sql, &[]).await.unwrap().get::<_, bool>(0) {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(5), poll)
            .await
            .unwrap_or_else(|_| panic!("still false after 5 seconds: {condition}"));
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn reading_no_columns_returns_the_number_of_rows() {
        let admin = create_schema("no_columns").await;
        let sql = "
            CREATE TABLE orders AS
                SELECT id, 'note' AS note FROM generate_series(1, 20000) AS id;
            CREATE TABLE no_orders (id int);
        ";
        admin.batch_execute(sql).await.unwrap();

        for (suffix, query, expected) in [
            ("/no_columns/orders", None, 20_000),
            ("", Some("TABLE no_columns.orders"), 20_000),
            ("/no_columns/no_orders", None, 0),
        ] {
            let table = open(suffix, query).await.unwrap();
            let batches = read(table, "SELECT count(*) FROM data").await.unwrap();
            assert_eq!(numbers(&batches), [expected], "{suffix}");
        }

        let table = open("/no_columns/no_orders", None).await.unwrap();
        let batches = read(table, "SELECT * FROM data").await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_query_can_end_in_a_comment_or_a_semicolon() {
        for query in [
            "SELECT 7::bigint AS id -- the only one",
            "SELECT 7::bigint AS id;",
            "SELECT 7::bigint AS id ;\n;\n",
        ] {
            let table = open("", Some(query)).await.unwrap();
            let batches = read(table, "SELECT * FROM data").await.unwrap();
            assert_eq!(numbers(&batches), [7], "{query}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_query_that_writes_is_an_error() {
        let admin = create_schema("writing").await;
        let sql = "CREATE TABLE orders (id bigint)";
        admin.batch_execute(sql).await.unwrap();

        let insert = "INSERT INTO writing.orders VALUES (1) RETURNING id";
        let table = open("", Some(insert)).await.unwrap();
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains("read-only transaction"), "{error}");
        let rows = admin.query("TABLE orders", &[]).await.unwrap();
        assert!(rows.is_empty());
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn wide_rows_fit_in_a_small_memory_budget() {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(16 << 20, 1.0)
            .build_arc()
            .unwrap();
        let context = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);

        let reserved = || context.runtime_env().memory_pool.reserved();
        let wide = "SELECT repeat('x', 1000000) AS note FROM generate_series(1, 100)";
        let table = open("", Some(wide)).await.unwrap();
        let data = context.read_table(Arc::new(table)).unwrap();
        let mut batches = data.execute_stream().await.unwrap();
        let mut rows = 0;
        while let Some(batch) = batches.try_next().await.unwrap() {
            let bytes = batch.num_rows() * 1_000_000;
            assert!(bytes <= BATCH_BYTES, "{bytes} bytes");
            assert!(reserved() >= bytes, "{} of {bytes} bytes", reserved());
            rows += batch.num_rows();
        }
        assert_eq!(rows, 100);
        assert_eq!(reserved(), 0);

        // the first batch ends when the reader gets the wide row
        let uneven = "SELECT repeat('x', width) AS note FROM (VALUES (1), (9000000)) AS t (width)";
        let table = open("", Some(uneven)).await.unwrap();
        let data = context.read_table(Arc::new(table)).unwrap();
        let mut batches = data.execute_stream().await.unwrap();
        let batch = batches.try_next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(reserved() >= 9_000_000, "{} bytes", reserved());
        drop(batches);

        let too_wide = "SELECT repeat('x', 20000000) AS note";
        let table = open("", Some(too_wide)).await.unwrap();
        let error = context
            .read_table(Arc::new(table))
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        let exhausted = matches!(error.find_root(), DataFusionError::ResourcesExhausted(_));
        assert!(exhausted, "{error}");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn every_scan_of_a_source_reads_the_same_snapshot() {
        let admin = create_schema("same_snapshot").await;
        let sql = "CREATE TABLE orders AS SELECT id FROM generate_series(1, 3) AS id";
        admin.batch_execute(sql).await.unwrap();

        let query = Some("TABLE same_snapshot.orders");
        for (suffix, query) in [("/same_snapshot/orders", None), ("", query)] {
            let table = open(suffix, query).await.unwrap();
            let changes = "UPDATE orders SET id = id + 10; INSERT INTO orders VALUES (99)";
            admin.batch_execute(changes).await.unwrap();

            let sql = "
                SELECT a.id::bigint * 100 + b.id
                FROM data AS a JOIN data AS b ON a.id = b.id JOIN data AS c ON a.id = c.id
                ORDER BY 1
            ";
            let batches = read(table, sql).await.unwrap();
            assert_eq!(numbers(&batches), [101, 202, 303], "{suffix}");
            let undo = "DELETE FROM orders WHERE id = 99; UPDATE orders SET id = id - 10";
            admin.batch_execute(undo).await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_second_scan_does_not_wait_for_a_change_that_waits_for_the_first() {
        let admin = create_schema("waiting_change").await;
        let sql = "CREATE TABLE orders AS SELECT id FROM generate_series(1, 3) AS id";
        admin.batch_execute(sql).await.unwrap();
        let table = open("/waiting_change/orders", None).await.unwrap();

        let other = create_schema("waiting_change_other").await;
        let truncate = tokio::spawn(async move {
            let sql = "TRUNCATE waiting_change.orders";
            other.batch_execute(sql).await.unwrap();
        });
        let truncate_waits = "EXISTS (
            SELECT FROM pg_locks
            WHERE relation = 'waiting_change.orders'::regclass AND NOT granted
        )";
        wait_until(&admin, truncate_waits).await;

        let sql = "SELECT a.id FROM data AS a JOIN data AS b ON a.id = b.id";
        let read = timeout(Duration::from_secs(30), read(table, sql));
        let error = message(read.await.expect("the read does not end").unwrap_err());
        assert!(error.contains("TRUNCATE"), "{error}");
        timeout(Duration::from_secs(30), truncate)
            .await
            .expect("the failed read still has its lock")
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn another_session_keeps_the_lock_timeout_of_the_url() {
        let options = "?options=-c%20lock_timeout%3D7s";
        let table = open(options, Some("SELECT 1 AS id")).await.unwrap();
        let session = table.open_another_session("SELECT 1").await.unwrap();
        let sql = "SHOW lock_timeout";
        let row = session.client.query_one(sql, &[]).await.unwrap();
        assert_eq!(row.get::<_, &str>(0), "7s");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_recursive_query_reads_the_source_in_every_round() {
        let admin = create_schema("recursion").await;
        let sql = "
            CREATE TABLE employees (id int, manager int);
            INSERT INTO employees VALUES (1, NULL), (2, 1), (3, 2), (4, 3);
        ";
        admin.batch_execute(sql).await.unwrap();

        let table = open("/recursion/employees", None).await.unwrap();
        let sql = "
            WITH RECURSIVE reports AS (
                SELECT id, 1 AS level FROM data WHERE manager IS NULL
                UNION ALL
                SELECT data.id, level + 1 FROM data JOIN reports ON data.manager = reports.id
            )
            SELECT id FROM reports ORDER BY level
        ";
        let batches = read(table, sql).await.unwrap();
        let ids = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<Int32Type>().values())
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(ids, [1, 2, 3, 4]);
    }

    /// Starts reading `query`, whose connections have the name `application`.
    async fn start_reading(application: &str, query: &str) -> SendableRecordBatchStream {
        let suffix = format!("?options=-c%20application_name%3D{application}");
        let table = open(&suffix, Some(query)).await.unwrap();
        let context = SessionContext::new();
        let data = plan(&context, table, "SELECT * FROM data").await.unwrap();
        data.execute_stream().await.unwrap()
    }

    fn is_active(application: &str) -> String {
        format!(
            "EXISTS (
                SELECT FROM pg_stat_activity
                WHERE application_name = '{application}' AND state = 'active'
            )"
        )
    }

    /// Starts a query that sleeps, and drops its stream while the server is still busy with the first
    /// row.
    async fn drop_while_sleeping(admin: &Client, application: &str) {
        let is_active = is_active(application);
        let mut batches = start_reading(application, "SELECT 1 AS id FROM pg_sleep(60)").await;
        tokio::select! {
            _ = batches.next() => panic!("the query did not sleep"),
            () = wait_until(admin, &is_active) => {}
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn dropping_a_stream_cancels_its_query() {
        let admin = create_schema("cancellation").await;
        drop_while_sleeping(&admin, "slow").await;
        wait_until(&admin, &format!("NOT {}", is_active("slow"))).await;

        // the server waits until more rows are read
        let endless = "SELECT generate_series(1, 1000000000000) AS id";
        let mut batches = start_reading("endless", endless).await;
        batches.next().await.unwrap().unwrap();
        wait_until(&admin, &is_active("endless")).await;
        drop(batches);
        wait_until(&admin, &format!("NOT {}", is_active("endless"))).await;
    }

    #[test]
    #[ignore = "needs the server from `just test-postgres`"]
    fn a_query_is_canceled_when_the_command_exits_right_away() {
        let command = Runtime::new().unwrap();
        command.block_on(async {
            let admin = create_schema("early_exit").await;
            drop_while_sleeping(&admin, "early_exit").await;
        });
        drop(command);

        Runtime::new().unwrap().block_on(async {
            let admin = create_schema("early_exit_check").await;
            wait_until(&admin, &format!("NOT {}", is_active("early_exit"))).await;
        });
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn an_error_has_the_reason_why_the_server_closed_the_connection() {
        let options = "?options=-c%20idle_in_transaction_session_timeout%3D100";
        let table = open(options, Some("SELECT 1 AS id")).await.unwrap();
        sleep(Duration::from_millis(500)).await;

        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains("idle-in-transaction timeout"), "{error}");
    }

    /// Forwards one connection to the server, and closes it after the last row of a COPY.
    async fn close_after_the_last_row(client: &mut TcpStream, server_port: u16) {
        // a CopyData message of 6 bytes with a field count of -1
        const TRAILER: &[u8] = b"d\0\0\0\x06\xff\xff";

        let mut server = TcpStream::connect(("127.0.0.1", server_port))
            .await
            .unwrap();
        let (mut from_server, mut to_server) = server.split();
        let (mut from_client, mut to_client) = client.split();
        let forward_rows = async {
            let mut received = Vec::new();
            loop {
                let start = received.len();
                from_server.read_buf(&mut received).await.unwrap();
                let trailer = received
                    .windows(TRAILER.len())
                    .position(|bytes| bytes == TRAILER);
                let end = trailer.map_or(received.len(), |start| start + TRAILER.len());
                to_client.write_all(&received[start..end]).await.unwrap();
                if trailer.is_some() {
                    break;
                }
            }
        };
        tokio::select! {
            () = forward_rows => {}
            _ = tokio::io::copy(&mut from_client, &mut to_server) => panic!("the client closed first"),
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_connection_that_closes_before_the_server_confirms_the_copy_is_an_error() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let query = Some("SELECT id FROM generate_series(1, 3) AS id");
        let mut reference = reference("postgres", "127.0.0.1", "", query);
        let server_port = reference.port;
        reference.port = proxy.local_addr().unwrap().port();
        let proxy = tokio::spawn(async move {
            let (mut client, _) = proxy.accept().await.unwrap();
            close_after_the_last_row(&mut client, server_port).await;
        });

        let table = PostgresTable::open(reference, Some(PASSWORD.to_vec()), false)
            .await
            .unwrap();
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains("connection closed"), "{error}");
        proxy.await.unwrap();
    }
}
