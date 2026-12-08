//! The DataFusion table for a Postgres source.

use std::{
    fmt,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, bail};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::{
    catalog::{Session as DataFusionSession, TableProvider},
    datasource::TableType,
    logical_expr::Expr,
    physical_plan::ExecutionPlan,
};
use futures::future::try_join_all;
use postgres_protocol::escape::escape_literal;
use tokio_postgres::error::SqlState;

use crate::{
    describe::{DescribedSource, describe},
    execution::{PostgresReadExec, external_error},
    reference::PostgresReference,
    session::Session,
    tasks::Tasks,
};

/// A table or query, and the connection that described it.
pub(crate) struct PostgresTable {
    reference: PostgresReference,
    password: Option<Vec<u8>>,
    enable_row_security: bool,
    max_connections: NonZeroUsize,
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
        max_connections: NonZeroUsize,
    ) -> Result<Self> {
        let session = Session::open(&reference, password.as_deref(), enable_row_security).await?;
        let source = describe(&session, &reference.source).await?;
        Ok(Self {
            reference,
            password,
            enable_row_security,
            max_connections,
            source: Arc::new(source),
            first_session: Arc::new(session),
            first_session_has_a_scan: AtomicBool::new(false),
        })
    }

    /// Returns up to `count` sessions that read the same snapshot and have locked what `tasks` read.
    ///
    /// There can be fewer, because a connection that cannot lock the source in time is left out.
    async fn sessions(&self, tasks: &Tasks, count: usize) -> Result<Vec<Arc<Session>>> {
        let mut sessions = Vec::with_capacity(count);
        // a connection runs one COPY at a time, and a plan can read its scans in any order
        if !self.first_session_has_a_scan.swap(true, Ordering::Relaxed) {
            sessions.push(Arc::clone(&self.first_session));
        }
        if sessions.len() < count {
            let snapshot = self.export_snapshot().await?;
            let first_task = tasks.sql(0);
            let others =
                (sessions.len()..count).map(|_| self.open_another_session(&snapshot, &first_task));
            let others = try_join_all(others).await?;
            sessions.extend(others.into_iter().flatten().map(Arc::new));
        }
        if sessions.is_empty() {
            bail!(
                "cannot read the Postgres source twice, because another session is waiting to change it, for example with TRUNCATE or ALTER TABLE; run the command again after that change"
            );
        }
        if matches!(tasks, Tasks::PageRanges { .. }) {
            // Postgres 19 can use several processes to scan a range, which mixes up its rows
            let setting = "SET LOCAL max_parallel_workers_per_gather = 0";
            let set = sessions
                .iter()
                .map(|session| session.run(session.client.batch_execute(setting)));
            try_join_all(set).await?;
        }
        Ok(sessions)
    }

    /// Returns an ID that other sessions can import to read the snapshot of the first one.
    async fn export_snapshot(&self) -> Result<String> {
        let export = self
            .first_session
            .client
            .query_one("SELECT pg_export_snapshot()", &[]);
        let row = self
            .first_session
            .run(export)
            .await
            .context("cannot export the Postgres snapshot")?;
        Ok(row.get(0))
    }

    /// Opens a session that reads `snapshot`, and locks what `task` reads.
    ///
    /// Returns `None` if it cannot lock the source in time, because someone else waits to change it.
    async fn open_another_session(&self, snapshot: &str, task: &str) -> Result<Option<Session>> {
        let session = Session::open(
            &self.reference,
            self.password.as_deref(),
            self.enable_row_security,
        )
        .await
        .context("cannot open another connection; --postgres-max-connections limits how many are used to read one table")?;
        let import = format!(
            "SET TRANSACTION SNAPSHOT {}; SET LOCAL lock_timeout = '2s'",
            escape_literal(snapshot)
        );
        session
            .run(session.client.batch_execute(&import))
            .await
            .context("cannot import the Postgres snapshot")?;

        // A change that waits for the first session's lock also blocks this one. The first session
        // keeps its lock until the read ends, so without a limit both would wait forever.
        let explain = format!("EXPLAIN {task}");
        let explain = session.client.execute_typed(&explain, &[]);
        if let Err(error) = session.run(explain).await {
            let cause = error.downcast_ref::<tokio_postgres::Error>();
            if cause.and_then(|cause| cause.code()) == Some(&SqlState::LOCK_NOT_AVAILABLE) {
                return Ok(None);
            }
            return Err(error.context("cannot lock the Postgres source"));
        }
        let reset = "SET LOCAL lock_timeout TO DEFAULT";
        session.run(session.client.batch_execute(reset)).await?;
        Ok(Some(session))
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
        state: &dyn DataFusionSession,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let tasks = Tasks::plan(&self.reference.source, self.source.relation.as_ref());
        let partitions = tasks
            .count()
            .min(self.max_connections.get())
            .min(state.config().target_partitions());
        let sessions = self
            .sessions(&tasks, partitions)
            .await
            .map_err(external_error)?;
        Ok(Arc::new(PostgresReadExec::new(
            sessions,
            tasks,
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
        physical_plan::{ExecutionPlanProperties, execute_stream},
        prelude::{DataFrame, SessionConfig, SessionContext},
    };
    use futures::{StreamExt, TryStreamExt};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        runtime::Runtime,
        task::JoinHandle,
        time::{sleep, timeout},
    };
    use tokio_postgres::Client;

    use super::*;
    use crate::{
        execution::BATCH_BYTES,
        test_postgres::{PASSWORD, create_schema, reference},
    };

    const MAX_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

    async fn open(suffix: &str, query: Option<&str>) -> Result<PostgresTable> {
        let reference = reference("postgres", "localhost", suffix, query);
        let password = Some(PASSWORD.to_vec());
        PostgresTable::open(reference, password, false, MAX_CONNECTIONS).await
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

    /// Truncates the `orders` of `schema` in another session, which has to wait for the one that
    /// described the table.
    async fn truncate_that_waits(admin: &Client, schema: &str) -> JoinHandle<()> {
        let other = create_schema(&format!("{schema}_other")).await;
        let truncate = format!("TRUNCATE {schema}.orders");
        let truncate = tokio::spawn(async move { other.batch_execute(&truncate).await.unwrap() });
        let waits = format!(
            "EXISTS (
                SELECT FROM pg_locks
                WHERE relation = '{schema}.orders'::regclass AND NOT granted
            )"
        );
        wait_until(admin, &waits).await;
        truncate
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

        let truncate = truncate_that_waits(&admin, "waiting_change").await;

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
        let snapshot = table.export_snapshot().await.unwrap();
        let session = table.open_another_session(&snapshot, "SELECT 1").await;
        let session = session.unwrap().unwrap();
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

    /// Creates `orders` with one row on each of 2,500 pages, which are three tasks.
    ///
    /// The row with the ID 1 is on the first page. Nothing analyzes the table.
    const THREE_TASKS: &str = "
        CREATE TABLE orders WITH (fillfactor = 10, autovacuum_enabled = off) AS
            SELECT id, repeat('x', 500) AS note FROM generate_series(1, 2500) AS id;
    ";

    fn tasks(table: &PostgresTable) -> Tasks {
        Tasks::plan(&table.reference.source, table.source.relation.as_ref())
    }

    /// Plans to read every column of `table`.
    async fn plan_all(
        table: PostgresTable,
        config: SessionConfig,
    ) -> (Arc<dyn ExecutionPlan>, SessionContext) {
        let context = SessionContext::new_with_config(config);
        let data = context.read_table(Arc::new(table)).unwrap();
        (data.create_physical_plan().await.unwrap(), context)
    }

    fn partitions(count: usize) -> SessionConfig {
        SessionConfig::new().with_target_partitions(count)
    }

    async fn collect(plan: Arc<dyn ExecutionPlan>, context: &SessionContext) -> Vec<RecordBatch> {
        let batches = execute_stream(plan, context.task_ctx()).unwrap();
        batches.try_collect().await.unwrap()
    }

    /// Checks that these are the rows of `THREE_TASKS`, in any order.
    fn assert_all_orders(batches: &[RecordBatch]) {
        let mut orders = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch["id"].as_primitive::<Int32Type>().values();
                let notes = batch["note"].as_string::<i32>().iter();
                ids.iter().copied().zip(notes.map(Option::unwrap))
            })
            .collect::<Vec<_>>();
        orders.sort_unstable();
        assert_eq!(orders.len(), 2500);
        let note = "x".repeat(500);
        assert!(
            orders
                .into_iter()
                .eq((1..=2500).map(|id| (id, note.as_str())))
        );
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn every_connection_reads_the_rows_of_the_same_snapshot() {
        let admin = create_schema("split_snapshot").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        let table = open("/split_snapshot/orders", None).await.unwrap();
        let before_the_others_connect = "
            INSERT INTO orders SELECT id, 'new' FROM generate_series(2501, 5000) AS id;
            UPDATE orders SET note = 'changed' WHERE id % 3 = 0;
            DELETE FROM orders WHERE id % 3 = 1;
        ";
        admin
            .batch_execute(before_the_others_connect)
            .await
            .unwrap();
        let (plan, context) = plan_all(table, partitions(8)).await;
        assert_eq!(plan.output_partitioning().partition_count(), 3);
        let before_they_read = "UPDATE orders SET note = 'changed again', id = -id";
        admin.batch_execute(before_they_read).await.unwrap();

        assert_all_orders(&collect(plan, &context).await);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_table_uses_as_many_connections_as_it_needs_and_may_use() {
        let admin = create_schema("connections").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let sql = "CREATE TABLE small AS SELECT 1 AS id";
        admin.batch_execute(sql).await.unwrap();

        for (table, max_connections, target_partitions, expected) in [
            ("orders", 8, 8, 3),
            ("orders", 2, 8, 2),
            ("orders", 1, 8, 1),
            ("orders", 8, 1, 1),
            ("small", 8, 8, 1),
        ] {
            let case = format!("{table}_{max_connections}_{target_partitions}");
            let suffix = format!("/connections/{table}?options=-c%20application_name%3D{case}");
            let reference = reference("postgres", "localhost", &suffix, None);
            let limit = NonZeroUsize::new(max_connections).unwrap();
            let table = PostgresTable::open(reference, Some(PASSWORD.to_vec()), false, limit)
                .await
                .unwrap();
            let (plan, _context) = plan_all(table, partitions(target_partitions)).await;
            let partitions = plan.output_partitioning().partition_count();
            assert_eq!(partitions, expected, "{case}");

            let sql = "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1";
            let connections = admin.query_one(sql, &[&case]).await.unwrap();
            let connections = connections.get::<_, i64>(0);
            assert_eq!(usize::try_from(connections).unwrap(), expected, "{case}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_task_reads_only_its_own_pages() {
        let admin = create_schema("page_ranges").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let sql = "CREATE MATERIALIZED VIEW old_orders WITH (fillfactor = 10) AS TABLE orders";
        admin.batch_execute(sql).await.unwrap();

        for name in ["orders", "old_orders"] {
            let table = open(&format!("/page_ranges/{name}"), None).await.unwrap();
            let tasks = tasks(&table);
            assert_eq!(tasks.count(), 3, "{name}");
            for index in 0..3 {
                let explain = format!("EXPLAIN {}", tasks.sql(index));
                let plan = admin.query(&explain, &[]).await.unwrap();
                let scan = plan[0].get::<_, &str>(0);
                assert!(scan.starts_with("Tid Range Scan"), "{name} {index}: {scan}");
            }
            let batches = read(table, "SELECT * FROM data").await.unwrap();
            assert_all_orders(&batches);
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_table_with_children_returns_each_row_once() {
        let admin = create_schema("children").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let sql = "
            CREATE TABLE new_orders () INHERITS (orders);
            WITH moved AS (DELETE FROM ONLY orders WHERE id > 1200 RETURNING *)
            INSERT INTO new_orders TABLE moved;
        ";
        admin.batch_execute(sql).await.unwrap();

        let table = open("/children/orders", None).await.unwrap();
        let (plan, context) = plan_all(table, partitions(8)).await;
        assert_eq!(plan.output_partitioning().partition_count(), 1);
        assert_all_orders(&collect(plan, &context).await);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_child_that_is_added_during_the_read_is_not_part_of_it() {
        let admin = create_schema("new_child").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let sql = "CREATE TABLE other_orders WITH (fillfactor = 10) AS TABLE orders";
        admin.batch_execute(sql).await.unwrap();

        let table = open("/new_child/orders", None).await.unwrap();
        assert_eq!(tasks(&table).count(), 3);
        // one partition reads the tasks one after another, and the first batch is part of the first task
        let (plan, context) = plan_all(table, partitions(1).with_batch_size(100)).await;
        let mut stream = execute_stream(plan, context.task_ctx()).unwrap();
        let mut batches = vec![stream.next().await.unwrap().unwrap()];
        let inherit = "ALTER TABLE other_orders INHERIT orders";
        admin.batch_execute(inherit).await.unwrap();
        batches.extend(stream.try_collect::<Vec<_>>().await.unwrap());
        assert_all_orders(&batches);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_change_that_waits_for_the_first_connection_does_not_block_the_read() {
        let admin = create_schema("split_change").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let table = open("/split_change/orders", None).await.unwrap();
        assert_eq!(tasks(&table).count(), 3);
        let truncate = truncate_that_waits(&admin, "split_change").await;

        let read = timeout(Duration::from_secs(30), read(table, "SELECT * FROM data"));
        let batches = read.await.expect("the read does not end").unwrap();
        assert_all_orders(&batches);
        timeout(Duration::from_secs(30), truncate)
            .await
            .expect("the finished read still has its lock")
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_snapshot_that_cannot_be_imported_is_an_error() {
        let table = open("", Some("SELECT 1 AS id")).await.unwrap();
        // the server deletes an exported snapshot when the transaction that exported it ends
        let snapshot = table.export_snapshot().await.unwrap();
        table.first_session.begin_again().await.unwrap();
        let session = table.open_another_session(&snapshot, "SELECT 1").await;
        let error = message(session.err().unwrap());
        assert!(
            error.contains("cannot import the Postgres snapshot"),
            "{error}"
        );
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_role_with_a_grant_on_every_column_can_read_a_table() {
        let admin = create_schema("column_grants").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let sql = "
            CREATE ROLE column_grants_reader LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA column_grants TO column_grants_reader;
            GRANT SELECT (id, note) ON orders TO column_grants_reader;
        ";
        admin.batch_execute(sql).await.unwrap();

        let user = "column_grants_reader";
        let reference = reference(user, "localhost", "/column_grants/orders", None);
        let password = Some(PASSWORD.to_vec());
        let table = PostgresTable::open(reference, password, false, MAX_CONNECTIONS)
            .await
            .unwrap();
        assert_all_orders(&read(table, "SELECT * FROM data").await.unwrap());
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn an_error_on_one_connection_cancels_the_others() {
        let admin = create_schema("one_error").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        // The second task waits for the lock and then divides by zero. The others sleep, and a server
        // that sleeps does not notice that a connection closed.
        let sql = "
            CREATE POLICY slow ON orders USING (
                CASE
                    WHEN id IN (1, 2001) THEN pg_sleep(60) IS NOT NULL
                    WHEN id = 1001 THEN pg_advisory_xact_lock(1001) IS NOT NULL
                    ELSE 1 / (id - 1002) IS NOT NULL
                END
            );
            ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
            CREATE ROLE one_error_reader LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA one_error TO one_error_reader;
            GRANT SELECT ON orders TO one_error_reader;
            SELECT pg_advisory_lock(1001);
        ";
        admin.batch_execute(sql).await.unwrap();

        let suffix = "/one_error/orders?options=-c%20application_name%3Done_error";
        let reference = reference("one_error_reader", "localhost", suffix, None);
        let password = Some(PASSWORD.to_vec());
        let table = PostgresTable::open(reference, password, true, MAX_CONNECTIONS)
            .await
            .unwrap();
        let (plan, context) = plan_all(table, partitions(8)).await;
        let mut batches = execute_stream(plan, context.task_ctx()).unwrap();
        let waiting_tasks = "(
            SELECT count(*) FROM pg_stat_activity
            WHERE application_name = 'one_error' AND wait_event IN ('PgSleep', 'advisory')
        )";
        wait_until(&admin, &format!("{waiting_tasks} = 3")).await;
        let unlock = "SELECT pg_advisory_unlock(1001)";
        admin.batch_execute(unlock).await.unwrap();
        let error = message(batches.next().await.unwrap().unwrap_err());
        assert!(error.contains("division by zero"), "{error}");

        wait_until(&admin, &format!("{waiting_tasks} = 2")).await;
        drop(batches);
        wait_until(&admin, &format!("{waiting_tasks} = 0")).await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_recursive_query_reads_every_page_range_in_every_round() {
        let admin = create_schema("split_recursion").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        let table = open("/split_recursion/orders", None).await.unwrap();
        assert_eq!(tasks(&table).count(), 3);
        // the rows that the rounds find are in different tasks
        let sql = "
            WITH RECURSIVE path AS (
                SELECT id, 1 AS round FROM data WHERE id = 2400
                UNION ALL
                SELECT data.id, round + 1 FROM data JOIN path ON data.id = path.id - 700
            )
            SELECT id::bigint FROM path ORDER BY round
        ";
        let batches = read(table, sql).await.unwrap();
        assert_eq!(numbers(&batches), [2400, 1700, 1000, 300]);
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

        let password = Some(PASSWORD.to_vec());
        let table = PostgresTable::open(reference, password, false, MAX_CONNECTIONS)
            .await
            .unwrap();
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains("connection closed"), "{error}");
        proxy.await.unwrap();
    }
}
