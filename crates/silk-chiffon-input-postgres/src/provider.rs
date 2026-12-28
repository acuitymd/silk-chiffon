//! The DataFusion table for a Postgres source.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::{
    catalog::{Session as DataFusionSession, TableProvider},
    common::{internal_datafusion_err, project_schema},
    datasource::TableType,
    logical_expr::{Expr, TableProviderFilterPushDown},
    physical_plan::ExecutionPlan,
};
use tokio_postgres::SimpleQueryMessage;

use crate::{
    describe::{DescribedSource, describe},
    execution::{PostgresReadExec, external_error},
    limit::ConnectionLimit,
    pushdown::condition,
    reference::PostgresReference,
    session::Session,
    snapshot::{SourceSnapshot, prepare_to_read},
    tasks::Tasks,
};

/// How long a source waits for its lock when the command already has others, which could be what the
/// session that blocks it waits for.
const LOCK_LIMIT: Duration = Duration::from_secs(30);

/// A table or query.
pub(crate) struct PostgresTable {
    pub(crate) source: DescribedSource,
    snapshot: Arc<SourceSnapshot>,
    first_session_has_a_scan: AtomicBool,
}

impl PostgresTable {
    /// Connects and describes the source.
    pub(crate) async fn open(
        reference: PostgresReference,
        password: Option<Vec<u8>>,
        enable_row_security: bool,
        limit: ConnectionLimit,
    ) -> Result<Self> {
        let snapshot =
            SourceSnapshot::open(reference, password, enable_row_security, limit).await?;
        // one of them is the first session of this source
        let lock_limit = (snapshot.limit.open_connections() > 1).then_some(LOCK_LIMIT);
        let source = describe(
            &snapshot.first_session,
            &snapshot.reference.source,
            lock_limit,
        )
        .await?;
        Ok(Self {
            source,
            snapshot: Arc::new(snapshot),
            first_session_has_a_scan: AtomicBool::new(false),
        })
    }

    /// Plans the statements of a scan.
    ///
    /// If Postgres would use an index to find the rows that meet `conditions`, one statement reads them.
    /// Every page range would otherwise search the index for all of them.
    async fn tasks(&self, columns: &[usize], conditions: &[String]) -> Result<Tasks> {
        let source = &self.snapshot.reference.source;
        let tasks = Tasks::plan(source, &self.source, columns, conditions);
        if tasks.count() > 1 && !conditions.is_empty() {
            let whole = tasks.whole();
            if !self.scans_sequentially(&whole).await? {
                return Ok(Tasks::Whole(whole));
            }
        }
        Ok(tasks)
    }

    /// Returns whether Postgres would read all pages of the table for `select`.
    async fn scans_sequentially(&self, select: &str) -> Result<bool> {
        let explain = format!("EXPLAIN (FORMAT JSON) {select}");
        let session = &self.snapshot.first_session;
        let messages = session
            .run(session.client.simple_query(&explain))
            .await
            .context("cannot plan the read from Postgres")?;
        // A parallel scan has the same type, below a Gather node. A literal in the plan cannot contain
        // this text, because its quotes are escaped.
        let sequential = r#""Node Type": "Seq Scan""#;
        Ok(messages.iter().any(|message| {
            matches!(message, SimpleQueryMessage::Row(row)
                if row.get(0).is_some_and(|plan| plan.contains(sequential)))
        }))
    }

    /// Returns the session of the first partition.
    ///
    /// Every scan gets one before anything is read, so that no scan has to wait for another one.
    async fn session(&self, tasks: &Tasks) -> Result<Arc<Session>> {
        // a connection runs one COPY at a time, and a plan can read its scans in any order
        if self.first_session_has_a_scan.swap(true, Ordering::Relaxed) {
            return Ok(Arc::new(self.snapshot.open_needed(tasks).await?));
        }
        let session = &self.snapshot.first_session;
        prepare_to_read(session, tasks).await?;
        Ok(Arc::clone(session))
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
        filters: &[Expr],
        // DataFusion applies the limit after the partitions are merged, and then drops their streams
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let fields = self.source.schema.fields();
        let columns = projection.map_or_else(|| (0..fields.len()).collect(), <[usize]>::to_vec);
        self.source.check_types(projection)?;
        // leaving a filter out would return too many rows
        let conditions = filters
            .iter()
            .map(|filter| condition(filter, &self.source))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| internal_datafusion_err!("Postgres cannot apply one of the filters"))?;
        let tasks = self
            .tasks(&columns, &conditions)
            .await
            .map_err(external_error)?;
        let partitions = tasks
            .count()
            .min(self.snapshot.limit.max())
            .min(state.config().target_partitions());
        let session = self.session(&tasks).await.map_err(external_error)?;
        // The other partitions, and later rounds of a recursive query, can connect when the first session is
        // already reading or its COPY was canceled.
        self.snapshot.export().await.map_err(external_error)?;
        let types = columns
            .iter()
            .map(|index| self.source.types[*index].clone());
        Ok(Arc::new(PostgresReadExec::new(
            session,
            Arc::clone(&self.snapshot),
            partitions,
            tasks,
            project_schema(&self.source.schema, projection)?,
            types.collect(),
            conditions.len(),
        )))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        let support = filters
            .iter()
            .map(|filter| match condition(filter, &self.source) {
                Some(_) => TableProviderFilterPushDown::Exact,
                None => TableProviderFilterPushDown::Unsupported,
            });
        Ok(support.collect())
    }
}

// the password stays out
impl fmt::Debug for PostgresTable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresTable")
            .field("reference", &self.snapshot.reference)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use arrow::{
        array::{Array, ArrayRef, AsArray, RecordBatch},
        datatypes::{DataType, Int32Type, Int64Type},
        util::display::array_value_to_string,
    };
    use datafusion::{
        common::DataFusionError,
        datasource::MemTable,
        execution::{SendableRecordBatchStream, runtime_env::RuntimeEnvBuilder},
        physical_plan::{
            ExecutionPlanProperties, displayable, execute_stream, execution_plan::reset_plan_states,
        },
        prelude::{DataFrame, SessionConfig, SessionContext},
    };
    use futures::{StreamExt, TryStreamExt};
    use rand::{RngExt, SeedableRng, rngs::SmallRng, seq::IndexedRandom};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional},
        net::{TcpListener, TcpStream},
        task::JoinHandle,
        time::{sleep, timeout},
    };
    use tokio_postgres::Client;

    use super::*;
    use crate::{
        execution::BATCH_BYTES,
        tasks::TaskQueue,
        test_postgres::{
            PASSWORD, connect, connect_to_standby, create_schema, reference, standby_port,
        },
        unsupported::reject_unsupported_types,
    };

    fn limit(max: usize) -> ConnectionLimit {
        ConnectionLimit::new(NonZeroUsize::new(max).unwrap())
    }

    async fn open(suffix: &str, query: Option<&str>) -> Result<PostgresTable> {
        open_as("postgres", suffix, query).await
    }

    async fn open_as(user: &str, suffix: &str, query: Option<&str>) -> Result<PostgresTable> {
        open_reference(reference(user, "127.0.0.1", suffix, query)).await
    }

    async fn open_reference(reference: PostgresReference) -> Result<PostgresTable> {
        let password = Some(PASSWORD.to_vec());
        PostgresTable::open(reference, password, false, limit(4)).await
    }

    /// Opens the `orders` of `schema`. Its connections have the name of the schema.
    async fn open_orders(schema: &str, limit: &ConnectionLimit) -> PostgresTable {
        let suffix = format!("/{schema}/orders?options=-c%20application_name%3D{schema}");
        let reference = reference("postgres", "127.0.0.1", &suffix, None);
        let password = Some(PASSWORD.to_vec());
        PostgresTable::open(reference, password, false, limit.clone())
            .await
            .unwrap()
    }

    /// Returns a subquery that counts the connections with the name `application`.
    fn connections(application: &str) -> String {
        format!("(SELECT count(*) FROM pg_stat_activity WHERE application_name = '{application}')")
    }

    /// Plans `sql`, in which `data` is the table, as it is in `--query`.
    async fn plan(
        context: &SessionContext,
        table: PostgresTable,
        sql: &str,
    ) -> datafusion::common::Result<DataFrame> {
        reject_unsupported_types(context, &table);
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
        timeout(Duration::from_secs(30), poll)
            .await
            .unwrap_or_else(|_| panic!("still false after 30 seconds: {condition}"));
    }

    /// Runs `change` on the `orders` of `schema` in another session, which has to wait for the one that
    /// described the table.
    async fn change_that_waits(
        admin: &Client,
        schema: &str,
        change: &'static str,
    ) -> JoinHandle<()> {
        let other = create_schema(&format!("{schema}_other")).await;
        let search_path = format!("SET search_path = {schema}");
        other.batch_execute(&search_path).await.unwrap();
        let change = tokio::spawn(async move { other.batch_execute(change).await.unwrap() });
        let waits = format!(
            "EXISTS (
                SELECT FROM pg_locks
                WHERE relation = '{schema}.orders'::regclass AND NOT granted
            )"
        );
        wait_until(admin, &waits).await;
        change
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
    async fn a_field_can_be_as_large_as_a_batch() {
        let sizes = [BATCH_BYTES - 1, BATCH_BYTES, 1, BATCH_BYTES + 1, 1];
        let rows = sizes.map(|size| format!("({size})")).join(", ");
        let query = format!("SELECT repeat('x', size) AS note FROM (VALUES {rows}) AS t (size)");
        let table = open("", Some(&query)).await.unwrap();
        let batches = read(table, "SELECT * FROM data").await.unwrap();
        let actual = batches
            .iter()
            .flat_map(|batch| batch["note"].as_string::<i32>().iter())
            .map(|note| note.unwrap().len())
            .collect::<Vec<_>>();
        assert_eq!(actual, sizes);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_first_values_that_arrow_cannot_hold_are_errors() {
        let timestamp = "a timestamp is outside Arrow's range";
        let infinite_timestamp = "an infinite timestamp has no Arrow equivalent";
        let interval = "an interval is outside Arrow's range";
        for (value, expected) in [
            ("date '-infinity'", "an infinite date has no Arrow"),
            ("time '24:00:00'", "the time 24:00:00 is outside Arrow's"),
            ("timestamp '294247-01-10 04:00:54.775808'", timestamp),
            ("timestamptz '294247-01-10 04:00:54.775808+00'", timestamp),
            ("timestamp 'infinity'", infinite_timestamp),
            ("timestamptz '-infinity'", infinite_timestamp),
            ("interval '2562047:47:16.854776'", interval),
            ("interval '-2562047:47:16.854776'", interval),
            ("numeric '1e38'", "a value does not fit in decimal(76, 38)"),
            ("numeric '-1e38'", "a value does not fit in decimal(76, 38)"),
            ("numeric '1e-39'", "a value does not fit in decimal(76, 38)"),
            ("numeric 'NaN'", "NaN does not fit in decimal(76, 38)"),
            (
                "'1e26'::numeric(100,50)",
                "a value does not fit in decimal(76, 50)",
            ),
            (
                "'1'::numeric(1000,500)",
                "a value does not fit in decimal(76, 76)",
            ),
            (
                "'1e-77'::numeric(1000,500)",
                "a value does not fit in decimal(76, 76)",
            ),
            (
                "ARRAY[ARRAY[1]]",
                "arrays with more than one dimension are not supported",
            ),
            (
                "ARRAY[1, 'NaN', NULL]::numeric[]",
                "NaN does not fit in decimal(76, 38)",
            ),
            ("ARRAY[NULL, time '24:00:00']", "the time 24:00:00"),
        ] {
            let query = format!("SELECT {value} AS value");
            let table = open("", Some(&query)).await.unwrap();
            let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
            let expected = format!(r#"cannot decode column "value": {expected}"#);
            assert!(error.contains(&expected), "{value}: {error}");
        }
    }

    /// Values of unsupported types, and the text that a cast returns for them.
    const CASTS: &[(&str, &str)] = &[
        ("money '1234.5'", "$1,234.50"),
        ("timetz '12:34:56.789+02'", "12:34:56.789+02"),
        ("bit(3) '101'", "101"),
        ("varbit '10101'", "10101"),
        ("xml '<a b=\"1\">é</a>'", "<a b=\"1\">é</a>"),
        ("oid '4294967295'", "4294967295"),
        ("tsvector 'fat:2 cat:1'", "'cat':1 'fat':2"),
        ("tsquery 'fat & cat'", "'fat' & 'cat'"),
        ("int4range '(1,9]'", "[2,10)"),
        (
            "tstzrange '[2024-02-29 12:00+00,)'",
            "[\"2024-02-29 12:00:00+00\",)",
        ),
        ("int4multirange '{[1,3),[5,8)}'", "{[1,3),[5,8)}"),
        ("point '(1,2.5)'", "(1,2.5)"),
        ("box '(3,4),(1,2)'", "(3,4),(1,2)"),
        ("polygon '((0,0),(1,0),(1,1))'", "((0,0),(1,0),(1,1))"),
        ("pg_lsn '16/B374D848'", "16/B374D848"),
        ("\"char\" 'x'", "x"),
        ("ROW(1, 'a b', NULL)", "(1,\"a b\",)"),
        ("ARRAY[point '(1,2.5)', NULL]", "{\"(1,2.5)\",NULL}"),
        // the cast of a single address adds a prefix that `psql` does not show, except in an array
        ("inet '192.168.0.1'", "192.168.0.1/32"),
        ("inet '192.168.0.1/24'", "192.168.0.1/24"),
        ("inet '::ffff:1.2.3.4'", "::ffff:1.2.3.4/128"),
        ("ARRAY[inet '192.168.0.1']", "{192.168.0.1}"),
        ("cidr '10.0.0.0/8'", "10.0.0.0/8"),
        ("macaddr '08-00-2B-01-02-03'", "08:00:2b:01:02:03"),
        ("macaddr8 '08002b0102030405'", "08:00:2b:01:02:03:04:05"),
    ];

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_cast_in_the_error_of_an_unsupported_type_returns_its_text() {
        for (value, expected) in CASTS {
            let query = format!("SELECT {value} AS value");
            let table = open("", Some(&query)).await.unwrap();
            // without `reject_unsupported_types`, so this is the error of `scan`
            let data = SessionContext::new().read_table(Arc::new(table)).unwrap();
            let error = message(data.collect().await.expect_err(value));
            let (_, cast) = error.rsplit_once("for example ").expect(value);

            let query = format!("SELECT {cast} AS value FROM ({query}) AS sample");
            let table = open("", Some(&query)).await.unwrap();
            let batches = read(table, "SELECT * FROM data").await.unwrap();
            assert_eq!(batches[0]["value"].as_string::<i32>().value(0), *expected);
        }
    }

    /// Creates `hosts` with two columns of an unsupported type, and returns it as a table and as a query.
    async fn create_hosts(schema: &str) -> [(String, Option<String>); 2] {
        let admin = create_schema(schema).await;
        let sql = "
            CREATE TABLE hosts (id bigint PRIMARY KEY, address inet, name text, gateway inet NOT NULL);
            INSERT INTO hosts VALUES
                (1, '10.0.0.1', 'a', '10.0.0.9'), (2, NULL, 'b', '10.0.0.9'), (3, '10.0.0.3', NULL, '::1');
        ";
        admin.batch_execute(sql).await.unwrap();
        [
            (format!("/{schema}/hosts"), None),
            (String::new(), Some(format!("TABLE {schema}.hosts"))),
        ]
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_source_can_be_read_without_its_unsupported_columns() {
        for (suffix, query) in create_hosts("without_unsupported").await {
            for (sql, columns, expected) in [
                ("SELECT id FROM data", vec!["id"], vec![1, 2, 3]),
                (
                    "SELECT * EXCLUDE (address, gateway) FROM data",
                    vec!["id", "name"],
                    vec![1, 2, 3],
                ),
                (
                    "SELECT id FROM (SELECT * FROM data) WHERE name IS NOT NULL",
                    vec!["id"],
                    vec![1, 2],
                ),
                ("SELECT count(*) FROM data", vec!["count(*)"], vec![3]),
                (
                    "SELECT a.id FROM data AS a JOIN data AS b ON a.id = b.id + 1",
                    vec!["id"],
                    vec![2, 3],
                ),
                (
                    "SELECT id FROM data AS a
                    WHERE EXISTS (SELECT * FROM data AS b WHERE b.id = a.id + 1)",
                    vec!["id"],
                    vec![1, 2],
                ),
                (
                    "SELECT (SELECT max(b.id) FROM data AS b WHERE b.id = a.id) AS id FROM data AS a",
                    vec!["id"],
                    vec![1, 2, 3],
                ),
                (
                    "SELECT b.id FROM data AS a, LATERAL (SELECT * FROM data WHERE id = a.id + 1) AS b",
                    vec!["id"],
                    vec![2, 3],
                ),
            ] {
                let table = open(&suffix, query.as_deref()).await.unwrap();
                let batches = read(table, sql).await;
                let batches = batches.unwrap_or_else(|error| panic!("{sql}: {error}"));
                let schema = batches[0].schema();
                let names = schema.fields().iter().map(|field| field.name());
                assert_eq!(names.collect::<Vec<_>>(), columns, "{sql}");
                let mut numbers = numbers(&batches);
                numbers.sort_unstable();
                assert_eq!(numbers, expected, "{sql}");
            }
        }
    }

    /// Returns the error of a query that fails before it reads a row.
    async fn planning_error(suffix: &str, query: Option<&str>, sql: &str) -> String {
        let table = open(suffix, query).await.unwrap();
        let frame = plan(&SessionContext::new(), table, sql).await;
        let frame = frame.unwrap_or_else(|error| panic!("{sql}: {error}"));
        message(frame.create_physical_plan().await.expect_err(sql))
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn using_an_unsupported_column_is_an_error() {
        for (suffix, query) in create_hosts("using_unsupported").await {
            for sql in [
                "SELECT * FROM data",
                "SELECT * EXCLUDE (gateway) FROM data",
                "SELECT address AS id FROM data",
                "SELECT id, lower(address) FROM data",
                "SELECT address + 1, address[1], address.street FROM data",
                "SELECT id FROM data WHERE address = '10.0.0.1'",
                "SELECT id FROM data WHERE address IS NULL",
                "SELECT id FROM data WHERE address IS NOT NULL",
                "SELECT count(address) FROM data",
                "SELECT count(DISTINCT address) FROM data",
                "SELECT id FROM data GROUP BY id, address",
                "SELECT id FROM data ORDER BY address",
                "SELECT a.id FROM data AS a JOIN data AS b ON a.address = b.address",
                "SELECT id FROM data NATURAL JOIN (SELECT * FROM data) AS b",
                "SELECT id FROM data WHERE id IN (SELECT id FROM data WHERE address = '10.0.0.1')",
                "SELECT (SELECT max(address) FROM data)",
                // DataFusion reads nothing for these, and the output would have the column anyway
                "SELECT * FROM data LIMIT 0",
                "SELECT address FROM data WHERE false",
                "SELECT max(address) FROM data WHERE false",
                "SELECT a.id, b.address FROM data AS a LEFT JOIN data AS b ON false",
                // these return the type of the column
                "DESCRIBE data",
                "DESCRIBE SELECT address FROM data",
                "SHOW COLUMNS FROM data",
                "SELECT arrow_typeof(address) FROM data",
            ] {
                let error = planning_error(&suffix, query.as_deref(), sql).await;
                let expected = "column \"address\" has the unsupported type inet; \
                    cast it in --postgres-query, for example \"address\"::text";
                assert!(error.contains(expected), "{sql}: {error}");
            }

            // this one is NOT NULL, so an answer would not need its values
            for sql in [
                "SELECT count(gateway) FROM data",
                "SELECT id FROM data WHERE gateway IS NOT NULL",
            ] {
                let error = planning_error(&suffix, query.as_deref(), sql).await;
                let expected = r#"column "gateway" has the unsupported type inet"#;
                assert!(error.contains(expected), "{sql}: {error}");
            }

            // DataFusion rejects this one itself, and the README has its message
            let table = open(&suffix, query.as_deref()).await.unwrap();
            let sum = "SELECT sum(address) FROM data";
            let error = message(read(table, sum).await.expect_err(sum));
            assert!(error.contains("SUM not supported for Null"), "{error}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_table_can_have_1600_columns_or_none() {
        let admin = create_schema("column_counts").await;
        let names = (1..=1600).map(|n| format!("c{n} int")).collect::<Vec<_>>();
        let values = (1..=1600).map(|n| format!("id * {n}")).collect::<Vec<_>>();
        let sql = format!(
            "CREATE TABLE wide ({});
            INSERT INTO wide SELECT {} FROM generate_series(1, 3) AS id;
            CREATE TABLE no_columns ();
            INSERT INTO no_columns SELECT FROM generate_series(1, 3);",
            names.join(", "),
            values.join(", "),
        );
        admin.batch_execute(&sql).await.unwrap();

        let table = open("/column_counts/wide", None).await.unwrap();
        let batches = read(table, "SELECT * FROM data").await.unwrap();
        let [batch] = batches.as_slice() else {
            panic!("expected one batch, got {}", batches.len());
        };
        assert_eq!(batch.num_columns(), 1600);
        for (column, n) in batch.columns().iter().zip(1..) {
            assert_eq!(
                column.as_primitive::<Int32Type>().values(),
                &[n, 2 * n, 3 * n]
            );
        }

        let query = Some("SELECT FROM column_counts.no_columns");
        for (suffix, query) in [("/column_counts/no_columns", None), ("", query)] {
            let table = open(suffix, query).await.unwrap();
            let batches = read(table, "SELECT * FROM data").await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        }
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

        let truncate = change_that_waits(&admin, "waiting_change", "TRUNCATE orders").await;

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
    async fn another_session_has_the_settings_that_it_needs() {
        let admin = create_schema("other_settings").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        // the URL's timeout replaces the one that the session had while it locked the table
        let suffix = "/other_settings/orders?options=-c%20lock_timeout%3D7s";
        let table = open(suffix, None).await.unwrap();
        let queue = TaskQueue::new(tasks(&table));
        let session = table.snapshot.open_extra(&queue).await.unwrap().unwrap();
        for (setting, expected) in [
            ("lock_timeout", "7s"),
            ("max_parallel_workers_per_gather", "0"),
        ] {
            let sql = format!("SHOW {setting}");
            let row = session.client.query_one(&sql, &[]).await.unwrap();
            assert_eq!(row.get::<_, &str>(0), expected, "{setting}");
        }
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

    /// Returns the tasks that read every column and row of `table`.
    fn tasks(table: &PostgresTable) -> Tasks {
        let columns = (0..table.source.types.len()).collect::<Vec<_>>();
        let source = &table.snapshot.reference.source;
        Tasks::plan(source, &table.source, &columns, &[])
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

    async fn next_batch(stream: &mut SendableRecordBatchStream) -> Option<RecordBatch> {
        timeout(Duration::from_secs(30), stream.try_next())
            .await
            .expect("no batch after 30 seconds")
            .unwrap()
    }

    /// Reads the first batch of every partition, starting with the last one.
    ///
    /// If a batch is smaller than a task, every partition is then in the middle of its own task.
    async fn start_partitions(
        plan: &Arc<dyn ExecutionPlan>,
        context: &SessionContext,
    ) -> (Vec<SendableRecordBatchStream>, Vec<RecordBatch>) {
        let mut streams = (0..plan.output_partitioning().partition_count())
            .map(|partition| plan.execute(partition, context.task_ctx()).unwrap())
            .collect::<Vec<_>>();
        let mut batches = Vec::new();
        for stream in streams.iter_mut().rev() {
            let batch = next_batch(stream).await;
            batches.push(batch.expect("a partition has no rows"));
        }
        (streams, batches)
    }

    /// Adds the remaining rows of every stream to `batches`.
    async fn finish(streams: &mut [SendableRecordBatchStream], batches: &mut Vec<RecordBatch>) {
        for stream in streams {
            while let Some(batch) = next_batch(stream).await {
                batches.push(batch);
            }
        }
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
        let before_the_scan = "
            INSERT INTO orders SELECT id, 'new' FROM generate_series(2501, 5000) AS id;
            UPDATE orders SET note = 'changed' WHERE id % 3 = 0;
            DELETE FROM orders WHERE id % 3 = 1;
        ";
        admin.batch_execute(before_the_scan).await.unwrap();
        let (plan, context) = plan_all(table, partitions(8).with_batch_size(100)).await;
        assert_eq!(plan.output_partitioning().partition_count(), 3);
        let before_the_others_connect = "UPDATE orders SET note = 'changed again', id = -id";
        admin
            .batch_execute(before_the_others_connect)
            .await
            .unwrap();

        let (mut streams, mut batches) = start_partitions(&plan, &context).await;
        admin.batch_execute("DELETE FROM orders").await.unwrap();
        finish(&mut streams, &mut batches).await;
        assert_all_orders(&batches);
    }

    /// Types whose values can be large, with the SQL that makes a value from the text `big`, and the SQL
    /// that prints the value.
    const LARGE_TYPES: [(&str, &str, &str); 4] = [
        ("text", "big", "value"),
        ("bytea", "convert_to(big, 'UTF8')", "encode(value, 'hex')"),
        ("jsonb", "jsonb_build_object('big', big)", "value::text"),
        (
            "text[]",
            "ARRAY[big, NULL, 'small']",
            "array_to_string(value, ',', 'NULL')",
        ),
    ];

    /// How Postgres can store large values, with the result of `pg_column_compression` for them.
    const LARGE_STORAGE: [(&str, Option<&str>); 3] = [
        ("STORAGE EXTERNAL", None),
        ("COMPRESSION pglz", Some("pglz")),
        ("COMPRESSION lz4", Some("lz4")),
    ];

    /// Prints the values as the SQL in `LARGE_TYPES` does.
    fn print_large(array: &ArrayRef) -> Vec<Option<String>> {
        let print = |row| match array.data_type() {
            DataType::List(_) => {
                let items = array.as_list::<i32>().value(row);
                let items = items.as_string::<i32>().iter();
                let items = items.map(|item| item.unwrap_or("NULL"));
                items.collect::<Vec<_>>().join(",")
            }
            _ => array_value_to_string(array, row).unwrap(),
        };
        (0..array.len())
            .map(|row| array.is_valid(row).then(|| print(row)))
            .collect()
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn values_in_toast_are_complete_although_another_session_replaces_them() {
        let columns = LARGE_STORAGE.map(|storage| LARGE_TYPES.map(|large| (storage, large)));
        let columns = columns.as_flattened();
        let list = |sql: &dyn Fn(usize) -> String| {
            let sql = (0..columns.len()).map(sql).collect::<Vec<_>>();
            sql.join(", ")
        };
        let replace = |seed| {
            let values = list(&|index| {
                let (_, (_, value, _)) = columns[index];
                format!("c{index} = (SELECT {value} FROM big('{seed}-{index}-' || id) AS big)")
            });
            format!("UPDATE orders SET {values} WHERE id % 10 = 0")
        };

        // Random digits that appear twice, so 4 kB compress to more than the 2 kB that a row can have in
        // the table. pglz stores a value uncompressed if nothing repeats in its first 1,024 bytes.
        let admin = create_schema("toast").await;
        let sql = format!(
            "
            CREATE FUNCTION big(seed text) RETURNS text LANGUAGE sql AS $$
                SELECT repeat('-', 64) || repeat(string_agg(md5(seed || n), '' ORDER BY n), 2)
                FROM generate_series(1, 70) AS n
            $$;
            CREATE TABLE orders (id int, padding text, {})
                WITH (fillfactor = 10, autovacuum_enabled = off);
            ALTER TABLE orders ALTER padding SET STORAGE PLAIN, {};
            INSERT INTO orders (id, padding)
                SELECT id, repeat('x', 500) FROM generate_series(1, 2500) AS id;
            {};
            ",
            list(&|index| format!("c{index} {}", columns[index].1.0)),
            list(&|index| format!("ALTER c{index} SET {}", columns[index].0.0)),
            replace("old"),
        );
        admin.batch_execute(&sql).await.unwrap();

        let sql =
            "SELECT reltoastrelid::regclass::text FROM pg_class WHERE oid = 'orders'::regclass";
        let toast = admin.query_one(sql, &[]).await.unwrap();
        let sql = format!(
            "SELECT count(DISTINCT chunk_id) FROM {}",
            toast.get::<_, &str>(0)
        );
        let outside_the_table = admin.query_one(&sql, &[]).await.unwrap().get::<_, i64>(0);
        assert_eq!(outside_the_table, 250 * 12);
        for (index, ((_, compression), _)) in columns.iter().enumerate() {
            let sql = format!(
                "SELECT DISTINCT pg_column_compression(c{index}) FROM orders WHERE id % 10 = 0"
            );
            let row = admin.query_one(&sql, &[]).await.unwrap();
            assert_eq!(row.get::<_, Option<&str>>(0), *compression, "c{index}");
        }

        let printed = list(&|index| {
            let (_, (_, _, print)) = columns[index];
            format!("(SELECT {print} FROM (SELECT c{index} AS value) AS large)")
        });
        let sql = format!("SELECT id, ARRAY[{printed}] FROM orders ORDER BY id");
        let rows = admin.query(&sql, &[]).await.unwrap();
        let expected = rows.iter().map(|row| (row.get(0), row.get(1)));
        let expected = expected.collect::<Vec<(i32, Vec<Option<String>>)>>();

        let table = open("/toast/orders", None).await.unwrap();
        admin.batch_execute(&replace("new")).await.unwrap();
        admin.batch_execute("VACUUM orders").await.unwrap();
        let (plan, context) = plan_all(table, partitions(8).with_batch_size(100)).await;
        assert_eq!(plan.output_partitioning().partition_count(), 3);
        let (mut streams, mut batches) = start_partitions(&plan, &context).await;
        admin.batch_execute(&replace("newest")).await.unwrap();
        admin.batch_execute("VACUUM orders").await.unwrap();
        finish(&mut streams, &mut batches).await;

        let mut actual = Vec::new();
        for batch in batches {
            let columns = batch.columns()[2..].iter().map(print_large);
            let columns = columns.collect::<Vec<_>>();
            for (row, id) in batch["id"]
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .enumerate()
            {
                let values = columns.iter().map(|column| column[row].clone());
                actual.push((*id, values.collect::<Vec<_>>()));
            }
        }
        actual.sort_unstable();
        assert_eq!(actual.len(), 2500);
        for ((id, actual), (expected_id, expected)) in actual.iter().zip(&expected) {
            assert_eq!(id, expected_id);
            for (index, (actual, expected)) in actual.iter().zip(expected).enumerate() {
                assert!(actual == expected, "c{index} of row {id} has another value");
            }
        }
    }

    /// Opens the `orders` of `schema` on the standby.
    async fn open_on_standby(schema: &str) -> PostgresTable {
        let path = format!("/{schema}/orders");
        let mut reference = reference("postgres", "127.0.0.1", &path, None);
        reference.port = standby_port();
        open_reference(reference).await.unwrap()
    }

    /// Runs `sql` on the server, and waits until the standby has its changes too.
    async fn change_standby(admin: &Client, standby: &Client, sql: &str) {
        admin.batch_execute(sql).await.unwrap();
        let position = "SELECT pg_current_wal_lsn()::text";
        let position = admin.query_one(position, &[]).await.unwrap();
        let position = position.get::<_, &str>(0);
        wait_until(
            standby,
            &format!("pg_last_wal_replay_lsn() >= '{position}'"),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn every_connection_to_a_standby_reads_the_rows_of_the_same_snapshot() {
        let admin = create_schema("standby_snapshot").await;
        let standby = connect_to_standby().await;
        change_standby(&admin, &standby, THREE_TASKS).await;

        let table = open_on_standby("standby_snapshot").await;
        let changes = "
            INSERT INTO orders SELECT id, 'new' FROM generate_series(2501, 5000) AS id;
            DELETE FROM orders WHERE id % 3 = 1;
        ";
        change_standby(&admin, &standby, changes).await;
        let (plan, context) = plan_all(table, partitions(8).with_batch_size(100)).await;
        assert_eq!(plan.output_partitioning().partition_count(), 3);
        let (mut streams, mut batches) = start_partitions(&plan, &context).await;
        finish(&mut streams, &mut batches).await;
        assert_all_orders(&batches);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_table_that_is_filled_again_has_its_new_rows_on_a_standby() {
        let admin = create_schema("standby_truncate").await;
        let standby = connect_to_standby().await;
        let sql = "CREATE TABLE orders AS SELECT generate_series(1, 10)::bigint AS id";
        change_standby(&admin, &standby, sql).await;

        let sql = "BEGIN; TRUNCATE orders; INSERT INTO orders VALUES (7)";
        admin.batch_execute(sql).await.unwrap();
        let has_lock = |granted| {
            format!(
                "EXISTS (
                    SELECT FROM pg_locks
                    WHERE relation = 'standby_truncate.orders'::regclass AND granted = {granted}
                )"
            )
        };
        wait_until(&standby, &has_lock(true)).await;
        let commit_when_the_read_waits = async {
            wait_until(&standby, &has_lock(false)).await;
            admin.batch_execute("COMMIT").await.unwrap();
        };
        let table = open_on_standby("standby_truncate");
        let (table, ()) = tokio::join!(table, commit_when_the_read_waits);
        let batches = read(table, "SELECT * FROM data").await.unwrap();
        assert_eq!(numbers(&batches), [7]);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_read_that_a_standby_cancels_is_an_error() {
        let admin = create_schema("standby_conflict").await;
        let standby = connect_to_standby().await;
        change_standby(&admin, &standby, THREE_TASKS).await;

        let table = open_on_standby("standby_conflict").await;
        // the standby waits for the lock of the read, and then cancels it
        change_standby(&admin, &standby, "TRUNCATE orders").await;
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains("conflict with recovery"), "{error}");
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
            let reference = reference("postgres", "127.0.0.1", &suffix, None);
            let limit = limit(max_connections);
            let table = PostgresTable::open(reference, Some(PASSWORD.to_vec()), false, limit)
                .await
                .unwrap();
            let config = partitions(target_partitions).with_batch_size(100);
            let (plan, context) = plan_all(table, config).await;
            let partitions = plan.output_partitioning().partition_count();
            assert_eq!(partitions, expected, "{case}");
            let has_connections = |count| format!("{} = {count}", connections(&case));
            // the others connect when their partitions start
            wait_until(&admin, &has_connections(1)).await;

            let (mut streams, mut batches) = start_partitions(&plan, &context).await;
            wait_until(&admin, &has_connections(expected)).await;

            // they close when no task is left
            finish(&mut streams, &mut batches).await;
            wait_until(&admin, &has_connections(1)).await;
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_connection_of_a_partition_is_closed_when_it_returns_its_last_row() {
        let admin = create_schema("last_row").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        let limit = limit(2);
        let table = open_orders("last_row", &limit).await;
        let (plan, context) = plan_all(table, partitions(8).with_batch_size(100)).await;
        let mut stream = plan.execute(1, context.task_ctx()).unwrap();
        let mut rows = 0;
        while rows < 2500 {
            rows += next_batch(&mut stream).await.unwrap().num_rows();
        }
        // nothing asked the stream whether there is another batch
        assert!(limit.add_extra().is_some());
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_partition_that_gets_no_connection_is_empty() {
        let admin = create_schema("no_room").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        let limit = limit(3);
        let table = open_orders("no_room", &limit).await;
        let (plan, context) = plan_all(table, partitions(8)).await;
        assert_eq!(plan.output_partitioning().partition_count(), 3);
        let _other_reads = [limit.add_needed(), limit.add_needed()];

        for partition in [1, 2] {
            let mut stream = plan.execute(partition, context.task_ctx()).unwrap();
            assert!(next_batch(&mut stream).await.is_none(), "{partition}");
        }
        let mut first = [plan.execute(0, context.task_ctx()).unwrap()];
        let mut batches = Vec::new();
        finish(&mut first, &mut batches).await;
        assert_all_orders(&batches);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_read_uses_the_connections_that_another_one_gave_back() {
        let admin = create_schema("given_back").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        let table = open_orders("given_back", &limit(4)).await;
        let context = SessionContext::new_with_config(partitions(8).with_batch_size(100));
        let sql = "SELECT * FROM data";
        plan(&context, table, sql).await.unwrap();
        let (first, _) = physical_plan(&context, sql).await;
        let (second, _) = physical_plan(&context, sql).await;
        context.deregister_table("data").unwrap();
        let has_connections = |count| format!("{} = {count}", connections("given_back"));
        wait_until(&admin, &has_connections(2)).await;

        // the second plan still needs the first connection, which is part of the first plan
        for plan in [first, second] {
            let (mut streams, mut batches) = start_partitions(&plan, &context).await;
            wait_until(&admin, &has_connections(4)).await;
            finish(&mut streams, &mut batches).await;
            assert_all_orders(&batches);
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_partition_can_connect_after_the_first_one_and_the_table_are_gone() {
        let admin = create_schema("first_unused").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let table = open_orders("first_unused", &limit(4)).await;
        let (plan, context) = plan_all(table, partitions(8)).await;
        let first = plan.execute(0, context.task_ctx()).unwrap();
        let mut others =
            [1, 2].map(|partition| plan.execute(partition, context.task_ctx()).unwrap());
        drop((plan, context, first));

        let changes = "UPDATE orders SET note = 'changed', id = -id";
        admin.batch_execute(changes).await.unwrap();
        let mut batches = Vec::new();
        finish(&mut others, &mut batches).await;
        assert!(sorted_ids(&batches) == (1..=2500).collect::<Vec<_>>());
    }

    /// Starts to read the first task of the `orders` of `schema`, and stops while its COPY is running.
    ///
    /// The COPY waits for a lock that `admin` has, so the cancel request always reaches it. Returns when
    /// the transaction of the first session has failed, and the lock is free again.
    async fn stop_the_first_copy(
        admin: &Client,
        schema: &str,
        lock: i32,
    ) -> (Arc<dyn ExecutionPlan>, SessionContext) {
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let sql = format!(
            "
            CREATE POLICY waits ON orders USING (
                CASE WHEN id = 900 THEN pg_advisory_xact_lock_shared({lock}) IS NOT NULL ELSE true END
            );
            ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
            CREATE ROLE {schema}_reader LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA {schema} TO {schema}_reader;
            GRANT SELECT ON orders TO {schema}_reader;
            SELECT pg_advisory_lock({lock});
            "
        );
        admin.batch_execute(&sql).await.unwrap();

        let suffix = format!("/{schema}/orders?options=-c%20application_name%3D{schema}");
        let reference = reference(&format!("{schema}_reader"), "127.0.0.1", &suffix, None);
        let password = Some(PASSWORD.to_vec());
        let table = PostgresTable::open(reference, password, true, limit(4))
            .await
            .unwrap();
        let (plan, context) = plan_all(table, partitions(8).with_batch_size(100)).await;
        let mut first = plan.execute(0, context.task_ctx()).unwrap();
        next_batch(&mut first).await.unwrap();
        drop(first);
        let failed = format!(
            "EXISTS (
                SELECT FROM pg_stat_activity
                WHERE application_name = '{schema}' AND state = 'idle in transaction (aborted)'
            )"
        );
        wait_until(admin, &failed).await;
        let unlock = format!("SELECT pg_advisory_unlock({lock})");
        admin.batch_execute(&unlock).await.unwrap();
        (plan, context)
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_partition_can_connect_after_the_copy_of_the_first_one_was_canceled() {
        let admin = create_schema("first_stopped").await;
        let (plan, context) = stop_the_first_copy(&admin, "first_stopped", 1).await;
        let mut others =
            [1, 2].map(|partition| plan.execute(partition, context.task_ctx()).unwrap());
        let mut batches = Vec::new();
        finish(&mut others, &mut batches).await;
        assert!(sorted_ids(&batches) == (1001..=2500).collect::<Vec<_>>());
    }

    /// DataFusion does this in a recursive query with a `LIMIT` on the table.
    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_plan_can_read_again_after_its_copy_was_canceled() {
        let admin = create_schema("read_again").await;
        let (plan, context) = stop_the_first_copy(&admin, "read_again", 2).await;
        let changes = "UPDATE orders SET note = 'changed', id = -id";
        admin.batch_execute(changes).await.unwrap();

        // the second read gets back the session that the first one opened
        for _ in 0..2 {
            let plan = reset_plan_states(Arc::clone(&plan)).unwrap();
            assert_all_orders(&collect(plan, &context).await);
        }
    }

    /// Plans to read the `orders` of `schema` with two partitions, through a proxy that forwards only the
    /// first connection.
    ///
    /// Returns the plan, its context, and the listener that gets the second connection.
    async fn plan_through_proxy(
        schema: &str,
        limit: &ConnectionLimit,
    ) -> (Arc<dyn ExecutionPlan>, SessionContext, TcpListener) {
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = format!("/{schema}/orders");
        let mut reference = reference("postgres", "127.0.0.1", &path, None);
        let server_port = reference.port;
        reference.port = proxy.local_addr().unwrap().port();
        let forward_first = async {
            let (mut client, _) = proxy.accept().await.unwrap();
            let server = TcpStream::connect(("127.0.0.1", server_port)).await;
            let mut server = server.unwrap();
            tokio::spawn(async move { copy_bidirectional(&mut client, &mut server).await });
        };
        let password = Some(PASSWORD.to_vec());
        let table = PostgresTable::open(reference, password, false, limit.clone());
        let (table, ()) = tokio::join!(table, forward_first);
        let plan = plan_all(table.unwrap(), partitions(2));
        let plan = timeout(Duration::from_secs(30), plan).await;
        let (plan, context) = plan.expect("the plan needs a second connection");
        (plan, context, proxy)
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_dropped_stream_gives_its_connection_back() {
        let admin = create_schema("dropped").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let limit = limit(2);

        // while it reads
        let table = open_orders("dropped", &limit).await;
        let (plan, context) = plan_all(table, partitions(8).with_batch_size(100)).await;
        let mut stream = plan.execute(1, context.task_ctx()).unwrap();
        next_batch(&mut stream).await.unwrap();
        drop(stream);
        // the connection counts until the server ended the COPY
        assert!(limit.add_extra().is_none());
        let has_connections = |count| format!("{} = {count}", connections("dropped"));
        wait_until(&admin, &has_connections(1)).await;
        assert!(limit.add_extra().is_some());
        drop((plan, context));
        wait_until(&admin, &has_connections(0)).await;

        // while it connects
        let (plan, context, proxy) = plan_through_proxy("dropped", &limit).await;
        let mut stream = plan.execute(1, context.task_ctx()).unwrap();
        let (mut connection, _) = tokio::select! {
            _ = next_batch(&mut stream) => panic!("the partition did not connect"),
            connection = proxy.accept() => connection.unwrap(),
        };
        assert!(limit.add_extra().is_none());
        drop(stream);
        assert!(limit.add_extra().is_some());
        let mut sent = Vec::new();
        timeout(Duration::from_secs(30), connection.read_to_end(&mut sent))
            .await
            .expect("the connection is still open")
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_partition_without_a_task_does_not_connect() {
        let admin = create_schema("no_task").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        let (plan, context, _proxy) = plan_through_proxy("no_task", &limit(2)).await;
        let mut streams =
            [0, 1].map(|partition| plan.execute(partition, context.task_ctx()).unwrap());
        // the first partition reads everything, and a connection of the second would get no answer
        let mut batches = Vec::new();
        finish(&mut streams, &mut batches).await;
        assert_all_orders(&batches);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_partition_whose_connection_fails_is_an_error() {
        let admin = create_schema("no_connection").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        let (plan, context, proxy) = plan_through_proxy("no_connection", &limit(2)).await;
        let mut stream = plan.execute(1, context.task_ctx()).unwrap();
        let close_next = async { drop(proxy.accept().await.unwrap()) };
        let read = async { tokio::join!(stream.next(), close_next) };
        let read = timeout(Duration::from_secs(30), read).await;
        let (batch, ()) = read.expect("the read does not end");
        let error = message(batch.unwrap().unwrap_err());
        assert!(error.contains("cannot connect to Postgres"), "{error}");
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
        for (schema, plan_first) in [("change_then_plan", false), ("plan_then_change", true)] {
            let admin = create_schema(schema).await;
            admin.batch_execute(THREE_TASKS).await.unwrap();
            let table = open_orders(schema, &limit(4)).await;
            assert_eq!(tasks(&table).count(), 3);

            let truncate = change_that_waits(&admin, schema, "TRUNCATE orders");
            let plan = plan_all(table, partitions(8));
            let (truncate, (plan, context)) = if plan_first {
                let plan = plan.await;
                (truncate.await, plan)
            } else {
                (truncate.await, plan.await)
            };
            let read = timeout(Duration::from_secs(30), collect(plan, &context));
            let batches = read.await.expect("the read does not end");
            assert_all_orders(&batches);
            drop(context);
            timeout(Duration::from_secs(30), truncate)
                .await
                .expect("the finished read still has its lock")
                .unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_change_to_the_table_waits_until_the_read_ends() {
        for (schema, change) in [
            ("late_alter", "ALTER TABLE orders DROP COLUMN note"),
            ("late_truncate", "TRUNCATE orders"),
            ("late_vacuum", "VACUUM FULL orders"),
        ] {
            let admin = create_schema(schema).await;
            admin.batch_execute(THREE_TASKS).await.unwrap();
            let table = open(&format!("/{schema}/orders"), None).await.unwrap();
            // the third task starts while the change waits
            let (plan, context) = plan_all(table, partitions(2).with_batch_size(100)).await;
            assert_eq!(plan.output_partitioning().partition_count(), 2);
            let mut stream = execute_stream(plan, context.task_ctx()).unwrap();
            let mut batches = vec![stream.next().await.unwrap().unwrap()];
            let change = change_that_waits(&admin, schema, change).await;
            batches.extend(stream.try_collect::<Vec<_>>().await.unwrap());
            assert_all_orders(&batches);
            drop(context);
            timeout(Duration::from_secs(30), change)
                .await
                .unwrap_or_else(|_| panic!("{schema}: the finished read still has its lock"))
                .unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_snapshot_that_cannot_be_imported_is_an_error() {
        let table = open("", Some("SELECT 1 AS id")).await.unwrap();
        let snapshot = &table.snapshot;
        // the server deletes an exported snapshot when the transaction that exported it ends
        snapshot.export().await.unwrap();
        snapshot.first_session.begin_again().await.unwrap();
        let session = snapshot.open_extra(&TaskQueue::new(tasks(&table))).await;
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

        let table = open_as("column_grants_reader", "/column_grants/orders", None);
        let table = table.await.unwrap();
        assert_all_orders(&read(table, "SELECT * FROM data").await.unwrap());
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn an_error_on_one_connection_cancels_the_others() {
        let admin = create_schema("one_error").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        // The second task waits for the lock and then divides by zero. The others sleep until they are
        // canceled.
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
        let reference = reference("one_error_reader", "127.0.0.1", suffix, None);
        let password = Some(PASSWORD.to_vec());
        let table = PostgresTable::open(reference, password, true, limit(4))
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

    /// Plans `sql` like `plan`, and returns the plan and how DataFusion prints it.
    async fn physical_plan(
        context: &SessionContext,
        sql: &str,
    ) -> (Arc<dyn ExecutionPlan>, String) {
        let plan = context.sql(sql).await.unwrap();
        let plan = plan.create_physical_plan().await.unwrap();
        let printed = displayable(plan.as_ref()).indent(false).to_string();
        (plan, printed)
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| batch["id"].as_primitive::<Int32Type>().values())
            .copied()
            .collect()
    }

    fn sorted_ids(batches: &[RecordBatch]) -> Vec<i32> {
        let mut ids = ids(batches);
        ids.sort_unstable();
        ids
    }

    /// The names, types, and values of columns whose comparisons could differ between Postgres and
    /// DataFusion.
    const SAMPLES: [(&str, &str, &[&str]); 17] = [
        ("small", "smallint", &["-32768", "-1", "0", "1", "32767"]),
        (
            "medium",
            "int",
            &["-2147483648", "-1", "0", "1", "2147483647"],
        ),
        (
            "large",
            "bigint",
            &["-9223372036854775807", "-1", "0", "9223372036854775807"],
        ),
        ("flag", "bool", &["true", "false"]),
        (
            "day",
            "date",
            &["0001-01-01", "1969-12-31", "2024-02-29", "9999-12-31"],
        ),
        (
            "created",
            "timestamp",
            &[
                "0001-01-01 00:00:00",
                "1969-12-31 23:59:59.999999",
                "2024-02-29 12:30:00",
                "9999-12-31 23:59:59.999999",
            ],
        ),
        (
            "updated",
            "timestamptz",
            &[
                "0001-01-01 00:00:00+00",
                "2024-02-29 12:30:00+00",
                "2024-02-29 18:00:00.5+00",
                "9999-12-31 23:59:59.999999+00",
            ],
        ),
        (
            "price",
            "numeric(12,2)",
            &["-9999999999.99", "-0.01", "0", "1.5", "9999999999.99"],
        ),
        (
            "total",
            "numeric",
            &[
                "-12345678901234567890123456789012345678.1",
                "0",
                "0.00000000000000000000000000000000000001",
                "1.50",
            ],
        ),
        (
            "ratio",
            "double precision",
            &[
                "CAST('-0' AS double precision)",
                "0.0",
                "1.5",
                "CAST('NaN' AS double precision)",
                "-CAST('NaN' AS double precision)",
            ],
        ),
        ("label", "text", TEXTS),
        ("label_c", "text COLLATE \"C\"", TEXTS),
        ("label_icu", "text COLLATE \"en-x-icu\"", TEXTS),
        ("label_any_case", "text COLLATE any_case", TEXTS),
        ("short", "varchar(5)", TEXTS),
        ("code", "code", TEXTS),
        ("padded", "char(5)", TEXTS),
    ];
    const TEXTS: &[&str] = &[
        "", "a", "A", "a ", "a\\b", "it's", "B", "\u{e9}", "e\u{301}",
    ];

    /// Returns `value` as a literal for Postgres and for DataFusion.
    fn sample_literal(postgres_type: &str, value: &str) -> String {
        match postgres_type {
            "smallint" | "int" | "bigint" | "bool" | "double precision" => value.to_owned(),
            _ => format!("'{}'", value.replace('\'', "''")),
        }
    }

    /// Creates `samples` with one row on each of 2,500 pages, which are three tasks.
    async fn create_samples(admin: &Client, rng: &mut SmallRng) {
        let columns = SAMPLES.map(|(name, postgres_type, _)| format!("{name} {postgres_type}"));
        let rows = (1..=2500)
            .map(|id| {
                let values = SAMPLES.map(|(_, postgres_type, values)| {
                    if rng.random_bool(0.2) {
                        "NULL".to_owned()
                    } else {
                        sample_literal(postgres_type, values.choose(rng).unwrap())
                    }
                });
                format!("({id}, repeat('x', 500), {})", values.join(", "))
            })
            .collect::<Vec<_>>();
        let sql = format!(
            "
            CREATE COLLATION any_case (
                provider = icu, locale = 'und-u-ks-level2', deterministic = false
            );
            CREATE DOMAIN code AS varchar(5);
            CREATE TABLE samples (id int, padding text, {}) WITH (fillfactor = 10);
            INSERT INTO samples VALUES {};
            ",
            columns.join(", "),
            rows.join(", "),
        );
        admin.batch_execute(&sql).await.unwrap();
    }

    fn random_filter(rng: &mut SmallRng, depth: usize) -> String {
        if depth > 0 && rng.random_bool(0.7) {
            let mut operand = || random_filter(rng, depth - 1);
            let (left, right) = (operand(), operand());
            return match rng.random_range(0..3) {
                0 => format!("({left}) AND ({right})"),
                1 => format!("({left}) OR ({right})"),
                _ => format!("NOT ({left})"),
            };
        }
        let (name, postgres_type, values) = *SAMPLES.choose(rng).unwrap();
        let mut literal = || {
            let literal = sample_literal(postgres_type, values.choose(rng).unwrap());
            // DataFusion would read the text in an IN list as nanoseconds, which start in 1677
            match postgres_type {
                "timestamp" => format!("arrow_cast({literal}, 'Timestamp(Microsecond, None)')"),
                "timestamptz" => {
                    format!("arrow_cast({literal}, 'Timestamp(Microsecond, Some(\"UTC\"))')")
                }
                _ => literal,
            }
        };
        let literals = [literal(), literal(), literal(), literal()];
        let not = if rng.random_bool(0.5) { "NOT " } else { "" };
        match rng.random_range(0..6) {
            0 => format!("{name} IS {not}NULL"),
            1 => format!("{name} {not}IN ({})", literals.join(", ")),
            _ => {
                let operators = ["=", "<>", "<", "<=", ">", ">="];
                let operator = operators.choose(rng).unwrap();
                format!("{name} {operator} {}", literals[0])
            }
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_of_random_filters_returns_the_rows_that_datafusion_returns() {
        let seed = rand::random::<u64>();
        let mut rng = SmallRng::seed_from_u64(seed);
        let admin = create_schema("random_filters").await;
        create_samples(&admin, &mut rng).await;

        let unusual_settings =
            "?options=-c%20DateStyle%3DGerman,DMY%20-c%20TimeZone%3DAsia/Kolkata";
        for settings in ["", unusual_settings] {
            let suffix = format!("/random_filters/samples{settings}");
            let table = open(&suffix, None).await.unwrap();
            let context = SessionContext::new();
            let all = plan(&context, table, "SELECT * FROM data").await.unwrap();
            let all = all.collect().await.unwrap();
            let in_memory = MemTable::try_new(all[0].schema(), vec![all]).unwrap();
            context
                .register_table("in_memory", Arc::new(in_memory))
                .unwrap();

            let mut applied_by_postgres = 0;
            for _ in 0..100 {
                let filter = random_filter(&mut rng, 3);
                let sql = format!("SELECT id FROM in_memory WHERE {filter}");
                let expected = context.sql(&sql).await.unwrap().collect().await.unwrap();

                let sql = format!("SELECT id FROM data WHERE {filter}");
                let (plan, printed) = physical_plan(&context, &sql).await;
                let batches = collect(plan, &context).await;
                let (actual, expected) = (sorted_ids(&batches), sorted_ids(&expected));
                assert!(
                    actual == expected,
                    "seed {seed}: {} rows instead of {} for {filter}\n{printed}",
                    actual.len(),
                    expected.len(),
                );
                if printed.contains("PostgresReadExec") && !printed.contains("FilterExec") {
                    applied_by_postgres += 1;
                }
            }
            assert!(
                applied_by_postgres > 20,
                "seed {seed}: {applied_by_postgres}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_needs_access_only_to_the_columns_that_a_plan_uses() {
        let admin = create_schema("some_grants").await;
        let sql = "
            CREATE TABLE orders AS
                SELECT id, id % 2 = 0 AS even, 'hidden' AS note FROM generate_series(1, 4) AS id;
            CREATE ROLE some_grants_reader LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA some_grants TO some_grants_reader;
            GRANT SELECT (id, even) ON orders TO some_grants_reader;
        ";
        admin.batch_execute(sql).await.unwrap();
        let read_as_reader = async |sql| {
            let table = open_as("some_grants_reader", "/some_grants/orders", None).await;
            read(table.unwrap(), sql).await
        };

        for (sql, expected) in [
            ("SELECT count(*) FROM data", 4),
            ("SELECT id::bigint FROM data WHERE even AND id > 2", 4),
            (
                "SELECT sum(a.id) FROM data AS a JOIN data AS b ON a.id = b.id",
                10,
            ),
        ] {
            let batches = read_as_reader(sql).await.unwrap();
            assert_eq!(numbers(&batches), [expected], "{sql}");
        }
        for sql in [
            "SELECT id, note FROM data",
            "SELECT id FROM data WHERE note = 'hidden'",
        ] {
            let error = message(read_as_reader(sql).await.unwrap_err());
            assert!(error.contains("permission denied"), "{sql}: {error}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_of_columns_keeps_the_order_of_a_query() {
        let admin = create_schema("query_order").await;
        let sql = "
            CREATE TABLE orders AS
                SELECT id, id % 7 AS position FROM generate_series(1, 100000) AS id;
        ";
        admin.batch_execute(sql).await.unwrap();

        // these settings make Postgres use several processes for the scan below the sort
        let parallel = "?options=-c%20parallel_setup_cost%3D0%20-c%20parallel_tuple_cost%3D0%20\
                        -c%20min_parallel_table_scan_size%3D0";
        let query = "SELECT * FROM query_order.orders ORDER BY position, id DESC -- newest first";
        let table = open(parallel, Some(query)).await.unwrap();
        let batches = read(table, "SELECT id FROM data").await.unwrap();

        let mut expected = (1..=100_000).collect::<Vec<_>>();
        expected.sort_by_key(|id| (id % 7, -id));
        assert!(ids(&batches) == expected, "the rows are in another order");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_of_a_filter_splits_a_table_unless_postgres_uses_an_index() {
        let admin = create_schema("index_or_split").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();
        let sql = "
            CREATE INDEX ON orders (id);
            ANALYZE orders;
        ";
        admin.batch_execute(sql).await.unwrap();

        let table = open("/index_or_split/orders", None).await.unwrap();
        let context = SessionContext::new_with_config(partitions(8));
        plan(&context, table, "SELECT * FROM data").await.unwrap();
        for (filter, partitions, expected) in [
            ("id = 1234", 1, vec![1234]),
            (
                "id IN (3, 1234, 2400) AND note <> 'hunter2'",
                1,
                vec![3, 1234, 2400],
            ),
            // every row is on its own page, so Postgres reads all pages for these
            ("id = 1234 OR note = 'hunter2'", 3, vec![1234]),
            ("id <= 2499 AND note <> 'hunter2'", 3, (1..=2499).collect()),
        ] {
            let sql = format!("SELECT id FROM data WHERE {filter}");
            let (plan, printed) = physical_plan(&context, &sql).await;
            let actual = plan.output_partitioning().partition_count();
            assert_eq!(actual, partitions, "{filter}: {printed}");
            assert!(!printed.contains("FilterExec"), "{filter}: {printed}");
            let printed = format!("{printed} {plan:?}");
            assert!(!printed.contains("hunter2"), "{printed}");
            let batches = collect(plan, &context).await;
            assert_eq!(sorted_ids(&batches), expected, "{filter}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_limit_applies_to_all_partitions_together() {
        let admin = create_schema("limits").await;
        admin.batch_execute(THREE_TASKS).await.unwrap();

        for (sql, expected) in [
            ("SELECT id FROM data LIMIT 7", 7),
            (
                "SELECT id FROM data WHERE id > 100 LIMIT 1200 OFFSET 5",
                1200,
            ),
            ("SELECT id FROM data WHERE id > 2495 LIMIT 7", 5),
        ] {
            let table = open("/limits/orders", None).await.unwrap();
            let context = SessionContext::new_with_config(partitions(8));
            let data = plan(&context, table, sql).await.unwrap();
            let batches = data.collect().await.unwrap();
            let mut ids = sorted_ids(&batches);
            ids.dedup();
            assert_eq!(ids.len(), expected, "{sql}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_of_a_filter_cannot_break_a_view_or_query() {
        let admin = create_schema("protected_cast").await;
        // Postgres applies a filter on `id` before the condition that protects the cast
        let sql = "
            CREATE TABLE codes AS
                SELECT CASE WHEN n % 2 = 0 THEN n::text ELSE 'none' END AS code
                FROM generate_series(1, 10) AS n;
            CREATE VIEW numbers AS
                SELECT code::int AS id
                FROM codes
                WHERE code IN (SELECT code FROM codes WHERE code <> 'none');
        ";
        admin.batch_execute(sql).await.unwrap();

        let query = Some("SELECT * FROM protected_cast.numbers");
        for (suffix, query) in [("/protected_cast/numbers", None), ("", query)] {
            let table = open(suffix, query).await.unwrap();
            let batches = read(table, "SELECT id FROM data WHERE id > 4").await;
            assert_eq!(sorted_ids(&batches.unwrap()), [6, 8, 10], "{suffix}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_of_a_filter_does_not_reach_another_server() {
        let admin = create_schema("other_server").await;
        // the other server is this one, where the names have a collation that the partition does not
        let sql = "
            CREATE COLLATION any_case (
                provider = icu, locale = 'und-u-ks-level2', deterministic = false
            );
            CREATE TABLE remote (id int, name text COLLATE any_case);
            INSERT INTO remote VALUES (1, 'bob'), (2, 'Bob');
            CREATE EXTENSION postgres_fdw;
            CREATE SERVER other_server FOREIGN DATA WRAPPER postgres_fdw OPTIONS (dbname 'postgres');
            CREATE USER MAPPING FOR postgres SERVER other_server
                OPTIONS (user 'postgres', password 'postgres');
            CREATE TABLE people (id int, name text) PARTITION BY RANGE (id);
            CREATE FOREIGN TABLE some_people PARTITION OF people DEFAULT SERVER other_server
                OPTIONS (schema_name 'other_server', table_name 'remote');
        ";
        admin.batch_execute(sql).await.unwrap();

        for table in ["people", "some_people"] {
            let table = open(&format!("/other_server/{table}"), None).await.unwrap();
            let batches = read(table, "SELECT id FROM data WHERE name = 'bob'").await;
            assert_eq!(sorted_ids(&batches.unwrap()), [1]);
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_of_a_filter_allows_text_that_the_database_cannot_store() {
        let admin = create_schema("latin1").await;
        let sql = "
            CREATE DATABASE latin1 TEMPLATE template0 ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C'
        ";
        admin.batch_execute(sql).await.unwrap();
        let sql = "CREATE TABLE orders AS SELECT 1 AS id, '\u{a3}5'::text AS price";
        let admin = connect("latin1").await;
        admin.batch_execute(sql).await.unwrap();

        let mut reference = reference("postgres", "127.0.0.1", "/public/orders", None);
        reference.database = "latin1".to_owned();
        let table = open_reference(reference).await.unwrap();
        // LATIN1 has no euro sign
        let sql = "SELECT id FROM data WHERE price <> '\u{20ac}5'";
        assert_eq!(sorted_ids(&read(table, sql).await.unwrap()), [1]);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn text_that_is_not_utf_8_names_its_column() {
        let admin = create_schema("sql_ascii").await;
        let sql = "
            CREATE DATABASE sql_ascii TEMPLATE template0 ENCODING 'SQL_ASCII' LC_COLLATE 'C' LC_CTYPE 'C'
        ";
        admin.batch_execute(sql).await.unwrap();
        // 0xe9 is é in LATIN1
        let sql =
            r"CREATE TABLE notes AS SELECT 1 AS id, 'café'::text AS good, E'caf\xe9'::text AS bad";
        let admin = connect("sql_ascii").await;
        admin.batch_execute(sql).await.unwrap();

        let mut reference = reference("postgres", "127.0.0.1", "/public/notes", None);
        reference.database = "sql_ascii".to_owned();
        let table = open_reference(reference.clone()).await.unwrap();
        let batches = read(table, "SELECT good FROM data WHERE good = 'café'")
            .await
            .unwrap();
        assert_eq!(batches[0].column(0).as_string::<i32>().value(0), "café");

        let table = open_reference(reference).await.unwrap();
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains(r#"cannot decode column "bad""#), "{error}");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn pushdown_of_a_filter_skips_rows_with_values_that_arrow_cannot_hold() {
        let admin = create_schema("infinite").await;
        let sql = "
            CREATE TABLE contracts (id int, ends date, price numeric(12,2));
            INSERT INTO contracts VALUES
                (1, '2024-02-29', 5), (2, 'infinity', 5), (3, '2024-02-29', 'NaN');
        ";
        admin.batch_execute(sql).await.unwrap();

        let filter = "ends < '2025-01-01' AND price < 10";
        let table = open("/infinite/contracts", None).await.unwrap();
        let sql = format!("SELECT * FROM data WHERE {filter}");
        assert_eq!(sorted_ids(&read(table, &sql).await.unwrap()), [1]);

        let table = open("/infinite/contracts", None).await.unwrap();
        let sql = "SELECT * FROM data WHERE ends > '2025-01-01'";
        let error = message(read(table, sql).await.unwrap_err());
        assert!(error.contains("infinite date"), "{error}");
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

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn dropping_a_stream_cancels_its_query() {
        let admin = create_schema("cancellation").await;
        let is_sleeping = is_active("slow");
        let mut batches = start_reading("slow", "SELECT 1 AS id FROM pg_sleep(60)").await;
        tokio::select! {
            _ = batches.next() => panic!("the query did not sleep"),
            () = wait_until(&admin, &is_sleeping) => {}
        }
        drop(batches);
        wait_until(&admin, &format!("NOT {is_sleeping}")).await;

        // the server waits until more rows are read
        let endless = "SELECT generate_series(1, 1000000000000) AS id";
        let mut batches = start_reading("endless", endless).await;
        batches.next().await.unwrap().unwrap();
        wait_until(&admin, &is_active("endless")).await;
        drop(batches);
        wait_until(&admin, &format!("NOT {}", is_active("endless"))).await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_settings_of_a_role_do_not_change_the_result() {
        let admin = create_schema("role_settings").await;
        // the search path finds the tables named like catalogs first, and the role cannot read them
        let sql = r"
            CREATE TABLE pg_class ();
            CREATE TABLE pg_attribute ();
            CREATE TABLE pg_locks ();
            CREATE TABLE samples (
                id int, label text, day date, updated timestamptz, wait interval, ratio float8
            );
            INSERT INTO samples VALUES
                (1, '€\5', '2024-03-04', '2024-03-04 22:00+00', '-1 day 02:03:04', 0.1),
                (2, 'other', '2024-04-03', '2024-03-05 22:00+00', '1 year', 1e-300);
            CREATE ROLE role_settings_reader LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA role_settings TO role_settings_reader;
            GRANT SELECT ON samples TO role_settings_reader;
            ALTER ROLE role_settings_reader SET search_path = role_settings, pg_catalog;
            ALTER ROLE role_settings_reader SET client_encoding = 'LATIN1';
            ALTER ROLE role_settings_reader SET DateStyle = 'German, DMY';
            ALTER ROLE role_settings_reader SET IntervalStyle = 'sql_standard';
            ALTER ROLE role_settings_reader SET TimeZone = 'Asia/Kolkata';
            ALTER ROLE role_settings_reader SET extra_float_digits = -15;
        ";
        admin.batch_execute(sql).await.unwrap();

        let query = Some("SELECT * FROM role_settings.samples");
        let filter = r"
            WHERE label = '€\5'
                AND day = DATE '2024-03-04'
                AND updated < TIMESTAMPTZ '2024-03-05 00:00:00+00'
        ";
        for (suffix, query) in [("/role_settings/samples", None), ("", query)] {
            for (filter, rows) in [("", 2), (filter, 1)] {
                let mut results = Vec::new();
                for user in ["postgres", "role_settings_reader"] {
                    let table = open_as(user, suffix, query).await.unwrap();
                    let sql = format!("SELECT * FROM data {filter} ORDER BY id");
                    results.push(read(table, &sql).await.unwrap());
                }
                assert_eq!(results[0], results[1]);
                assert_eq!(results[0][0].num_rows(), rows, "{filter}");
            }
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_timeouts_of_a_role_stop_a_read_unless_the_url_changes_them() {
        let admin = create_schema("timeouts").await;
        let sql = "
            CREATE ROLE timeouts_reader LOGIN PASSWORD 'postgres';
            ALTER ROLE timeouts_reader SET statement_timeout = '2s';
            ALTER ROLE timeouts_reader SET idle_in_transaction_session_timeout = '2s';
        ";
        admin.batch_execute(sql).await.unwrap();
        let open = async |parameters, query| {
            let table = open_as("timeouts_reader", parameters, Some(query)).await;
            table.unwrap()
        };

        let slow = "SELECT 1::bigint AS id FROM pg_sleep(3)";
        let table = open("", slow).await;
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains("statement timeout"), "{error}");
        let table = open("?options=-c%20statement_timeout%3D0", slow).await;
        let batches = read(table, "SELECT * FROM data").await.unwrap();
        assert_eq!(numbers(&batches), [1]);

        let table = open("", "SELECT 1::bigint AS id").await;
        let closed = "NOT EXISTS (
            SELECT FROM pg_stat_activity WHERE usename = 'timeouts_reader'
        )";
        wait_until(&admin, closed).await;
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        assert!(error.contains("idle-in-transaction timeout"), "{error}");
    }

    /// Forwards one connection to the server, and closes it after the server sent `last_bytes`.
    async fn close_after(last_bytes: &[u8], client: &mut TcpStream, server_port: u16) {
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
                let last = received
                    .windows(last_bytes.len())
                    .position(|bytes| bytes == last_bytes);
                let end = last.map_or(received.len(), |start| start + last_bytes.len());
                to_client.write_all(&received[start..end]).await.unwrap();
                if last.is_some() {
                    break;
                }
            }
        };
        tokio::select! {
            () = forward_rows => {}
            _ = tokio::io::copy(&mut from_client, &mut to_server) => panic!("the client closed first"),
        }
    }

    /// Forwards one connection to the server, and holds back what the client sends from `held` on
    /// until `delay` has passed.
    async fn hold_back(held: &[u8], delay: Duration, client: &mut TcpStream, server_port: u16) {
        let mut server = TcpStream::connect(("127.0.0.1", server_port))
            .await
            .unwrap();
        let (mut from_server, mut to_server) = server.split();
        let (mut from_client, mut to_client) = client.split();
        let forward_requests = async {
            let mut received = Vec::new();
            loop {
                received.clear();
                if from_client.read_buf(&mut received).await.unwrap() == 0 {
                    return;
                }
                // The client can write other messages along with `held`, such as the `Close` of the
                // COPY's statement. Held too, they would get the server's error instead of `held`.
                if let Some(start) = received.windows(held.len()).position(|bytes| bytes == held) {
                    if to_server.write_all(&received[..start]).await.is_err() {
                        return;
                    }
                    received.drain(..start);
                    sleep(delay).await;
                }
                if to_server.write_all(&received).await.is_err() {
                    return;
                }
            }
        };
        let forward_rows = async {
            let mut received = Vec::new();
            loop {
                received.clear();
                if from_server.read_buf(&mut received).await.unwrap() == 0 {
                    return;
                }
                to_client.write_all(&received).await.unwrap();
            }
        };
        tokio::select! {
            () = forward_requests => {}
            () = forward_rows => {}
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_connection_that_closes_during_a_copy_is_an_error() {
        // CopyData messages with the second row, and with the field count of -1 after the last one
        const SECOND_ROW: &[u8] = b"d\0\0\0\x0e\0\x01\0\0\0\x04\0\0\0\x02";
        const TRAILER: &[u8] = b"d\0\0\0\x06\xff\xff";

        for (last_bytes, expected) in [
            (SECOND_ROW, "cannot read from Postgres"),
            (&SECOND_ROW[..9], "cannot read from Postgres"),
            (TRAILER, "Postgres did not complete the COPY"),
        ] {
            let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let query = Some("SELECT id FROM generate_series(1, 3) AS id");
            let mut reference = reference("postgres", "127.0.0.1", "", query);
            let server_port = reference.port;
            reference.port = proxy.local_addr().unwrap().port();
            let proxy = tokio::spawn(async move {
                let (mut client, _) = proxy.accept().await.unwrap();
                close_after(last_bytes, &mut client, server_port).await;
            });

            let table = open_reference(reference).await.unwrap();
            let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
            assert!(error.contains(expected), "{error}");
            proxy.await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_tls_session_that_ends_while_it_sends_rows_says_why_it_sent_no_reason() {
        let query = Some("SELECT id FROM generate_series(1, 10000000) AS id");
        let options = "?sslmode=require&options=-c%20application_name%3Dended_tls_session";
        let table = open_reference(reference("postgres", "127.0.0.1", options, query))
            .await
            .unwrap();
        let context = SessionContext::new();
        let data = plan(&context, table, "SELECT * FROM data").await.unwrap();
        let mut batches = data.execute_stream().await.unwrap();
        batches.next().await.unwrap().unwrap();
        // While nothing reads the rows, the server waits to send more, so it cannot send an error or end
        // TLS when it ends the session, as a standby does to apply changes from the primary.
        sleep(Duration::from_secs(1)).await;
        let terminate = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
            WHERE application_name = 'ended_tls_session'";
        connect("postgres")
            .await
            .execute(terminate, &[])
            .await
            .unwrap();

        let error = loop {
            match batches
                .next()
                .await
                .expect("the read ended without an error")
            {
                Ok(_) => {}
                Err(error) => break message(error),
            }
        };
        assert!(error.contains("without its closing message"), "{error}");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_session_that_times_out_after_its_copy_says_so() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let query = Some("SELECT id FROM generate_series(1, 3) AS id");
        let options = "?options=-c%20idle_in_transaction_session_timeout%3D1000";
        let mut reference = reference("postgres", "127.0.0.1", options, query);
        let server_port = reference.port;
        reference.port = proxy.local_addr().unwrap().port();
        let proxy = tokio::spawn(async move {
            let (mut client, _) = proxy.accept().await.unwrap();
            // the query that follows the COPY: its type, its length, and its text
            let check = [b"Q".as_slice(), &13_u32.to_be_bytes(), b"SELECT 1\0"].concat();
            hold_back(&check, Duration::from_secs(3), &mut client, server_port).await;
        });

        let table = open_reference(reference).await.unwrap();
        let error = message(read(table, "SELECT * FROM data").await.unwrap_err());
        let expected = "Postgres closed the connection after the COPY";
        assert!(error.contains(expected), "{error}");
        proxy.await.unwrap();
    }
}
