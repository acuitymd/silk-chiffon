//! The Arrow schema of a table or query, and the catalog facts that decide how to read it.

use std::{collections::HashSet, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, bail};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use postgres_protocol::escape::escape_identifier;
use tokio_postgres::{
    Column,
    error::SqlState,
    types::{Kind, Type},
};

use crate::{
    reference::Source,
    session::Session,
    types::{UnsupportedType, arrow_field},
};

/// Returns whether the definition of a relation that the transaction has locked changed after the
/// transaction's snapshot.
///
/// The snapshot decides which version of a relation's rows in `pg_class` and `pg_attribute` this
/// sees, and has none for a relation that was created later. `currtid2` ignores the snapshot and
/// returns the latest committed version. Postgres does not document it, but `pg_relation_filenode`,
/// which it does document, would not show that a column was added.
const CHANGED_SINCE_SNAPSHOT_SQL: &str = "
    SELECT EXISTS (
        SELECT
        FROM pg_catalog.pg_locks AS held
        LEFT JOIN pg_catalog.pg_class AS relation ON relation.oid = held.relation
        LEFT JOIN pg_catalog.pg_attribute AS attribute ON attribute.attrelid = held.relation
        WHERE held.pid = pg_backend_pid()
            AND held.locktype = 'relation'
            AND (
                relation.oid IS NULL
                OR currtid2('pg_catalog.pg_class', relation.ctid) <> relation.ctid
                OR currtid2('pg_catalog.pg_attribute', attribute.ctid) <> attribute.ctid
            )
    )
";

/// Returns one row about the relation whose quoted name is `$1`.
///
/// A column with `attnotnull` can still return nulls. Postgres does not check the rows of a foreign
/// table, which can be a partition, the children of a table can allow nulls, and a `NOT VALID`
/// constraint does not apply to rows that existed before it.
///
/// `bytewise_columns` are the ones with a deterministic collation, in which only texts with the same
/// bytes are equal. Postgres 12 added other collations, and the column of `pg_collation` that tells them
/// apart. In a database that is not in UTF-8, a literal can have a character that the database cannot
/// store, and that is an error.
///
/// `stores_rows` looks for foreign tables among the partitions and children that the transaction has
/// locked.
const RELATION_SQL: &str = "
    SELECT
        relation.relkind,
        pg_relation_size(relation.oid) / current_setting('block_size')::bigint AS pages,
        has_table_privilege(relation.oid, 'SELECT') AS can_select_table,
        relation.relhassubclass,
        current_setting('server_version_num')::int AS server_version,
        ARRAY(
            SELECT attnum
            FROM pg_catalog.pg_attribute
            WHERE attrelid = relation.oid
                AND attnotnull
                AND (relkind = 'p' OR (relkind = 'r' AND NOT relhassubclass))
                AND NOT EXISTS (
                    SELECT
                    FROM pg_catalog.pg_constraint
                    WHERE conrelid = attrelid
                        AND contype = 'n'
                        AND conkey = ARRAY[attnum]
                        AND NOT convalidated
                )
        ) AS non_null_columns,
        ARRAY(
            SELECT attnum
            FROM pg_catalog.pg_attribute
            JOIN pg_catalog.pg_collation ON pg_collation.oid = attcollation
            WHERE attrelid = relation.oid
                AND to_jsonb(pg_collation) ->> 'collisdeterministic' IS DISTINCT FROM 'false'
                AND current_setting('server_encoding') = 'UTF8'
        ) AS bytewise_columns,
        relation.relkind IN ('r', 'm', 'p') AND NOT EXISTS (
            SELECT
            FROM pg_catalog.pg_locks AS held
            JOIN pg_catalog.pg_class AS part ON part.oid = held.relation
            WHERE held.pid = pg_backend_pid() AND part.relkind = 'f'
        ) AS stores_rows
    FROM pg_catalog.pg_class AS relation
    WHERE relation.oid = $1::text::regclass
";

/// Returns the types among `$1` that have an element type but are not its array type.
///
/// tokio-postgres takes every type with an element type for an array. A base type made with
/// `CREATE TYPE ... (ELEMENT = ...)` has its own binary format, though, and only the array types that
/// Postgres creates for other types use the format of an array.
const NOT_ARRAYS_SQL: &str = "
    SELECT type.oid
    FROM pg_catalog.pg_type AS type
    JOIN pg_catalog.pg_type AS element ON element.oid = type.typelem
    WHERE type.oid = ANY($1) AND element.typarray <> type.oid
";

pub(crate) struct DescribedSource {
    /// The Arrow field of each column. It is `Null` if the type of the column is not supported, and
    /// `check_types` then returns an error.
    pub(crate) schema: SchemaRef,
    /// The Postgres type of each field in `schema`.
    pub(crate) types: Vec<Type>,
    /// Whether two values of each field in `schema` are equal in Postgres only if their text has the
    /// same bytes. `false` for a field that is not text, and for a query.
    pub(crate) bytewise_text: Vec<bool>,
    /// `None` for a query.
    pub(crate) relation: Option<Relation>,
}

impl DescribedSource {
    /// Returns an error if one of the columns with these indexes has an unsupported type. `None` means all
    /// columns.
    pub(crate) fn check_types(&self, columns: Option<&[usize]>) -> Result<(), UnsupportedType> {
        let all = (0..self.types.len()).collect::<Vec<_>>();
        for &index in columns.unwrap_or(&all) {
            let name = self.schema.field(index).name();
            // a modifier does not decide whether a type is supported
            arrow_field(name, &self.types[index], -1, true)?;
        }
        Ok(())
    }
}

/// The facts that decide whether a relation can be read in page ranges, and whether Postgres can filter
/// its rows.
#[derive(Debug)]
pub(crate) struct Relation {
    /// `pg_class.relkind`, such as `r` for an ordinary table and `m` for a materialized view.
    pub(crate) kind: char,
    /// The size on disk, which can include unused pages at the end.
    pub(crate) pages: usize,
    /// Whether the role can select from the whole table, and not only from some of its columns.
    pub(crate) can_select_table: bool,
    /// Whether other tables or partitions inherit from this one, or did before.
    pub(crate) has_children: bool,
    /// Whether this database stores the rows. A view computes them, and a foreign table gets them from
    /// another server.
    pub(crate) stores_rows: bool,
    /// `server_version_num`, such as 140025 for Postgres 14.25.
    pub(crate) server_version: i32,
}

/// Describes a source without reading it.
///
/// This can replace the session's transaction. The last one keeps a lock on the source's tables and
/// partitions, so nobody can truncate them or change their columns until the session is dropped.
///
/// `lock_limit` limits the wait for that lock. It is for a command that already has a lock on another
/// source.
pub(crate) async fn describe(
    session: &Session,
    source: &Source,
    lock_limit: Option<Duration>,
) -> Result<DescribedSource> {
    match source {
        Source::Table { schema, table } => describe_table(session, schema, table, lock_limit)
            .await
            .context("cannot describe the Postgres table"),
        Source::Query(query) => describe_query(session, query, lock_limit)
            .await
            .context("cannot describe the result of --postgres-query"),
    }
}

/// Locks the relations that `select` reads, and begins new transactions until the snapshot includes
/// the latest change to their definitions.
///
/// Postgres takes the snapshot before it waits for a lock. It then reads the rows of the snapshot
/// with the current definition of the table. If the lock belonged to a transaction that truncated
/// the table and filled it again, there are no such rows, and the result is empty without an error.
///
/// A session that waits to change this source, for example with `TRUNCATE`, blocks this one. If it also waits
/// for a lock that this command has through another source, both would wait forever. Postgres cannot see
/// that, because the other source's session waits for this command and not for a lock.
async fn lock_relations(
    session: &Session,
    select: &str,
    lock_limit: Option<Duration>,
) -> Result<()> {
    loop {
        let limited = match lock_limit {
            Some(limit) => {
                // a limit from the role or the server stays, and so does any value from the URL, where 0
                // means to wait forever
                let sql = "SELECT set_config(name, $1, true) FROM pg_settings
                    WHERE name = 'lock_timeout' AND setting = '0' AND source <> 'client'";
                let limit = format!("{}ms", limit.as_millis());
                session.client.query_opt(sql, &[&limit]).await?.is_some()
            }
            None => false,
        };
        // preparing the statement would not lock partitions, which only the planner looks up
        let explain = format!("EXPLAIN {select}");
        let locked = session.client.execute_typed(&explain, &[]).await;
        if let (Some(limit), Err(error)) = (lock_limit.filter(|_| limited), &locked)
            && error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE)
        {
            return Err(anyhow!(
                "another session changes this source or waits to change it, for example with TRUNCATE or ALTER TABLE, and was not done after {limit:?}. That session can be waiting for another --from of this command, so the command does not wait longer; run it again after that change"
            ));
        }
        locked?;
        if limited {
            let reset = "SET LOCAL lock_timeout TO DEFAULT";
            session.client.batch_execute(reset).await?;
        }
        let row = session
            .client
            .query_one(CHANGED_SINCE_SNAPSHOT_SQL, &[])
            .await?;
        if !row.get::<_, bool>(0) {
            return Ok(());
        }
        // another round needs another change that commits in the meantime, so this needs no limit
        session.begin_again().await?;
    }
}

async fn describe_table(
    session: &Session,
    schema: &str,
    table: &str,
    lock_limit: Option<Duration>,
) -> Result<DescribedSource> {
    let name = format!("{}.{}", escape_identifier(schema), escape_identifier(table));
    // without columns, this works for a role that can select only some of them
    lock_relations(session, &format!("SELECT FROM {name}"), lock_limit).await?;
    let client = &session.client;
    let statement = client.prepare(&format!("SELECT * FROM {name}")).await?;
    let row = client.query_one(RELATION_SQL, &[&name]).await?;

    let non_null_columns = row.get::<_, Vec<i16>>("non_null_columns");
    let stores_rows = row.get::<_, bool>("stores_rows");
    let bytewise_columns = row.get::<_, Vec<i16>>("bytewise_columns");
    let bytewise_text = statement.columns().iter().map(|column| {
        // Postgres ignores the trailing spaces of a `char(n)`, and shortens a literal for a `name`
        matches!(*column.type_(), Type::TEXT | Type::VARCHAR)
            && column
                .column_id()
                .is_some_and(|id| bytewise_columns.contains(&id))
    });
    let types = postgres_types(session, statement.columns()).await?;
    let schema = arrow_schema(statement.columns(), &types, |column| {
        column
            .column_id()
            .is_none_or(|id| !stores_rows || !non_null_columns.contains(&id))
    });
    Ok(DescribedSource {
        schema,
        types,
        bytewise_text: bytewise_text.collect(),
        relation: Some(Relation {
            kind: char::from(row.get::<_, i8>("relkind").cast_unsigned()),
            pages: usize::try_from(row.get::<_, i64>("pages"))?,
            can_select_table: row.get("can_select_table"),
            has_children: row.get("relhassubclass"),
            stores_rows,
            server_version: row.get("server_version"),
        }),
    })
}

async fn describe_query(
    session: &Session,
    query: &str,
    lock_limit: Option<Duration>,
) -> Result<DescribedSource> {
    lock_relations(session, query, lock_limit).await?;
    // the server accepts one complete statement here, so the query cannot end a COPY (...) early
    let statement = session.client.prepare(query).await?;
    let mut names = HashSet::new();
    for column in statement.columns() {
        if !names.insert(column.name()) {
            bail!(
                "the query returns more than one column named {:?}; rename one with AS",
                column.name()
            );
        }
    }
    let types = postgres_types(session, statement.columns()).await?;
    Ok(DescribedSource {
        schema: arrow_schema(statement.columns(), &types, |_| true),
        types,
        bytewise_text: vec![false; statement.columns().len()],
        relation: None,
    })
}

fn arrow_schema(
    columns: &[Column],
    types: &[Type],
    is_nullable: impl Fn(&Column) -> bool,
) -> SchemaRef {
    let fields = columns.iter().zip(types).map(|(column, postgres_type)| {
        let nullable = is_nullable(column);
        arrow_field(
            column.name(),
            postgres_type,
            column.type_modifier(),
            nullable,
        )
        // A column that nothing uses needs a type too. DataFusion accepts a `Null` in most expressions, so
        // its own errors rarely come before the one that names the Postgres type.
        .unwrap_or_else(|_| Field::new(column.name(), DataType::Null, true))
    });
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

/// Returns the type of each column, in which only real arrays are arrays.
async fn postgres_types(session: &Session, columns: &[Column]) -> Result<Vec<Type>> {
    let mut arrays = Vec::new();
    for column in columns {
        looked_up_arrays(column.type_(), &mut arrays);
    }
    let not_arrays = if arrays.is_empty() {
        Vec::new()
    } else {
        let rows = session.client.query(NOT_ARRAYS_SQL, &[&arrays]).await?;
        rows.iter().map(|row| row.get::<_, u32>(0)).collect()
    };
    Ok(columns
        .iter()
        .map(|column| without_false_arrays(column.type_(), &not_arrays))
        .collect())
}

/// Adds the arrays in `postgres_type` that tokio-postgres looked up in the catalog. It knows the built-in
/// ones.
fn looked_up_arrays(postgres_type: &Type, oids: &mut Vec<u32>) {
    match postgres_type.kind() {
        Kind::Array(element) => {
            if Type::from_oid(postgres_type.oid()).is_none() {
                oids.push(postgres_type.oid());
            }
            looked_up_arrays(element, oids);
        }
        Kind::Domain(base) => looked_up_arrays(base, oids),
        _ => {}
    }
}

fn without_false_arrays(postgres_type: &Type, not_arrays: &[u32]) -> Type {
    let kind = match postgres_type.kind() {
        Kind::Array(_) if not_arrays.contains(&postgres_type.oid()) => Kind::Simple,
        Kind::Array(element) => Kind::Array(without_false_arrays(element, not_arrays)),
        Kind::Domain(base) => Kind::Domain(without_false_arrays(base, not_arrays)),
        _ => return postgres_type.clone(),
    };
    if &kind == postgres_type.kind() {
        return postgres_type.clone();
    }
    Type::new(
        postgres_type.name().to_owned(),
        postgres_type.oid(),
        kind,
        postgres_type.schema().to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use arrow::datatypes::{DataType, Field, IntervalUnit, Schema, TimeUnit};
    use arrow_schema::extension::{Json, Uuid};
    use tokio::time::{sleep, timeout};
    use tokio_postgres::error::SqlState;

    use super::*;
    use crate::{
        decode::{BatchBuilder, BatchLimits},
        test_postgres::{PASSWORD, create_schema, reference, uncounted},
    };

    async fn describe_table(schema: &str, table: &str) -> Result<DescribedSource> {
        let path = format!("/{schema}/{table}");
        let reference = reference("postgres", "127.0.0.1", &path, None);
        let session = Session::open(&reference, Some(PASSWORD), false, uncounted()).await?;
        describe(&session, &reference.source, None).await
    }

    async fn open_session() -> Session {
        let reference = reference("postgres", "127.0.0.1", "", Some("SELECT 1"));
        Session::open(&reference, Some(PASSWORD), false, uncounted())
            .await
            .unwrap()
    }

    async fn describe_query(query: &str) -> Result<DescribedSource> {
        let reference = reference("postgres", "127.0.0.1", "", Some(query));
        let session = Session::open(&reference, Some(PASSWORD), false, uncounted()).await?;
        describe(&session, &reference.source, None).await
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_table_has_the_columns_of_the_catalog() {
        let admin = create_schema("columns").await;
        let sql = r#"
            CREATE DOMAIN price AS numeric(12,2);
            CREATE TYPE mood AS ENUM ('happy');
            CREATE TABLE "Order Lines" (
                id bigint PRIMARY KEY,
                removed text,
                "Unit ""List"" Price" numeric(12,2) NOT NULL,
                discount price,
                discounts price[],
                total numeric,
                customer mood
            );
            ALTER TABLE "Order Lines" DROP COLUMN removed, ADD COLUMN note varchar(10);
        "#;
        admin.batch_execute(sql).await.unwrap();

        let described = describe_table("columns", "Order%20Lines").await.unwrap();
        // Postgres describes a domain with its base type and modifier, and an array of one without
        // the modifier
        let item = Field::new_list_field(DataType::Decimal256(76, 38), true);
        let expected = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("Unit \"List\" Price", DataType::Decimal128(12, 2), false),
            Field::new("discount", DataType::Decimal128(12, 2), true),
            Field::new("discounts", DataType::List(Arc::new(item)), true),
            Field::new("total", DataType::Decimal256(76, 38), true),
            Field::new("customer", DataType::Utf8, true),
            Field::new("note", DataType::Utf8, true),
        ]);
        assert_eq!(*described.schema, expected);

        // panics if a type does not match its field
        let limits = BatchLimits { rows: 1, bytes: 1 };
        BatchBuilder::new(described.schema, &described.types, limits);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_not_null_column_that_can_return_nulls_is_nullable() {
        let admin = create_schema("nullability").await;
        let sql = "
            CREATE TABLE partitioned (id int NOT NULL) PARTITION BY RANGE (id);
            CREATE TABLE only_partition PARTITION OF partitioned DEFAULT;

            CREATE TABLE parent (id int NOT NULL);
            CREATE TABLE child () INHERITS (parent);

            CREATE EXTENSION file_fdw;
            CREATE SERVER nullability FOREIGN DATA WRAPPER file_fdw;
            CREATE FOREIGN TABLE remote (id int NOT NULL) SERVER nullability
                OPTIONS (filename '/dev/null');
            CREATE TABLE partly_remote (id int NOT NULL) PARTITION BY RANGE (id);
            CREATE FOREIGN TABLE remote_partition PARTITION OF partly_remote DEFAULT
                SERVER nullability OPTIONS (filename '/dev/null');

            CREATE TABLE unchecked (id int);
            INSERT INTO unchecked VALUES (NULL);
        ";
        admin.batch_execute(sql).await.unwrap();
        // Postgres 18 added NOT NULL constraints that existing rows can break
        let not_valid = "ALTER TABLE unchecked ADD CONSTRAINT id NOT NULL id NOT VALID";
        let partitioned = describe_table("nullability", "partitioned").await.unwrap();
        if partitioned.relation.unwrap().server_version >= 180_000 {
            admin.batch_execute(not_valid).await.unwrap();
        }

        assert!(!partitioned.schema.field(0).is_nullable());
        for table in ["parent", "remote", "partly_remote", "unchecked"] {
            let described = describe_table("nullability", table).await.unwrap();
            assert!(described.schema.field(0).is_nullable(), "{table}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn views_and_queries_can_be_described() {
        let admin = create_schema("views").await;
        let sql = "
            CREATE TABLE orders (id int NOT NULL, total numeric(12,2) NOT NULL);
            CREATE VIEW current_orders AS SELECT * FROM orders;
            CREATE MATERIALIZED VIEW old_orders AS SELECT * FROM orders;
        ";
        admin.batch_execute(sql).await.unwrap();

        let expected = Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("total", DataType::Decimal128(12, 2), true),
        ]);
        for described in [
            describe_table("views", "current_orders").await,
            describe_table("views", "old_orders").await,
            describe_query("SELECT id, total FROM views.orders; -- all of them").await,
        ] {
            assert_eq!(*described.unwrap().schema, expected);
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_relation_has_the_facts_that_decide_how_it_is_read() {
        let admin = create_schema("facts").await;
        let sql = "
            CREATE TABLE orders WITH (autovacuum_enabled = off) AS
                SELECT id, repeat('x', 100) AS note FROM generate_series(1, 10000) AS id;
            CREATE VIEW current_orders AS SELECT * FROM orders;
            CREATE MATERIALIZED VIEW old_orders AS SELECT * FROM orders LIMIT 1;
            CREATE TABLE partitioned (id int) PARTITION BY RANGE (id);
            CREATE ROLE facts_reader LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA facts TO facts_reader;
            GRANT SELECT ON current_orders, old_orders, partitioned TO facts_reader;
            GRANT SELECT (id) ON orders TO facts_reader;
        ";
        admin.batch_execute(sql).await.unwrap();
        let sql = "SELECT current_setting('server_version_num')::int, max(ctid)::text FROM orders";
        let row = admin.query_one(sql, &[]).await.unwrap();
        let server_version = row.get::<_, i32>(0);
        // the text of a ctid is (page,row), and pages start at 0
        let last_page = row.get::<_, &str>(1)[1..].split(',').next().unwrap();
        let last_page = last_page.parse::<usize>().unwrap();

        for (table, kind, can_select_table) in [
            ("orders", 'r', false),
            ("current_orders", 'v', true),
            ("old_orders", 'm', true),
            ("partitioned", 'p', true),
        ] {
            let path = format!("/facts/{table}");
            let reference = reference("facts_reader", "127.0.0.1", &path, None);
            let session = Session::open(&reference, Some(PASSWORD), false, uncounted())
                .await
                .unwrap();
            let described = describe(&session, &reference.source, None).await.unwrap();
            let relation = described.relation.unwrap();
            assert_eq!(relation.kind, kind, "{table}");
            assert_eq!(relation.can_select_table, can_select_table, "{table}");
            assert_eq!(relation.server_version, server_version, "{table}");
            if table == "orders" {
                // Postgres can add more pages than the rows need
                assert!(relation.pages > last_page, "{} pages", relation.pages);
            }
        }
        assert!(describe_query("SELECT 1").await.unwrap().relation.is_none());
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_source_that_cannot_be_read_is_an_error() {
        create_schema("unreadable").await;
        for (described, expected) in [
            (
                describe_table("unreadable", "missing").await,
                "does not exist",
            ),
            (
                describe_query("SELECT 1 AS id, 2 AS other, 3 AS id").await,
                r#"more than one column named "id""#,
            ),
            (
                describe_query("SELECT 1; SELECT 2").await,
                "multiple commands",
            ),
            (
                describe_query("SELECT 1) TO STDOUT --").await,
                r#"syntax error at or near ")""#,
            ),
        ] {
            let error = format!("{:#}", described.err().unwrap());
            assert!(error.contains(expected), "{error}");
        }
    }

    /// Returns the Arrow field of a column with one of the server's own types, or `None` for a type that is
    /// not supported. The types of `information_schema` are domains.
    fn expected_field(type_name: &str) -> Option<Field> {
        let field = |data_type| Field::new("value", data_type, true);
        let data_type = match type_name {
            "bool" => DataType::Boolean,
            "int2" => DataType::Int16,
            "int4" | "cardinal_number" => DataType::Int32,
            "int8" => DataType::Int64,
            "float4" => DataType::Float32,
            "float8" => DataType::Float64,
            "numeric" => DataType::Decimal256(76, 38),
            "bytea" => DataType::Binary,
            "text" | "varchar" | "bpchar" | "name" => DataType::Utf8,
            "character_data" | "sql_identifier" | "yes_or_no" => DataType::Utf8,
            "json" | "jsonb" => {
                return Some(field(DataType::Utf8).with_extension_type(Json::default()));
            }
            "uuid" => return Some(field(DataType::FixedSizeBinary(16)).with_extension_type(Uuid)),
            "date" => DataType::Date32,
            "time" => DataType::Time64(TimeUnit::Microsecond),
            "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamptz" | "time_stamp" => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            "interval" => DataType::Interval(IntervalUnit::MonthDayNano),
            // the catalogs use it for lists of column numbers, and it has the form of an `int2[]`
            "int2vector" => DataType::new_list(DataType::Int16, true),
            _ => return None,
        };
        Some(field(data_type))
    }

    async fn describe_again(session: &Session, query: &str) -> Result<DescribedSource> {
        describe(session, &Source::Query(query.to_owned()), None).await
    }

    /// Checks that a column with this value is an error that names the column and `type_name`, and that
    /// the cast in the error works.
    async fn assert_unsupported(session: &Session, value: &str, type_name: &str) {
        let query = format!(r#"SELECT {value} AS "the value""#);
        let described = describe_again(session, &query).await;
        let described = described.unwrap_or_else(|error| panic!("{type_name}: {error:#}"));
        let placeholder = Field::new("the value", DataType::Null, true);
        assert_eq!(*described.schema.field(0), placeholder, "{type_name}");
        let error = described
            .check_types(None)
            .expect_err(type_name)
            .to_string();
        let expected = format!(
            "column \"the value\" has the unsupported type {type_name}; \
             cast it in --postgres-query, for example "
        );
        let (_, cast) = error
            .split_once(&expected)
            .unwrap_or_else(|| panic!("{type_name}: {error}"));

        let query = format!("SELECT {cast} AS value FROM ({query}) AS sample");
        let described = describe_again(session, &query).await;
        let described = described.unwrap_or_else(|error| panic!("{type_name}: {error:#}"));
        assert_eq!(described.schema.field(0).data_type(), &DataType::Utf8);
        let row = session.client.query_one(&query, &[]).await;
        row.unwrap_or_else(|error| panic!("{type_name}: {error}"));
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn every_type_of_the_server_is_supported_or_an_error() {
        let session = open_session().await;
        // the list comes from the server, so that a type of a later version has to be an error too
        let sql = "
            SELECT
                format('%I.%I', nspname, type.typname),
                CASE nspname WHEN 'pg_catalog' THEN '' ELSE nspname || '.' END || type.typname,
                coalesce(element.typname, type.typname)::text,
                element.typname IS NOT NULL
            FROM pg_catalog.pg_type AS type
            JOIN pg_catalog.pg_namespace ON pg_namespace.oid = type.typnamespace
            LEFT JOIN pg_catalog.pg_type AS element ON element.typarray = type.oid
            WHERE nspname IN ('pg_catalog', 'information_schema')
                AND type.typisdefined
                AND type.typtype <> 'p'
        ";
        let rows = session.client.query(sql, &[]).await.unwrap();

        let mut supported = 0;
        for row in rows {
            let [quoted_name, name, element] = [0, 1, 2].map(|index| row.get::<_, String>(index));
            let value = format!("NULL::{quoted_name}");
            let Some(mut expected) = expected_field(&element) else {
                assert_unsupported(&session, &value, &name).await;
                continue;
            };
            if row.get::<_, bool>(3) {
                let item = expected.with_name(Field::LIST_FIELD_DEFAULT_NAME);
                expected = Field::new_list("value", item, true);
            }
            let query = format!("SELECT {value} AS value");
            let described = describe_again(&session, &query).await;
            let described = described.unwrap_or_else(|error| panic!("{name}: {error:#}"));
            assert_eq!(*described.schema, Schema::new(vec![expected]), "{name}");
            described.check_types(None).unwrap();
            supported += 1;
        }
        // 21 types of `pg_catalog`, 5 domains of `information_schema`, and their arrays
        assert_eq!(supported, 52);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn unsupported_types_that_are_not_in_the_catalog_are_errors() {
        let admin = create_schema("other_types").await;
        let sql = "
            CREATE TYPE address AS (street text, number int);
            CREATE TYPE span AS RANGE (subtype = int);
            CREATE DOMAIN place AS point;
            CREATE TABLE orders (id int);
            CREATE EXTENSION hstore;
            CREATE EXTENSION citext;
            -- a base type with an element type, in the format of a point
            CREATE TYPE pair;
            CREATE FUNCTION pair_in(cstring) RETURNS pair
                LANGUAGE internal IMMUTABLE STRICT AS 'point_in';
            CREATE FUNCTION pair_out(pair) RETURNS cstring
                LANGUAGE internal IMMUTABLE STRICT AS 'point_out';
            CREATE FUNCTION pair_recv(internal) RETURNS pair
                LANGUAGE internal IMMUTABLE STRICT AS 'point_recv';
            CREATE FUNCTION pair_send(pair) RETURNS bytea
                LANGUAGE internal IMMUTABLE STRICT AS 'point_send';
            CREATE TYPE pair (
                INPUT = pair_in, OUTPUT = pair_out, RECEIVE = pair_recv, SEND = pair_send,
                INTERNALLENGTH = 16, ELEMENT = float8, ALIGNMENT = double
            );
        ";
        admin.batch_execute(sql).await.unwrap();

        let session = open_session().await;
        for (value, type_name) in [
            ("NULL::other_types.address", "other_types.address"),
            ("NULL::other_types.address[]", "other_types._address"),
            ("NULL::other_types.span", "other_types.span"),
            ("NULL::other_types.span[]", "other_types._span"),
            (
                "NULL::other_types.span_multirange",
                "other_types.span_multirange",
            ),
            ("NULL::other_types.orders", "other_types.orders"),
            // Postgres describes a domain as its base type, but not in an array
            ("NULL::other_types.place", "point"),
            ("NULL::other_types.place[]", "other_types._place"),
            ("NULL::other_types.hstore", "other_types.hstore"),
            ("NULL::other_types.hstore[]", "other_types._hstore"),
            ("NULL::other_types.citext", "other_types.citext"),
            ("NULL::other_types.citext[]", "other_types._citext"),
            ("'(1,2)'::other_types.pair", "other_types.pair"),
            ("ARRAY['(1,2)'::other_types.pair]", "other_types._pair"),
            // pseudo-types, which only a query can return
            ("ROW(1, 'a')", "record"),
            ("ARRAY[ROW(1, 'a')]", "_record"),
            ("pg_sleep(0)", "void"),
        ] {
            assert_unsupported(&session, value, type_name).await;
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_described_table_cannot_change_until_the_session_ends() {
        let admin = create_schema("locking").await;
        let sql = "CREATE TABLE orders (id int)";
        admin.batch_execute(sql).await.unwrap();

        let reference = reference("postgres", "127.0.0.1", "/locking/orders", None);
        let session = Session::open(&reference, Some(PASSWORD), false, uncounted())
            .await
            .unwrap();
        describe(&session, &reference.source, None).await.unwrap();

        let alter = "SET lock_timeout = 200; ALTER TABLE orders ADD COLUMN note text";
        let error = admin.batch_execute(alter).await.unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::LOCK_NOT_AVAILABLE));

        drop(session);
        let alter = "SET lock_timeout = '30s'; ALTER TABLE orders ADD COLUMN note text";
        admin.batch_execute(alter).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_change_that_waits_for_another_source_of_the_command_is_an_error() {
        let admin = create_schema("two_sources").await;
        let sql = "CREATE TABLE orders (id int)";
        admin.batch_execute(sql).await.unwrap();
        let reference = reference("postgres", "127.0.0.1", "/two_sources/orders", None);
        let open = async || {
            Session::open(&reference, Some(PASSWORD), false, uncounted())
                .await
                .unwrap()
        };
        let first = open().await;
        describe(&first, &reference.source, None).await.unwrap();

        let second = open().await;
        let limit = Some(Duration::from_millis(500));
        let describe_second = async {
            let waits = "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted
                AND relation = 'two_sources.orders'::regclass)";
            while !(second.client.query_one(waits, &[]).await.unwrap()).get::<_, bool>(0) {
                sleep(Duration::from_millis(10)).await;
            }
            let described = describe(&second, &reference.source, limit).await;
            drop(first);
            described
        };
        let both = async { tokio::join!(admin.batch_execute("TRUNCATE orders"), describe_second) };
        let (truncated, described) = timeout(Duration::from_secs(10), both)
            .await
            .expect("the wait for the lock has a limit");
        truncated.unwrap();
        let error = format!("{:#}", described.err().unwrap());
        assert!(error.contains("another --from"), "{error}");

        let third = open().await;
        describe(&third, &reference.source, limit).await.unwrap();
        let row = third.client.query_one("SHOW lock_timeout", &[]).await;
        assert_eq!(row.unwrap().get::<_, &str>(0), "0");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_lock_timeout_of_0_in_the_url_waits_for_the_lock() {
        let admin = create_schema("waits_forever").await;
        for sql in ["CREATE TABLE orders (id int)", "BEGIN; LOCK orders"] {
            admin.batch_execute(sql).await.unwrap();
        }
        let path = "/waits_forever/orders?options=-c%20lock_timeout%3D0";
        let reference = reference("postgres", "127.0.0.1", path, None);
        let session = Session::open(&reference, Some(PASSWORD), false, uncounted())
            .await
            .unwrap();
        let limit = Duration::from_millis(200);
        let describe = describe(&session, &reference.source, Some(limit));
        let unlock = async {
            sleep(limit * 3).await;
            admin.batch_execute("COMMIT").await.unwrap();
        };
        let (described, ()) = tokio::join!(describe, unlock);
        described.unwrap();
    }

    /// Describes `orders` as a table and as a query while another transaction runs `change`, which
    /// commits as soon as the session waits for its lock.
    ///
    /// `setup` and `change` have to leave 1,000 rows with a `total` of 2.
    async fn assert_reads_the_committed_change(name: &str, setup: &str, change: &str) {
        for source in ["table", "query"] {
            let schema = format!("{name}_{source}");
            let admin = create_schema(&schema).await;
            admin.batch_execute(setup).await.unwrap();
            admin
                .batch_execute(&format!("BEGIN; {change}"))
                .await
                .unwrap();

            let (path, query) = if source == "table" {
                (format!("/{schema}/orders"), None)
            } else {
                (
                    String::new(),
                    Some(format!("SELECT * FROM {schema}.orders")),
                )
            };
            let reference = reference("postgres", "127.0.0.1", &path, query.as_deref());
            let session = Session::open(&reference, Some(PASSWORD), false, uncounted())
                .await
                .unwrap();
            let commit_when_the_session_waits = async {
                let blocks_a_session = "SELECT EXISTS (
                    SELECT FROM pg_locks
                    WHERE NOT granted AND pg_backend_pid() = ANY (pg_blocking_pids(pid))
                )";
                while !admin
                    .query_one(blocks_a_session, &[])
                    .await?
                    .get::<_, bool>(0)
                {
                    sleep(Duration::from_millis(10)).await;
                }
                Ok(admin.batch_execute("COMMIT").await?)
            };
            let both = async {
                tokio::try_join!(
                    describe(&session, &reference.source, None),
                    commit_when_the_session_waits
                )
            };
            let (described, ()) = timeout(Duration::from_secs(10), both)
                .await
                .unwrap_or_else(|_| panic!("{source}: the session did not wait for the change"))
                .unwrap_or_else(|error| panic!("{source}: {error:#}"));

            assert!(described.schema.field_with_name("total").is_ok());
            let sql = format!(
                "SELECT
                    count(*),
                    sum(total)::bigint,
                    current_setting('transaction_isolation'),
                    current_setting('transaction_read_only'),
                    current_setting('row_security')
                FROM {schema}.orders"
            );
            let row = session.client.query_one(&sql, &[]).await.unwrap();
            let rows_and_total = (row.get::<_, i64>(0), row.get::<_, Option<i64>>(1));
            assert_eq!(rows_and_total, (1000, Some(2000)), "{source}");
            let settings = [2, 3, 4].map(|index| row.get::<_, &str>(index));
            assert_eq!(settings, ["repeatable read", "on", "off"], "{source}");
        }
    }

    const ORDERS: &str =
        "CREATE TABLE orders AS SELECT id, 1 AS total FROM generate_series(1, 1000) AS id";

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_table_that_is_truncated_and_filled_again_has_its_new_rows() {
        let change = "
            TRUNCATE orders;
            INSERT INTO orders SELECT id, 2 FROM generate_series(1, 1000) AS id;
        ";
        assert_reads_the_committed_change("truncated", ORDERS, change).await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_table_that_another_one_replaces_has_the_rows_of_the_new_one() {
        let change = "
            CREATE TABLE new_orders AS SELECT id, 2 AS total FROM orders;
            DROP TABLE orders;
            ALTER TABLE new_orders RENAME TO orders;
        ";
        assert_reads_the_committed_change("replaced", ORDERS, change).await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_partition_that_is_truncated_and_filled_again_has_its_new_rows() {
        let setup = "
            CREATE TABLE orders (id int, total int) PARTITION BY RANGE (id);
            CREATE TABLE first_orders PARTITION OF orders FOR VALUES FROM (1) TO (501);
            CREATE TABLE other_orders PARTITION OF orders DEFAULT;
            INSERT INTO orders SELECT id, 2 FROM generate_series(1, 1000) AS id;
        ";
        let change = "
            TRUNCATE first_orders;
            INSERT INTO orders SELECT id, 2 FROM generate_series(1, 500) AS id;
        ";
        assert_reads_the_committed_change("partition", setup, change).await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_column_that_is_added_and_filled_has_its_values() {
        let setup = "CREATE TABLE orders AS SELECT id FROM generate_series(1, 1000) AS id";
        let change = "
            ALTER TABLE orders ADD COLUMN total int;
            UPDATE orders SET total = 2;
        ";
        assert_reads_the_committed_change("added_column", setup, change).await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_column_that_is_filled_and_renamed_has_its_values() {
        let setup = "
            CREATE TABLE orders AS
                SELECT id, 1 AS total, NULL::int AS new_total
                FROM generate_series(1, 1000) AS id
        ";
        let change = "
            UPDATE orders SET new_total = 2;
            ALTER TABLE orders DROP COLUMN total;
            ALTER TABLE orders RENAME COLUMN new_total TO total;
        ";
        assert_reads_the_committed_change("renamed_column", setup, change).await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn rows_that_are_inserted_after_the_snapshot_do_not_restart_the_transaction() {
        let admin = create_schema("inserted").await;
        admin.batch_execute(ORDERS).await.unwrap();
        let reference = reference("postgres", "127.0.0.1", "/inserted/orders", None);
        let session = Session::open(&reference, Some(PASSWORD), false, uncounted())
            .await
            .unwrap();

        let count = "SELECT count(*) FROM inserted.orders";
        let rows_before = session.client.query_one(count, &[]).await.unwrap();
        let insert = "INSERT INTO orders VALUES (1001, 1)";
        admin.batch_execute(insert).await.unwrap();
        describe(&session, &reference.source, None).await.unwrap();

        // a new transaction would see the new row
        let rows_after = session.client.query_one(count, &[]).await.unwrap();
        assert_eq!(rows_before.get::<_, i64>(0), 1000);
        assert_eq!(rows_after.get::<_, i64>(0), 1000);
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn describing_a_query_does_not_run_it() {
        let division_by_zero = "SELECT 1 / id AS id FROM generate_series(0, 0) AS id";
        describe_query(division_by_zero).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_policy_that_hides_rows_is_an_error_without_the_flag() {
        let admin = create_schema("policies").await;
        let sql = "
            CREATE TABLE orders AS SELECT id FROM generate_series(1, 10) AS id;
            ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
            CREATE POLICY first_three ON orders USING (id <= 3);
            CREATE ROLE policies_reader LOGIN PASSWORD 'postgres';
            GRANT USAGE ON SCHEMA policies TO policies_reader;
            GRANT SELECT ON orders TO policies_reader;
        ";
        admin.batch_execute(sql).await.unwrap();

        let query = Some("SELECT * FROM policies.orders");
        for (path, query) in [("/policies/orders", None), ("", query)] {
            let reference = reference("policies_reader", "127.0.0.1", path, query);

            let session = Session::open(&reference, Some(PASSWORD), false, uncounted())
                .await
                .unwrap();
            let error = describe(&session, &reference.source, None)
                .await
                .err()
                .unwrap();
            let error = format!("{error:#}");
            assert!(error.contains("row-level security policy"), "{error}");

            let session = Session::open(&reference, Some(PASSWORD), true, uncounted())
                .await
                .unwrap();
            describe(&session, &reference.source, None).await.unwrap();
            let sql = "SELECT count(*) FROM policies.orders";
            let row = session.client.query_one(sql, &[]).await.unwrap();
            assert_eq!(row.get::<_, i64>(0), 3);
        }
    }
}
