//! The Arrow schema of a table or query, and the catalog facts that decide how to read it.

use std::{collections::HashSet, sync::Arc};

use anyhow::{Context, Result, bail};
use arrow::datatypes::{Schema, SchemaRef};
use postgres_protocol::escape::escape_identifier;
use tokio_postgres::{Client, Column, types::Type};

use crate::{
    reference::Source,
    session::Session,
    types::{UnsupportedType, arrow_field},
};

/// Returns one row about the relation whose quoted name is `$1`.
///
/// A column with `attnotnull` can still return nulls. Postgres does not check the rows of a foreign
/// table, the children of a table can allow nulls, and a `NOT VALID` constraint does not apply to
/// rows that existed before it.
const RELATION_SQL: &str = "
    SELECT
        relation.relkind,
        pg_relation_size(relation.oid) / current_setting('block_size')::bigint AS pages,
        has_table_privilege(relation.oid, 'SELECT') AS can_select_table,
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
        ) AS non_null_columns
    FROM pg_catalog.pg_class AS relation
    WHERE relation.oid = $1::text::regclass
";

#[cfg_attr(not(test), expect(dead_code, reason = "nothing reads a source yet"))]
pub(crate) struct DescribedSource {
    pub(crate) schema: SchemaRef,
    /// The Postgres type of each field in `schema`.
    pub(crate) types: Vec<Type>,
    /// `None` for a query.
    pub(crate) relation: Option<Relation>,
}

/// The facts that decide whether a relation can be read in page ranges.
#[cfg_attr(not(test), expect(dead_code, reason = "nothing splits a table yet"))]
pub(crate) struct Relation {
    /// `pg_class.relkind`, such as `r` for an ordinary table and `m` for a materialized view.
    pub(crate) kind: char,
    /// The size on disk, which can include unused pages at the end.
    pub(crate) pages: i64,
    /// Whether the role can select from the whole table, and not only from some of its columns.
    pub(crate) can_select_table: bool,
    /// `server_version_num`, such as 140025 for Postgres 14.25.
    pub(crate) server_version: i32,
}

/// Describes a source without reading it.
///
/// The session's transaction keeps a lock on the source's tables, so their columns cannot change
/// until the session is dropped.
#[cfg_attr(not(test), expect(dead_code, reason = "nothing reads a source yet"))]
pub(crate) async fn describe(session: &Session, source: &Source) -> Result<DescribedSource> {
    match source {
        Source::Table { schema, table } => describe_table(&session.client, schema, table)
            .await
            .context("cannot describe the Postgres table"),
        Source::Query(query) => describe_query(&session.client, query)
            .await
            .context("cannot describe the result of --postgres-query"),
    }
}

async fn describe_table(client: &Client, schema: &str, table: &str) -> Result<DescribedSource> {
    let name = format!("{}.{}", escape_identifier(schema), escape_identifier(table));
    // this takes the lock, so it has to come before the catalog query
    let statement = client.prepare(&format!("SELECT * FROM {name}")).await?;
    let row = client.query_one(RELATION_SQL, &[&name]).await?;

    let non_null_columns = row.get::<_, Vec<i16>>("non_null_columns");
    let schema = arrow_schema(statement.columns(), |column| {
        column
            .column_id()
            .is_none_or(|id| !non_null_columns.contains(&id))
    })?;
    Ok(DescribedSource {
        schema,
        types: postgres_types(statement.columns()),
        relation: Some(Relation {
            kind: char::from(row.get::<_, i8>("relkind").cast_unsigned()),
            pages: row.get("pages"),
            can_select_table: row.get("can_select_table"),
            server_version: row.get("server_version"),
        }),
    })
}

async fn describe_query(client: &Client, query: &str) -> Result<DescribedSource> {
    // the server accepts one complete statement here, so the query cannot end a COPY (...) early
    let statement = client.prepare(query).await?;
    let mut names = HashSet::new();
    for column in statement.columns() {
        if !names.insert(column.name()) {
            bail!(
                "the query returns more than one column named {:?}; rename one with AS",
                column.name()
            );
        }
    }
    Ok(DescribedSource {
        schema: arrow_schema(statement.columns(), |_| true)?,
        types: postgres_types(statement.columns()),
        relation: None,
    })
}

fn arrow_schema(
    columns: &[Column],
    is_nullable: impl Fn(&Column) -> bool,
) -> Result<SchemaRef, UnsupportedType> {
    let fields = columns
        .iter()
        .map(|column| {
            let nullable = is_nullable(column);
            arrow_field(
                column.name(),
                column.type_(),
                column.type_modifier(),
                nullable,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn postgres_types(columns: &[Column]) -> Vec<Type> {
    columns
        .iter()
        .map(|column| column.type_().clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use tokio_postgres::error::SqlState;

    use super::*;
    use crate::{
        decode::{BatchBuilder, BatchLimits},
        test_postgres::{PASSWORD, create_schema, reference},
    };

    async fn describe_table(schema: &str, table: &str) -> Result<DescribedSource> {
        let path = format!("/{schema}/{table}");
        let reference = reference("postgres", "localhost", &path, None);
        let session = Session::open(&reference, Some(PASSWORD), false).await?;
        describe(&session, &reference.source).await
    }

    async fn describe_query(query: &str) -> Result<DescribedSource> {
        let reference = reference("postgres", "localhost", "", Some(query));
        let session = Session::open(&reference, Some(PASSWORD), false).await?;
        describe(&session, &reference.source).await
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

            CREATE FOREIGN DATA WRAPPER nullability;
            CREATE SERVER nullability FOREIGN DATA WRAPPER nullability;
            CREATE FOREIGN TABLE remote (id int NOT NULL) SERVER nullability;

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
        for table in ["parent", "remote", "unchecked"] {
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
        let last_page = last_page.parse::<i64>().unwrap();

        for (table, kind, can_select_table) in [
            ("orders", 'r', false),
            ("current_orders", 'v', true),
            ("old_orders", 'm', true),
            ("partitioned", 'p', true),
        ] {
            let path = format!("/facts/{table}");
            let reference = reference("facts_reader", "localhost", &path, None);
            let session = Session::open(&reference, Some(PASSWORD), false)
                .await
                .unwrap();
            let described = describe(&session, &reference.source).await.unwrap();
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
        let admin = create_schema("unreadable").await;
        let sql = "CREATE TABLE places (id int, location point)";
        admin.batch_execute(sql).await.unwrap();

        let unsupported = r#"column "location" has the unsupported type point"#;
        for (described, expected) in [
            (
                describe_table("unreadable", "missing").await,
                "does not exist",
            ),
            (describe_table("unreadable", "places").await, unsupported),
            (describe_query("TABLE unreadable.places").await, unsupported),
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

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_described_table_cannot_change_until_the_session_ends() {
        let admin = create_schema("locking").await;
        let sql = "CREATE TABLE orders (id int)";
        admin.batch_execute(sql).await.unwrap();

        let reference = reference("postgres", "localhost", "/locking/orders", None);
        let session = Session::open(&reference, Some(PASSWORD), false)
            .await
            .unwrap();
        describe(&session, &reference.source).await.unwrap();

        let alter = "SET lock_timeout = 200; ALTER TABLE orders ADD COLUMN note text";
        let error = admin.batch_execute(alter).await.unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::LOCK_NOT_AVAILABLE));

        drop(session);
        let alter = "SET lock_timeout = '30s'; ALTER TABLE orders ADD COLUMN note text";
        admin.batch_execute(alter).await.unwrap();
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
            let reference = reference("policies_reader", "localhost", path, query);

            let session = Session::open(&reference, Some(PASSWORD), false)
                .await
                .unwrap();
            let error = describe(&session, &reference.source).await.err().unwrap();
            let error = format!("{error:#}");
            assert!(error.contains("row-level security policy"), "{error}");

            let session = Session::open(&reference, Some(PASSWORD), true)
                .await
                .unwrap();
            describe(&session, &reference.source).await.unwrap();
            let sql = "SELECT count(*) FROM policies.orders";
            let row = session.client.query_one(sql, &[]).await.unwrap();
            assert_eq!(row.get::<_, i64>(0), 3);
        }
    }
}
