//! The statements that read a source.

use std::{
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use datafusion::sql::sqlparser::{
    dialect::PostgreSqlDialect,
    tokenizer::{Location, Token, Tokenizer},
};
use postgres_protocol::escape::escape_identifier;
use tokio::sync::Notify;

use crate::{
    describe::{DescribedSource, Relation},
    reference::Source,
};

/// Before version 14, Postgres reads the whole table to find the rows in a range of `ctid`s.
const FIRST_VERSION_WITH_RANGE_SCANS: i32 = 140_000;

const PAGES_PER_TASK: usize = 1000;

/// SQL statements that together return every row that a scan needs once.
pub(crate) enum Tasks {
    /// One statement that reads the whole source.
    Whole(String),
    /// One statement for each range of pages of a table.
    PageRanges {
        /// The columns and the table, without conditions.
        select: String,
        /// The conditions that every row has to meet, in parentheses.
        conditions: Vec<String>,
        count: usize,
    },
}

impl Tasks {
    /// Plans page ranges for a table that can be split, and one statement for any other source.
    ///
    /// The statements return the fields of `described` with the indexes in `columns`, for the rows that
    /// meet all of `conditions`. A query has no conditions.
    pub(crate) fn plan(
        source: &Source,
        described: &DescribedSource,
        columns: &[usize],
        conditions: &[String],
    ) -> Self {
        let fields = described.schema.fields();
        let needs_all_columns = columns.iter().copied().eq(0..fields.len());
        let columns = columns
            .iter()
            .map(|index| escape_identifier(fields[*index].name()))
            .collect::<Vec<_>>()
            .join(", ");
        let conditions = conditions
            .iter()
            .map(|condition| format!("({condition})"))
            .collect::<Vec<_>>();

        match source {
            Source::Table { schema, table } => {
                let table = format!("{}.{}", escape_identifier(schema), escape_identifier(table));
                match &described.relation {
                    Some(relation) if can_be_split(relation) => Self::PageRanges {
                        // Each range is its own statement. Without ONLY, a child table that is added
                        // during the read would be part of the later ones.
                        select: format!("SELECT {columns} FROM ONLY {table}"),
                        conditions,
                        count: relation.pages.div_ceil(PAGES_PER_TASK).max(1),
                    },
                    _ => {
                        let select = format!("SELECT {columns} FROM {table}");
                        Self::Whole(with_conditions(&select, &conditions))
                    }
                }
            }
            Source::Query(query) => {
                let query = without_semicolon(query);
                Self::Whole(if needs_all_columns {
                    query.to_owned()
                } else {
                    // the query can end in a `--` comment, so the parenthesis needs its own line
                    format!("SELECT {columns} FROM (\n{query}\n) AS query")
                })
            }
        }
    }

    pub(crate) fn count(&self) -> usize {
        match self {
            Self::Whole(_) => 1,
            Self::PageRanges { count, .. } => *count,
        }
    }

    /// Returns one statement that reads what all tasks read.
    pub(crate) fn whole(&self) -> String {
        match self {
            Self::Whole(select) => select.clone(),
            Self::PageRanges {
                select, conditions, ..
            } => with_conditions(select, conditions),
        }
    }

    /// Returns the statement of a task. `index` is less than `count`.
    pub(crate) fn sql(&self, index: usize) -> String {
        match self {
            Self::Whole(select) => select.clone(),
            Self::PageRanges {
                select,
                conditions,
                count,
            } => {
                let start = index * PAGES_PER_TASK;
                let mut conditions = conditions.clone();
                conditions.push(format!("ctid >= '({start},0)'"));
                // the end of the last range could be larger than the largest page number
                if index + 1 < *count {
                    let end = start + PAGES_PER_TASK;
                    conditions.push(format!("ctid < '({end},0)'"));
                }
                with_conditions(select, &conditions)
            }
        }
    }
}

/// Returns a statement without the semicolon at its end, and without what follows it.
///
/// Postgres accepts the semicolon everywhere except inside COPY (...).
fn without_semicolon(query: &str) -> &str {
    let query = query.trim_end_matches(|end: char| end == ';' || end.is_ascii_whitespace());
    // Only a comment can follow the semicolon here, because the server accepted the query as one statement.
    // If the tokenizer fails, the server gets the text as it is.
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, query)
        .tokenize_with_location()
        .unwrap_or_default();
    let semicolon = tokens.iter().find(|token| token.token == Token::SemiColon);
    semicolon.map_or(query, |token| {
        &query[..byte_offset(query, token.span.start)]
    })
}

/// Lines and columns start at 1, and a column is a character.
fn byte_offset(text: &str, location: Location) -> usize {
    let lines = text.split_inclusive('\n');
    let before = lines.zip(1..location.line).map(|(line, _)| line.len());
    let line = before.sum::<usize>();
    let characters = text[line..].chars().zip(1..location.column);
    line + characters
        .map(|(character, _)| character.len_utf8())
        .sum::<usize>()
}

fn with_conditions(select: &str, conditions: &[String]) -> String {
    if conditions.is_empty() {
        select.to_owned()
    } else {
        format!("{select} WHERE {}", conditions.join(" AND "))
    }
}

fn can_be_split(relation: &Relation) -> bool {
    matches!(relation.kind, 'r' | 'm')
        && !relation.has_children
        // a role needs this to filter on `ctid`
        && relation.can_select_table
        && relation.server_version >= FIRST_VERSION_WITH_RANGE_SCANS
}

/// The tasks that the partitions of one execution have not taken yet.
#[derive(Clone)]
pub(crate) struct TaskQueue {
    tasks: Arc<Tasks>,
    next: Arc<AtomicUsize>,
    emptied: Arc<Notify>,
}

impl TaskQueue {
    pub(crate) fn new(tasks: Tasks) -> Self {
        Self::new_with(Arc::new(tasks))
    }

    /// Returns a queue that has all tasks again.
    pub(crate) fn refilled(&self) -> Self {
        Self::new_with(Arc::clone(&self.tasks))
    }

    fn new_with(tasks: Arc<Tasks>) -> Self {
        Self {
            tasks,
            next: Arc::default(),
            emptied: Arc::default(),
        }
    }

    pub(crate) fn tasks(&self) -> &Tasks {
        &self.tasks
    }

    /// Returns whether every task was taken.
    pub(crate) fn is_empty(&self) -> bool {
        self.next.load(Ordering::Relaxed) >= self.tasks.count()
    }

    /// Waits until every task was taken.
    pub(crate) async fn emptied(&self) {
        let mut emptied = pin!(self.emptied.notified());
        // before the check, so that a notification after it is not missed
        emptied.as_mut().enable();
        if !self.is_empty() {
            emptied.await;
        }
    }

    /// Returns the statement of the next task, or `None` after the last one.
    pub(crate) fn take(&self) -> Option<String> {
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        if index + 1 >= self.tasks.count() {
            self.emptied.notify_waiters();
        }
        (index < self.tasks.count()).then(|| self.tasks.sql(index))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use tokio_postgres::types::Type;

    use super::*;

    fn orders() -> Source {
        Source::Table {
            schema: "public".to_owned(),
            table: "Orders".to_owned(),
        }
    }

    fn relation(pages: usize) -> Relation {
        Relation {
            kind: 'r',
            pages,
            can_select_table: true,
            has_children: false,
            stores_rows: true,
            server_version: 140_000,
        }
    }

    /// Returns a source with the columns `id`, `Unit "List" Price`, and `note`.
    fn described(relation: Option<Relation>) -> DescribedSource {
        let names = ["id", "Unit \"List\" Price", "note"];
        let fields = names.map(|name| Field::new(name, DataType::Int32, true));
        DescribedSource {
            schema: Arc::new(Schema::new(fields.to_vec())),
            types: vec![Type::INT4; 3],
            bytewise_text: vec![false; 3],
            relation,
        }
    }

    /// Plans to read `id` from a table.
    fn plan(relation: Relation, conditions: &[&str]) -> Tasks {
        let conditions = conditions.iter().map(ToString::to_string);
        let table = described(Some(relation));
        Tasks::plan(&orders(), &table, &[0], &conditions.collect::<Vec<_>>())
    }

    /// Returns the condition of a task that reads a page range.
    fn condition(tasks: &Tasks, index: usize) -> String {
        let sql = tasks.sql(index);
        let condition = sql.strip_prefix(r#"SELECT "id" FROM ONLY "public"."Orders" WHERE "#);
        condition.unwrap_or_else(|| panic!("{sql}")).to_owned()
    }

    #[tokio::test]
    async fn a_queue_is_emptied_when_its_last_task_is_taken() {
        let queue = TaskQueue::new(plan(relation(1001), &[]));
        let emptied = queue.emptied();
        let mut emptied = std::pin::pin!(emptied);

        queue.take().unwrap();
        assert!(futures::poll!(emptied.as_mut()).is_pending());
        queue.take().unwrap();
        assert!(futures::poll!(emptied.as_mut()).is_ready());
        assert!(futures::FutureExt::now_or_never(queue.refilled().emptied()).is_none());
    }

    #[test]
    fn page_ranges_cover_every_page_once() {
        for pages in [0, 1, 999, 1000] {
            let tasks = plan(relation(pages), &[]);
            assert_eq!(tasks.count(), 1, "{pages}");
            assert_eq!(condition(&tasks, 0), "ctid >= '(0,0)'", "{pages}");
        }

        let tasks = plan(relation(1001), &[]);
        assert_eq!(tasks.count(), 2);
        let first = "ctid >= '(0,0)' AND ctid < '(1000,0)'";
        assert_eq!(condition(&tasks, 0), first);
        assert_eq!(condition(&tasks, 1), "ctid >= '(1000,0)'");
    }

    #[test]
    fn page_ranges_of_the_largest_table_have_valid_page_numbers() {
        // Postgres rejects a page number above 4294967295
        let tasks = plan(relation(4_294_967_295), &[]);
        assert_eq!(tasks.count(), 4_294_968);
        let second_to_last = "ctid >= '(4294966000,0)' AND ctid < '(4294967000,0)'";
        assert_eq!(condition(&tasks, 4_294_966), second_to_last);
        assert_eq!(condition(&tasks, 4_294_967), "ctid >= '(4294967000,0)'");
    }

    #[test]
    fn only_tables_and_materialized_views_are_split() {
        let materialized_view = Relation {
            kind: 'm',
            ..relation(5000)
        };
        assert_eq!(plan(materialized_view, &[]).count(), 5);

        let kinds = ['v', 'p', 'f'].map(|kind| Relation {
            kind,
            ..relation(5000)
        });
        let others = [
            Relation {
                has_children: true,
                ..relation(5000)
            },
            Relation {
                can_select_table: false,
                ..relation(5000)
            },
            Relation {
                server_version: 139_999,
                ..relation(5000)
            },
        ];
        for relation in kinds.into_iter().chain(others) {
            let case = format!("{relation:?}");
            let tasks = plan(relation, &[]);
            assert_eq!(tasks.count(), 1, "{case}");
            let sql = r#"SELECT "id" FROM "public"."Orders""#;
            assert_eq!(tasks.sql(0), sql, "{case}");
        }
    }

    #[test]
    fn pushdown_adds_the_conditions_to_every_statement() {
        let conditions = [r#""id" = '1' OR "flag""#, r#""note" IS NULL"#];
        let both = r#"("id" = '1' OR "flag") AND ("note" IS NULL)"#;

        let tasks = plan(relation(1001), &conditions);
        let first = format!("{both} AND ctid >= '(0,0)' AND ctid < '(1000,0)'");
        assert_eq!(condition(&tasks, 0), first);
        let last = format!("{both} AND ctid >= '(1000,0)'");
        assert_eq!(condition(&tasks, 1), last);
        let whole = format!(r#"SELECT "id" FROM ONLY "public"."Orders" WHERE {both}"#);
        assert_eq!(tasks.whole(), whole);

        let partitioned = Relation {
            kind: 'p',
            ..relation(0)
        };
        let sql = format!(r#"SELECT "id" FROM "public"."Orders" WHERE {both}"#);
        assert_eq!(plan(partitioned, &conditions).sql(0), sql);
    }

    #[test]
    fn a_comment_can_follow_the_semicolon_of_a_query() {
        for (query, expected) in [
            ("SELECT 1 AS id;", "SELECT 1 AS id"),
            ("SELECT 1 AS id; -- the end;", "SELECT 1 AS id"),
            ("SELECT 1 AS id\n ; /* the\nend */ ;\n", "SELECT 1 AS id\n "),
            (
                "SELECT 'é; -- text',\n 'é' AS e; -- é",
                "SELECT 'é; -- text',\n 'é' AS e",
            ),
            (
                "SELECT $$; -- text$$ -- the end;",
                "SELECT $$; -- text$$ -- the end",
            ),
        ] {
            let source = Source::Query(query.to_owned());
            let tasks = Tasks::plan(&source, &described(None), &[0, 1, 2], &[]);
            assert_eq!(tasks.sql(0), expected);
        }
    }

    #[test]
    fn pushdown_names_only_the_needed_columns() {
        let view = || Relation {
            kind: 'v',
            ..relation(0)
        };
        let query = "SELECT 1 AS id -- the only one";
        for (columns, from_table, from_query) in [
            (
                &[0, 1, 2][..],
                r#"SELECT "id", "Unit ""List"" Price", "note" FROM "public"."Orders""#,
                query,
            ),
            (
                &[2, 1],
                r#"SELECT "note", "Unit ""List"" Price" FROM "public"."Orders""#,
                "SELECT \"note\", \"Unit \"\"List\"\" Price\" FROM (\nSELECT 1 AS id -- the only one\n) AS query",
            ),
            (
                &[],
                r#"SELECT  FROM "public"."Orders""#,
                "SELECT  FROM (\nSELECT 1 AS id -- the only one\n) AS query",
            ),
        ] {
            let table = described(Some(view()));
            let tasks = Tasks::plan(&orders(), &table, columns, &[]);
            assert_eq!(tasks.sql(0), from_table);

            let source = Source::Query(query.to_owned());
            let tasks = Tasks::plan(&source, &described(None), columns, &[]);
            assert_eq!(tasks.sql(0), from_query);
        }
    }
}
