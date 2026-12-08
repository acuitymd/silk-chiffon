//! The statements that read a source.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use postgres_protocol::escape::escape_identifier;

use crate::{describe::Relation, reference::Source};

/// Before version 14, Postgres reads the whole table to find the rows in a range of `ctid`s.
const FIRST_VERSION_WITH_RANGE_SCANS: i32 = 140_000;

const PAGES_PER_TASK: usize = 1000;

/// SQL statements that together return every row of a source once.
pub(crate) enum Tasks {
    /// One statement that reads the whole source.
    Whole(String),
    /// One statement for each range of pages of a table, whose name is quoted.
    PageRanges { table: String, count: usize },
}

impl Tasks {
    /// Plans page ranges for a table that can be split, and one statement for any other source.
    ///
    /// `relation` is `None` for a query.
    pub(crate) fn plan(source: &Source, relation: Option<&Relation>) -> Self {
        match source {
            Source::Table { schema, table } => {
                let table = format!("{}.{}", escape_identifier(schema), escape_identifier(table));
                match relation {
                    Some(relation) if can_be_split(relation) => Self::PageRanges {
                        table,
                        count: relation.pages.div_ceil(PAGES_PER_TASK).max(1),
                    },
                    _ => Self::Whole(format!("SELECT * FROM {table}")),
                }
            }
            // a statement can end in a semicolon, but not inside COPY (...)
            Source::Query(query) => Self::Whole(
                query
                    .trim_end_matches(|end: char| end == ';' || end.is_ascii_whitespace())
                    .to_owned(),
            ),
        }
    }

    pub(crate) fn count(&self) -> usize {
        match self {
            Self::Whole(_) => 1,
            Self::PageRanges { count, .. } => *count,
        }
    }

    /// Returns the statement of a task. `index` is less than `count`.
    pub(crate) fn sql(&self, index: usize) -> String {
        match self {
            Self::Whole(select) => select.clone(),
            Self::PageRanges { table, count } => {
                let start = index * PAGES_PER_TASK;
                // Each range is its own statement. Without ONLY, a child table that is added during the
                // read would be part of the later ones.
                let mut sql = format!("SELECT * FROM ONLY {table} WHERE ctid >= '({start},0)'");
                // the end of the last range could be larger than the largest page number
                if index + 1 < *count {
                    let end = start + PAGES_PER_TASK;
                    sql.push_str(&format!(" AND ctid < '({end},0)'"));
                }
                sql
            }
        }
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
}

impl TaskQueue {
    pub(crate) fn new(tasks: Tasks) -> Self {
        Self {
            tasks: Arc::new(tasks),
            next: Arc::default(),
        }
    }

    /// Returns a queue that has all tasks again.
    pub(crate) fn refilled(&self) -> Self {
        Self {
            tasks: Arc::clone(&self.tasks),
            next: Arc::default(),
        }
    }

    pub(crate) fn tasks(&self) -> &Tasks {
        &self.tasks
    }

    /// Returns the statement of the next task, or `None` after the last one.
    pub(crate) fn take(&self) -> Option<String> {
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        (index < self.tasks.count()).then(|| self.tasks.sql(index))
    }
}

#[cfg(test)]
mod tests {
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
            server_version: 140_000,
        }
    }

    fn page_ranges(pages: usize) -> Tasks {
        Tasks::plan(&orders(), Some(&relation(pages)))
    }

    /// Returns the condition of a task that reads a page range.
    fn condition(tasks: &Tasks, index: usize) -> String {
        let sql = tasks.sql(index);
        let condition = sql.strip_prefix(r#"SELECT * FROM ONLY "public"."Orders" WHERE "#);
        condition.unwrap_or_else(|| panic!("{sql}")).to_owned()
    }

    #[test]
    fn page_ranges_cover_every_page_once() {
        for pages in [0, 1, 999, 1000] {
            let tasks = page_ranges(pages);
            assert_eq!(tasks.count(), 1, "{pages}");
            assert_eq!(condition(&tasks, 0), "ctid >= '(0,0)'", "{pages}");
        }

        let tasks = page_ranges(1001);
        assert_eq!(tasks.count(), 2);
        let first = "ctid >= '(0,0)' AND ctid < '(1000,0)'";
        assert_eq!(condition(&tasks, 0), first);
        assert_eq!(condition(&tasks, 1), "ctid >= '(1000,0)'");
    }

    #[test]
    fn page_ranges_of_the_largest_table_have_valid_page_numbers() {
        // Postgres rejects a page number above 4294967295
        let tasks = page_ranges(4_294_967_295);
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
        assert_eq!(Tasks::plan(&orders(), Some(&materialized_view)).count(), 5);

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
        for relation in kinds.iter().chain(&others) {
            let tasks = Tasks::plan(&orders(), Some(relation));
            assert_eq!(tasks.count(), 1, "{relation:?}");
            let sql = r#"SELECT * FROM "public"."Orders""#;
            assert_eq!(tasks.sql(0), sql, "{relation:?}");
        }
    }
}
