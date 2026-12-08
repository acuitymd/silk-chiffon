use std::{fmt, num::NonZeroUsize};

use clap::Args;

const HELP_HEADING: &str = "Postgres";
const DEFAULT_MAX_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

#[derive(Args, Clone)]
#[group(id = "postgres-input-args")]
pub(crate) struct PostgresInputArgs {
    /// Read the result of this Postgres query instead of a table.
    ///
    /// The server runs the query, which must be one Postgres SQL statement that returns rows. Every
    /// Postgres --from must name only a database, as in postgres://host/database, and the query
    /// runs against each one. --query runs afterward, over the combined results.
    #[arg(
        id = "postgres-query",
        long = "postgres-query",
        value_name = "SQL",
        value_parser = clap::builder::NonEmptyStringValueParser::new(),
        help_heading = HELP_HEADING
    )]
    pub(crate) query: Option<String>,

    /// Limit the connections used to read one table.
    ///
    /// A table or materialized view of more than 1,000 pages, usually about 8 MB, is split across
    /// connections. Views, partitioned tables, and --postgres-query are not, and neither is a table
    /// if Postgres uses an index to find the rows that --query selects. The limit applies to each
    /// table separately. A --query that reads a table twice, for example to join it with itself, can
    /// use twice as many connections.
    #[arg(
        id = "postgres-max-connections",
        long = "postgres-max-connections",
        value_name = "COUNT",
        default_value_t = DEFAULT_MAX_CONNECTIONS,
        help_heading = HELP_HEADING
    )]
    pub(crate) max_connections: NonZeroUsize,

    /// Read only the rows that row-level security policies allow.
    ///
    /// Without this flag, a read that a policy would filter is an error, so that missing rows do
    /// not go unnoticed.
    #[arg(
        id = "postgres-enable-row-security",
        long = "postgres-enable-row-security",
        help_heading = HELP_HEADING
    )]
    pub(crate) enable_row_security: bool,
}

// a query can contain private names and literals
impl fmt::Debug for PostgresInputArgs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresInputArgs")
            .field("has_query", &self.query.is_some())
            .field("max_connections", &self.max_connections)
            .field("enable_row_security", &self.enable_row_security)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use clap::{Args, Command, FromArgMatches};

    use super::*;

    fn parse(arguments: &[&str]) -> Result<PostgresInputArgs, clap::Error> {
        let command = PostgresInputArgs::augment_args(Command::new("test"));
        let matches = command
            .try_get_matches_from(std::iter::once("test").chain(arguments.iter().copied()))?;
        PostgresInputArgs::from_arg_matches(&matches)
    }

    #[test]
    fn max_connections_defaults_to_four_and_must_be_positive() {
        assert_eq!(parse(&[]).unwrap().max_connections.get(), 4);
        assert!(parse(&["--postgres-max-connections", "0"]).is_err());
    }

    #[test]
    fn debug_output_hides_the_query() {
        let args = parse(&["--postgres-query", "SELECT 'hunter2'"]).unwrap();
        let debug = format!("{args:?}");

        assert!(debug.contains("has_query: true"), "{debug}");
        assert!(!debug.contains("hunter2"), "{debug}");
    }
}
