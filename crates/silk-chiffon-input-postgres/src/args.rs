use std::{fmt, num::NonZeroUsize};

use clap::Args;

use crate::limit::ConnectionLimit;

const HELP_HEADING: &str = "Postgres";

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

    /// Limit the Postgres connections of the command.
    ///
    /// The limit covers all tables and servers together. Every --from gets one connection, even if that
    /// exceeds the limit, and one more for each additional time that --query reads it, for example to
    /// join it with itself.
    ///
    /// The other connections split tables and materialized views of more than 1,000 pages, usually about
    /// 8 MB. Views, partitioned tables, and --postgres-query are not split, and neither is a table if
    /// Postgres uses an index to find the rows that --query selects.
    #[arg(
        id = "postgres-max-connections",
        long = "postgres-max-connections",
        value_name = "COUNT",
        default_value = "4",
        value_parser = |count: &str| count.parse::<NonZeroUsize>().map(ConnectionLimit::new),
        help_heading = HELP_HEADING
    )]
    pub(crate) connection_limit: ConnectionLimit,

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
            .field("connection_limit", &self.connection_limit)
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
        assert_eq!(parse(&[]).unwrap().connection_limit.max(), 4);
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
