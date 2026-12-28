//! The servers that `scripts/test_postgres.py` starts for the ignored tests.

use std::{
    env::{self, VarError},
    num::NonZeroUsize,
};

use tokio_postgres::{Client, Config, NoTls};

use crate::{
    limit::{ConnectionLimit, CountedConnection},
    reference::PostgresReference,
};

/// The password of the superuser, `postgres`.
pub(crate) const PASSWORD: &[u8] = b"postgres";

/// Returns a reference to the server's `postgres` database.
///
/// `suffix` is the rest of the URL, such as `/schema/table` or `?sslmode=require`.
///
/// `host` is `127.0.0.1` unless a test needs the name in the server's certificate. `localhost` is also
/// `::1`, where nothing listens. A connection to it can get the server's port as its own, connect to
/// itself, and wait forever.
pub(crate) fn reference(
    user: &str,
    host: &str,
    suffix: &str,
    query: Option<&str>,
) -> PostgresReference {
    let url = format!("postgres://{user}@{host}:{}/postgres{suffix}", port());
    PostgresReference::parse(&url, query, |_| Err(VarError::NotPresent)).unwrap()
}

/// Counts a connection toward a limit that nothing else uses.
pub(crate) fn uncounted() -> CountedConnection {
    ConnectionLimit::new(NonZeroUsize::MIN).add_needed()
}

/// Connects to a database as a superuser.
pub(crate) async fn connect(database: &str) -> Client {
    connect_to(port(), database).await
}

/// Connects to the `postgres` database of the standby as a superuser.
pub(crate) async fn connect_to_standby() -> Client {
    connect_to(standby_port(), "postgres").await
}

async fn connect_to(port: u16, database: &str) -> Client {
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("postgres")
        .password(PASSWORD)
        .dbname(database)
        .connect(NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
}

/// Creates a schema for one test and returns a superuser's connection that uses it.
///
/// Tests share the server and run at the same time, so each has its own schema. Roles and foreign
/// servers are not in a schema, so a test names them after its schema. Nothing has to be dropped,
/// because the container is removed.
pub(crate) async fn create_schema(name: &str) -> Client {
    let client = connect("postgres").await;
    let sql = format!("CREATE SCHEMA {name}; SET search_path = {name}");
    client.batch_execute(&sql).await.unwrap();
    client
}

/// Returns the path of `ca.pem`, which signed the server's certificate, or of `other-ca.pem`, which
/// did not.
pub(crate) fn certificate(name: &str) -> String {
    let directory = variable("SILK_CHIFFON_TEST_POSTGRES_CERTIFICATES");
    format!("{directory}/{name}")
}

fn port() -> u16 {
    variable("SILK_CHIFFON_TEST_POSTGRES_PORT").parse().unwrap()
}

/// Returns the port of a standby, which follows the server and cannot be written.
pub(crate) fn standby_port() -> u16 {
    variable("SILK_CHIFFON_TEST_POSTGRES_STANDBY_PORT")
        .parse()
        .unwrap()
}

fn variable(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("{name} is not set; run `just test-postgres`"))
}
