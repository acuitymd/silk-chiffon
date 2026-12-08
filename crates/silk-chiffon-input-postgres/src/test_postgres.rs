//! The server that `scripts/test_postgres.py` starts for the ignored tests.

use std::env::{self, VarError};

use tokio_postgres::{Client, Config, NoTls};

use crate::reference::PostgresReference;

/// The password of the superuser, `postgres`.
pub(crate) const PASSWORD: &[u8] = b"postgres";

/// Returns a reference to the server's `postgres` database.
///
/// `suffix` is the rest of the URL, such as `/schema/table` or `?sslmode=require`.
pub(crate) fn reference(
    user: &str,
    host: &str,
    suffix: &str,
    query: Option<&str>,
) -> PostgresReference {
    let url = format!("postgres://{user}@{host}:{}/postgres{suffix}", port());
    PostgresReference::parse(&url, query, |_| Err(VarError::NotPresent)).unwrap()
}

/// Creates a schema for one test and returns a superuser's connection that uses it.
///
/// Tests share the server and run at the same time, so each has its own schema. Roles and foreign
/// servers are not in a schema, so a test names them after its schema. Nothing has to be dropped,
/// because the container is removed.
pub(crate) async fn create_schema(name: &str) -> Client {
    let (client, connection) = Config::new()
        .host("localhost")
        .port(port())
        .user("postgres")
        .password(PASSWORD)
        .connect(NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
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

fn variable(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("{name} is not set; run `just test-postgres`"))
}
