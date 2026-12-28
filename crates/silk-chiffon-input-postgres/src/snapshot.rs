//! Connections that read the same snapshot of a source.

use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use postgres_protocol::escape::escape_literal;
use tokio::sync::OnceCell;
use tokio_postgres::error::SqlState;

use crate::{
    limit::{ConnectionLimit, CountedConnection},
    reference::PostgresReference,
    session::{NoAnswer, Session, sql_state},
    tasks::{TaskQueue, Tasks},
};

/// The first connection to a source, and what others need to read its snapshot.
///
/// A snapshot can be imported only while the transaction that exported it is open. DataFusion can drop
/// the table after planning, and the stream that reads with the first session can end before another
/// stream connects. So every plan, and every stream that can still connect, has an `Arc` of this.
pub(crate) struct SourceSnapshot {
    pub(crate) reference: PostgresReference,
    password: Option<Vec<u8>>,
    enable_row_security: bool,
    pub(crate) limit: ConnectionLimit,
    /// Its locks keep the source unchanged until the other sessions have theirs.
    pub(crate) first_session: Arc<Session>,
    exported: OnceCell<String>,
}

impl SourceSnapshot {
    /// Opens the first session, whose transaction has the snapshot.
    pub(crate) async fn open(
        reference: PostgresReference,
        password: Option<Vec<u8>>,
        enable_row_security: bool,
        limit: ConnectionLimit,
    ) -> Result<Self> {
        let first_session = Session::open(
            &reference,
            password.as_deref(),
            enable_row_security,
            limit.add_needed(),
        )
        .await?;
        Ok(Self {
            reference,
            password,
            enable_row_security,
            limit,
            first_session: Arc::new(first_session),
            exported: OnceCell::new(),
        })
    }

    /// Returns an ID that other sessions can import.
    ///
    /// The first call needs an idle first session, because a session runs one statement at a time.
    pub(crate) async fn export(&self) -> Result<&str> {
        let id = self.exported.get_or_try_init(|| self.export_once()).await?;
        Ok(id)
    }

    async fn export_once(&self) -> Result<String> {
        let session = &self.first_session;
        let export = session.client.query_one("SELECT pg_export_snapshot()", &[]);
        let row = session
            .run(export)
            .await
            .context("cannot export the Postgres snapshot")?;
        // Dropping the stream of the first session cancels its COPY, and a snapshot cannot be imported
        // from a transaction that failed. After a savepoint, only what follows it fails. Postgres does
        // not export a snapshot after a savepoint, so this runs once for all scans.
        let savepoint = session.client.batch_execute("SAVEPOINT exported");
        session
            .run(savepoint)
            .await
            .context("cannot keep the Postgres snapshot")?;
        Ok(row.get(0))
    }

    /// Opens the one connection that another read of the source always gets.
    pub(crate) async fn open_needed(&self, tasks: &Tasks) -> Result<Session> {
        let session = self.open_session(self.limit.add_needed(), tasks).await;
        session.map_err(|error| {
            if sql_state(&error) == Some(&SqlState::LOCK_NOT_AVAILABLE) {
                anyhow!(
                    "cannot read the Postgres source twice, because another session is waiting to change it, for example with TRUNCATE or ALTER TABLE; run the command again after that change"
                )
            } else {
                error
            }
        })
    }

    /// Opens another connection for a read that already has one.
    ///
    /// Returns `None` if the read has to continue without it. This does not wait for a free connection,
    /// because the caller could be waiting for this partition before it continues to read the one that
    /// would free it.
    pub(crate) async fn open_extra(&self, queue: &TaskQueue) -> Result<Option<Session>> {
        if queue.is_empty() {
            return Ok(None);
        }
        let Some(counted) = self.limit.add_extra() else {
            return Ok(None);
        };
        // A pooler such as PgBouncer can accept the connection, and then wait for a connection to the
        // server that only the end of the read frees.
        let session = tokio::select! {
            session = self.open_session(counted, queue.tasks()) => session,
            () = queue.emptied() => return Ok(None),
        };
        match session {
            Ok(session) => Ok(Some(session)),
            Err(error) if can_continue_without(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Opens a session that reads the snapshot, and locks what `tasks` read.
    async fn open_session(&self, counted: CountedConnection, tasks: &Tasks) -> Result<Session> {
        let snapshot = self.export().await?;
        let session = Session::open(
            &self.reference,
            self.password.as_deref(),
            self.enable_row_security,
            counted,
        )
        .await
        .context("cannot open another connection")?;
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
        let explain = format!("EXPLAIN {}", tasks.sql(0));
        let explain = session.client.execute_typed(&explain, &[]);
        session
            .run(explain)
            .await
            .context("cannot lock the Postgres source")?;
        let reset = "SET LOCAL lock_timeout TO DEFAULT";
        session.run(session.client.batch_execute(reset)).await?;
        prepare_to_read(&session, tasks).await?;
        Ok(session)
    }
}

/// Returns whether a read can continue without the extra connection that failed with `error`.
fn can_continue_without(error: &anyhow::Error) -> bool {
    if error.is::<NoAnswer>() {
        return true;
    }
    let Some(error) = error
        .downcast_ref::<tokio_postgres::Error>()
        .and_then(tokio_postgres::Error::as_db_error)
    else {
        return false;
    };
    match error.code() {
        // the server, the database, or the role has no free connection, or someone waits to change the
        // source
        &SqlState::TOO_MANY_CONNECTIONS | &SqlState::LOCK_NOT_AVAILABLE => true,
        // PgBouncer stopped waiting for a server connection for it. PgBouncer gives these reasons only
        // to a client that waits, and this code to all its own errors.
        &SqlState::PROTOCOL_VIOLATION => {
            matches!(error.message(), "query_wait_timeout" | "query_timeout")
        }
        _ => false,
    }
}

/// Changes the settings of a session for these tasks.
pub(crate) async fn prepare_to_read(session: &Session, tasks: &Tasks) -> Result<()> {
    if matches!(tasks, Tasks::PageRanges { .. }) {
        // Postgres 19 can use several processes to scan a range, which mixes up its rows
        let setting = "SET LOCAL max_parallel_workers_per_gather = 0";
        session.run(session.client.batch_execute(setting)).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::env::VarError;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::*;
    use crate::test_postgres::uncounted;

    async fn read_message_body(stream: &mut TcpStream) {
        let length = stream.read_u32().await.unwrap();
        let mut body = vec![0; length as usize - 4];
        stream.read_exact(&mut body).await.unwrap();
    }

    #[tokio::test]
    async fn a_connection_that_gets_no_answer_in_time_is_optional() {
        // the system accepts the connection, and nothing reads from it
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("postgres://reader@127.0.0.1:{port}/sales?connect_timeout=1");
        let reference =
            PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                .unwrap();
        let session = Session::open(&reference, None, false, uncounted()).await;
        let error = session
            .err()
            .unwrap()
            .context("cannot open another connection");
        assert!(can_continue_without(&error), "{error:#}");
    }

    #[tokio::test]
    async fn a_pooler_that_stops_waiting_for_a_server_leaves_the_read_without_the_connection() {
        const AUTHENTICATED_AND_READY: &[u8] = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
        // what `send_pooler_error` in PgBouncer 1.26.1 sends once `query_wait_timeout` has passed
        const FIELDS: &[u8] = b"SFATAL\0C08P01\0Mquery_wait_timeout\0\0";

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let pooler = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_message_body(&mut stream).await;
            stream.write_all(AUTHENTICATED_AND_READY).await.unwrap();
            // the first statement, which waits for a server connection
            assert_eq!(stream.read_u8().await.unwrap(), b'Q');
            read_message_body(&mut stream).await;
            let length = u32::try_from(FIELDS.len() + 4).unwrap();
            let mut error = vec![b'E'];
            error.extend(length.to_be_bytes());
            error.extend(FIELDS);
            stream.write_all(&error).await.unwrap();
        });

        let url = format!("postgres://reader@127.0.0.1:{port}/sales");
        let reference =
            PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                .unwrap();
        let error = Session::open(&reference, None, false, uncounted())
            .await
            .err()
            .unwrap();
        assert!(can_continue_without(&error), "{error:#}");
        pooler.await.unwrap();
    }
}
