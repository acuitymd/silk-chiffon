//! The rows that a COPY returns.

use std::{error::Error, pin::Pin, sync::Arc};

use anyhow::{Context, Result};
use futures::TryStreamExt;
use tokio_postgres::{
    binary_copy::{BinaryCopyOutRow, BinaryCopyOutStream},
    error::SqlState,
    types::{FromSql, Type},
};

use crate::session::{Session, sql_state};

/// A running COPY, which is canceled if it is dropped before the server completed it.
pub(crate) struct CopyRows {
    session: Arc<Session>,
    columns: usize,
    /// `None` before the COPY starts and after its last row.
    rows: Option<Pin<Box<BinaryCopyOutStream>>>,
    completed: bool,
}

impl CopyRows {
    /// Starts to read the rows of `select`, whose columns have these types.
    pub(crate) async fn start(session: Arc<Session>, select: &str, types: &[Type]) -> Result<Self> {
        // exists before the COPY, so that dropping this future cancels it too
        let mut copy = Self {
            session,
            columns: types.len(),
            rows: None,
            completed: false,
        };
        // `select` can end in a `--` comment, so the parenthesis needs its own line
        let sql = format!("COPY (\n{select}\n) TO STDOUT (FORMAT binary)");
        let rows = copy
            .session
            .run(copy.session.client.copy_out(&sql))
            .await
            .context("cannot start to read from Postgres")?;
        copy.rows = Some(Box::pin(BinaryCopyOutStream::new(rows, types)));
        Ok(copy)
    }

    /// Returns the next row, or `None` once the server completed the COPY.
    pub(crate) async fn next(&mut self) -> Result<Option<CopyRow>> {
        let Some(rows) = &mut self.rows else {
            return Ok(None);
        };
        let row = self
            .session
            .run(rows.try_next())
            .await
            .context("cannot read from Postgres")?;
        if let Some(row) = row {
            let columns = self.columns;
            return Ok(Some(CopyRow { row, columns }));
        }

        // The stream ends before the server says whether the COPY succeeded, and cannot return that
        // answer. If the COPY failed, the server rejects the next statement. Drop the stream first,
        // because its unread messages could block the answer to that statement.
        self.rows = None;
        let answer = self
            .session
            .run(self.session.client.batch_execute("SELECT 1"))
            .await;
        if let Err(error) = answer {
            // this timeout ends only a session that waits, here while the rows are written
            let context =
                if sql_state(&error) == Some(&SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT) {
                    "Postgres closed the connection after the COPY"
                } else {
                    "Postgres did not complete the COPY"
                };
            return Err(error.context(context));
        }
        self.completed = true;
        Ok(None)
    }
}

impl Drop for CopyRows {
    fn drop(&mut self) {
        if !self.completed {
            self.session.cancel();
        }
    }
}

pub(crate) struct CopyRow {
    row: BinaryCopyOutRow,
    columns: usize,
}

impl CopyRow {
    /// Returns the bytes of each field, where `None` is a null.
    pub(crate) fn fields(&self) -> Vec<Option<&[u8]>> {
        (0..self.columns)
            .map(|index| {
                let field = self.row.get::<Option<FieldBytes<'_>>>(index);
                field.map(|FieldBytes(bytes)| bytes)
            })
            .collect()
    }
}

/// The bytes of a field of any type, which `BinaryCopyOutRow` returns only through `FromSql`.
struct FieldBytes<'a>(&'a [u8]);

impl<'a> FromSql<'a> for FieldBytes<'a> {
    fn from_sql(_: &Type, bytes: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Self(bytes))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}
