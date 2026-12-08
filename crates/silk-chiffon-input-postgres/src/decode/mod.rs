//! Decoding of binary COPY rows into Arrow batches.

mod column;
mod numeric;
#[cfg(test)]
mod tests;

use std::{error::Error, sync::Arc};

use arrow::{
    array::{RecordBatch, RecordBatchOptions},
    datatypes::SchemaRef,
    error::ArrowError,
};
use column::{ColumnDecoder, column_decoder};
use thiserror::Error;
use tokio_postgres::types::Type;

type FieldError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Error)]
pub(crate) enum DecodeError {
    #[error("Postgres sent a row with {actual} fields instead of {expected}")]
    FieldCount { expected: usize, actual: usize },
    // not named `source`, because thiserror would add it to the error chain and print it twice
    #[error("cannot decode column {column:?}: {reason}")]
    Field { column: String, reason: FieldError },
    #[error(transparent)]
    Arrow(#[from] ArrowError),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct BatchLimits {
    pub(crate) rows: usize,
    /// Keep this at 128 MiB or less. Arrow counts the items in a list column with an `i32`, and eight
    /// of them fit in one byte of `bool`s.
    pub(crate) bytes: usize,
}

/// Collects COPY rows into Arrow batches.
pub(crate) struct BatchBuilder {
    schema: SchemaRef,
    columns: Vec<Box<dyn ColumnDecoder>>,
    limits: BatchLimits,
    rows: usize,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the COPY reader is not written yet")
)]
impl BatchBuilder {
    /// Creates a builder for columns of `types`, which `arrow_field` mapped to the fields of
    /// `schema`.
    pub(crate) fn new(schema: SchemaRef, types: &[Type], limits: BatchLimits) -> Self {
        let columns = types
            .iter()
            .zip(schema.fields())
            .map(|(postgres_type, field)| column_decoder(postgres_type, field))
            .collect();
        Self {
            schema,
            columns,
            limits,
            rows: 0,
        }
    }

    /// Appends a row, where `None` is a null.
    ///
    /// If the row would take the batch past a limit, the earlier rows are returned as a batch and
    /// the row starts the next one. A row that is larger than the limit gets its own batch.
    pub(crate) fn append(
        &mut self,
        row: &[Option<&[u8]>],
    ) -> Result<Option<RecordBatch>, DecodeError> {
        if row.len() != self.columns.len() {
            return Err(DecodeError::FieldCount {
                expected: self.columns.len(),
                actual: row.len(),
            });
        }
        let row_bytes = row.iter().flatten().map(|field| field.len()).sum::<usize>();
        let full =
            self.rows >= self.limits.rows || self.allocated_bytes() + row_bytes > self.limits.bytes;
        let batch = if full { self.finish()? } else { None };

        for (index, (column, field)) in self.columns.iter_mut().zip(row).enumerate() {
            column.append(*field).map_err(|reason| DecodeError::Field {
                column: self.schema.field(index).name().clone(),
                reason,
            })?;
        }
        self.rows += 1;
        Ok(batch)
    }

    /// Returns the rows that are not in a batch yet, if there are any.
    pub(crate) fn finish(&mut self) -> Result<Option<RecordBatch>, DecodeError> {
        if self.rows == 0 {
            return Ok(None);
        }
        let columns = self
            .columns
            .iter_mut()
            .map(|column| column.finish())
            .collect::<Result<_, _>>()?;
        // without a row count, Arrow rejects a batch that has no columns
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        self.rows = 0;
        Ok(Some(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &options,
        )?))
    }

    /// Returns the size of the buffers that hold the rows that are not in a batch yet.
    pub(crate) fn allocated_bytes(&self) -> usize {
        self.columns
            .iter()
            .map(|column| column.allocated_bytes())
            .sum()
    }
}
