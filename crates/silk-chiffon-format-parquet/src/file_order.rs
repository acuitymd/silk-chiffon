//! The order of all the rows of a Parquet file that silk-chiffon wrote.
//!
//! Parquet's `sorting_columns` say how the rows of each row group are sorted, and nothing about the
//! order of the row groups. DataFusion takes them for the whole file only when the min and max of the
//! row groups show that order, which they can't for a file sorted by `a, b` in which a value of `a`
//! continues into the next row group. silk-chiffon writes each file from one sorted stream, so it
//! records that the whole file is sorted, and trusts that record when it reads the file.

use serde::{Deserialize, Serialize};

/// The key-value metadata that holds a list of [`SortedColumn`] as JSON.
pub(crate) const KEY: &str = "silk-chiffon.file_sort_order";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct SortedColumn {
    pub(crate) column: String,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
}
