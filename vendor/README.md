# Patched DataFusion crates

`datafusion-datasource` and `datafusion-datasource-parquet` are the 56.0.0 releases from crates.io with fixes for three bugs that return wrong results. No DataFusion release has these fixes yet. silk-chiffon uses the copies in place of the releases, through `[patch.crates-io]` in the `Cargo.toml` of this repository.

## What is changed

Each changed file says so at its top.

- **NaN in float columns:** Parquet leaves NaN out of the min and max of a column, and DataFusion used them as if it didn't. A NaN could be replaced by another value, or a filter could drop its row. The min and max of a float column now count only if the file uses `IEEE_754_TOTAL_ORDER` for it and says that it has no NaN. This is [apache/datafusion#27290](https://github.com/apache/datafusion/pull/27290) at commit `e2d5990`.
- **Order across row groups:** a Parquet file says for each row group how its rows are sorted. DataFusion took that as the order of the whole file, and skipped sorts that were needed. Now the min and max of the row groups must prove it. This is [apache/datafusion#27163](https://github.com/apache/datafusion/pull/27163) at commit `7927a0a`, with the changes that its reviewers asked for: it ignores a min and max in the wrong byte order, converts the schema only once for statistics and order, and has more tests.
- **Nested sort columns:** for a file that is sorted by `s.x`, or by `s.y` and then `x`, DataFusion assumed the order of the top-level column `x`. The order now ends at the first nested column. This fix is ours.

`Cargo.lock` and `Cargo.toml.orig` of the crates are left out.

## Tests

`just test-vendor` runs the crates' own tests, with the workspace in `vendor/Cargo.toml`. CI doesn't run them. It runs tests for all three bugs in `tests/transform_integration_test.rs`.

## Updating DataFusion

The patch applies only to version 56.0.0. With another version, Cargo warns that the patch was not used, and builds without the fixes.

- **If the new version has all three fixes:** delete `vendor/`, and everything that names it in `Cargo.toml`, `dprint.json`, `justfile` and `.gitattributes`. Keep the tests.
- **If it doesn't:** replace both copies with the new release, and apply the changes again.
