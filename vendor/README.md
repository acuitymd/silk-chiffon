# Patched DataFusion crates

`datafusion-datasource` and `datafusion-datasource-parquet` are copies of the 56.0.0 releases on crates.io, without their `Cargo.lock` and `Cargo.toml.orig`. silk-chiffon uses them in place of the releases, through `[patch.crates-io]` in its `Cargo.toml`.
