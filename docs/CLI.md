<!-- Generated from the CLI by `just docs`; edit the clap definitions, not this file. -->

# Command-Line Help for `silk-chiffon`

This document contains the help content for the `silk-chiffon` command-line program.

**Command Overview:**

- [`silk-chiffon`↴](#silk-chiffon)
- [`silk-chiffon transform`↴](#silk-chiffon-transform)
- [`silk-chiffon detect`↴](#silk-chiffon-detect)
- [`silk-chiffon inspect`↴](#silk-chiffon-inspect)
- [`silk-chiffon inspect arrow`↴](#silk-chiffon-inspect-arrow)
- [`silk-chiffon inspect parquet`↴](#silk-chiffon-inspect-parquet)
- [`silk-chiffon inspect vortex`↴](#silk-chiffon-inspect-vortex)
- [`silk-chiffon completions`↴](#silk-chiffon-completions)

## `silk-chiffon`

Silky smooth conversion between columnar data formats 💝

**Usage:** `silk-chiffon <COMMAND>`

###### **Subcommands:**

- `transform` — Transform data between formats with optional filtering, sorting, merging, and partitioning.
- `detect` — Detect the format of an input
- `inspect` — Inspect file metadata and structure.
- `completions` — Generate shell completions for your shell.

## `silk-chiffon transform`

Transform data between formats with optional filtering, sorting, merging, and partitioning.

Examples:

    # Simple conversion
    silk-chiffon transform --from input.arrow --to output.parquet

    # Merge multiple files
    silk-chiffon transform --from file1.arrow --from file2.arrow --to merged.parquet

    # Partition into multiple files
    silk-chiffon transform --from input.arrow --to-many "{{region}}.parquet" --by region

    # Merge and partition with glob
    silk-chiffon transform --from-pattern '*.arrow' \
      --to-many "{{year}}/{{month}}.parquet" --by year,month

**Usage:** `silk-chiffon transform [OPTIONS]`

###### **Options:**

- `--from <FROM>` — Exact input reference. May be specified multiple times
- `--from-pattern <FROM_PATTERN>` — File location pattern. May be specified multiple times
- `--allow-unmatched-patterns` — Allow an individual file location pattern to match no files
- `--input-format <INPUT_FORMAT>` — Override file input format detection

  Possible values: `arrow`, `parquet`, `vortex`

- `--file-format <FILE_FORMAT>` — Override file output format detection

  Possible values: `arrow`, `parquet`, `vortex`

- `--to <TO>` — Exact file or service output target
- `--to-many <TO_MANY>` — File output template for partitioning (e.g., "{{region}}.parquet"). Requires --by
- `-d`, `--dialect <DIALECT>` — The query dialect to use

  Default value: `duckdb`

  Possible values: `duckdb`, `generic`, `mysql`, `postgresql`, `hive`, `sqlite`, `snowflake`, `redshift`, `mssql`, `clickhouse`, `bigquery`, `ansi`, `databricks`

- `-e`, `--exclude-columns <EXCLUDE_COLUMNS>` — Names of columns to exclude from the output
- `-q`, `--query <QUERY>` — SQL query to apply to the data. The input data is available as table 'data'.

  farm_fingerprint(value) hashes a string or binary value to the same signed
  64-bit integer as BigQuery's FARM_FINGERPRINT. A NULL input returns NULL.

  Examples:

      --query "SELECT * FROM data WHERE status = 'active'"
      --query "SELECT id, name, amount FROM data"
      --query "SELECT region, SUM(amount) FROM data GROUP BY region"
      --query "SELECT *, amount * 1.1 as adjusted FROM data"
      --query "SELECT farm_fingerprint(order_id) AS fingerprint FROM data"
- `-s`, `--sort-by <SORT_BY>` — Sort the data by one or more columns before writing.

  Format: A comma-separated list like `col_a,col_b:desc,col_c`.
- `--sort-engine <SORT_ENGINE>` — The sort implementation, for --sort-by and for --by with the sort-single strategy.

  `parallel` splits the rows it has buffered by key range, sorts the ranges on --target-partitions threads, and writes them out in order. When the memory pool is full it writes what it has sorted to the spill path and continues, so a small --memory-budget slows the sort. It never takes more than the pool grants. It fails only when the pool is too small for the memory it needs to start, for one batch, or for the least it needs to merge what it spilled, which grows with the index of a large spill and with rows wider than the first batch's. The error says what it could not get.

  `parallel` keeps each row as one run of bytes in Arrow's row format, and is slower when a column cannot be kept that way. It then keeps the input batches whole, and merges what it spills in a few large stretches of the key range, one at a time when memory is short. The columns are dictionaries whose values are lists, structs, maps, unions, booleans, durations, intervals, dictionaries, or run-end encoded, and dictionaries in columns that may not be null, alone or nested in another column. --explain-analyze shows `rows=batches` on the `ParallelSortExec` line of such a sort.

  `datafusion` sorts each partition separately and merges them on one thread. It can fail with "Additional allocation failed for ExternalSorterMerge" when the pool is full. A sort whose key is, or holds at any depth, a dictionary of lists, structs, maps, or unions uses it whatever this is set to.

  Default value: `parallel`

  Possible values:
  - `parallel`:
    Splits rows by key range and sorts the ranges in parallel. Spills when the memory pool refuses more memory, and never takes more than the pool grants: it fails only when the pool is too small for the memory it needs to start, for one batch, or for the least it needs to merge what it spilled
  - `datafusion`:
    DataFusion's sort: one sorter per partition, merged on one thread

- `--memory-budget <MEMORY_BUDGET>` — Target memory budget. Best-effort, not a hard limit.

  Accepts a byte size (e.g. "8GB"), "total[:pct]" for a percentage of total RAM, "available[:pct]" for a percentage of free RAM, or "reserve:<size>" to use total RAM minus a reserved amount. All keyword modes (total, available, reserve) support an optional minimum: "total:80:min:4GB". Examples: "total:90", "available:60%", "reserve:2GB:min:1GB", "4GB".

  The memory pool, which sorts and DataFusion's operators reserve from, is 75% of the budget when the transform sorts and 25% when it does not, and never grants more than that when asked. Output writers, and most input readers, do not reserve from the pool, which is what can take the process over the budget.

  Setting this too low fails the transform. The sort needs memory to start, which grows with --target-partitions and the width of the rows, and the error says how much.

  Default: 80% of total memory, container-aware on Linux.

  Default value: `total:80%`
- `--non-spillable-reserve <NON_SPILLABLE_RESERVE>` — Reserve memory for operators that cannot spill.

  Keeps part of the memory pool free for consumers that cannot spill, such as input readers and the `datafusion` sort engine's merge, beside what they already hold. Spillable operators (sorts, aggregations) that hold memory are refused more once it would leave less than the reserve free, and spill instead. The pool grants no more than its size when asked, so a consumer that cannot spill and finds the pool full fails the transform. A larger reserve makes that less likely, and leaves the sort less to buffer, so it spills sooner.

  The pool is 75% of `--memory-budget` when the transform sorts and 25% when it does not.

  Accepts a percentage (e.g. "10%", "10") or a fixed byte size (e.g. "200MB"). Percentages are resolved against the memory pool size.

  Default: 20% of the pool.
- `--memory-pool-top-consumers <MEMORY_POOL_TOP_CONSUMERS>` — Number of top memory consumers to report in out-of-memory error messages.

  When a memory allocation fails, the error message includes the N largest memory consumers to help diagnose what is using the pool. Set to 0 to report all consumers.

  Default: 10.

  Default value: `10`
- `-t`, `--thread-budget <THREAD_BUDGET>` — Target thread budget for parallel work. Best-effort, not a hard limit.

  Accepts a number (e.g. "8"), "reserve:N" to use all CPUs minus N (minimum 1), or "reserve:N:min:M" for a custom minimum. Examples: "8", "reserve:2", "reserve:2:min:4".

  Split between encoding and query execution based on workload. Thread pools intentionally overcommit since not all threads are active simultaneously.

  Default: all CPU cores.
- `--target-partitions <TARGET_PARTITIONS>` — Number of partitions for query execution parallelism.

  Controls how DataFusion partitions data during queries (aggregations, joins, sorts), and how many threads the `parallel` sort engine sorts on. Higher values increase parallelism but use more memory.

  Default: auto-detected based on workload. With sorting (--sort-by or --by): 75% of available CPU cores. Without sorting: DataFusion default.
- `--spill-path <SPILL_PATH>` — Directory for spilling intermediate data when memory limit is exceeded.

  When DataFusion operators (sort, group by, aggregation) exceed the memory limit, they spill to this path. Default: system temp directory.
- `--spill-compression <SPILL_COMPRESSION>` — Compression for spilled intermediate data.

  Controls compression when DataFusion spills to disk. Lz4 is faster but produces larger files; zstd achieves better compression but is slower.

  Default value: `lz4`

  Possible values: `none`, `lz4`, `zstd`

- `--max-spill-size <MAX_SPILL_SIZE>` — Maximum disk space for spilled intermediate data.

  Caps the combined size of the spill files that exist at one time, after compression. A transform that needs more fails instead of filling the disk. Accepts a byte size (e.g. "500GB", "1TiB").

  Default: 100 GiB.
- `--max-spill-merge-fan-in <MAX_SPILL_MERGE_FAN_IN>` — Maximum number of spill files merged in one pass of a spilled sort or aggregation.

  When a sort partition runs out of memory, it sorts the rows it has buffered and writes them to disk as a spill file. After its input ends, it merges its spill files. Each spill file in a merge pass reserves memory that cannot be spilled, up to four times the file's largest batch. Without a limit, a pass reserves room for as many spill files as the memory pool has free and holds that memory until the pass ends. One partition's merge can then take most of the pool, and another partition's merge can fail with "Additional allocation failed for ExternalSorterMerge".

  With a limit, a pass merges at most this many spill files into a new spill file, repeating until the rest fit in one pass. A lower limit caps what a pass reserves beyond the merge memory the sort set aside when it started, so it saves memory only once that many files need more than that. When a sort has more spill files than the limit, it writes the data to disk more times. Each extra pass writes its new spill file while the files it merges are still on disk, so those passes also raise the peak disk space spill files use and can hit --max-spill-size where an unlimited merge would not.

  The limit does not apply to the merge a partition runs over its buffered batches to write each spill file. That merge can fail with the same error. --non-spillable-reserve keeps part of the pool out of reach of buffered sort input, which makes that failure less likely. It also leaves sorts less memory to buffer, so a reserve that is too large can make them fail with "Not enough memory to continue external sort" instead.

  This applies to sorts with --sort-engine datafusion and to aggregations. The default sort sizes its own merges from the memory pool and ignores it.

  Must be at least 2. Default: no limit.
- `--explain-analyze` — Print where the transform spent its time, to stderr, when it finishes.

  Shows how long the inputs took to open, how long planning and execution took, and the executed plan with each operator's metrics. For a sort, the metrics separate time waiting for input (`input_wait_time`) from time waiting for the output to be written (`output_wait_time`). Time metrics are summed over an operator's partitions, so they can exceed the wall time.
- `--preserve-input-order` — Preserve the row order from the input file in the output.

  By default, DataFusion reads files using multiple partitions for parallelism, which can interleave rows. This flag forces single-partition reading to maintain the original row order. Only valid for single-file-to-single-file transforms without queries or sorting.

  Default value: `false`
- `-b`, `--by <BY>` — Column(s) to partition by (comma-separated for multi-column partitioning). Partition output by column values. Only primitive types (integers, floats, strings, dates, etc.) are supported. Complex types (arrays, structs, maps) will error
- `--partition-strategy <PARTITION_STRATEGY>` — Partitioning strategy for writing output files

  Default value: `sort-single`

  Possible values:
  - `sort-single`:
    Sort by partition columns first, then write one file at a time. Keeps at most one output sink open but requires sorting the entire dataset. Best for high-cardinality partition columns, or when partition columns are highly fragmented
  - `nosort-multi`:
    Keep one output sink open per partition and write rows directly. No sorting required, preserves input order within each partition. Best for low-cardinality partition columns with low fragmentation
  - `nosort-evict`:
    Like nosort-multi but caps the number of simultaneously open partition writers. When the cap is hit, the least-recently-written partition is finalized. If that partition reappears, `file_number` advances and the complete template is rendered again. Requires a direct unconditional `{{ file_number }}` interpolation in `--to-many`. Best for high-cardinality partitions where sorting is too expensive. Per-writer concurrency is minimized (sequential encoding) since parallelism comes from having many partition writers active simultaneously

- `--max-open-partitions <MAX_OPEN_PARTITIONS>` — Maximum number of partition output sinks to keep open simultaneously. When this limit is reached, the least-recently-written partition is finalized. Only used with --partition-strategy=nosort-evict. Defaults to 100
- `--output-format <OUTPUT_FORMAT>` — Select JSON or text for the requested listings.

  Defaults to text on a terminal and JSON for redirected output or a listing file. Legacy file format names also work here. To select both the listing and file formats, use --file-format to choose the writer.

  Possible values: `json`, `text`, `arrow`, `parquet`, `vortex`

- `-l`, `--list-outputs <LIST_OUTPUTS>` — List the output files after they are written, with --to or --to-many.

  Pass this flag on its own. Older commands may pass json or text directly.

  Possible values:
  - `text`:
    Human-readable text selected by the host CLI
  - `json`:
    Structured JSON selected by the host CLI

- `--list-gcs-uploads` — List completed GCS outputs with their generation and ETag when GCS returned them
- `--list-schema` — List the schema shared by the output files
- `--list-outputs-file <LIST_OUTPUTS_FILE>` — Write the requested listings to a file instead of stdout.

  Refuses a path that resolves to a file the transform wrote, after following symlinks and `..`. The outputs stay, and the transform fails without a listing.
- `--output-hash <OUTPUT_HASH>` — Add these digests of each output file to the output listing (comma-separated).

  Each digest is computed from the bytes as they are written, so nothing is read back.

  Possible values:
  - `md5`:
    MD5, 16 bytes
  - `crc32c`:
    CRC-32C, 4 bytes. Google Cloud Storage keeps one for every object
  - `sha1`:
    SHA-1, 20 bytes
  - `sha256`:
    SHA-256, 32 bytes

- `--create-dirs` — Create file-output directories as needed

  Default value: `true`
- `--gcs-stream-upload` — Upload GCS outputs in one stream per object. Without --overwrite, create only
- `--gcs-if-generation-match <GENERATION>` — Stream to a single GCS target, replacing only the given generation (0 means create only)
- `--overwrite` — Overwrite existing file outputs
- `--object-store-upload-part-size <PART_SIZE>` — Adaptive single-put threshold and multipart part size

  Default value: `10MiB`
- `--object-store-max-in-flight-parts <MAX_IN_FLIGHT_PARTS>` — Maximum multipart part requests in flight across the command

  Default value: `8`
- `--storage-max-retries <MAX_RETRIES>` — Maximum retries for one backend request

  Default value: `10`
- `--storage-retry-timeout <RETRY_TIMEOUT>` — Elapsed-time limit checked after each failed attempt, measured from the initial request. A download that received at least 8 MiB since then continues with a new request and a new limit

  Default value: `3m`
- `--storage-initial-backoff <INITIAL_BACKOFF>` — First delay before a retry

  Default value: `100ms`
- `--storage-max-backoff <MAX_BACKOFF>` — Maximum delay between retries

  Default value: `15s`
- `--storage-backoff-base <BACKOFF_BASE>` — Multiplier used by the backend retry policy

  Default value: `2`
- `--gcs-endpoint <URL>` — Override the Google Cloud Storage API endpoint
- `--gcs-grpc-endpoint <URL>` — Override the GCS gRPC endpoint used for streaming uploads
- `--gcs-anonymous` — Send unsigned requests without discovering credentials
- `--gcs-request-timeout <DURATION>` — Limit how long Google Cloud Storage can be unresponsive during a request. The default is 30s, or 3m for a streaming upload
- `--s3-region <REGION>` — Override the region discovered from the AWS environment
- `--s3-endpoint <URL>` — Override the S3 API endpoint for an S3-compatible service
- `--s3-addressing-style <STYLE>` — Select path-style or virtual-hosted-style S3 requests

  Possible values: `path`, `virtual`

- `--s3-anonymous` — Send unsigned requests without discovering credentials
- `--s3-request-timeout <DURATION>` — Limit how long S3 can be unresponsive during a request. The default is 30s
- `--arrow-compression <ARROW_COMPRESSION>` — Arrow IPC compression codec

  Default value: `none`

  Possible values: `zstd`, `lz4`, `none`

- `--arrow-format <ARROW_FORMAT>` — Arrow IPC format (file or stream)

  Default value: `file`

  Possible values: `file`, `stream`

- `--arrow-record-batch-size <ARROW_RECORD_BATCH_SIZE>` — Arrow record batch size

  Default value: `122880`
- `--arrow-writing-queue-size <ARROW_WRITING_QUEUE_SIZE>` — Arrow writer queue size (number of batches buffered before backpressure)

  Default value: `16`
- `--parquet-bloom-all <[fpp=VALUE][,ndv=VALUE]>` — Enable bloom filters for columns (default behavior).

  DICTIONARY/BLOOM INTERACTION:
  Bloom filters are coupled to dictionary encoding decisions:
  - Columns that KEEP dictionary encoding -> bloom filter enabled (using analyzed NDV)
  - Columns where dictionary is DISABLED (high cardinality) -> bloom filter disabled
  - This coupling exists because both features degrade for high-cardinality data

  To force bloom filters ON regardless of dictionary decisions, specify explicit NDV:

      --parquet-bloom-column "high_card_col:ndv=100000"

  NESTED TYPES (structs, lists, maps):
  Bloom filters apply to leaf columns within nested structures. The column path uses
  dot notation (e.g., "struct_col.field" or "list_col.element").

  Formats:

      --parquet-bloom-all                       # Use defaults (fpp=0.01, auto NDV)
      --parquet-bloom-all "fpp=VALUE"           # Custom false positive probability
      --parquet-bloom-all "ndv=VALUE"           # Force bloom on with explicit NDV
      --parquet-bloom-all "fpp=VALUE,ndv=VALUE" # Both custom

  CONFLICTS: Cannot be used with --parquet-bloom-all-off.

  Examples:

      --parquet-bloom-all  # Bloom for low-cardinality columns
      --parquet-bloom-all "fpp=0.001"  # Tighter false positive rate
      --parquet-bloom-all "ndv=10000"  # Force bloom on all columns
      --parquet-bloom-all --parquet-bloom-column-off user_id  # Exclude user_id
- `--parquet-bloom-all-off` — Disable bloom filters for all columns.

  Use with --parquet-bloom-column to enable bloom filters for specific columns only.

  CONFLICTS: Cannot be used with --parquet-bloom-all.

  Examples:

      --parquet-bloom-all-off                                 # No bloom filters
      --parquet-bloom-all-off --parquet-bloom-column user_id  # Only user_id
- `--parquet-bloom-column <COLUMN[:fpp=VALUE][,ndv=VALUE]>` — Enable or customize bloom filters for specific columns.

  Overrides --parquet-bloom-all-off for the specified columns.

  Without explicit NDV, the bloom filter depends on the dictionary decision.
  See `--parquet-bloom-all`.
  WITH explicit NDV: bloom filter is FORCED ON regardless of dictionary encoding.

  Use explicit NDV to enable bloom filters on high-cardinality columns that won't
  use dictionary encoding (e.g., UUIDs, timestamps).

  NESTED TYPES: Use dot notation for nested paths (e.g., "user.address"). This matches
  all leaf columns under that path, so you don't need to know Parquet internal naming.

  Formats:

      COLUMN                     # Depends on dictionary decision
      COLUMN:fpp=VALUE           # Custom false positive probability
      COLUMN:ndv=VALUE           # Force bloom ON with explicit NDV
      COLUMN:fpp=VALUE,ndv=VALUE # Both custom

  CONFLICTS: Cannot specify same column in both --parquet-bloom-column and
  --parquet-bloom-column-off.

  Examples:

      --parquet-bloom-column "region"                    # If region keeps dictionary
      --parquet-bloom-column "user.address"              # All leaves under user.address
      --parquet-bloom-column "user_id:ndv=1000000"
      # Force bloom on a high-cardinality column
      --parquet-bloom-column "user_id:fpp=0.001"         # Tighter FPP
- `--parquet-bloom-column-off <COLUMN>` — Disable bloom filter for specific columns (repeatable).

  Overrides --parquet-bloom-all for the specified columns.

  NESTED TYPES: Use dot notation for nested paths (e.g., "user.address"). This disables
  bloom filters for all leaf columns under that path.

  CONFLICTS: Cannot specify same column in both --parquet-bloom-column and
  --parquet-bloom-column-off.

  Examples:

      --parquet-bloom-all --parquet-bloom-column-off user_id  # All except user_id
      --parquet-bloom-column-off "user.address"  # Disable all user.address leaves
      --parquet-bloom-column-off col1 --parquet-bloom-column-off col2  # Disable multiple
- `--parquet-buffer-size <PARQUET_BUFFER_SIZE>` — Encoding buffer size for Parquet writing (e.g., "32MB", "64MB", "1GB").

  Controls the bytes buffered between Parquet encoding and the object upload. Supports suffixes: B, KB, MB, GB, TB (or KiB, MiB, GiB, TiB for binary). Default: 32MB.
- `--parquet-dictionary-all-off` — Disable dictionary encoding globally for all Parquet columns.

  Dictionary encoding builds a dictionary of unique values and stores references to it,
  which is effective for low-cardinality columns (few unique values). When disabled,
  columns use their data page encoding directly (see --parquet-encoding).

  DEFAULT BEHAVIOR (without this flag):
  - Most primitive columns use "analyze" mode. Cardinality analysis
    decides per row group.
    whether to use dictionary (disabled if >20% distinct values)
  - Floats use "always" mode: high cardinality makes analysis unhelpful
  - Nested columns (structs, lists, maps) use "always" mode: dictionary encoding is
    always attempted (parquet-rs handles overflow gracefully)

  BLOOM FILTER IMPACT: Disabling dictionary also disables bloom filters for affected
  columns (unless explicit NDV is provided via --parquet-bloom-column).

  Use --parquet-dictionary-column to re-enable for specific columns.
- `--parquet-dictionary-column <COLUMN:MODE>` — Enable dictionary encoding for specific columns. Can be specified multiple times.

  Overrides --parquet-dictionary-all-off for the named columns.

  Format: COLUMN:MODE where MODE is:
  - analyze: Cardinality analysis decides per-row-group (disabled if >20% distinct)
  - always: Always attempt dictionary; parquet-rs handles overflow gracefully

  NON-ANALYZABLE TYPES:
  Cardinality analysis only works on certain types. Non-analyzable types (nested types
  like structs/lists/maps, and floats due to high cardinality) automatically use "always"
  mode even if you specify "analyze". Use dot notation for nested paths
  (e.g., "user.address").
  This enables dictionary for all leaf columns under that path.

  BLOOM FILTER INTERACTION:
  The cardinality analysis from "analyze" mode also provides NDV for bloom filter sizing.
  When dictionary is disabled (high cardinality), bloom filters are also disabled unless
  you provide explicit NDV via --parquet-bloom-column.

  CONFLICTS: Cannot specify same column in both --parquet-dictionary-column and
  --parquet-dictionary-column-off.

  Examples:

      --parquet-dictionary-column region:analyze       # Let analysis decide
      --parquet-dictionary-column region:always        # Force dictionary on
      --parquet-dictionary-column "user.address:always"   # All user.address leaves
- `--parquet-column-encoding <COLUMN=ENCODING>` — Set data page encoding for specific columns. Can be specified multiple times.

  Overrides --parquet-encoding and automatic encoding selection for the named column.

  DICTIONARY INTERACTION:
  - Dictionary ENABLED: this encoding is used when dictionary overflows
  - Dictionary DISABLED: this encoding is used for all data

  NESTED TYPES: Use dot notation for nested paths (e.g., "user.address"). This sets
  encoding for all leaf columns under that path.

  Format: COLUMN=ENCODING

  Options: plain, rle, delta-binary-packed, delta-length-byte-array, delta-byte-array,
  byte-stream-split

  Examples:

      --parquet-column-encoding id=delta-binary-packed
      # Efficient for sorted integers
      --parquet-column-encoding name=delta-byte-array       # Efficient for strings
      --parquet-column-encoding price=byte-stream-split     # Efficient for floats
- `--parquet-column-encoding-threads <PARQUET_COLUMN_ENCODING_THREADS>` — Number of threads for CPU-bound parquet column encoding.

  Controls the rayon thread pool size for encoding columns within row groups. Column encoding is CPU-intensive and benefits from parallelism.

  Default: 75% of available CPU cores, or 25% when the transform's sort, from --sort-by or --by with sort-single, leaves DataFusion's sort, or its merge of partitions that are each in order, merging while the output is encoded. That is with --sort-engine datafusion, when the default engine hands a sort it cannot do to DataFusion's, or when the input is already in order but in several partitions.
- `--parquet-ingestion-queue-size <PARQUET_INGESTION_QUEUE_SIZE>` — Queue size for record batches waiting to be assembled into row groups.

  Controls backpressure between the data source and ingestion stage. Higher values allow the source to stay ahead of row group assembly.

  Default value: `1`
- `--parquet-encoding-queue-size <PARQUET_ENCODING_QUEUE_SIZE>` — Queue size for row groups waiting to be encoded.

  Controls backpressure between ingestion and encoding stages. Higher values allow more row groups to be assembled while encoders are busy.

  Default value: `4`
- `--parquet-writing-queue-size <PARQUET_WRITING_QUEUE_SIZE>` — Queue size for encoded row groups waiting to be serialized to the output.

  Controls backpressure between encoding and I/O stages. Higher values allow more encoding to proceed while I/O is in progress.

  Default value: `4`
- `--parquet-dictionary-column-off <COLUMN>` — Disable dictionary encoding for specific columns. Can be specified multiple times.

  Overrides the default (dictionary enabled with analysis) for the named columns.

  BLOOM FILTER IMPACT: Disabling dictionary also disables bloom filters for the column
  (unless you provide explicit NDV via --parquet-bloom-column).

  NESTED TYPES: Use dot notation for nested paths (e.g., "user.address"). This disables
  dictionary for all leaf columns under that path.

  CONFLICTS: Cannot specify same column in both --parquet-dictionary-column and
  --parquet-dictionary-column-off.

  Useful for high-cardinality columns like UUIDs or timestamps where dictionary
  encoding adds overhead without compression benefit.
- `--parquet-compression <PARQUET_COMPRESSION>` — Parquet compression codec

  Default value: `none`

  Possible values: `zstd`, `snappy`, `gzip`, `brotli`, `lz4`, `none`

- `--parquet-compression-level <PARQUET_COMPRESSION_LEVEL>` — Compression level for the chosen codec.

  Only applies to gzip (0-9, default 6), brotli (0-11, default 1), and zstd (1-22, default 1). Not supported for snappy, lz4, or none.
- `--parquet-encoding <PARQUET_ENCODING>` — Data page encoding for Parquet columns.

  This encoding is used for column data pages. Its role depends on dictionary encoding:
  - Dictionary ENABLED: this is the fallback encoding when dictionary overflows
  - Dictionary DISABLED: this is the primary encoding for all data

  AUTOMATIC ENCODING (when not specified):
  The writer automatically selects encodings based on writer version:

  V1 (--parquet-writer-version=v1):
  All columns use PLAIN encoding for maximum compatibility with older readers.

  V2 (default):
  Optimized encodings are selected based on column type:
  - Integers -> delta-binary-packed (good for sorted/sequential data)
  - Floats -> byte-stream-split (better compression for floats)
  - Strings/Binary -> delta-length-byte-array
  - Booleans -> plain

  Use this flag to override automatic selection globally, or --parquet-column-encoding
  for specific columns.

  Options: plain, rle, delta-binary-packed, delta-length-byte-array, delta-byte-array,
  byte-stream-split

  Possible values: `plain`, `rle`, `delta-binary-packed`, `delta-length-byte-array`, `delta-byte-array`, `byte-stream-split`

- `--parquet-writing-threads <PARQUET_WRITING_THREADS>` — Number of threads for blocking Parquet writer operations.

  Controls the runtime used to serialize Parquet row groups into the object upload. Typically needs fewer threads than column encoding. Defaults to 1.
- `--parquet-row-group-concurrency <PARQUET_ROW_GROUP_CONCURRENCY>` — Maximum number of row groups that can be encoding concurrently.

  Controls how many row groups can be actively encoding at once. Higher values increase parallelism but use more memory. Each row group encodes its columns in parallel using --parquet-column-encoding-threads. Defaults to 4.
- `--parquet-row-group-size <PARQUET_ROW_GROUP_SIZE>` — Maximum number of rows per Parquet row group
- `--parquet-sorted-metadata` — Embed metadata indicating that the file's data is sorted.

  Requires --sort-by to be set.

  Default value: `false`
- `--parquet-statistics <PARQUET_STATISTICS>` — Parquet column statistics level

  Default value: `chunk`

  Possible values: `none`, `chunk`, `page`

- `--parquet-writer-version <PARQUET_WRITER_VERSION>` — Parquet writer version

  Default value: `v2`

  Possible values: `v1`, `v2`

- `--parquet-data-page-size <PARQUET_DATA_PAGE_SIZE>` — Maximum data page size in bytes.

  Controls the maximum size of each data page within a column chunk. Larger pages reduce overhead but increase granularity of reads. Default: 100MB (DuckDB MAX_UNCOMPRESSED_PAGE_SIZE).
- `--parquet-data-page-row-limit <PARQUET_DATA_PAGE_ROW_LIMIT>` — Maximum rows per data page.

  Controls the maximum number of rows in each data page within a column chunk. Default: unlimited (one page per row group for optimal DuckDB compatibility).
- `--parquet-dictionary-page-size <PARQUET_DICTIONARY_PAGE_SIZE>` — Maximum dictionary page size in bytes.

  Controls the maximum size of dictionary pages. When a dictionary exceeds this size, the writer falls back to the data page encoding for remaining values. Default: 1GB (DuckDB MAX_UNCOMPRESSED_DICT_PAGE_SIZE).
- `--parquet-write-batch-size <PARQUET_WRITE_BATCH_SIZE>` — Internal write batch size.

  Controls how many rows are processed at once when writing data pages. Larger values improve throughput but use more memory. Default: 8192.
- `--parquet-offset-index` — Enable offset index writing.

  Offset indexes store the position of each data page within column chunks, enabling faster page-level seeks. Only useful when there are multiple data pages per column chunk. Default: disabled (not needed with one page per row group).
- `--parquet-page-header-statistics` — Write statistics to page headers.

  Embeds min/max statistics in each data page header. This is redundant with column index statistics and can increase file size. Plus it's generally not used by query engines.

  Only use if you know what you're doing. Default: disabled.
- `--parquet-arrow-metadata` — Embed Arrow schema in file metadata.

  Stores the original Arrow schema in the Parquet file's key-value metadata. This enables exact schema round-tripping but adds overhead. Default: disabled (not needed for most use cases).
- `--vortex-record-batch-size <VORTEX_RECORD_BATCH_SIZE>` — Vortex record batch size
- `--bqs-session-project <PROJECT>` — Override the project that owns Storage Read sessions
- `--bqs-quota-project <PROJECT>` — Override the project charged for API quota
- `--bqs-endpoint <URL>` — Override the BigQuery Storage Read API endpoint
- `--bqs-universe-domain <DOMAIN>` — Override the Google Cloud universe domain
- `--bqs-row-restriction <GOOGLESQL>` — AND this GoogleSQL predicate with every pushed DataFusion predicate
- `--bqs-max-stream-count <COUNT>` — Override the number of Storage Read streams requested from BigQuery
- `--bqs-max-response-bytes <BYTES>` — Reject a serialized Storage Read response larger than this many bytes

  Default value: `268435456`
- `--bqs-arrow-wire-compression <bqs-arrow-wire-compression>` — Select native Arrow buffer compression on the wire

  Default value: `none`

  Possible values: `lz4`, `zstd`, `none`

- `--bqs-response-compression <bqs-response-compression>` — Select whole-response compression on the wire

  Default value: `none`

  Possible values: `lz4`, `none`

- `--bqs-picos-timestamp-precision <bqs-picos-timestamp-precision>` — Select how picosecond timestamps are represented in Arrow

  Default value: `micros`

  Possible values: `micros`, `nanos`, `picos`

- `--bqs-read-idle-timeout <DURATION>` — Reconnect when a ReadRows stream delivers no bytes for this long while a reader waits for it

  Default value: `60s`
- `--bqs-read-retry-window <DURATION>` — Limit how long one ReadRows stream can keep failing, measured from the first failure after its last accepted rows

  Default value: `24h`
- `--bqs-read-retry-initial-backoff <DURATION>` — Set the first ReadRows retry backoff

  Default value: `100ms`
- `--bqs-read-retry-max-backoff <DURATION>` — Cap ReadRows retry backoff

  Default value: `60s`
- `--postgres-query <SQL>` — Read the result of this Postgres query instead of a table.

  The server runs the query, which must be one Postgres SQL statement that returns rows. Every Postgres --from must name only a database, as in postgres://host/database, and the query runs against each one. --query runs afterward, over the combined results.
- `--postgres-max-connections <COUNT>` — Limit the Postgres connections of the command.

  The limit covers all tables and servers together. Every --from gets one connection, even if that exceeds the limit, and one more for each additional time that --query reads it, for example to join it with itself.

  The other connections split tables and materialized views of more than 1,000 pages, usually about 8 MB. Views, partitioned tables, and --postgres-query are not split, and neither is a table if Postgres uses an index to find the rows that --query selects.

  Default value: `4`
- `--postgres-enable-row-security` — Read only the rows that row-level security policies allow.

  Without this flag, a read that a policy would filter is an error, so that missing rows do not go unnoticed.

## `silk-chiffon detect`

Detect the format of an input

**Usage:** `silk-chiffon detect [OPTIONS] <INPUT>`

###### **Arguments:**

- `<INPUT>` — Local path or object-storage URL to detect

###### **Options:**

- `-f`, `--format <PRESENTATION>` — Output format (auto-detects based on TTY if not specified)

  Default value: `auto`

  Possible values:
  - `auto`:
    Auto-detect: JSON if stdout is not a TTY, otherwise text
  - `text`:
    Human-readable text output
  - `json`:
    JSON output

- `--object-store-upload-part-size <PART_SIZE>` — Adaptive single-put threshold and multipart part size

  Default value: `10MiB`
- `--object-store-max-in-flight-parts <MAX_IN_FLIGHT_PARTS>` — Maximum multipart part requests in flight across the command

  Default value: `8`
- `--storage-max-retries <MAX_RETRIES>` — Maximum retries for one backend request

  Default value: `10`
- `--storage-retry-timeout <RETRY_TIMEOUT>` — Elapsed-time limit checked after each failed attempt, measured from the initial request. A download that received at least 8 MiB since then continues with a new request and a new limit

  Default value: `3m`
- `--storage-initial-backoff <INITIAL_BACKOFF>` — First delay before a retry

  Default value: `100ms`
- `--storage-max-backoff <MAX_BACKOFF>` — Maximum delay between retries

  Default value: `15s`
- `--storage-backoff-base <BACKOFF_BASE>` — Multiplier used by the backend retry policy

  Default value: `2`
- `--gcs-endpoint <URL>` — Override the Google Cloud Storage API endpoint
- `--gcs-grpc-endpoint <URL>` — Override the GCS gRPC endpoint used for streaming uploads
- `--gcs-anonymous` — Send unsigned requests without discovering credentials
- `--gcs-request-timeout <DURATION>` — Limit how long Google Cloud Storage can be unresponsive during a request. The default is 30s, or 3m for a streaming upload
- `--s3-region <REGION>` — Override the region discovered from the AWS environment
- `--s3-endpoint <URL>` — Override the S3 API endpoint for an S3-compatible service
- `--s3-addressing-style <STYLE>` — Select path-style or virtual-hosted-style S3 requests

  Possible values: `path`, `virtual`

- `--s3-anonymous` — Send unsigned requests without discovering credentials
- `--s3-request-timeout <DURATION>` — Limit how long S3 can be unresponsive during a request. The default is 30s

## `silk-chiffon inspect`

Inspect file metadata and structure.

Examples:

    # Inspect Parquet file
    silk-chiffon inspect parquet data.parquet --pages

    # Inspect Arrow file
    silk-chiffon inspect arrow data.arrow --batches

**Usage:** `silk-chiffon inspect [COMMAND]`

###### **Subcommands:**

- `arrow` — Inspect arrow file metadata and structure
- `parquet` — Inspect parquet file metadata and structure
- `vortex` — Inspect vortex file metadata and structure

## `silk-chiffon inspect arrow`

Inspect arrow file metadata and structure

**Usage:** `silk-chiffon inspect arrow [OPTIONS] <INPUT>`

###### **Arguments:**

- `<INPUT>` — Local path or object-storage URL to inspect

###### **Options:**

- `-f`, `--format <PRESENTATION>` — Output format (auto-detects based on TTY if not specified)

  Default value: `auto`

  Possible values:
  - `auto`:
    Auto-detect: JSON if stdout is not a TTY, otherwise text
  - `text`:
    Human-readable text output
  - `json`:
    JSON output

- `--batches` — Show per-record-batch details
- `--row-count` — Count total rows by reading every record batch
- `--object-store-upload-part-size <PART_SIZE>` — Adaptive single-put threshold and multipart part size

  Default value: `10MiB`
- `--object-store-max-in-flight-parts <MAX_IN_FLIGHT_PARTS>` — Maximum multipart part requests in flight across the command

  Default value: `8`
- `--storage-max-retries <MAX_RETRIES>` — Maximum retries for one backend request

  Default value: `10`
- `--storage-retry-timeout <RETRY_TIMEOUT>` — Elapsed-time limit checked after each failed attempt, measured from the initial request. A download that received at least 8 MiB since then continues with a new request and a new limit

  Default value: `3m`
- `--storage-initial-backoff <INITIAL_BACKOFF>` — First delay before a retry

  Default value: `100ms`
- `--storage-max-backoff <MAX_BACKOFF>` — Maximum delay between retries

  Default value: `15s`
- `--storage-backoff-base <BACKOFF_BASE>` — Multiplier used by the backend retry policy

  Default value: `2`
- `--gcs-endpoint <URL>` — Override the Google Cloud Storage API endpoint
- `--gcs-grpc-endpoint <URL>` — Override the GCS gRPC endpoint used for streaming uploads
- `--gcs-anonymous` — Send unsigned requests without discovering credentials
- `--gcs-request-timeout <DURATION>` — Limit how long Google Cloud Storage can be unresponsive during a request. The default is 30s, or 3m for a streaming upload
- `--s3-region <REGION>` — Override the region discovered from the AWS environment
- `--s3-endpoint <URL>` — Override the S3 API endpoint for an S3-compatible service
- `--s3-addressing-style <STYLE>` — Select path-style or virtual-hosted-style S3 requests

  Possible values: `path`, `virtual`

- `--s3-anonymous` — Send unsigned requests without discovering credentials
- `--s3-request-timeout <DURATION>` — Limit how long S3 can be unresponsive during a request. The default is 30s

## `silk-chiffon inspect parquet`

Inspect parquet file metadata and structure

**Usage:** `silk-chiffon inspect parquet [OPTIONS] <INPUT>`

###### **Arguments:**

- `<INPUT>` — Local path or object-storage URL to inspect

###### **Options:**

- `-f`, `--format <PRESENTATION>` — Output format (auto-detects based on TTY if not specified)

  Default value: `auto`

  Possible values:
  - `auto`:
    Auto-detect: JSON if stdout is not a TTY, otherwise text
  - `text`:
    Human-readable text output
  - `json`:
    JSON output

- `-g`, `--row-group <ROW_GROUP>` — Row group to display details for.

  Defaults to the first group when present.
- `-p`, `--pages <PAGES>` — Show page details for columns (comma-separated, or omit value for all columns)
- `--object-store-upload-part-size <PART_SIZE>` — Adaptive single-put threshold and multipart part size

  Default value: `10MiB`
- `--object-store-max-in-flight-parts <MAX_IN_FLIGHT_PARTS>` — Maximum multipart part requests in flight across the command

  Default value: `8`
- `--storage-max-retries <MAX_RETRIES>` — Maximum retries for one backend request

  Default value: `10`
- `--storage-retry-timeout <RETRY_TIMEOUT>` — Elapsed-time limit checked after each failed attempt, measured from the initial request. A download that received at least 8 MiB since then continues with a new request and a new limit

  Default value: `3m`
- `--storage-initial-backoff <INITIAL_BACKOFF>` — First delay before a retry

  Default value: `100ms`
- `--storage-max-backoff <MAX_BACKOFF>` — Maximum delay between retries

  Default value: `15s`
- `--storage-backoff-base <BACKOFF_BASE>` — Multiplier used by the backend retry policy

  Default value: `2`
- `--gcs-endpoint <URL>` — Override the Google Cloud Storage API endpoint
- `--gcs-grpc-endpoint <URL>` — Override the GCS gRPC endpoint used for streaming uploads
- `--gcs-anonymous` — Send unsigned requests without discovering credentials
- `--gcs-request-timeout <DURATION>` — Limit how long Google Cloud Storage can be unresponsive during a request. The default is 30s, or 3m for a streaming upload
- `--s3-region <REGION>` — Override the region discovered from the AWS environment
- `--s3-endpoint <URL>` — Override the S3 API endpoint for an S3-compatible service
- `--s3-addressing-style <STYLE>` — Select path-style or virtual-hosted-style S3 requests

  Possible values: `path`, `virtual`

- `--s3-anonymous` — Send unsigned requests without discovering credentials
- `--s3-request-timeout <DURATION>` — Limit how long S3 can be unresponsive during a request. The default is 30s

## `silk-chiffon inspect vortex`

Inspect vortex file metadata and structure

**Usage:** `silk-chiffon inspect vortex [OPTIONS] <INPUT>`

###### **Arguments:**

- `<INPUT>` — Local path or object-storage URL to inspect

###### **Options:**

- `-f`, `--format <PRESENTATION>` — Output format (auto-detects based on TTY if not specified)

  Default value: `auto`

  Possible values:
  - `auto`:
    Auto-detect: JSON if stdout is not a TTY, otherwise text
  - `text`:
    Human-readable text output
  - `json`:
    JSON output

- `--schema` — Show full schema details
- `--stats` — Show per-column statistics
- `--layout` — Show layout structure
- `--object-store-upload-part-size <PART_SIZE>` — Adaptive single-put threshold and multipart part size

  Default value: `10MiB`
- `--object-store-max-in-flight-parts <MAX_IN_FLIGHT_PARTS>` — Maximum multipart part requests in flight across the command

  Default value: `8`
- `--storage-max-retries <MAX_RETRIES>` — Maximum retries for one backend request

  Default value: `10`
- `--storage-retry-timeout <RETRY_TIMEOUT>` — Elapsed-time limit checked after each failed attempt, measured from the initial request. A download that received at least 8 MiB since then continues with a new request and a new limit

  Default value: `3m`
- `--storage-initial-backoff <INITIAL_BACKOFF>` — First delay before a retry

  Default value: `100ms`
- `--storage-max-backoff <MAX_BACKOFF>` — Maximum delay between retries

  Default value: `15s`
- `--storage-backoff-base <BACKOFF_BASE>` — Multiplier used by the backend retry policy

  Default value: `2`
- `--gcs-endpoint <URL>` — Override the Google Cloud Storage API endpoint
- `--gcs-grpc-endpoint <URL>` — Override the GCS gRPC endpoint used for streaming uploads
- `--gcs-anonymous` — Send unsigned requests without discovering credentials
- `--gcs-request-timeout <DURATION>` — Limit how long Google Cloud Storage can be unresponsive during a request. The default is 30s, or 3m for a streaming upload
- `--s3-region <REGION>` — Override the region discovered from the AWS environment
- `--s3-endpoint <URL>` — Override the S3 API endpoint for an S3-compatible service
- `--s3-addressing-style <STYLE>` — Select path-style or virtual-hosted-style S3 requests

  Possible values: `path`, `virtual`

- `--s3-anonymous` — Send unsigned requests without discovering credentials
- `--s3-request-timeout <DURATION>` — Limit how long S3 can be unresponsive during a request. The default is 30s

## `silk-chiffon completions`

Generate shell completions for your shell.

To add completions for your current shell session only:

    zsh:  eval "$(silk-chiffon completions zsh)"
    bash: eval "$(silk-chiffon completions bash)"
    fish: silk-chiffon completions fish | source

To persist completions across sessions:

    zsh:  echo 'eval "$(silk-chiffon completions zsh)"' >> ~/.zshrc
    bash: echo 'eval "$(silk-chiffon completions bash)"' >> ~/.bashrc
    fish: silk-chiffon completions fish > ~/.config/fish/completions/silk-chiffon.fish

**Usage:** `silk-chiffon completions <SHELL>`

###### **Arguments:**

- `<SHELL>` — Shell to generate completions for

  Possible values: `bash`, `elvish`, `fish`, `powershell`, `zsh`

<hr/>

<small><i>
This document was generated automatically by
<a href="https://crates.io/crates/clap-markdown"><code>clap-markdown</code></a>.
</i></small>
