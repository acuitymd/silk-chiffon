# 🎀 silk-chiffon

_Converting columnar data, silky-smooth._

silk-chiffon is a command-line tool for moving data between the three columnar formats we reach for most: [Apache Arrow](https://arrow.apache.org/) IPC (both the file and streaming variants), [Apache Parquet](https://parquet.apache.org/), and [Vortex](https://docs.vortex.dev/) (a newer columnar format). It reads any of the three and writes any of the three, and it can sort, filter, merge, re-encode, and partition the data on the way through.

It runs on [DataFusion](https://datafusion.apache.org/), so any reshaping you would express in SQL is a `--query` away. It also streams data in batches against a memory budget rather than reading a whole file at once, so large inputs convert without exhausting memory.

## Install

Silk Chiffon supports Unix platforms, including Linux and macOS. Prebuilt binaries for each release are on the [releases page](https://github.com/acuitymd/silk-chiffon/releases). Or build it yourself with a recent Rust toolchain:

```bash
# from a local checkout
cargo install --path .

# straight from GitHub
cargo install --git https://github.com/acuitymd/silk-chiffon
```

> [!NOTE]
> A downloaded macOS binary is unsigned, so Gatekeeper offers to move it to the trash. Clear the quarantine flag to keep it: `xattr -d com.apple.quarantine /path/to/silk-chiffon`.

## Quick start

Convert an Arrow file to Parquet, compressed and sorted:

```bash
silk-chiffon transform --from data.arrow --to data.parquet \
  --parquet-compression zstd --sort-by amount:desc
```

silk-chiffon reads the format from each file's extension (`.arrow`, `.parquet`, `.vortex`), so one command reads Arrow and writes Parquet without being told which is which. (Pass `--input-format` or `--file-format` when the extension can't say.) Then look at what you wrote:

```bash
silk-chiffon inspect parquet data.parquet
```

## Cloud inputs and storage

Default builds include local paths, Google Cloud Storage, Amazon S3, BigQuery Storage Read, and Postgres. Source builds can use `--no-default-features` with only the provider features they need: `local-bare-paths`, `gcs`, `s3`, `bigquery`, and `postgres` are independently composable.

```bash
cargo install --git https://github.com/acuitymd/silk-chiffon

# a smaller BigQuery-only build
cargo install --git https://github.com/acuitymd/silk-chiffon \
  --no-default-features --features bigquery
```

Object-storage URLs work for exact input, pattern input, inspection, and output arguments:

```bash
silk-chiffon transform \
  --from-pattern 'gs://source-bucket/shards/*.arrow' \
  --to s3://result-bucket/combined.parquet

silk-chiffon detect gs://source-bucket/mystery.bin
silk-chiffon inspect parquet s3://result-bucket/combined.parquet
```

Credentials come from the cloud provider's standard discovery chain. GCS uses Application Default Credentials and its supported environment settings. S3 uses its supported AWS environment, web-identity, container, and instance sources. Postgres passwords come from `PGPASSWORD` or a password file. Silk Chiffon does not accept passwords, access keys, tokens, service-account JSON, or private keys as command arguments.

GCS adds `--gcs-endpoint`, `--gcs-anonymous`, and `--gcs-request-timeout`. S3 adds `--s3-region`, `--s3-endpoint`, `--s3-addressing-style`, `--s3-anonymous`, and `--s3-request-timeout`. Both providers use the shared `--storage-*` retry settings and `--object-store-*` upload settings in the [command reference](docs/CLI.md). Anonymous mode disables credential discovery and signing. It does not grant write permission.

`--gcs-request-timeout` and `--s3-request-timeout` limit how long the store can be unresponsive during a request: when it takes no more of an upload, sends no more of a download, or does not answer. The default is 30 seconds, or 3 minutes for a GCS streaming upload. A request that makes progress has no limit, however long it takes, and the time in which silk-chiffon is busy with something else does not count. A slow upload gets more time, also for the answer, because the system can hold data that it did not send yet: up to twice as long as the request took so far, or, for a GCS streaming upload, up to 4 times as long as its slowest message, which has at most 2 MiB.

A request that fails is tried again, as the `--storage-*` settings allow, except for a GCS streaming upload. `--storage-retry-timeout`, 3 minutes by default, starts with the request, so a part of an upload that fails after that is not tried again. A download continues where it stopped, with a new `--storage-retry-timeout`, if it received at least 8 MiB or if that time passed only because silk-chiffon was busy with something else. With `--storage-max-retries 0`, nothing is tried again.

For an S3-compatible endpoint, path-style addressing appends the bucket to the endpoint. With virtual-hosted addressing, the endpoint must already include the bucket name:

```bash
silk-chiffon detect s3://example-bucket/data.parquet \
  --s3-endpoint https://storage.example.com \
  --s3-addressing-style path \
  --s3-region example-region
```

Only canonical `gs://` and `s3://` URLs are registered. `s3a://` is intentionally unsupported because treating it as a second spelling for the same S3 object would split cache and output-claim identity.

### BigQuery Storage Read

Use a canonical `bqs` table reference anywhere `transform --from` accepts an exact service input:

```bash
silk-chiffon transform \
  --from 'bqs:///projects/table-project/datasets/analytics/tables/events?location=us' \
  --to events.parquet \
  --query "SELECT event_id, occurred_at FROM data WHERE occurred_at >= TIMESTAMP '2026-08-01'"
```

The only URL query parameters are `snapshot=RFC3339` and `location=REGION`. `snapshot` requests BigQuery time travel at that exact instant. When it is absent, Silk pins the Google server's current time before schema discovery and reuses that exact snapshot for execution. `location` asserts the location returned by BigQuery; it does not choose an endpoint. Duplicate or unknown parameters, credentials, fragments, and noncanonical path forms are rejected.

BigQuery authentication uses Application Default Credentials discovery. This includes `gcloud auth application-default` user credentials, service-account and impersonated-service-account credentials, external-account or workload-identity credentials, and Google metadata-service credentials. `GOOGLE_APPLICATION_CREDENTIALS` can override the discovered credential document. The caller needs `roles/bigquery.readSessionUser` on the project that owns read sessions and `roles/bigquery.dataViewer` on the source table. `--bqs-session-project` changes the session-owning project, which otherwise defaults to the table project, and `--bqs-quota-project` changes the quota project. A distinct quota project may also require `serviceusage.services.use`. No token, key, or credential document is accepted in a URL or command argument.

Provider creation performs a control-plane CreateReadSession call to obtain the authoritative Arrow schema. Planning a scan performs another CreateReadSession call with the projected fields and any exactly translatable DataFusion filters. Discovery calls no ReadRows RPC and has no billed read bytes, but both session calls consume API quota and latency. The source is bounded, but BigQuery's row and byte values are estimates; a DataFusion `LIMIT` is local and is not a billing guarantee.

Each BigQuery stream is one demand-driven DataFusion partition. `--bqs-max-stream-count` overrides the target-partition request, although BigQuery may return fewer streams. Responses are decoded one at a time with DataFusion memory-pool accounting and a command-shared decode limit. `--bqs-max-response-bytes` changes the 256 MiB response safety limit. Native Arrow `lz4` or `zstd` and whole-response `lz4` modes are available but mutually exclusive; `--bqs-picos-timestamp-precision` controls Pico timestamp representation.

ReadRows reconnects only to the same stream at the last batch offset accepted after strict decoding and memory admission. Lost or expired sessions, exhausted retries, schema drift, and invalid responses are terminal; Silk never replaces an execution session after output may have escaped. See the generated [command reference](docs/CLI.md) for every `--bqs-*` setting.

These limits apply to a stream:

- `--bqs-read-idle-timeout`, 60 seconds by default, limits how long BigQuery can send nothing while Silk waits for it. Silk then reconnects. The time in which Silk is busy with something else does not count.
- `--bqs-read-retry-window`, 24 hours by default, limits how long a stream can keep failing. It starts with the first failure after the last accepted rows. The backoff between retries starts at 100 milliseconds and grows to at most 60 seconds, unless BigQuery asks for more.
- A BigQuery session expires, usually after 6 hours. Silk continues to read a stream that is open. It opens no stream later than 5 hours and 59 minutes after it asked for the session, and it stops reopening streams earlier than that, by the length of `--bqs-read-idle-timeout`.

`--bqs-endpoint` is intended for controlled testing and drives both the REST server-clock probe and the Storage Read gRPC client. Plaintext overrides must be loopback addresses. Production defaults use Google's distinct REST and gRPC endpoints; `--bqs-universe-domain` derives both defaults for another Google Cloud universe and conflicts with an explicit endpoint.

The normal test suite is offline and credential-free. Maintainers can run the ignored read-only live proof with `just test-bigquery-live` only after setting `SILK_CHIFFON_BQS_LIVE_ACKNOWLEDGE_COST=1`, `SILK_CHIFFON_BQS_LIVE_SESSION_PROJECT`, `SILK_CHIFFON_BQS_LIVE_TABLE_PROJECT`, `SILK_CHIFFON_BQS_LIVE_DATASET`, `SILK_CHIFFON_BQS_LIVE_TABLE`, `SILK_CHIFFON_BQS_LIVE_EXPECTED_LOCATION`, and a positive `SILK_CHIFFON_BQS_LIVE_MAX_ESTIMATED_BYTES`; `SILK_CHIFFON_BQS_LIVE_QUOTA_PROJECT` is optional. The fixture must be a pre-existing immutable, non-sensitive, small table. The test creates no dataset, table, job, or cloud object, requests one stream with one projected field and an exact non-null filter, applies a local `LIMIT 100`, refuses an absent, nonpositive, or excessive scanned-byte estimate before ReadRows, writes Arrow and Parquet only in a local temporary directory, and enforces a 120-second bound. The estimate, filter, and local limit are safety guards, not billing guarantees.

### Postgres

Read a table, or the result of a query that Postgres runs:

```bash
# a table
silk-chiffon transform \
  --from postgres://reader@db.example.com/sales/public/orders \
  --to orders.parquet

# the result of a query
silk-chiffon transform \
  --from postgres://reader@db.example.com/sales \
  --postgres-query "SELECT status, sum(total)::numeric(18,2) AS total FROM orders GROUP BY status" \
  --to totals.parquet
```

The URL of a table ends in `/database/schema/table`. The table can also be a view, a materialized view, a partitioned table, or a foreign table. With `--postgres-query`, the URL ends in `/database`.

The password comes from `PGPASSWORD` or `~/.pgpass`. The connection uses TLS and checks the server's certificate, except on `localhost` and other loopback addresses. [Connection settings](#connection-settings) has the rest, including what to do for a server with a private certificate authority.

The tests run on Postgres 14 and 19, and also read from a standby of each. Reads through PgBouncer were tested by hand, as [Connection poolers](#connection-poolers) describes.

#### Connection settings

```text
postgres://[user@]host[:port]/database/schema/table[?parameters]
postgres://[user@]host[:port]/database[?parameters]                 with --postgres-query
```

Write names without SQL quotes. They are case-sensitive. Percent-encode special characters, as in `/sales/public/Order%20Items`. Quote the URL in the shell if it has parameters.

Parameters and environment variables have the same names as in `psql`. A value in the URL overrides the variable:

| Setting                       | URL               | Variable        | Default                                            |
| ----------------------------- | ----------------- | --------------- | -------------------------------------------------- |
| Host                          | host, or `host=`  | `PGHOST`        | none, and one is required                          |
| Port                          | port              | `PGPORT`        | `5432`                                             |
| User                          | user              | `PGUSER`        | none, and one is required                          |
| Password                      | an error          | `PGPASSWORD`    | the password file                                  |
| Password file                 |                   | `PGPASSFILE`    | `~/.pgpass`                                        |
| TLS mode                      | `sslmode`         | `PGSSLMODE`     | `verify-full`, or `disable` for a loopback address |
| Certificate authority         | `sslrootcert`     | `PGSSLROOTCERT` | the authorities that the system trusts             |
| Server settings               | `options`         | `PGOPTIONS`     | none                                               |
| Connection timeout in seconds | `connect_timeout` |                 | none                                               |

For a Unix socket, percent-encode its directory and use it as the host: `postgres://reader@%2Fvar%2Frun%2Fpostgresql/sales/public/orders`.

**Passwords.** Each line of a password file is `host:port:database:user:password`, where `*` matches any value. A file that others can access is ignored with a warning, so run `chmod 600` on it. A short-lived token can be the password. It has to be valid when a connection opens, which can be late in the command, for example when the second side of a join is read. With `--postgres-max-connections 1`, every connection opens before the first row is read, unless a recursive `--query` stops reading `data` early. Client certificates, Kerberos, and service files are not supported.

**TLS.** `verify-full` checks that the certificate comes from a trusted authority and contains the host name from the URL. If the server has a private authority, pass that authority's certificate:

```bash
silk-chiffon transform \
  --from 'postgres://reader@db.example.com/sales/public/orders?sslrootcert=/etc/ssl/sales-ca.pem' \
  --to orders.parquet
```

If the certificate does not contain the host that you connect to, such as an IP address, use `verify-ca`. It checks the authority and not the name, and needs `sslrootcert`:

```bash
silk-chiffon transform \
  --from 'postgres://reader@10.0.0.5/sales/public/orders?sslmode=verify-ca&sslrootcert=/etc/ssl/sales-ca.pem' \
  --to orders.parquet
```

The other modes are `require` and `disable`. `require` encrypts the connection and does not check the certificate, but with `sslrootcert` it means `verify-ca`, as in `psql`. `prefer` and `allow` are errors, because they can fall back to an unencrypted connection.

Loopback addresses use no TLS by default, unless `sslrootcert` names a file. Then they use `verify-ca`, which suits a tunnel on `localhost` to a server whose certificate names another host. `psql` also checks the certificate chain then, but it connects without TLS to a server that has none, which is an error for silk-chiffon. Set `sslmode` for anything else. Unix sockets never use TLS.

silk-chiffon rejects some certificates that `psql` accepts:

| Server certificate                                                     | `require` | `verify-ca` | `verify-full` |
| ---------------------------------------------------------------------- | --------- | ----------- | ------------- |
| self-signed with `openssl req -x509`, which also makes it an authority | works     | rejected    | rejected      |
| with the host name in `CN` and not in `subjectAltName`                 | works     | works       | rejected      |
| X.509 version 1, which `openssl x509 -req` creates in LibreSSL 3.3.6   | rejected  | rejected    | rejected      |

#### Filter with `--query` or `--postgres-query`

`--postgres-query` is one Postgres statement that returns rows. It can join and aggregate anything that the role can read. `--query` is DataFusion SQL that silk-chiffon runs afterward, on a table named `data` with the rows of every input. A command can use both. If it has several Postgres `--from` flags, `--postgres-query` runs against each one.

Postgres returns only the columns that `--query` uses. If the URL names a table, Postgres also applies the filters that select the same rows in Postgres and in DataFusion:

```bash
silk-chiffon transform \
  --from postgres://reader@db.example.com/sales/public/orders \
  --query "SELECT id, total FROM data WHERE status = 'active' AND placed_on >= DATE '2026-06-01'" \
  --to recent.parquet
```

These are the filters that Postgres applies:

| Filter                                                                       | Columns                                                                               |
| ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, or `NOT IN`, with literals | `smallint`, `int`, `bigint`, `numeric`, `boolean`, `date`, `timestamp`, `timestamptz` |
| `=`, `<>`, `IN`, or `NOT IN`, with literals                                  | `text` and `varchar`, in a UTF-8 database and without a nondeterministic collation    |
| the column itself, as in `WHERE paid` or `WHERE NOT paid`                    | `boolean`                                                                             |
| `IS NULL`, `IS NOT NULL`                                                     | every supported type                                                                  |

It also applies `OR` and `NOT` if it can apply every part of them. The conditions that a `WHERE` joins with `AND` are separate filters, so Postgres can apply some of them and silk-chiffon the rest. silk-chiffon applies `LIKE`, functions, casts, and every comparison that is not in the table, such as those of a `uuid` or `double precision` column.

To see where a filter ran, add `--explain-analyze`. The `PostgresReadExec` line has the number of filters that Postgres applied. A `FilterExec` above it has the conditions that silk-chiffon applied:

```text
PostgresReadExec: max_connections=4, tasks=8, filters=2, projection=[id, total], metrics=[]
```

**Views and queries.** Filters from `--query` never run in Postgres for a view or a `--postgres-query`, because they could make a working query fail. For example, a view can cast text to a number and have a `WHERE` that leaves out the rows where the cast would fail. With another filter on the number, Postgres can run the cast on those rows too. Filters never run in Postgres for a foreign table or a partitioned table with a foreign partition either, because the other server can compare values differently.

To filter these in Postgres, write the condition in `--postgres-query`:

```bash
silk-chiffon transform \
  --from postgres://reader@db.example.com/sales \
  --postgres-query "SELECT id, total FROM active_orders WHERE placed_on >= '2026-06-01'" \
  --to recent.parquet
```

**Literals.** Some literals need a special form in `--query`:

- **`uuid`:** use the 32 hex digits, as in `WHERE id = X'a0eebc999c0b4ef8bb6d6bb9bd380a11'`. A comparison with text is an error.
- **`numeric`:** quote a number that has a fraction, as in `WHERE total = '1234567.89'`. Without quotes, DataFusion reads it as a floating-point number, which can be slightly different. Then `=` can miss rows, and `>` can include 1234567.89 itself. A quoted number is rounded to the scale of the column, so in a `numeric(12,2)` column, `total = '1.495'` matches 1.50. If a number has more digits after the point than the column, cast it to a type that holds them, as in `total = CAST('1.495' AS DECIMAL(13,3))`. Postgres does not apply that filter, but the result is correct. This applies to the decimal columns of every input, not only Postgres. Integers work without quotes. For some very wide columns, such as `numeric(45,38)`, Postgres applies the filter only if the integer is quoted too.
- **Integers:** keep them from -9223372036854775808 to 18446744073709551615, the range of a signed or an unsigned 64-bit integer. DataFusion reads an integer outside this range as a floating-point number, and then compares the column as one too. So `WHERE id IN (9007199254740993, 18446744073709551616)` also matches 9007199254740992. This applies to every input.
- **`timestamp` and `timestamptz`:** write `TIMESTAMP(6)` before a time that is earlier than 1677-09-22 or later than 2262-04-11, as in `WHERE valid_to < TIMESTAMP(6) '9999-12-31'`. Otherwise DataFusion reads it in nanoseconds, which cannot hold such a time, and the command fails. Write it before every time of the comparison, because `BETWEEN TIMESTAMP '2020-01-01' AND TIMESTAMP(6) '9999-12-31'` fails too. DataFusion cannot read a year after 9999, so give such a time in microseconds since 1970, as in `CAST(253402300800000000 AS TIMESTAMP(6))` for 10000-01-01. This applies to the timestamp columns of every input too.

#### Grants and row-level security

The role needs `USAGE` on the schema and `SELECT` on the table:

```sql
GRANT USAGE ON SCHEMA public TO reader;
GRANT SELECT ON orders TO reader;
```

`SELECT` on some of the columns is enough if `--query` or `--postgres-query` uses no others, but the table is then read with one connection. `--exclude-columns` drops columns after they were read, so the role needs `SELECT` on those too.

Every read runs in a read-only transaction. Postgres then rejects an `INSERT` in a function that the query calls, but not functions such as `pg_notify` and `pg_cancel_backend`. The role's grants decide what a query can do, so use a role that can only read.

If a row-level security policy applies to the role, the command fails, because the policy could hide rows. `--postgres-enable-row-security` reads the rows that the policy allows.

#### Types

| Postgres                                 | Arrow                                                 |
| ---------------------------------------- | ----------------------------------------------------- |
| `smallint`, `int`, `bigint`              | `Int16`, `Int32`, `Int64`                             |
| `real`, `double precision`               | `Float32`, `Float64`                                  |
| `boolean`, `bytea`                       | `Boolean`, `Binary`                                   |
| `numeric(p,s)`, up to 38 digits          | `Decimal128(p,s)`                                     |
| `numeric(p,s)`, 39 to 76 digits          | `Decimal256(p,s)`                                     |
| `numeric` without a declared precision   | `Decimal256(76,38)`                                   |
| `text`, `varchar`, `char`, `name`, enums | `Utf8`                                                |
| `json`, `jsonb`                          | `Utf8` with the `arrow.json` extension                |
| `uuid`                                   | `FixedSizeBinary(16)` with the `arrow.uuid` extension |
| `date`, `time`                           | `Date32`, `Time64(µs)`                                |
| `timestamp`, `timestamptz`               | `Timestamp(µs)`, `Timestamp(µs, UTC)`                 |
| `interval`                               | `Interval(MonthDayNano)`                              |
| domains                                  | the Arrow type of the base type                       |
| one-dimensional arrays                   | `List`                                                |

A column of any other type, such as `inet` or `point`, is an error if the command uses it. The error comes before the first row is read. Cast the column in `--postgres-query`, as in `location::text`, or leave it out:

```bash
silk-chiffon transform \
  --from postgres://reader@db.example.com/sales/public/stores \
  --query "SELECT * EXCLUDE (location) FROM data" \
  --to stores.parquet
```

Without `--query`, a command uses all columns. `--exclude-columns` does not prevent the error, because it drops columns after they were read. A filter on the column, `count(location)`, and `DESCRIBE data` are errors too, but `count(*)` works. For `sum(location)`, the error is DataFusion's `SUM not supported for Null`. If a command has several inputs and the column is unsupported in one of them, `--query` cannot use that column of the others either.

**Text encodings.** Postgres converts text from the database's encoding to UTF-8 as it sends it. A `SQL_ASCII` database stores text as bytes without an encoding, so silk-chiffon asks for the bytes as they are stored. A value that is not UTF-8 is then an error that names its column, such as `cannot decode column "note": incomplete utf-8 byte sequence from index 3`.

**Decimals for DuckDB and Polars.** `sum` and `avg` of a `numeric` have no declared precision, so they become `Decimal256(76,38)`. DuckDB 2.0.1 reads a Parquet decimal with more than 38 digits as `DOUBLE`, and Polars 2.2.0 cannot read it. Cast the column to a smaller precision, as `sum(total)::numeric(18,2)` does in the example at the top of this section.

If you need more than 38 digits in a file for DuckDB, add `--parquet-bloom-all-off`. DuckDB 2.0.1 otherwise misses rows when a query compares such a column with `=`.

Polars 2.2.0 also cannot read the delta encoding that silk-chiffon uses by default for `uuid` columns and for decimals with 19 to 38 digits, unless the column has a dictionary. Add `--parquet-encoding plain` for those.

Polars 2.2.0 panics when it reads any column of a file that has an `interval` column, unless `POLARS_IMPORT_INTERVAL_AS_STRUCT=1` is set. With it, Polars reads intervals from Arrow files, but not from Parquet files. It reads a `json` or `jsonb` column of a Parquet file as `Binary`, unless the file was written with `--parquet-arrow-metadata`.

**Unusual precisions.** If the scale is negative or above the precision, the decimal is wide enough for every value, so `numeric(5,-2)` becomes `Decimal128(7,0)`. A `numeric` with more than 76 digits becomes `Decimal256(76,s)`, where `s` is at most 76, and a value that does not fit is an error. Postgres does not report the precision of a domain inside an array, so the items of such an array become `Decimal256(76,38)`.

**Loading into BigQuery.** A Parquet file from silk-chiffon loads into BigQuery with these differences:

- **Decimals:** BigQuery loads them as `NUMERIC` by default, and the load fails on a value that `NUMERIC` cannot hold, such as one with more than 9 digits after the point. Allow `BIGNUMERIC` too, as in `bq load --source_format=PARQUET --decimal_target_types=NUMERIC --decimal_target_types=BIGNUMERIC`.
- **`json`, `jsonb`, `uuid`, and `interval`:** these become `BYTES`. To get strings, cast them in Postgres, as the next paragraph shows.
- **`timestamp`:** this becomes `TIMESTAMP` in UTC, unless the load's schema says `DATETIME`.
- **Errors:** a load with `--parquet_enable_list_inference` rejects arrays with a null item, and BigQuery rejects dates before the year 1.

In a test that allowed `BIGNUMERIC`, every other value loaded unchanged, for columns of every Arrow type in the table above, with writer v1 and v2, `--parquet-arrow-metadata`, `--parquet-encoding plain`, and `--parquet-dictionary-all-off`.

**Text instead of `uuid`, `json`, `jsonb`, or `interval`.** Cast the columns in Postgres:

```bash
silk-chiffon transform \
  --from postgres://reader@db.example.com/sales \
  --postgres-query "SELECT id::text, payload::text, document::text, wait::text FROM events" \
  --to events.parquet
```

**Intervals.** Only Arrow files keep the full value. Vortex cannot store intervals, so cast them first. Parquet truncates them to milliseconds and rejects negative ones. [Tune the Parquet output](#tune-the-parquet-output) has the details.

**Values that are errors.** Arrow has no equivalent for these values, so reading one is an error that names the column:

- `NaN` and infinity in a `numeric`, and a number that does not fit in the decimal type
- infinite dates, timestamps, and intervals
- timestamps after January 10 of the year 294247
- the time `24:00:00`
- intervals with a time part of more than about 292 years
- arrays with more than one dimension

Replace the value in `--postgres-query`, as in `nullif(price, 'NaN') AS price`, or exclude its row. A `--query` filter also excludes the row if Postgres applies it.

#### Connections and row order

A table or materialized view is split into ranges of 1,000 pages, usually about 8 MB each. Several connections read the ranges at the same time. One table uses at most the smallest of these numbers:

- `--postgres-max-connections`, which is 4 by default
- `--target-partitions`
- the number of ranges

These are not split, and one connection reads them:

- views, partitioned tables, foreign tables, and a `--postgres-query`
- a table that has inheritance children, or had them before
- a table for which the role has `SELECT` on only some of the columns
- a table with a `--query` filter for which Postgres uses an index
- every table on a server older than Postgres 14

`--postgres-max-connections` is a limit for the whole command, with all of its tables and servers. Every `--from` gets one connection, even if that exceeds the limit. If `--query` reads `data` more than once, for example to join it with itself, every `--from` gets one for each time. A command with ten tables therefore uses ten connections, and with the default limit it usually reads each table with one. If a recursive `--query` stops reading `data` early in one round, for example because of a `LIMIT`, the next round opens a new connection, even if that exceeds the limit.

The other connections open when the command starts to read a table and the limit has room for them. They close when no range is left, so the second side of a join can use those of the first. A table does not get more of them later, when the command has finished reading the others. If the server refuses one of them because it has too many connections, or if another session is waiting to change the table, the command continues without it.

Rows arrive in no particular order. Use `--sort-by` to define one, or `--preserve-input-order` to read with one connection and keep the order of the source:

- A `--postgres-query` keeps the order of its `ORDER BY`.
- A table that is split keeps the order of its pages.
- Anything else has the order in which Postgres returns it, which Postgres does not promise.

`--preserve-input-order` cannot be combined with `--query`.

#### Speed

In one test, silk-chiffon read a table of 100 million rows into an Arrow file in 9.4 to 10.2 seconds with 16 or 24 connections, and in 28 seconds with the default of 4. `psql` took 78 seconds to copy it, as long as silk-chiffon with one connection.

The table had 12 columns of the types `bigint`, `int`, `smallint`, `date`, `timestamptz`, `numeric(12,2)`, `double precision`, `boolean`, and `text`, in 1,772,160 pages, which is 13.5 GiB. Postgres 19 ran in Docker on the same Google Cloud `c3d-standard-30` machine, which has 30 vCPUs, and could keep the whole table in `shared_buffers`. Every command wrote its file to memory, and ran twice. Peak memory is the largest resident set size of the two runs:

| Command                                                          | Seconds    | Peak memory |
| ---------------------------------------------------------------- | ---------- | ----------- |
| `psql` with `\copy ... TO ... (FORMAT binary)`                   | 77.8, 78.5 | 17 MiB      |
| silk-chiffon to Arrow, `--postgres-max-connections 1`            | 78.0, 78.3 | 236 MiB     |
| silk-chiffon to Arrow, `--postgres-max-connections 4`            | 27.8, 28.3 | 408 MiB     |
| silk-chiffon to Arrow, `--postgres-max-connections 8`            | 14.3, 15.1 | 553 MiB     |
| silk-chiffon to Arrow, `--postgres-max-connections 16`           | 9.5, 10.2  | 699 MiB     |
| silk-chiffon to Arrow, `--postgres-max-connections 24`           | 9.4, 9.5   | 912 MiB     |
| silk-chiffon to Parquet, `--postgres-max-connections 16`         | 11.1, 11.3 | 2.5 GiB     |
| DuckDB 2.0.1 `COPY` to Parquet, through its `postgres` extension | 13.7, 13.9 | 3.8 GiB     |

silk-chiffon ran with `--target-partitions 24`. `just benchmark-postgres` runs the `psql` and Arrow commands of this test on a server that you choose.

#### Connection poolers

PgBouncer 1.26.1 works in session and transaction pooling modes, with `max_prepared_statements` at 0 or 100. In statement mode, reads fail with `transaction blocks not allowed in statement pooling mode`, because each read is a transaction.

Each connection holds one of the server connections of PgBouncer at least until its transaction ends, which can be the end of the command. If PgBouncer has no free server connection:

- The connection that every read gets waits for one, for at most PgBouncer's `query_wait_timeout`, and then the command fails. For example, a self-join through a pool of one server connection fails, because its first read keeps that connection.
- The other connections of a table wait until no range is left, or for at most PgBouncer's `query_wait_timeout`. The read then continues without them.

PgBouncer rejects a setting such as `statement_timeout` in `options`. Set it for the role or the database instead, with `ALTER ROLE` or `ALTER DATABASE`.

#### Consistency and effect on the server

All connections of one `--from` read the same snapshot, which is taken when the command starts. Rows that other sessions insert, update, or delete later do not change the result. Each `--from` has its own snapshot, even in the same database. If two tables have to match, join them in one `--postgres-query`.

The snapshot does not cover every change to the tables themselves. These cases are rare, and the command reports no error for them:

- **Missing rows:** one transaction drops a partition, inserts its rows into another partition, and commits while the read is starting.
- **Missing rows:** the query or view calls a function, and the table that the function reads is replaced after the command started but before the function first runs, for example with `TRUNCATE` and `INSERT`. In a join, the function can run much later than the command starts.
- **Additional rows:** another session attaches a partition or adds an inheritance child during the command.

The transaction can stay open until the command ends, which includes sorting and writing the output. While it is open:

- `VACUUM` cannot remove rows in this database that other sessions delete or update.
- `ALTER TABLE`, `TRUNCATE`, `DROP TABLE`, and `VACUUM FULL` wait if the command reads their table. New queries on the table then wait behind them.
- A standby can cancel the read so that it can apply changes from the primary. `max_standby_streaming_delay` limits how long it waits. The standby ends the session while it sends rows, so the error can say only that the connection closed in the middle of a message from Postgres, or, over TLS, that the connection closed without its closing message.

#### Failures

A read cannot resume. If the connection closes or the server cancels a statement, the command fails and has to run again. A failed command leaves no `--to` file. With `--to-many`, files that were completed before the failure can remain.

silk-chiffon sets no limit on a query, because it cannot tell a slow one from one that is stuck. Without `connect_timeout`, it also sets no limit on how long a server that accepts a connection can take to answer. If the network or the server's machine is gone, the command fails after about two minutes. If a command reads several Postgres sources, each one after the first waits for at most 30 seconds for each lock when another session has its table locked, because that session can be waiting for a table that the command already reads. `lock_timeout` in `options` changes that limit, and `0` there turns it off. Without that option, a `lock_timeout` other than 0 that the server or the role sets applies instead of the 30 seconds.

The timeouts of the server and the role apply:

- `statement_timeout` limits each range of a split table. For a `--postgres-query` or a table that is not split, it limits the whole read.
- `transaction_timeout`, in Postgres 17 and later, limits the time from when the command opens a source until it has read the last row of it. That includes the time in which the command does something else, such as read the other side of a join.
- `idle_in_transaction_session_timeout` can close a connection that is not reading, for example while the other side of a join is read. A connection is also idle after each COPY, while silk-chiffon converts and writes the rows that Postgres has already sent, so a short timeout can end the read of a single table. The error then says that Postgres closed the connection after the COPY.
- `tcp_user_timeout` can close a connection while silk-chiffon is busy and takes no rows from it.

`statement_timeout` and `transaction_timeout` also count the time in which Postgres waits for silk-chiffon to take rows, for example while it writes to a slow store.

Use `options` to change them for one command:

```bash
silk-chiffon transform \
  --from 'postgres://reader@db.example.com/sales/public/orders?options=-c%20statement_timeout%3D0' \
  --to orders.parquet
```

If the command fails or you stop it, for example with Ctrl-C, its queries can still be running. Postgres 14 and later cancel them after about a second, unless the server, the role, or `options` sets `client_connection_check_interval` to another value. Servers that are older or run on Windows, and Postgres 14 on macOS, can continue to run a `--postgres-query` until it has rows to send.

### Seeded live cloud soak

The ignored `just test-cloud-live-soak` target repeatedly runs the real composed CLI against the selected input services, formats, and object stores. By default, each case combines BQS rows with a generated local Arrow IPC file, Arrow IPC stream, Parquet file, or Vortex file; writes Arrow IPC file or stream, Parquet, or Vortex output to local storage, GCS, or S3; and varies DataFusion target partitions, requested BQS streams, direct output, `sort-single`, `nosort-multi`, and `nosort-evict`. The independent `SILK_CHIFFON_LIVE_SOAK_INPUT_FORMATS`, `SILK_CHIFFON_LIVE_SOAK_OUTPUT_FORMATS`, `SILK_CHIFFON_LIVE_SOAK_INPUT_OBJECT_STORES`, `SILK_CHIFFON_LIVE_SOAK_OUTPUT_OBJECT_STORES`, and `SILK_CHIFFON_LIVE_SOAK_INPUT_SERVICES` selectors narrow those dimensions without changing the test code. A selected GCS or S3 input fixture is uploaded under the run prefix and is removed by the final cleanup sweep along with selected output objects. The source table has an unused column so every BQS case requests a strict projection, projection order varies, and exact predicates range from a non-null check to prefix and middle ranges across the table's integer partitions. Eviction scenarios apply their 1,000-row range both as a pushed SQL predicate and an explicit BQS restriction, keep BQS rows in one output partition, and use 17 alternating local rows to visit every logical partition; this exercises bounded eviction and numbered objects without creating millions of tiny cloud requests. The other strategies can read all five million rows. It reads each result back through the registered format implementation into a local Arrow IPC stream. A native streaming oracle requires every selected fixture and local ID exactly once, rejects every unexpected or duplicate ID, and checks every row's complete `name` value. The runner does not assume row order and retains only a compact fixture-ID bitset instead of the dataset.

The fixture contract is three nullable columns: `id INT64` contains every integer from 1 through `SILK_CHIFFON_BQS_LIVE_EXPECTED_ROWS` exactly once, `name STRING` contains `row-{id}` for each row, and `payload STRING` exists only to prove projection pushdown excludes an unused field. The example partitions `id` into 100,000-row integer ranges so range predicates exercise BigQuery partition pruning. A temporary five-million-row table can be created with:

```bash
export SILK_CHIFFON_BQS_LIVE_TABLE="silk_chiffon_soak_$(date -u +%Y%m%d_%H%M%S)"
export SILK_CHIFFON_BQS_LIVE_EXPECTED_ROWS=5000000

bq --location="$SILK_CHIFFON_BQS_LIVE_EXPECTED_LOCATION" query --use_legacy_sql=false "
CREATE TABLE \`$SILK_CHIFFON_BQS_LIVE_TABLE_PROJECT.$SILK_CHIFFON_BQS_LIVE_DATASET.$SILK_CHIFFON_BQS_LIVE_TABLE\`
PARTITION BY RANGE_BUCKET(id, GENERATE_ARRAY(0, 5100000, 100000))
OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 DAY))
AS
SELECT major * 1000 + minor + 1 AS id,
       CONCAT('row-', CAST(major * 1000 + minor + 1 AS STRING)) AS name,
       CONCAT('unused-', CAST(major * 1000 + minor + 1 AS STRING)) AS payload
FROM UNNEST(GENERATE_ARRAY(0, 4999)) AS major
CROSS JOIN UNNEST(GENERATE_ARRAY(0, 999)) AS minor
"
```

Set the GCS and S3 bucket and prefix variables only for the selected cloud stores, using dedicated non-root test locations; the prefixes must contain at least two path segments. Set the BQS variables required by `just test-bigquery-live`, plus `SILK_CHIFFON_BQS_LIVE_EXPECTED_ROWS`, only when `bqs` is selected. The root package enables local, GCS, S3, BQS, and every format by default. If the S3 implementation should use an AWS CLI profile, export that profile's temporary environment credentials before starting the process:

The soak defaults to the full matrix, but each dimension can be narrowed without changing the test binary. Set `SILK_CHIFFON_LIVE_SOAK_INPUT_FORMATS` and `SILK_CHIFFON_LIVE_SOAK_OUTPUT_FORMATS` independently to comma-separated subsets of `arrow-file`, `arrow-stream`, `parquet`, and `vortex`. Set `SILK_CHIFFON_LIVE_SOAK_INPUT_OBJECT_STORES` and `SILK_CHIFFON_LIVE_SOAK_OUTPUT_OBJECT_STORES` independently to subsets of `local`, `gcs`, and `s3`; an input fixture selected for GCS or S3 is uploaded before the transform and removed by the final cleanup sweep. Unselected cloud stores do not require credentials or bucket variables. Set `SILK_CHIFFON_LIVE_SOAK_INPUT_SERVICES` to `bqs`, `local`, or both; omitting `bqs` avoids BigQuery credentials and table variables, while omitting `local` tests the service input alone. Each selector must contain at least one value.

```bash
eval "$(aws configure export-credentials --profile default --format env)"
export AWS_DEFAULT_REGION="$(aws configure get region --profile default)"
```

Run `just test-bigquery-live` first so its server-provided scanned-byte estimate is checked against `SILK_CHIFFON_BQS_LIVE_MAX_ESTIMATED_BYTES`. Then choose a duration and optional reproducible seed:

```bash
export SILK_CHIFFON_LIVE_SOAK_DURATION=3h
export SILK_CHIFFON_LIVE_SOAK_SEED=0x5eed
just test-cloud-live-soak
```

The default duration is five minutes. The deterministic prelude includes every selected input/output object-store pair and every selected output-format/partitioned-strategy pair; with the defaults, it contains 36 local, GCS, and S3 cases. Later cases are seeded random combinations that also include selected local and direct output. `SILK_CHIFFON_LIVE_SOAK_MAX_CASES` adds a case limit. Every failure prints its seed, case number, and complete scenario. Set `SILK_CHIFFON_LIVE_SOAK_CASE` with the same seed to replay only that case. Each case uses a unique cloud child prefix, and the harness performs one final sweep of each selected cloud prefix after the case run, including after a transform or verification failure. The temporary BigQuery table is not owned by the test; remove it when the run ends, although the one-day table expiration is a fallback:

```bash
bq rm -f -t "$SILK_CHIFFON_BQS_LIVE_TABLE_PROJECT:$SILK_CHIFFON_BQS_LIVE_DATASET.$SILK_CHIFFON_BQS_LIVE_TABLE"
```

## Recipes

### Merge many files into one

Repeat `--from` for exact references and `--from-pattern` for file globs. The two flags may be combined:

```bash
silk-chiffon transform --from shard-1.arrow --from shard-2.arrow --to combined.parquet

# or select file inputs with a pattern
silk-chiffon transform --from-pattern 'shards/*.arrow' --to combined.parquet
```

Each pattern must match at least one file by default. Add `--allow-unmatched-patterns` when optional shards may be absent; the command still requires another exact or matched input. Exact inputs retain their CLI occurrence order and duplicates. Pattern operands are processed in CLI order after all exact inputs. Within one pattern, matches are sorted by canonical URL and deduplicated before they are collected into homogeneous groups by storage root, format, and container variant. Groups follow the first URL that belongs to each group, and URLs remain sorted within a group, but grouping can move a later URL ahead of an earlier URL from another group. Repeated or overlapping operands intentionally contribute rows again.

This ordering makes input selection deterministic; it does not guarantee output row order. DataFusion may read providers, files, and partitions concurrently and interleave their rows. `--preserve-input-order` is available only for one exact `--from` written to one output without a query or sort, and it cannot be combined with `--from-pattern`. Use `--sort-by` when the final row order must be defined by data columns.

Files grouped from one pattern must have the same structural schema. Separate exact inputs and pattern groups are combined by column name, so columns missing from one group become null there.

Patterns use case-sensitive Unix glob rules. In an explicit URL path, `?` matches one character, `%3F` names a literal question mark, and `??` starts the query copied to each matched exact URL.

### Partition one input into many files

`--to-many` is a path template, and `--by` names the columns whose values fill it:

```bash
silk-chiffon transform --from events.arrow \
  --to-many 'by-date/{{year}}/{{month}}.parquet' --by year,month
```

The `sort-single` and `nosort-multi` strategies render that template as the complete target and write one file per logical partition. `nosort-evict` can reopen a partition after eviction, so it requires a direct unconditional `{{ file_number }}` interpolation. The value is a zero-based integer and can appear anywhere in the object path; Silk Chiffon never inserts or scans suffixes on its own:

```bash
silk-chiffon transform --from events.arrow \
  --to-many 'by-region/{{region}}_{{file_number}}.parquet' --by region \
  --partition-strategy nosort-evict --max-open-partitions 100
```

Object uploads use a 10 MiB adaptive single-put threshold and multipart part size by default, with at most eight multipart part requests in flight across the command. Tune these with `--object-store-upload-part-size` and `--object-store-max-in-flight-parts`.

Each request that uploads bytes to Google Cloud Storage carries a CRC-32C of them, so Cloud Storage rejects a request whose bytes don't match it.

### Stream directly to Google Cloud Storage

`--gcs-stream-upload` uses one gRPC write stream per object, each on its own connection, so a run needs a socket for every object it has open. It sends encoded bytes as they become available and finishes the object after encoding succeeds. The default is to create only. Pass `--overwrite` to allow unconditional replacement.

`--gcs-if-generation-match N` selects the streaming writer for a single `--to gs://...` destination and replaces the object only if its live generation is `N`. Use `0` to create only. A generation mismatch fails the write. A failed streaming upload must be restarted from the beginning.

During a streaming upload, `--gcs-request-timeout` limits how long GCS can be unresponsive: when it does not take data that is ready to send, or does not confirm the finished object. The time spent waiting for the query or the encoder does not count, however long it is. During that time, an empty message goes to GCS every minute, because GCS ends an upload that sends nothing for about 6 minutes. The default for a streaming upload is 3 minutes, because it cannot be tried again.

```bash
silk-chiffon transform --from events.arrow --to gs://my-bucket/events.parquet \
  --gcs-if-generation-match 1700000000000123 --list-gcs-uploads --output-format json
```

`--list-gcs-uploads` lists completed GCS outputs and adds `gcs_generation` and `gcs_etag` for each single-object output when the upload response includes those values. The generation is a decimal string. The streaming write requires GCS to return it. Multipart completion may omit it. Use `--list-outputs-file` to write the report to a file.

The gRPC stream uses the same Application Default Credentials discovery as the HTTP client. Use `--gcs-grpc-endpoint` to target a different gRPC endpoint, such as an emulator together with `--gcs-anonymous`.

In an upload-only benchmark, a `c3d-standard-30` VM in `us-east1` sent synthetic bytes to a US multi-region GCS bucket. The release build had LTO disabled. Each median comes from five timed uploads per writer and size, alternating writer order after a 32 MiB warm-up for each. The test excludes file encoding and optional output digests.

- **128 MiB.** HTTP multipart took 1.05 s. Conditional gRPC streaming took 0.96 s.
- **512 MiB.** HTTP multipart took 2.46 s. Conditional gRPC streaming took 3.03 s, about 23% longer at the median. The streaming runs ranged from 1.64 s to 3.13 s.

### List the files and schema written

`--list-outputs` lists completed files with their location, row count, size in bytes (`bytes_written` in JSON), and partition values. `--list-schema` lists the schema shared by the written files, including an empty split. Use either flag on its own or combine them. Choose the report format with `--output-format json` or `--output-format text`. By default, Silk Chiffon prints text to a terminal and uses JSON for redirected output or a listing file.

```bash
silk-chiffon transform --from events.arrow --to events.parquet \
  --list-outputs --list-schema --output-format json --output-hash md5,crc32c
```

In JSON, `--list-outputs` alone returns a file array. `--list-schema` alone returns a schema object with a `fields` array. Together they return an object with `schema` and `outputs`. Each field reports its `name`, Arrow `data_type`, and `nullable` boolean, including fields nested inside a type. Silk Chiffon derives the schema in memory after column exclusion and any format-specific type conversions.

If writing fails, the file listing names the files that completed before the failure. If the writer cannot derive a schema, the JSON schema value is `null` and the file list is empty. `--list-schema` accepts up to 32 nested type levels. A deeper schema fails before the transform writes files.

`--list-outputs-file` writes the requested listings to a file instead of stdout, replacing what the file held. It refuses a path that resolves to a file the transform wrote, after following symlinks and `..`. The transform has finished by then, so the outputs stay and the run fails without a listing.

The older `--list-outputs json` and `--list-outputs text` spellings still work. File format names such as `--output-format parquet` still select a writer. Use `--file-format parquet` when you also want to pass a report format.

`--output-hash` adds digests under `hashes` for each listed file and takes any of `md5`, `crc32c`, `sha1`, and `sha256`. Silk Chiffon computes the digests as it writes the files.

Digests are lowercase hex. Google Cloud Storage reports MD5 and CRC-32C in base64, and keeps no MD5 for an object uploaded in parts, which is any object of at least `--object-store-upload-part-size`. To compare such an object with Cloud Storage's own metadata, use `crc32c`.

Each digest of a file is computed in write order on one core at a time, and the file completes only once its digests are done. On a 30-vCPU cloud VM with 15 cores, one core computed MD5 at about 0.55 GB/s, SHA-1 and SHA-256 at 1.7 to 1.8 GB/s, and CRC-32C at about 17 GB/s.

With `--target-partitions 24` on that VM, `--output-hash md5` added 1.0 to 1.7% to the wall time of the same build without the flag, and all four digests added 2.7 to 3.3%. That held for the export stage of `scripts/bench_export.py --data export` on 200 million rows, which wrote 810 lz4 Parquet files to local disk there. It also held for the same rows written as one file per year, six files of 330 MiB. Both runs used `--to-many`, and no `--to` run was measured.

### Stop a transform

On Unix, SIGINT (Ctrl-C) and SIGTERM stop a transform the way an error does. If a writer receives the interruption while reading batches, it aborts the unfinished upload. For a local output, this removes the staging file, such as `<file>#1`. A writer already finalizing an output can still complete it. Completed files stay, and `--list-outputs` names them.

After cleanup, the command ends with the same signal. A shell reports status 130 for SIGINT or 143 for SIGTERM. Ctrl-C also stops a foreground Bash script waiting for the transform when both receive SIGINT and the script uses Bash's default handling. If stderr is blocked, the command still exits by signal and may omit the error message.

If the kernel delivers a second signal while the transform is handling the first, the process ends with the second signal and leaves whatever cleanup has yet to remove. A signal that the process already ignores stays ignored. This includes SIGINT for a command that a shell script starts in the background with job control disabled. Only `transform` installs these handlers.

### Reshape with SQL

`--query` runs a DataFusion query over the input, which is registered as a table named `data`. Filter it, or re-cast a column's type and keep the rest:

```bash
# keep only the active rows
silk-chiffon transform --from data.arrow --to active.parquet \
  --query "SELECT * FROM data WHERE status = 'active'"

# narrow a timestamp down to a Date32, leaving every other column untouched
silk-chiffon transform --from data.arrow --to compact.parquet \
  --query "SELECT * EXCLUDE (created_at), arrow_cast(created_at, 'Date32') AS created_at FROM data"
```

Besides DataFusion's functions, a query can call `farm_fingerprint(value)`, which returns what BigQuery's `FARM_FINGERPRINT` returns for the same string or binary value. Use it to place rows in the buckets a BigQuery table already uses:

```bash
# the bucket BigQuery computes with MOD(ABS(FARM_FINGERPRINT(order_id)), 300)
silk-chiffon transform --from orders.parquet --to-many 'bucket={{bucket}}.parquet' --by bucket \
  --query "SELECT *, abs(farm_fingerprint(order_id)) % 300 AS bucket FROM data"
```

A null key produces a null fingerprint. For run-end encoded binary keys, the function hashes each visible non-null run once and repeats the result for the rows in that run.

<details>
<summary>Fingerprint performance on 64-byte binary keys</summary>

With four identical keys per run, hashing the encoded values took 2.89 ns/row on an AMD EPYC 9B14 and 3.22 ns/row on a 7B13. Expanding the keys before hashing took 13.46 and 14.34 ns/row, respectively.

For flat arrays, skipping nulls took 7.64 ns/row on the 9B14 at 1% nulls and 4.47 ns/row at 50% nulls. Hashing every slot and then clearing the null results took 6.47 and 6.90 ns/row at the same null rates.

These are median times for an in-memory batch of 8,195 synthetic keys on one pinned x86-64 vCPU, with 21 samples per case. Timing includes producing the Arrow result array. SQL planning and file I/O are outside the timed region.

</details>

### Tune the Parquet output

Compression, row-group size, statistics, and bloom filters are all yours to set. Bloom filters turn on automatically for the low-cardinality columns that keep dictionary encoding. Override a column by hand when you already know its cardinality:

```bash
silk-chiffon transform --from logs.arrow --to logs.parquet \
  --parquet-compression zstd \
  --parquet-bloom-column "user_id:fpp=0.001,ndv=1000000"
```

Parquet's INTERVAL type stores months, days, and milliseconds as unsigned numbers. An interval column is written with its time truncated to milliseconds. A negative interval is an error, and so is a time longer than about 49.7 days. Cast the column to text to keep the full value:

```bash
silk-chiffon transform --from events.arrow --to events.parquet \
  --query "SELECT * REPLACE (CAST(wait AS VARCHAR) AS wait) FROM data"
```

With `--parquet-arrow-metadata`, which adds the Arrow schema to the file, negative `Interval(YearMonth)` and `Interval(DayTime)` values are written. Only a reader that uses that schema gets them back.

INTERVAL columns are read as `Interval(MonthDayNano)`, unless the file has an Arrow schema that says `Interval(YearMonth)` or `Interval(DayTime)`. The files of one `--from-pattern` must agree on the type. If they do not, pass each file with its own `--from`, which converts them all to `Interval(MonthDayNano)`.

`--parquet-sorted-metadata` records only the sort columns before the first interval column, because Parquet defines no order for intervals.

### Do it all in one pass

Merge, filter, sort, partition, and encode together:

```bash
silk-chiffon transform \
  --from-pattern 'raw/*.arrow' \
  --to-many 'out/{{region}}/data.parquet' --by region \
  --query "SELECT * FROM data WHERE amount > 0" \
  --sort-by date:desc \
  --parquet-compression zstd \
  --list-outputs --output-format text
```

A large sort spills to disk instead of holding everything in the memory budget, so this works on inputs bigger than memory. `--memory-budget` and `--spill-path` control it, and `--max-spill-size` caps the disk space spill files may use (100 GiB by default). The [full reference](docs/CLI.md) has the details.

The sort runs on `--target-partitions` threads. When its memory runs out, it writes what it has sorted to the spill path as a run, carries on, and merges the runs at the end. A smaller `--memory-budget` therefore makes a sort slower. The sort reserves its memory from a pool that is 75% of the budget, of which a fifth is kept for operators that cannot spill (`--non-spillable-reserve`), and never takes more than the pool grants. It fails only when the pool is too small for it: for the memory it needs to start, which grows with `--target-partitions` and the width of the rows, for one batch, or for the least it needs to merge what it spilled, which grows with the index of a large spill and with rows wider than the first batch's. The error says what it could not get. `--sort-engine datafusion` selects DataFusion's own sort, which merges on one thread and can fail when the memory pool is full. If it fails with `Additional allocation failed for ExternalSorterMerge`, try `--non-spillable-reserve`, which keeps part of the memory pool free of buffered sort input (a reserve that is too large leaves the sort too little memory to buffer), and `--max-spill-merge-fan-in`, which caps how many spill files one merge pass reserves memory for.

The default sort keeps each row as one run of bytes in Arrow's row format, and a few dictionary columns cannot be kept that way: a dictionary whose values are lists, structs, maps, unions, booleans, durations, intervals, dictionaries, or run-end encoded, and a dictionary in a column that may not be null, which can still name a null value. One nested in another column counts, such as a list of dictionaries of booleans. Dictionaries of strings, binary, numbers, decimals, dates, times, and timestamps are kept in row format like any other column.

- **A sort key is, or holds at any depth, a dictionary of lists, structs, maps, or unions:** the row format cannot order it, so DataFusion's sort is used whatever `--sort-engine` says. `--explain-analyze` shows `SortExec` where `ParallelSortExec` would be.
- **Any other column is one of those, sort key or not:** the sort keeps the input batches whole. It still sorts in parallel and still spills when its memory runs out, but it is slower: it gathers the output from the batches a column at a time, and merges what it spilled in a few large stretches of the key range, one at a time when memory is short. `--explain-analyze` shows `rows=batches` on the `ParallelSortExec` line.

How the two sorts compare, on a 30-vCPU cloud VM with 15 cores and `--target-partitions 24`: 100 million synthetic rows of 13 columns, read from zstd Parquet and written as one lz4 Parquet file, sorted by four keys with `scripts/bench_export.py --data mixed`. `ints5` is five fixed-width columns, `mixed6` six columns of strings, a date, a decimal, and a timestamp in mixed directions, `strings5` four string columns and an integer, one of the strings with a 17-byte prefix that every row shares, and `wide8` eight columns of seven types. Each cell is the median wall time of three runs, the default sort first and `--sort-engine datafusion` second, in seconds.

| `--memory-budget`   | `ints5`      | `mixed6`     | `strings5`   | `wide8`      |
| ------------------- | ------------ | ------------ | ------------ | ------------ |
| 60 GiB              | 13.1 / 27.2  | 14.7 / 31.0  | 17.7 / 35.0  | 14.9 / 32.1  |
| 60 GiB, 50% reserve | 17.7 / 28.1  | 18.9 / 31.9  | 22.2 / 35.8  | 19.6 / 33.3  |
| 16 GiB              | 17.7 / 29.9  | 19.2 / 33.6  | 20.9 / 38.0  | 18.9 / 35.0  |
| 4 GiB               | 17.5 / fails | 19.3 / fails | 20.9 / fails | 20.2 / fails |
| 1 GiB               | 19.5 / fails | 21.2 / fails | 23.0 / fails | 20.9 / fails |

The default sort takes about half the time when the rows fit in memory, and 41 to 46% less when both spill at 16 GiB. At 4 GiB and 1 GiB DataFusion's sort stops with an allocation error, and the default sort still finishes. These runs are of an earlier version of this sort; later changes took up to a further 9% off some of its times, and the table was not rerun after them. On the same machine, keeping the sort within its memory pool cost no measurable time: against a build of this sort from before it kept within the pool and widened its records, every case of those keys at 4 GiB and up came within 5%. When the first batch's keys are shorter than the ones after it, the sort buffers the runs after the first in records wide enough for the later keys. Against the same build, a sort of 50 million such rows ran 12% faster at 4 GiB and 4% slower at 1 GiB (`scripts/bench_export.py --data late-keys`).

On the same machine, moving to DataFusion 56 and Arrow and Parquet 60 did not slow the default sort. Against a build on the previous versions, its times for these keys at 60, 16, and 4 GiB stayed within 3.5%, counting ten runs for the two cases that first measured more than 3.5% slower. DataFusion's sort got 3.6 to 7.7% faster on `ints5` and `mixed6` at 60 and 16 GiB, and the `sort` and `export` stages of `scripts/bench_export.py --data export` on 200 million rows got 7.5 to 10.8% faster.

To see where a transform spent its time, add `--explain-analyze`. When the transform finishes, it prints to stderr how long the inputs took to open and the executed plan with each operator's metrics. For a sort, `input_wait_time` is time spent waiting for the input and `output_wait_time` is time spent waiting for the output to be written.

## Inspecting files

The `inspect` command reads a file's structure without converting it:

```bash
silk-chiffon detect mystery.bin                 # which of the three formats is this?
silk-chiffon inspect parquet data.parquet       # schema, row groups, and statistics
silk-chiffon inspect arrow data.arrow --batches  # schema and record-batch layout
silk-chiffon inspect vortex data.vortex --stats  # schema and column statistics
```

`detect` and each format-specific inspector can emit JSON with `--format json` for piping into other tools.

Inspectors resolve inputs through the same storage registry as transforms, so an exact URL works whenever its storage backend is registered. Parquet inspection reads footer metadata by default. `--pages[=<columns>]` additionally reads the selected row group's page data one column chunk at a time; unknown columns and row groups are errors, and a column chunk larger than 512 MiB is rejected as a safety bound.

## Command reference

`transform`, `detect`, and `inspect` carry more options than these examples show: compression levels, writer versions, dictionary control, partition strategies, and thread and queue tuning among them. The complete reference is in **[docs/CLI.md](docs/CLI.md)**, generated from the code. At the terminal, `silk-chiffon <command> --help` prints the same content.

Shell completions are available for zsh, bash, and fish:

```bash
eval "$(silk-chiffon completions zsh)"                          # this session only
echo 'eval "$(silk-chiffon completions bash)"' >> ~/.bashrc     # persistent
```

## Building from source

silk-chiffon uses [`just`](https://github.com/casey/just) as its task runner. Run `just` on its own to list every task.

```bash
just build          # release build
just test           # run the test suite (via cargo nextest)
just test-postgres  # run the tests that need a Postgres server, which starts in Docker
just verify         # type-check, format, lint, and regenerate docs/CLI.md
```

`just verify` is the pre-push gate. Because it regenerates `docs/CLI.md`, the CLI reference tracks the code without anyone having to remember to update it.

Design docs in [`docs/design`](docs/design) explain how a part of silk-chiffon works and why, for people who change it. So far there is one, for [the Postgres input](docs/design/postgres-input.md).

## License

MIT. See [LICENSE](./LICENSE).
