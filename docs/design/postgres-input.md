# Postgres input: design

This explains why the Postgres input works the way it does: the problems we found, what we measured, and what we decided against. It is for people who change `crates/silk-chiffon-input-postgres`. To use the input, read [Postgres](../../README.md#postgres) in the README, which also has the full lists of options, types, and filters.

Unless it says otherwise, a result here comes from Postgres 14 and 19 with DataFusion 56, in December 2026.

These terms are used throughout:

- **Source:** what one `--from` reads, which is a table or the result of `--postgres-query`.
- **Scan:** one read of a source in a DataFusion plan. A self-join has two scans of the same source.
- **Page range:** 1,000 pages of a table, usually about 8 MB. A page range is a task that one connection reads with one `COPY`.
- **Snapshot:** the state of the database that a transaction sees. Connections can share one.

## Goals

1. Never return wrong, rounded, repeated, or missing rows without an error. [Known gaps](#known-gaps) lists the exceptions that we know of.
2. Read a large table with several connections, from one snapshot.
3. Read any read-only query whose columns have different names, as one stream.
4. Keep the rows that are being decoded inside the memory budget, and stop the server's work when a read is dropped.

The input does not write to Postgres, split a query, view, partitioned table, or foreign table between connections, or resume a read after a lost connection. `COPY` cannot resume, so the command fails.

## How a read works

The design follows [DuckDB's Postgres scanner](https://github.com/duckdb/duckdb-postgres): binary `COPY` over ranges of `ctid`, the physical position of a row, with a shared snapshot. It is a DataFusion `TableProvider`, like the BigQuery input.

1. **Connect and lock.** The first connection begins a `REPEATABLE READ READ ONLY` transaction and locks the relations that the source reads, except those that only a function reads. See [Locks and the snapshot](#locks-and-the-snapshot).
2. **Describe.** Postgres returns the columns, and each one gets an Arrow type. See [Types](#types).
3. **Plan.** `scan` translates filters and turns the source into a queue of tasks. A table that can be split has one task for each page range. Anything else is one task. See [Page ranges](#page-ranges) and [Filters](#filters).
4. **Read.** Each DataFusion partition takes tasks from the queue until it is empty. See [Connections](#connections).
5. **Decode.** The fields of the binary `COPY` go straight into Arrow builders.

| File                             | What it does                                                   |
| -------------------------------- | -------------------------------------------------------------- |
| `reference.rs`, `password.rs`    | Parse the URL, and find the password                           |
| `session.rs`, `tls.rs`           | Open one connection with its transaction                       |
| `describe.rs`, `types.rs`        | Lock and describe a source, and map its types                  |
| `snapshot.rs`, `limit.rs`        | Share the snapshot, and count connections                      |
| `provider.rs`, `pushdown.rs`     | Plan a scan, and translate filters                             |
| `tasks.rs`                       | The statements, and the queue that partitions take them from   |
| `execution.rs`, `copy_stream.rs` | Run the tasks of a partition, and check that each one finished |
| `decode/`                        | Turn binary fields into Arrow arrays                           |
| `unsupported.rs`                 | Reject plans that use a column of an unsupported type          |

## Locks and the snapshot

**The problem.** Postgres takes a transaction's snapshot before it waits for a lock. After the wait, it reads the rows of that snapshot with the current definition of the table. If the lock belonged to a transaction that ran `TRUNCATE` and `INSERT`, the table's new file has no rows that the snapshot can see. The read returns 0 rows and no error. The Postgres documentation lists this under [caveats of concurrency control](https://www.postgresql.org/docs/current/mvcc-caveats.html).

**The solution.** `lock_relations` in `describe.rs` makes sure that the snapshot is newer than the last change to the definition of anything it locked:

1. Run `EXPLAIN` on the source. This locks its tables, views, partitions, and indexes, and does not run the query. Preparing the statement would not lock partitions. A table is planned as `SELECT FROM table`, without columns, because `SELECT *` fails for a role that can select only some of them.
2. For every relation that is now locked, compare its rows in `pg_class` and `pg_attribute` with their latest committed versions. A relation that was created after the snapshot has no such row, which also counts as a change.
3. If something changed, begin a new transaction on the same connection and go back to step 1.

The loop has no limit. Another round needs another change to one of these relations that commits between the snapshot and the check.

**Why compare row versions.** Our first idea was to compare `pg_relation_filenode`, the number of the table's file. It misses changes that keep the file. We made each change below in a transaction that committed while a reader waited for its lock:

| Change in one transaction                            | What the reader got       | File number shows it | Row versions show it |
| ---------------------------------------------------- | ------------------------- | -------------------- | -------------------- |
| `TRUNCATE`, `INSERT`                                 | 0 rows                    | yes                  | yes                  |
| the same, behind a view                              | 0 rows                    | yes                  | yes                  |
| the same, for one partition                          | the other partitions only | yes                  | yes                  |
| `CREATE TABLE AS`, `DROP`, `RENAME`                  | 0 rows                    | yes                  | yes                  |
| `ALTER COLUMN ... TYPE` that rewrites the table      | 0 rows                    | yes                  | yes                  |
| `ADD COLUMN`, `UPDATE`                               | nulls in the new column   | no                   | yes                  |
| `UPDATE`, `DROP COLUMN`, `RENAME COLUMN`             | nulls in the column       | no                   | yes                  |
| fill an existing table, swap names with `RENAME`     | the table's old rows      | no                   | yes                  |
| fill an existing table, `CREATE OR REPLACE VIEW`     | 0 rows                    | no                   | yes                  |
| fill an existing table, swap it in as a partition    | the other partitions only | no                   | yes                  |
| `DROP` a partition, insert its rows into another one | the other partitions only | no                   | no                   |
| `REINDEX`, `CLUSTER`                                 | the right rows            | yes                  | yes                  |

`INSERT`, `DELETE`, and `ANALYZE` cause no new round. A `GRANT` or a new index can cause one, which is harmless.

**The cost.** The latest version of a row comes from `currtid2`, a function that Postgres does not document. The Postgres ODBC driver uses it too. [A proposal from 2020](https://commitfest.postgresql.org/30/2579) to remove it and `currtid` removed only `currtid`, because the driver still needs `currtid2`. If it is ever removed, every read fails with an error, and the check has to fall back to the file number. The check took less than 1 ms for one table, and 0.12 s for 1,000 partitions of 100 columns.

### During the read

The first connection keeps its locks until the read is over. The others import its snapshot and lock the same relations. We held these locks and tried changes from another session:

| Source                       | Changes that waited                                                     | Changes that did not wait              |
| ---------------------------- | ----------------------------------------------------------------------- | -------------------------------------- |
| partitioned table            | `TRUNCATE`, `DROP`, `DETACH`, and `RENAME` of a partition, `ADD COLUMN` | `ATTACH PARTITION`                     |
| view over a join             | `TRUNCATE` and `RENAME` of its tables, `CREATE OR REPLACE VIEW`         |                                        |
| table with inheritance child | `TRUNCATE`, `DROP`, and `NO INHERIT` of the child                       | `INHERIT`, `CREATE TABLE ... INHERITS` |
| materialized view            | `REFRESH`                                                               | `REFRESH CONCURRENTLY`                 |

A child that is added during the read becomes part of every statement that starts later. For a split table, that could be some of the page ranges. In a test, a child of 1,000 rows that was added to a table of 1,000 rows between two ranges gave 1,548 rows. So page ranges use `FROM ONLY`, and a table that already has children is one task.

### Waiting for a lock

The first source of a command waits for its lock as long as it takes, unless a `lock_timeout` is set. Two cases need a limit, because the command itself can be the reason for the wait:

- **Several sources, 30 seconds.** Suppose the command holds a lock on table A, another session waits to `TRUNCATE` it, and that session already has a lock on table B. If the command now waits for B, neither side ever continues. Postgres does not detect this deadlock, because the connection to A waits for the command and not for a lock. So a source that is opened while the command has other connections waits for at most 30 seconds for each lock. A `lock_timeout` in the URL replaces this limit, and so does one other than 0 from the server or the role.
- **More connections for one source, 2 seconds.** A `TRUNCATE` that waits for the first connection also blocks every later one. An optional connection is then given up, and the read continues without it. A second scan cannot continue without its connection, so it is an error.

## Page ranges

A table is split with conditions such as `ctid >= '(1000,0)' AND ctid < '(2000,0)'`. The last range has no upper end.

- **Size.** The number of pages comes from `pg_relation_size`, not from `relpages` in the catalog, which can be 0 before the first `ANALYZE`.
- **Not split.** A source is one task if the server is older than Postgres 14, which reads the whole table for each range. It is also one task if it is not an ordinary table or a materialized view, if it has or had inheritance children, or if the role can select only some of its columns. Such a role cannot filter on `ctid`.
- **No parallel workers.** Postgres 19 can scan one range with several processes, which returns its rows out of order. It did so when we lowered the costs of parallel plans, and not with the default costs. `--preserve-input-order` has to keep the order of the pages, so connections that read page ranges set `max_parallel_workers_per_gather` to 0. Queries and views keep the server's setting.

**An index can be faster.** If a table has more than one range and a filter for Postgres, `scan` runs `EXPLAIN` on the filtered read of the whole table. The table is split only if that plan has a `Seq Scan`. Otherwise Postgres uses an index, and every range would search it for the rows of all pages, so one task reads the table.

## Connections

`--postgres-max-connections` covers the whole command, with all of its sources and servers. A limit for each scan came first. With the default of 4, it let ten large tables open 40 connections.

- **Every scan has one connection, even above the limit.** It is there before the scan reads anything. Without this rule, the two sides of a join could wait for each other.
- **Every other connection is optional.** A partition opens one when it starts, if tasks are left and the limit has room. If not, the partition ends without rows. That loses nothing, because all partitions of a scan share one queue, and the first partition always has a connection.
- **A partition closes its optional connection after its last task**, and ends only when the connection is closed. The next scan then finds room for its own.

**A partition never waits for room under the limit.** DataFusion can wait for one partition of a merge or a join before it asks the others for rows. If that partition waited for one of the others to close its connection, neither would continue. The price is that a partition does not come back when a connection is free later. With the default limit, one large table next to nine small ones is usually read with one connection to its end.

**What can fail.** The read continues without an optional connection if

- the server, the database, or the role allows no more connections,
- another session is waiting to change the source,
- the server does not answer within `connect_timeout`,
- PgBouncer gives up on finding a server connection for it, or
- the other partitions take the last task while it is still connecting.

Any other failure is an error.

### Sharing the snapshot

The first connection exports its snapshot with `pg_export_snapshot()`, and the others import it. An import works only while the exporting transaction is open and has not failed. Optional connections open long after planning, so two things keep it usable:

- **Every plan, and every stream that can still connect, holds the first session.** DataFusion can drop the table and the other plans earlier.
- **`SAVEPOINT` follows the export.** Dropping a stream cancels its `COPY`, which fails the transaction. After a savepoint, only the part after it fails. We canceled a `COPY` in the exporting transaction and then tried to import:

  | Before the `COPY` | Import                                           | Lock on the table |
  | ----------------- | ------------------------------------------------ | ----------------- |
  | nothing           | error: `could not import the requested snapshot` | released          |
  | `SAVEPOINT`       | works, and reads the rows of the snapshot        | kept              |

Postgres does not export a snapshot after a savepoint, so all scans of a source share one ID.

**Recursive queries.** A recursive `--query` runs the same plan once for each round, and each round has to return all rows. `reset_state` gives every round a full queue. If a round stops the first partition early, the next round opens a new connection for it, even above the limit, and a failure to open it is an error.

## Waiting for the server

Apart from `connect_timeout`, which covers the whole attempt to connect, a limit counts only the time in which the server does nothing. A slow query looks the same as one that is stuck, so we set no limit on a query. The server's own timeouts stay as they are, and `options` in the URL can change them.

- **A lost connection.** TCP keepalives find a dead connection after about 2 minutes. The system's default starts to check after 2 hours. On Linux, `tcp_user_timeout` covers data that was sent and never confirmed.
- **A `COPY` that failed at its end.** The stream of rows ends before the server says whether the `COPY` succeeded. So each one is followed by `SELECT 1`, which fails if the `COPY` did.
- **A read that is dropped.** It sends a cancel request. Without one, the query runs to its end, because its connection stays open until then.
- **A command that is killed.** It cannot send that request. So each session sets `client_connection_check_interval` to 1 second, unless someone else set it, and the server cancels the query about a second after the client is gone. Before that, a `pg_sleep(300)` was still running 30 seconds after a kill. Postgres 14 added the setting. Some platforms reject it, and a read works without it.

## Memory

A batch ends at the row limit of DataFusion or at 4 MiB, whichever comes first. The size is checked before a row is added, because Arrow's string builder panics when its offsets overflow. A row that is larger than the limit gets its own batch. The memory of the builders is reserved from DataFusion's pool, so a value that does not fit in the memory budget is an error. That error comes after the value was received and copied, and the buffers of the connection are not reserved. The builders can hold twice the 4 MiB, because they double their buffers.

## Types

The README has [the table of types](../../README.md#types). Three rules are behind it.

**Every `numeric` is a decimal.** A value that does not fit is an error. It is never rounded, and never becomes text or a floating-point number. There is one behavior and no option for another. A `numeric` without a declared precision becomes `Decimal256(76,38)`.

**`uuid`, `json`, `jsonb`, and `interval` use the closest type of each format**, not text. Text would lose the type, and a user who wants text can cast in the query. Vortex has no interval type, so writing one is an error. The input keeps the full interval, but the Parquet output truncates it to milliseconds and rejects negative ones.

**A value that Arrow cannot hold is an error that names the column**, such as `NaN` in a `numeric`, an infinite date, or the time `24:00:00`.

**Nullable columns.** A column of a table is nullable unless Postgres enforces its `NOT NULL` for every row. `attnotnull` alone does not say that. Postgres does not check the rows of a foreign table, a child table can allow nulls, and a `NOT VALID` constraint, new in Postgres 18, does not cover older rows. Every column of an ordinary table that has or had inheritance children is nullable too, and so is every column of a view, materialized view, foreign table, or query.

**Our own decoder for `numeric`.** We wrote it because the crates that we tried return wrong values. `rust_decimal` dropped digits after the 28th. `fastnum` 0.7.5 keeps the exponent in an `i16`, so a release build decoded `10^65532` as 0 and `10^65536` as 1. We compared `decode/numeric.rs` with Postgres's own text for 60,090 random values. As `Decimal256(76,38)`, 57,604 were equal, and the other 2,486 have too many digits and were errors. That comparison is not in the repository, and we did not record its Postgres version.

### Columns of unsupported types

A column of an unsupported type is an error only if the command uses it. The error comes before a row is read and before there is an output file. `DESCRIBE` and `SHOW COLUMNS` always fail if an input has such a column, and `--exclude-columns` counts as a use. `EXPLAIN` writes the error as a row and succeeds.

DataFusion needs an Arrow type for every column, so an unsupported one has the type `Null` in the table. Two checks keep it out of the output:

1. `scan` rejects it. Every value comes from a scan, so no command can read the column.
2. An analyzer rule, in `unsupported.rs`, rejects every plan that uses it. DataFusion does not always scan a table that a query names. Without the rule, each of these wrote a file and no error on Postgres 19:

   | `--query`                                              | What the file had                  |
   | ------------------------------------------------------ | ---------------------------------- |
   | `SELECT * FROM data LIMIT 0`                           | the column, with the type `Null`   |
   | `SELECT id, addr FROM data WHERE false`                | the same                           |
   | `SELECT a.id, b.addr ... LEFT JOIN data AS b ON false` | all rows, with nulls in the column |
   | `SELECT max(addr) FROM data WHERE false`               | a null with the type `Null`        |
   | `DESCRIBE data`                                        | `Null` as the type of the column   |

**Why `Null`.** The SQL planner checks types before the rule runs, and its own errors do not name the Postgres type. It accepts `Null` in most expressions, and `Utf8` in fewer. In 51 queries, only `sum` and `unnest` rejected a `Null`. `array_max`, `array_min`, and `array_any_value` reject it too.

We decided against three other ways:

- **Leave the column out of the table.** `SELECT *` would then write a file without it and no error.
- **Check only the columns of the output.** That misses `SELECT lower(addr) FROM data LIMIT 0`, and `addr IS NULL` as a filter.
- **Turn off the optimizer rules that skip a scan.** The list depends on the version of DataFusion, and a rule that we miss would write the column again.

## Filters

**The rule.** Postgres applies a filter only if it selects the same rows as DataFusion would, for every value that Arrow can hold. DataFusion does not apply that filter again, and applies every other filter itself. A value that Arrow cannot hold, such as an infinite date, is an error only if it is read, so a filter in Postgres can avoid that error. [The README](../../README.md#filter-with---query-or---postgres-query) lists the filters that Postgres applies. These are the filters that would give another result or an error:

| Filter or column                                 | Why DataFusion applies it                                                               |
| ------------------------------------------------ | --------------------------------------------------------------------------------------- |
| `<`, `>`, and other ranges on text               | the collation decides the order: `'a' < 'B'` is false in `C` and true in `en_US.UTF-8`  |
| text with a nondeterministic collation           | `bob` can equal `BOB`                                                                   |
| `char(n)` and `name`                             | Postgres ignores trailing spaces of the first, and shortens a literal for the second    |
| text in a database that is not in UTF-8          | a literal with a character that the database cannot store is an error                   |
| `real` and `double precision`                    | Postgres puts every `NaN` above all numbers, and Arrow puts one with a minus sign below |
| dates and timestamps outside the years 1 to 9999 | Postgres rejects the text that Arrow writes for them, such as `+15659-07-15`            |

The rest, such as `LIKE`, casts, and comparisons of a `uuid`, are not translated.

**Only for stored rows.** Two kinds of source get no filters at all:

- **Views and `--postgres-query`.** A filter could break a read that works without it. We tried a view with `SELECT code::int AS id` and a `WHERE` that keeps only the codes that are numbers. With the filter `id > 4`, Postgres applied the cast to a row that the `WHERE` excludes, and the read failed. Users can write the condition in `--postgres-query`, where they see what it does.
- **Foreign tables, and partitioned tables that have one.** The other server applies its own rules. With `postgres_fdw` and a remote column that ignores case, `name = 'bob'` also returned `Bob` and `BOB`.

**Literals.** Each one is quoted and has no type, as in `"day" = '2024-02-29'`, so Postgres gives it the type of the column. Dates start with the year, and a `timestamptz` ends in `+00`, so the server's `DateStyle` and `TimeZone` do not change them.

**Our own translation.** DataFusion can write most expressions as Postgres SQL. We would still need the rules above to decide what it may write, and it gets some literals wrong, such as a string with a backslash before a quote, or a date outside the years 1 to 9999. `pushdown.rs` is shorter than the checks around it would be.

## Queries and the order of rows

If the plan needs all of its columns, a `--postgres-query` runs as written, without a semicolon at its end and what follows it. Otherwise it becomes `SELECT columns FROM (query) AS query`.

SQL does not promise that the `ORDER BY` of a subquery survives. `--preserve-input-order` does not depend on it: the flag conflicts with `--query`, so the plan needs all columns and the query runs as written.

Postgres prepares the query on its own first. It accepts one statement there, so a query cannot contain a second one or close the parenthesis of the `COPY` early.

## Access

**The role is the security boundary.** The read-only transaction is a guard against accidents. On Postgres 17, it rejected `nextval` and an `INSERT` in a function, but `pg_notify`, `pg_advisory_lock`, and `pg_cancel_backend` still worked.

**Row-level security.** On Postgres 17, a role that a policy limits got 0 of 10 rows from a `COPY`, and no error. So each session turns `row_security` off, as `pg_dump` does, and such a read becomes an error. `--postgres-enable-row-security` accepts it.

**Passwords** in a URL are an error, as for the other inputs. Error messages that quote a URL remove a password from it first.

**TLS** follows `libpq`, with a stricter default: `verify-full`. Loopback addresses use no TLS by default, unless `sslrootcert` is set, and Unix sockets never use it. `prefer` and `allow` are errors, because they can fall back to a connection without encryption. `verify-ca` needs `sslrootcert`. The authorities that the system trusts give anyone a certificate, and `verify-ca` does not check the name.

**URLs** name a table with its schema, so `search_path` never decides which table is read. We decided against a plain `libpq` URL with `?schema=...&table=...`. It can be pasted from other tools, but it then usually has a password in it.

## Testing

- **Without a server:** URLs, types, decoders with bytes that we captured from a `COPY`, tasks, and the SQL for filters.
- **With a server:** `just test-postgres` starts a container with TLS and a standby, and runs the tests that are ignored by default. They cover changes by other sessions during a read, canceled and failed reads, grants, row-level security, every type that the server lists, and extreme values in Arrow, Parquet, and Vortex files. CI runs them on Postgres 14 and 19.
- **Speed:** `just benchmark-postgres` runs the `psql` and Arrow commands whose results are in [the README](../../README.md#speed).

Many of the problems above return a plausible result and not an error, so a test for them can pass for the wrong reason. For most of these tests, we broke the code on purpose and checked that the test fails.

## Known gaps

**Wrong results without an error.** The README tells users about these:

- **Missing rows:** another transaction drops a partition and moves its rows into an existing one while the read starts. Nothing that we lock has changed, so no check on those relations finds it.
- **Missing rows:** another transaction replaces a table that only a function reads. `EXPLAIN` does not lock that table, unless Postgres inlines the function.
- **Additional rows:** a partition or child that another session attaches during the command can become part of a source that is not split.

**Slower than necessary:**

- `pg_relation_size` does not count TOAST, where Postgres stores large values. A table with few pages and a lot of TOAST data is read with one connection.
- `pg_class.relhassubclass` can stay true after the last child was dropped. The table is then not split, although it could be.
- A row-level security policy can contain a sequential scan of another table. The table is then split, although Postgres uses an index for it.

**Not tested:**

- a managed cloud server with a certificate that the system trusts
- servers on Windows, and servers with a page size other than 8 kB
- a host name that resolves to several different servers, where a later connection can reach another one than the first, so that the import of the snapshot normally fails
