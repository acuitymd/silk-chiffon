#!/usr/bin/env -S uv run --script
#
# /// script
# requires-python = ">=3.14"
# dependencies = ["pyarrow==26.0.1"]
# ///
"""Time how long silk-chiffon takes to read a Postgres table, against COPY in psql.

`load` creates the table `public.silk_chiffon_bench` and replaces one with that name. Its values are
hashes of the row number, so every server gets the same rows. A row has twelve columns of integers,
dates, decimals, floats, booleans, and text, two of them with nulls, and takes about 150 bytes.

`run` times these cases. It prints each time when it is measured, and at the end the median, fastest,
and slowest wall time of each case:

    psql           COPY of the whole table in the binary format, over one connection, to a file
    1, 2, 4, 8     silk-chiffon with that --postgres-max-connections, to an uncompressed Arrow file

Before the first case, it reads the table once with psql, so that the pages are in the server's cache if
they fit. The cases run in the opposite order in every second repeat, so that a machine that slows down
does not favor one of them. Every Arrow file has to contain as many rows as the table, with the same sums
of three columns, or the script fails.

A connection reads 1,000 pages at a time, which is 8 MB, so a table has to be much larger than that for
each connection that is compared. Both programs write to --work, which can be the slowest part. Use a
fast disk or a memory file system with room for one copy of the table.

It needs psql. Both programs read the password from PGPASSWORD or ~/.pgpass.

Usage:
    uv run scripts/bench_postgres.py load --url postgres://postgres@127.0.0.1/postgres --rows 50000000
    uv run scripts/bench_postgres.py run --url postgres://postgres@127.0.0.1/postgres \\
        --bin ./target/release/silk-chiffon --work /scratch
"""

import argparse
import statistics
import subprocess
import tempfile
import time
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc

TABLE = "silk_chiffon_bench"

LOAD = f"""
DROP TABLE IF EXISTS public.{TABLE};
CREATE TABLE public.{TABLE} AS
SELECT
    id,
    (hash & 1048575)::int AS customer_id,
    (hash & 63)::smallint AS region_id,
    date '2020-01-01' + (hash & 2047)::int AS ordered_on,
    timestamptz '2020-01-01 00:00+00' + (hash & 134217727) * interval '1 second' AS updated_at,
    ((hash & 16777215) / 100.0)::numeric(12, 2) AS price,
    (hash & 65535) / 7.0::float8 AS score,
    hash & 1 = 0 AS is_open,
    (ARRAY['new', 'paid', 'shipped', 'returned'])[(hash & 3)::int + 1] AS status,
    md5(hash::text) AS token,
    CASE WHEN hash & 7 <> 0 THEN 'note ' || (hash & 1048575) END AS note,
    CASE WHEN hash & 3 <> 0 THEN (hash >> 32)::int END AS parent_id
FROM (
    SELECT id, hashint8extended(id, 0) AS hash FROM generate_series(1, :rows::bigint) AS id
) AS hashes;
VACUUM (FREEZE, ANALYZE) public.{TABLE};
"""


def psql(url: str, sql: str, *arguments: str) -> str:
    """Run `sql` with psql and return what it prints."""
    command = ["psql", "--no-psqlrc", "--quiet", "--no-align", "--tuples-only"]
    return subprocess.run(
        [*command, "--set", "ON_ERROR_STOP=1", *arguments, url],
        input=sql,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    ).stdout.strip()


def describe(url: str) -> str:
    size = f"pg_size_pretty(pg_relation_size('public.{TABLE}'))"
    return psql(url, f"SELECT 'Postgres ' || current_setting('server_version') || ', ' || {size};")


def copy_with_psql(url: str, output: Path) -> None:
    psql(url, f"\\copy public.{TABLE} TO '{output}' (FORMAT binary)\n")


def copy_with_silk_chiffon(
    binary: Path, url: str, output: Path, connections: int, partitions: int
) -> None:
    parts = urlsplit(url)
    table = parts._replace(path=f"{parts.path}/public/{TABLE}").geturl()
    subprocess.run(
        [
            *(binary, "transform", "--from", table, "--to", output),
            *("--postgres-max-connections", str(connections)),
            # this limits the connections too, and its default is the number of CPUs
            *("--target-partitions", str(partitions)),
        ],
        check=True,
    )


def table_totals(url: str) -> tuple[int, int, int, Decimal]:
    sums = "count(*), sum(id), sum(parent_id), sum(price)"
    rows, ids, parents, price = psql(url, f"SELECT {sums} FROM public.{TABLE};").split("|")
    return int(rows), int(ids), int(parents), Decimal(price)


def file_totals(path: Path) -> tuple[int, int, int, Decimal]:
    with pa.memory_map(str(path)) as source:
        table = pa.ipc.open_file(source).read_all()
        sums = (pc.sum(table[column]).as_py() for column in ("id", "parent_id", "price"))
        return table.num_rows, *sums


def load(arguments: argparse.Namespace) -> None:
    psql(arguments.url, LOAD, "--set", f"rows={arguments.rows}")
    print(f"loaded {arguments.rows} rows into {TABLE}: {describe(arguments.url)}")


def run(arguments: argparse.Namespace) -> None:
    url, binary = arguments.url, arguments.bin.resolve()
    partitions = max(arguments.connections)
    expected = table_totals(url)
    print(f"{describe(url)}, {expected[0]} rows, {arguments.repeats} repeats", flush=True)

    cases = ["psql", *arguments.connections]
    seconds = {case: [] for case in cases}
    with tempfile.TemporaryDirectory(dir=arguments.work) as directory:
        output = Path(directory, "output")
        copy_with_psql(url, output)
        for repeat in range(arguments.repeats):
            for case in cases if repeat % 2 == 0 else reversed(cases):
                output.unlink()
                output = Path(directory, "output.copy" if case == "psql" else "output.arrow")
                start = time.perf_counter()
                if case == "psql":
                    copy_with_psql(url, output)
                else:
                    copy_with_silk_chiffon(binary, url, output, case, partitions)
                seconds[case].append(time.perf_counter() - start)
                print(f"{case}: {seconds[case][-1]:.2f} s", flush=True)
                if case != "psql" and (totals := file_totals(output)) != expected:
                    raise SystemExit(f"{case} connections: read {totals} instead of {expected}")

    print(f"{'case':>6} {'median s':>9} {'fastest':>9} {'slowest':>9} {'psql / case':>12}")
    baseline = statistics.median(seconds["psql"])
    for case, times in seconds.items():
        median = statistics.median(times)
        print(
            f"{case:>6} {median:>9.2f} {min(times):>9.2f} {max(times):>9.2f} {baseline / median:>12.2f}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(required=True)

    load_parser = commands.add_parser("load", help="create the table")
    load_parser.add_argument("--rows", type=int, default=50_000_000)
    load_parser.set_defaults(command=load)

    run_parser = commands.add_parser("run", help="time the cases")
    run_parser.add_argument("--bin", type=Path, required=True, help="a release build of silk-chiffon")
    run_parser.add_argument("--work", type=Path, required=True, help="a directory for the outputs")
    run_parser.add_argument("--repeats", type=int, default=5)
    run_parser.add_argument("--connections", type=int, nargs="+", default=[1, 2, 4, 8])
    run_parser.set_defaults(command=run)

    for command in (load_parser, run_parser):
        command.add_argument("--url", required=True, help="a URL that names only the database")

    arguments = parser.parse_args()
    arguments.command(arguments)


if __name__ == "__main__":
    main()
