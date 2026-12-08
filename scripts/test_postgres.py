#!/usr/bin/env -S uv run --script
#
# /// script
# requires-python = ">=3.14"
# dependencies = ["trustme==1.2.1"]
# ///
"""Run the Postgres input tests that need a server.

For each version, this starts a `postgres` container with new TLS certificates, runs the ignored
tests of silk-chiffon-input-postgres and those in tests/postgres_transform.rs against it, and removes
the container. It needs Docker and cargo-nextest.

    just test-postgres                         Postgres 14 and 19
    just test-postgres --version 17            one version, or several if the flag is repeated
    just test-postgres --version 19 describe   only the tests with `describe` in their names

The tests find the server through two variables:

    SILK_CHIFFON_TEST_POSTGRES_PORT            its port on 127.0.0.1
    SILK_CHIFFON_TEST_POSTGRES_CERTIFICATES    a directory with the certificate of the authority that
                                               signed the server's certificate, ca.pem, and of one that
                                               did not, other-ca.pem

The server's certificate is valid for `localhost` and for no other name. The superuser is `postgres`,
and so is its password.
"""

import argparse
import os
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import trustme

REPOSITORY = Path(__file__).resolve().parent.parent
START_TIMEOUT_SECONDS = 60

# the server refuses a private key that another user owns, and `docker cp` makes root the owner
ENTRYPOINT = """
chown --recursive postgres /certificates
exec docker-entrypoint.sh postgres \
    -c ssl=on -c ssl_cert_file=/certificates/server.pem -c ssl_key_file=/certificates/server.key
"""


def docker(*arguments: str) -> str:
    return subprocess.run(
        ["docker", *arguments], check=True, stdout=subprocess.PIPE, text=True
    ).stdout.strip()


def write_certificates(server: Path, client: Path) -> None:
    authority = trustme.CA()
    authority.cert_pem.write_to_path(client / "ca.pem")
    trustme.CA().cert_pem.write_to_path(client / "other-ca.pem")

    certificate = authority.issue_cert("localhost")
    certificate.cert_chain_pems[0].write_to_path(server / "server.pem")
    certificate.private_key_pem.write_to_path(server / "server.key")
    (server / "server.key").chmod(0o600)


@contextmanager
def postgres(version: str, certificates: Path) -> Iterator[str]:
    """Start a server and yield its port on 127.0.0.1."""
    name = f"silk-chiffon-test-postgres-{version}-{os.getpid()}"
    try:
        docker(
            "create",
            *("--name", name),
            *("--publish", "127.0.0.1::5432"),
            *("--env", "POSTGRES_PASSWORD=postgres"),
            *("--entrypoint", "bash"),
            f"postgres:{version}",
            *("-c", ENTRYPOINT),
        )
        docker("cp", str(certificates), f"{name}:/certificates")
        docker("start", name)
        wait_until_ready(name)
        yield docker("port", name, "5432/tcp").rpartition(":")[2]
    finally:
        subprocess.run(
            ["docker", "rm", "--force", "--volumes", name], stdout=subprocess.DEVNULL
        )


def wait_until_ready(container: str) -> None:
    # the server that initializes the database listens only on a socket, so ask over TCP
    ready = ["docker", "exec", container, "pg_isready", "--quiet", "--host", "127.0.0.1"]
    deadline = time.monotonic() + START_TIMEOUT_SECONDS
    while subprocess.run(ready, stderr=subprocess.DEVNULL).returncode != 0:
        if time.monotonic() > deadline:
            subprocess.run(["docker", "logs", container])
            sys.exit(f"{container} did not start within {START_TIMEOUT_SECONDS} seconds")
        time.sleep(0.2)


def run_tests(version: str, filters: list[str]) -> bool:
    with tempfile.TemporaryDirectory() as directory:
        server, client = Path(directory, "server"), Path(directory, "client")
        server.mkdir()
        client.mkdir()
        write_certificates(server, client)
        with postgres(version, server) as port:
            print(f"Postgres {version} is on port {port}", flush=True)
            tests = subprocess.run(
                [
                    *("cargo", "nextest", "run", "--locked", "--no-fail-fast"),
                    *("--package", "silk-chiffon-input-postgres", "--lib"),
                    *("--package", "silk_chiffon", "--test", "postgres_transform"),
                    *("--run-ignored", "only"),
                    *filters,
                ],
                cwd=REPOSITORY,
                env={
                    **os.environ,
                    "SILK_CHIFFON_TEST_POSTGRES_PORT": port,
                    "SILK_CHIFFON_TEST_POSTGRES_CERTIFICATES": str(client),
                },
            )
            return tests.returncode == 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--version", action="append", help="a tag of the postgres image (default: 14 and 19)"
    )
    parser.add_argument("filters", nargs="*", help="run only tests with one of these in their names")
    arguments = parser.parse_args()

    # without a handler, SIGTERM would end the script before it removes the container
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))

    versions = arguments.version or ["14", "19"]
    failed = [version for version in versions if not run_tests(version, arguments.filters)]
    if failed:
        sys.exit(f"the tests failed on Postgres {', '.join(failed)}")


if __name__ == "__main__":
    main()
