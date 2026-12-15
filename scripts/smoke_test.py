"""Docker Compose smoke test: build, start the stack, and check messages flow end to end.

Used by CI on every pull request and by scripts/preview.ps1 locally.

    python scripts/smoke_test.py            # up --build, check, leave the stack running
    python scripts/smoke_test.py --down     # ... and tear it down afterwards (CI)

Passes when the database migrations have run, every generator has logged successful sends,
and the Kafka topic holds messages.
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

TOPIC = "habitat.telemetry"
GENERATORS = [f"generator-0{n}" for n in range(1, 7)]
CORE_SERVICES = ["kafka", "kafka-init", "timescaledb", "stager-migrate", *GENERATORS]
SENT_LINE = re.compile(r" sent counter=\d+ ")
MIN_SENDS_PER_GENERATOR = 2


def compose(*args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["docker", "compose", *args],
        capture_output=True,
        encoding="utf-8",  # docker output is UTF-8; Windows would decode it as cp1252
        errors="replace",
        check=False,
    )
    if check and result.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{result.stderr}")
    return result.stdout


def sends_per_generator(since: str) -> dict[str, int]:
    """Count sends logged since `since`, so leftovers from earlier runs don't count."""
    return {
        service: len(
            SENT_LINE.findall(
                compose("logs", "--no-color", "--since", since, service, check=False)
            )
        )
        for service in GENERATORS
    }


def messages_per_partition() -> dict[int, int]:
    output = compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "localhost:9092", "--topic", TOPIC,
        check=False,
    )
    counts: dict[int, int] = {}
    for line in output.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            counts[int(parts[1])] = int(parts[2])
    return counts


def applied_migrations() -> list[str]:
    """Migration files recorded by stager-migrate; empty until it has finished."""
    output = compose(
        "exec", "-T", "timescaledb", "psql", "-U", "stager", "-d", "habitat", "-tAc",
        "SELECT name FROM schema_migrations ORDER BY version",
        check=False,
    )
    return [line.strip() for line in output.splitlines() if line.strip().endswith(".sql")]


def wait_for_migrations(timeout_seconds: float) -> list[str]:
    deadline = time.monotonic() + timeout_seconds
    while not (migrations := applied_migrations()) and time.monotonic() < deadline:
        time.sleep(2)
    return migrations


def report_migrations(migrations: list[str]) -> None:
    print(f"Database migrations applied: {', '.join(migrations) or 'none'}")


def report(sends: dict[str, int], partitions: dict[int, int]) -> None:
    print("Sends logged per generator:")
    for service, count in sends.items():
        print(f"  {service:<14} {count}")
    used = {p: c for p, c in sorted(partitions.items()) if c}
    print(f"Messages per partition ({len(used)} of {len(partitions)} in use):")
    for partition, count in used.items():
        print(f"  partition {partition:<3} {count}")


def wait_for_flow(since: str, timeout_seconds: float) -> bool:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        sends = sends_per_generator(since)
        if all(count >= MIN_SENDS_PER_GENERATOR for count in sends.values()):
            partitions = messages_per_partition()
            if sum(partitions.values()) > 0:
                report(sends, partitions)
                return True
        time.sleep(3)
    report(sends_per_generator(since), messages_per_partition())
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=120, help="seconds to wait for messages")
    parser.add_argument("--down", action="store_true", help="tear the stack down afterwards")
    parser.add_argument(
        "--all-services", action="store_true", help="also start optional tools such as Kafka UI"
    )
    args = parser.parse_args()

    services = [] if args.all_services else CORE_SERVICES
    print("Building and starting:", ", ".join(services) or "all services")
    started_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    compose("up", "-d", "--build", *services)

    try:
        migrations = wait_for_migrations(args.timeout)
        report_migrations(migrations)
        if not migrations:
            print("SMOKE TEST FAILED: database migrations did not run. Recent logs:")
            print(compose("logs", "--no-color", "--tail", "40", "stager-migrate", check=False))
            return 1
        if wait_for_flow(started_at, args.timeout):
            print("SMOKE TEST PASSED")
            return 0
        print("SMOKE TEST FAILED: messages did not flow in time. Recent logs:")
        print(compose("logs", "--no-color", "--tail", "40", check=False))
        return 1
    finally:
        if args.down:
            compose("down", "-v", check=False)


if __name__ == "__main__":
    sys.exit(main())
