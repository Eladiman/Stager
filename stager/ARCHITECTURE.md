# Stager architecture

The stager reads habitat telemetry from Kafka and writes it to PostgreSQL + TimescaleDB:
event-driven interval tables only when something changes, time-series hypertables for every message.

## Layers

The package is organized by layer ("ports and adapters" / hexagonal). The domain is in the middle and knows
nothing about Kafka or the database; adapters sit at the edges; the pipeline wires them together.

```
stager/
├── __main__.py      the CLI: `python -m stager migrate | run`
├── app.py           composition root: builds the pool, repository, processor, watchdog, producers and consumer; runs the pod
├── config.py        settings: environment variables, then the CONFIG_FILE yaml, then defaults
├── domain/          the core: value objects and pure rules — no I/O
│   ├── snapshot.py      Snapshot, EventState, rows
│   ├── diff.py          open state vs new state → Close / Open changes
│   └── ordering.py      in order / late / duplicate / clock back, lost messages, silence
├── parsing/         anti-corruption layer: producer JSON in, domain out
│   ├── messages.py      wire-format Pydantic models (producer field names)
│   ├── timeparse.py     timestamp / captured_at rules
│   └── parser.py        parse_message → Snapshot, or InvalidMessage
├── persistence/     PostgreSQL / TimescaleDB adapter
│   ├── connection.py    the search path that lets SQL find our schema
│   ├── migrator.py      brings the schema up to date with Alembic
│   ├── storage.py       retention, compression, prune job
│   ├── entities.py      registry: interval entity → table, columns, open/close/load SQL
│   ├── timeseries.py    registry: time-series table → columns, insert SQL
│   └── repository.py    one message = one transaction, a savepoint per part; closes silent habitats
├── messaging/       Kafka adapter
│   ├── connection.py    the cluster's nodes and the login, shared by both clients
│   ├── consumer.py      KIP-848 group member: consume → processor, pause/resume, commit; rebalance
│   ├── dead_letter.py   invalid messages to the DLQ topic, unchanged, with the reason in headers
│   └── offsets.py       per partition: commit only up to the lowest unfinished message
├── monitoring/      what a pod tells the outside
│   ├── health.py        why the pod is not alive / not ready
│   ├── logs.py          text on stdout, JSON lines in a rotating file for a log collector
│   ├── metrics.py       the pod's numbers (Prometheus), three of them per habitat
│   └── server.py        the web server: /healthz, /readyz and /metrics
└── pipeline/        orchestration over time
    ├── cache.py         each habitat's open state, trusted only while its version matches the database
    ├── buffer.py        per habitat: a pull priority queue that waits only for gaps, up to the hold window
    ├── processor.py     submit → parse → buffer → one worker per habitat → repository → cache → offsets;
    │                    retries a failed write, says when to pause and resume a partition
    ├── metered.py       wraps the repository and the dead letters to count and time them
    └── watchdog.py      every few seconds: have the repository close habitats that went silent
```

## The dependency rule

Imports point inward only:

```
                pipeline ──► persistence, messaging, parsing
                   │
messaging ───┐     ▼
persistence ─┼──► domain ◄── parsing
             ┘
```

- `domain` imports nothing from other stager packages.
- `parsing`, `persistence` and `messaging` import `domain`, never each other or `pipeline`.
- `monitoring` imports no other stager package: the consumer and the processor satisfy its protocols.
- Only `pipeline`, `app.py` and `__main__.py` combine several layers (e.g. the cache records repository results).

So the business rules can be read and tested without a database or a broker, and an adapter can be replaced
without touching them.

## Conventions

| Topic | Convention |
|---|---|
| Module names | nouns, `snake_case` (`migrator.py`, `parser.py`); functions are verbs (`migrate`, `parse_message`) |
| Public API | each package's `__init__.py` exports its public names; other layers import from the package (`from stager.parsing import parse_message`) |
| Private names | a leading `_` (`_slots`) means "used only in this module" |
| Immutability | domain objects are frozen dataclasses with tuples and read-only mappings |
| Errors | each layer raises its own error type (`InvalidMessage`); other exceptions are bugs and must surface |
| Logging | `logger = logging.getLogger(__name__)` in every module; values worth searching for go in `extra`, e.g. `habitat_id` |
| Types | type hints on every function signature |

## Configuration

`config.py` lists every setting with its default. An environment variable wins over the YAML file named by
`CONFIG_FILE`, which wins over the default. `config/config.yaml` lists every
setting, with the values Docker Compose uses. It is not part of the image: each deployment (a separate Helm
project) mounts its own file. Only the secrets are set in the environment (a Secret): `DATABASE_URL`,
`KAFKA_USERNAME` and `KAFKA_PASSWORD`. A setting inside a section is `INPUT__KAFKA__GROUP_ID` there.

### Running it without Docker

It needs Python 3.12, and a Kafka and a TimescaleDB that the computer can reach. In this folder:

1. `py -3.12 -m venv .venv`, then `.venv\Scripts\python.exe -m pip install -r requirements-dev.txt`
2. Copy `local.env.example` to `local.env` and fill it in. Git ignores the copy.
3. PyCharm: module `stager`, parameters `run`, this folder as working directory, `local.env` as the
   environment file. In PowerShell, load the file into the terminal:

   ```powershell
   Get-Content local.env | Where-Object { $_ -match '^\w+=' } | ForEach-Object { $name, $value = $_ -split '=', 2; Set-Item "env:$name" $value }
   ```
4. `python -m stager migrate` once, then `python -m stager run`.

## What the event tables hold

One row is one period, from `started_ts` to `ended_ts` (NULL: still open), and only for what is **active**:
the current campaign and interest center, the band in use (`active_band_events`), and every landmark whose
`engaged` is not 0 (`landmark_events`). Bands and landmarks that are not active are not stored.

```sql
SELECT landmark_name FROM stager.landmark_events  -- active at 10:03
WHERE habitat_id = 'habitat_05' AND started_ts <= '2026-12-30 10:03+02'
  AND (ended_ts IS NULL OR ended_ts > '2026-12-30 10:03+02');
```

## The last message of each habitat

`latest_snapshots` has one row per habitat: its newest message, complete and as received, so also the bands and
landmarks that are not active. A late message never overwrites a newer one. The history of full messages,
`root_snapshots`, is off by default (`enable_raw_snapshots`).

## Database schema

All tables, Alembic's `alembic_version` included, live in the PostgreSQL schema `database_schema`, because the
database is shared with other teams. SQL names tables without the schema: every connection is opened with
`server_settings(schema)` (`persistence/connection.py`), which puts our schema first in the search path.
A procedure that TimescaleDB runs by itself has no such connection, so it needs its own search path (migration 006).
Whoever replaces that procedure must set it again.

`migrate` creates the schema when it is missing; otherwise the user needs no right to create schemas.
TimescaleDB must be installed in the database already, with its functions in `public`.
Your own queries: `stager.habitat_telemetry`, or `SET search_path TO stager, public` first.

## Logs

Readable text always goes to stdout. With `log_file` set, `run` also writes JSON lines there for a log collector:
in the cluster a Fluent Bit sidecar reads the file from a volume shared by the pod and sends the lines on. The
stager rotates the file (`log_file_max_mb` x `log_file_count` at most) and keeps no lines in memory. If the
collector falls behind by that much, the oldest lines are lost and the stager keeps working.

## Migrations

`migrations/versions/NNN_name.py` holds the schema changes: plain SQL, with an `upgrade` and a `downgrade`.
Alembic applies the missing ones in order and stores the last one in the table `alembic_version`. There are no
SQLAlchemy models, so it cannot write migrations by itself; SQLAlchemy and psycopg are used only here.

```powershell
python -m stager migrate                                  # what deployments run: upgrade + storage policies
python -m alembic revision --rev-id 009 -m "craft depth"  # from stager/: a new, empty migration
python -m alembic downgrade -1                            # undo the last one (it may delete data)
```

- Never edit a migration that has run anywhere but on your own machine; write a new one.
- Old pods keep running while a migration is applied: add first, remove in a later release.
- To go back in production, deploy the previous image **without** running `migrate`: that image does not know
  the newer version, and Alembic stops with an error.
- In SQL text, write a colon followed by a word as `\\:word`; otherwise it is read as a parameter (`::type` is fine).

## Tests

Tests mirror the source tree, and the folder decides the kind of test:

```
tests/
├── conftest.py          shared fixtures (the real Kafka message, one value per entity);
│                        marks tests/integration as `integration`
├── fixtures/            real messages captured from Kafka
├── unit/                fast, no I/O — run anywhere
│   ├── test_config.py
│   ├── domain/          test_diff.py, test_ordering.py
│   ├── messaging/       test_consumer.py, test_dead_letter.py, test_offsets.py
│   ├── monitoring/      test_health.py, test_metrics.py (through a real local web server), test_logs.py
│   ├── parsing/         test_parser.py, test_timeparse.py
│   ├── persistence/     test_migrator.py (migration files only), test_entities.py, test_timeseries.py
│   └── pipeline/        test_buffer.py, test_cache.py, test_metered.py, test_processor.py (a crashed worker), test_watchdog.py
└── integration/         a real TimescaleDB (STAGER_TEST_DATABASE_URL) and Kafka (STAGER_TEST_KAFKA_BOOTSTRAP);
                         skipped without them
    ├── conftest.py      one fresh database per test; a fresh Kafka topic per test; `produce`
    ├── kafka_helpers.py message bodies, committed offsets, `eventually`
    ├── test_app.py      the whole pod: run() until stopped
    ├── messaging/       test_consumer.py (real stager pods against real Kafka)
    ├── persistence/     test_migrator.py, test_storage.py, test_entities.py, test_repository.py
    └── pipeline/        test_processor.py
```

`tests/<kind>/<package>/test_<module>.py` tests `stager/<package>/<module>.py`.
No database mocks: integration tests use a real TimescaleDB.

```powershell
python -m pytest                      # unit tests; integration tests are skipped
$env:STAGER_TEST_DATABASE_URL = "postgresql://stager:stager@localhost:5432/postgres"
python -m pytest                      # everything
python -m pytest tests/unit           # only the fast ones
```
