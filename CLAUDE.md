- this project is multey service project.
The perpose of the project is to have a 6 instances of json generator that send the messages via rabbit mq to another component - named stager. 
the context of the stager is written here:
# Task: Build the Python Data Parsing & Ingestion Component for the Habitat Network

You are implementing the Python ingestion and parsing service ("Data Processor") that consumes 5-second telemetry snapshots from 6 seabed stations (`habitats`) and writes them into a **PostgreSQL + TimescaleDB** database using a hybrid **Event-Driven + Time-Series** architecture.

---

## 1. Domain Overview & Scale

- **Topology:** 6 fixed ocean-floor stations (`habitat_01` through `habitat_06`).
- **Ingestion Rate:** Control surface polls each habitat every **5 seconds** (~1.2 messages/sec total across all 6 stations).
- **Core Architectural Goal:** Eliminate redundant storage and unnecessary DB writes by:
  1. Extracting **continuous states and entities** into **Event-Driven interval tables** (`started_ts`, `ended_ts`, `is_stale`), writing to PostgreSQL **only when state changes** relative to an in-memory state cache.
  2. Writing **periodic telemetry** into **TimescaleDB Hypertables** keyed by the message's original event `timestamp` (never DB insertion time `NOW()`).

---

## 2. Incoming JSON Payload Structure & Domain Rules

### Sample Payload (`final_sea.json`)
```json
{
  "status": "success",
  "timestamp": "2026-11-19T13:13:29.103036",
  "data": {
    "active_band": 1,
    "available_bands": [
      { "id": 1, "name": "noam" },
      { "id": 2, "name": "elad" },
      { "id": 3, "name": "michel" }
    ],
    "sifters": {
      "TIDE": 0,
      "PLUME": 1
    },
    "suite_path": "code\\seafloor_main",
    "suite_version": "12_12_0.txt",
    "campaigns": [
      {
        "id": 2214,
        "startEpoch": 1794818791950,
        "name": "mission_atlantic_sea"
      }
    ],
    "craft": [
      {
        "CraftClass": "NARWAL",
        "HullId": 0,
        "Tether": "Stub",
        "lat": 0,
        "long": 0,
        "Roll": 1.375098705291748,
        "ModuleId": 0
      }
    ],
    "habitat_up": 0,
    "tethers": [
      { "TetherRef": -1, "aux": 0, "TetherType": 0 },
      { "TetherRef": -1, "aux": 0, "TetherType": 0 },
      { "TetherRef": -1, "aux": 0, "TetherType": 0 }
    ],
    "interest_center": {
      "name": "Unknown (142.2009018,11.3493217)",
      "long": 142.2009018,
      "time": 1794819190378,
      "lat": 11.3493217,
      "alt": 0,
      "id": 1289783293
    },
    "filters": {
      "stuff_to_be_send": 0,
      "more_stuf_to_be_send": 1
    },
    "landmarks": [
      { "id": 2072943744, "name": "orcas_to_be found", "engaged": 0 },
      { "id": 400460292, "name": "dolphins", "engaged": 0 },
      { "id": 1925062150, "name": "sharks", "engaged": 0 }
    ]
  },
  "target_habitat": "habitat_05",
  "stale_flag": false,
  "captured_at": "2026-11-19T13:13:37:1337"
}
```

### Key Domain Semantics & Parsing Edge Cases
- **Timestamps:**
  - `timestamp` is the authoritative event timestamp (`recorded_ts` / `started_ts` / `ended_ts`).
  - `captured_at` may occasionally use a colon before milliseconds (`YYYY-MM-DDTHH:MM:SS:mmmm`)—parse it defensively (fallback/normalize if needed) without failing the whole message.
  - Sequence `counter` may arrive in the message wrapper/metadata (if absent, derive or handle monotonic ordering safely).
- **Campaigns (`data.campaigns`):**
  - A campaign runs on **exactly one habitat at a time** and can be handed off mid-campaign to a neighboring habitat without splitting.
  - `id` is a **per-habitat monotonic counter**; the **highest `id`** in `data.campaigns` is the campaign currently served by that habitat.
  - Store `campaign_name` and `start_epoch` alongside `campaign_id` so cross-habitat hand-offs can be correlated.
- **Health Signals (`habitat_up` vs. `stale_flag`):**
  - `habitat_up` (`0`/`1`): The habitat's own report of whether its seafloor suite is running.
  - `stale_flag` (`bool`): The control surface's judgment that the habitat stopped responding. Keep both distinct.
- **Field Name Mappings:**
  - JSON `long` $\rightarrow$ SQL `lon` (in `craft_telemetry` and `interest_center_events`).
  - JSON `target_habitat` $\rightarrow$ SQL `habitat_id`.
  - JSON `more_stuf_to_be_send` $\rightarrow$ SQL `more_stuf_to_be_send` (preserve exact column name).
  - `tethers` is a positional list of connection slots (`slot_index = 0, 1, 2...`), where `TetherRef = -1` means unassigned.

---

## 3. Target PostgreSQL / TimescaleDB Schema

```sql
-- ============================================================================
-- 1. EVENT-DRIVEN TABLES (Interval tracking: started_ts -> ended_ts)
-- ============================================================================

CREATE TABLE campaign_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    campaign_id     BIGINT NOT NULL,
    campaign_name   TEXT NOT NULL,
    start_epoch     BIGINT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_campaign_events_habitat_ts ON campaign_events (habitat_id, started_ts DESC, ended_ts);
CREATE INDEX idx_campaign_events_name_epoch ON campaign_events (campaign_name, start_epoch, started_ts);
CREATE INDEX idx_campaign_events_open ON campaign_events (habitat_id, campaign_id) WHERE ended_ts IS NULL;

CREATE TABLE interest_center_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    interest_id     BIGINT NOT NULL,
    interest_name   TEXT,
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    alt             DOUBLE PRECISION,
    center_time     BIGINT,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_interest_center_habitat_ts ON interest_center_events (habitat_id, started_ts DESC, ended_ts);
CREATE INDEX idx_interest_center_open ON interest_center_events (habitat_id, interest_id) WHERE ended_ts IS NULL;

CREATE TABLE available_band_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    band_id         INT NOT NULL,
    band_name       TEXT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_available_bands_habitat_ts ON available_band_events (habitat_id, band_id, started_ts DESC);
CREATE INDEX idx_available_bands_open ON available_band_events (habitat_id, band_id) WHERE ended_ts IS NULL;

CREATE TABLE landmark_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    landmark_id     BIGINT NOT NULL,
    landmark_name   TEXT NOT NULL,
    engaged         INT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_landmarks_habitat_ts ON landmark_events (habitat_id, landmark_id, started_ts DESC);
CREATE INDEX idx_landmarks_open ON landmark_events (habitat_id, landmark_id) WHERE ended_ts IS NULL;

CREATE TABLE tether_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    slot_index      INT NOT NULL,
    tether_ref      INT NOT NULL,
    aux             INT NOT NULL,
    tether_type     INT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_tethers_habitat_slot_ts ON tether_events (habitat_id, slot_index, started_ts DESC);
CREATE INDEX idx_tethers_open ON tether_events (habitat_id, slot_index) WHERE ended_ts IS NULL;

-- ============================================================================
-- 2. TIME-SERIES HYPERTABLES (TimescaleDB)
-- ============================================================================

CREATE TABLE craft_telemetry (
    recorded_ts     TIMESTAMPTZ NOT NULL,
    habitat_id      TEXT NOT NULL,
    hull_id         BIGINT NOT NULL,
    module_id       BIGINT NOT NULL,
    craft_class     TEXT NOT NULL,
    tether_label    TEXT,
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    roll            DOUBLE PRECISION,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (habitat_id, hull_id, module_id, recorded_ts)
);
SELECT create_hypertable('craft_telemetry', 'recorded_ts', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_craft_telemetry_hull_ts ON craft_telemetry (hull_id, recorded_ts DESC);
CREATE INDEX idx_craft_telemetry_habitat_ts ON craft_telemetry (habitat_id, recorded_ts DESC);

CREATE TABLE habitat_telemetry (
    recorded_ts          TIMESTAMPTZ NOT NULL,
    captured_at          TIMESTAMPTZ,
    habitat_id           TEXT NOT NULL,
    status               TEXT,
    active_band          INT,
    habitat_up           INT,
    stale_flag           BOOLEAN,
    sifter_tide          INT,
    sifter_plume         INT,
    stuff_to_be_send     INT,
    more_stuf_to_be_send INT,
    suite_path           TEXT,
    suite_version        TEXT,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (habitat_id, recorded_ts)
);
SELECT create_hypertable('habitat_telemetry', 'recorded_ts', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_habitat_telemetry_ts ON habitat_telemetry (recorded_ts DESC);

-- ============================================================================
-- 3. STATE COORDINATION & RAW SNAPSHOT BACKUP
-- ============================================================================

CREATE TABLE current_habitat_state (
    habitat_id      TEXT PRIMARY KEY,
    last_counter    BIGINT NOT NULL DEFAULT 0,
    last_seen_ts    TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE root_snapshots (
    recorded_ts     TIMESTAMPTZ NOT NULL,
    habitat_id      TEXT NOT NULL,
    counter         BIGINT NOT NULL,
    raw_payload     JSONB NOT NULL,
    archived_to_s3  BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (habitat_id, recorded_ts, counter)
);
SELECT create_hypertable('root_snapshots', 'recorded_ts', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
```

---

## 4. Processing Logic & Requirements for the Python Component

### A. Cold-Start Cache Hydration
On startup, before accepting messages:
1. Load `current_habitat_state` into memory (`last_counter`, `last_seen_ts` per `habitat_id`).
2. Query all currently open intervals (`WHERE ended_ts IS NULL`) from all 5 `*_events` tables (`campaign_events`, `interest_center_events`, `available_band_events`, `landmark_events`, `tether_events`) to populate the in-memory `HabitatStateCache`.

### B. Per-Habitat Reorder Buffer & Out-of-Order Protection
- Buffer incoming messages per `habitat_id` in RAM with a short hold window (`1.5–2.0 seconds`) sorted by `(counter, timestamp)` so slightly out-of-order packets are processed chronologically before mutating event intervals.
- Inside the DB transaction, lock the habitat's coordination row via `SELECT ... FROM current_habitat_state WHERE habitat_id = $1 FOR UPDATE`:
  - If an incoming message has `counter <= last_counter` (released late after hold timeout):
    - **Skip Event-Driven mutations** so open/closed intervals are never corrupted or overlapped.
    - **Allow Time-Series inserts** (`craft_telemetry`, `habitat_telemetry`, `root_snapshots`) using `ON CONFLICT DO NOTHING` since they are keyed by `recorded_ts`.

### C. Cache Validation & Event-Driven Diff Rules
For every valid in-order message at `msg_ts = payload.timestamp`, compare incoming normalized state against `HabitatStateCache[habitat_id]` (you may use `dictdiffer` or clean keyed-dict diffing):

1. **`campaign_events`** (active campaign = item with `max(id)` in `data.campaigns`):
   - **Unchanged** (`campaign_id`, `campaign_name`, `start_epoch` match open row): **No DB write**.
   - **Changed** (new `campaign_id` or hand-off): `UPDATE` open row `SET ended_ts = msg_ts`, then `INSERT` new row with `started_ts = msg_ts`.
2. **`interest_center_events`** (keyed by `habitat_id`; compare `interest_id`, `interest_name`, `lat`, `lon`, `alt`, `center_time`):
   - **Unchanged**: **No DB write**.
   - **Changed or missing**: Close existing open row (`ended_ts = msg_ts`) if any, and `INSERT` new row (`started_ts = msg_ts`).
3. **`available_band_events`** (multi-item set keyed by `band_id`; compare `band_name`):
   - **Unchanged `band_id`**: **No DB write**.
   - **Added `band_id`**: `INSERT` new open row (`started_ts = msg_ts`).
   - **Renamed `band_id`**: Close old row (`ended_ts = msg_ts`) + `INSERT` new row (`started_ts = msg_ts`).
   - **Removed `band_id`** (present in cache, absent from incoming list): `UPDATE` open row `SET ended_ts = msg_ts` (**do NOT insert a new row on removal**).
4. **`landmark_events`** (multi-item set keyed by `landmark_id`; compare `landmark_name`, `engaged`):
   - Same lifecycle as `available_band_events`: no-op if identical, close+reopen if `engaged` or `landmark_name` changes, insert if newly appeared, close only (`ended_ts = msg_ts`) if disappeared.
5. **`tether_events`** (positional list keyed by `slot_index` `0..N-1`; compare `tether_ref`, `aux`, `tether_type`):
   - Same lifecycle per `slot_index`: no-op if `(tether_ref, aux, tether_type)` unchanged, close+reopen on change, close only if slot count shrinks.

### D. Time-Series & Snapshot Writes (Every Valid Message)
- **`craft_telemetry`**: Batch-insert all items in `data.craft` with `recorded_ts = msg_ts` (`ON CONFLICT DO NOTHING`).
- **`habitat_telemetry`**: Insert 1 row per message with `recorded_ts = msg_ts` (`ON CONFLICT DO NOTHING`).
- **`root_snapshots`**: Configurable toggle (`ENABLE_RAW_SNAPSHOTS: bool = True`) to insert raw JSONB with `recorded_ts = msg_ts` (`ON CONFLICT DO NOTHING`).
- **`current_habitat_state`**: Upsert `last_counter` and `last_seen_ts = msg_ts`.
- Execute all Event-Driven updates/inserts + Time-Series inserts + `current_habitat_state` upsert inside **one atomic DB transaction per message**, and update `HabitatStateCache` in memory **only after the transaction commits**.

### E. 30-Second Stale Watchdog
- Run a periodic async background task (e.g., every `5s`) checking all habitats:
  - If `now_utc - last_seen_ts > 30s` (or if `stale_flag == True` indicates disconnect) and the habitat still has open intervals:
    - Atomically `UPDATE` all open rows (`WHERE habitat_id = $1 AND ended_ts IS NULL`) across all 5 `*_events` tables: set `ended_ts = last_seen_ts`, `is_stale = TRUE`.
    - Clear the habitat's open intervals from `HabitatStateCache` so when the station resumes sending pings, fresh intervals open cleanly from the new `timestamp`.

---

## 5. Expected Code Deliverables

Please design and write clean, production-grade Python 3.11+ code (using `asyncio`, `asyncpg` or `psycopg[binary,pool]`, and `pydantic` v2) organized into modular files:
1. `models.py` — Pydantic v2 models for parsing and normalizing incoming JSON (including flexible `captured_at` parsing and field mapping).
2. `cache.py` — In-memory `HabitatStateCache` + diff computation for all 5 event-driven entities.
3. `repository.py` — Atomic PostgreSQL/TimescaleDB transaction writer, cold-start cache loader, and bulk stale-interval closer.
4. `buffer.py` — Per-habitat async reorder buffer with configurable hold timeout (`1.5s`).
5. `watchdog.py` — Background 30-second inactivity watchdog.
6. `processor.py` & `test_processor.py` — Orchestrator tying buffer, cache, DB repository, and watchdog together, plus `pytest` unit/integration tests covering: unchanged ping suppression, attribute transitions, band/landmark removal, cross-habitat campaign hand-off, out-of-order arrival, and 30s stale timeout.

i want you to install a git hub skill for best practices.
never commits with claude code watermark.
use small commits for best practice at develop.
use skiils for clean code writing.
you will work in python.
