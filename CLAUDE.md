- this project is multey service project.
The perpose of the project is to have a 6 instances of json generator that send the messages via kafka to another component - named stager. 
the context of the stager is written here:
# The stager: data parsing and ingestion for the Habitat Network

The stager consumes 5-second telemetry snapshots from 6 seabed stations (`habitats`) out of Kafka and writes them
into a shared **PostgreSQL + TimescaleDB** database. This file says what the system must do and why. How the code is
organized, configured, migrated and tested: `stager/ARCHITECTURE.md`. Every setting: `stager/stager/config.py`.

---

## 1. Domain overview and scale

- **Topology:** 6 fixed ocean-floor stations (`habitat_01` through `habitat_06`); more may come.
- **Rate:** one message per habitat every **5 seconds** (~1.2 messages/sec in total).
- **What is kept over time:** only what was **active** (campaign, interest center, band in use, active landmarks), as
  periods; and telemetry, as time series. Of everything else, only the last message of each habitat is kept.
- **Deployment:** this repository is code and image only. It scales as pods on OpenShift, deployed by a separate Helm
  project; Docker Compose is for development.

---

## 2. Incoming message

Kafka topic `habitat.telemetry`; the message key is the habitat id and must equal `target_habitat`.

### Sample
```json
{
  "status": "success",
  "timestamp": "2026-11-19T13:13:29.103036+02:00",
  "counter": 5012,
  "data": {
    "active_band": 1,
    "available_bands": [
      { "id": 1, "name": "noam" },
      { "id": 2, "name": "elad" },
      { "id": 3, "name": "michel" }
    ],
    "sifters": { "TIDE": 0, "PLUME": 1 },
    "suite_path": "code\\seafloor_main",
    "suite_version": "12_12_0.txt",
    "campaigns": [
      { "id": 2214, "startEpoch": 1794818791950, "name": "mission_atlantic_sea" }
    ],
    "craft": [
      { "CraftClass": "NARWAL", "HullId": 279, "Tether": 102, "lat": 15.09, "long": -17.8, "Roll": 1.375, "ModuleId": 4 },
      { "CraftClass": "NARWAL", "HullId": 0, "Tether": "Stub", "lat": 0, "long": 0, "Roll": 0, "ModuleId": 0 }
    ],
    "habitat_up": 0,
    "tethers": [
      { "TetherRef": 102, "aux": 0, "TetherType": 1 },
      { "TetherRef": -1, "aux": 0, "TetherType": 0 }
    ],
    "interest_center": {
      "name": "Unknown (142.2009018,11.3493217)",
      "long": 142.2009018, "time": 1794819190378, "lat": 11.3493217, "alt": 0, "id": 1289783293
    },
    "filters": { "stuff_to_be_send": 0, "more_stuf_to_be_send": 1 },
    "landmarks": [
      { "id": 2072943744, "name": "orcas_to_be found", "engaged": 0 },
      { "id": 400460292, "name": "dolphins", "engaged": 1 }
    ]
  },
  "target_habitat": "habitat_05",
  "stale_flag": false,
  "captured_at": "2026-11-19T13:13:37:1337"
}
```

### Meaning of the fields
- **`timestamp`** is the authoritative event time and must carry its UTC offset (producers send Israel time). Every time
  in the database comes from it, never from the arrival time.
- **`captured_at`** is only informative. It may use a colon before the milliseconds, and never fails a message.
- **`counter`** is required: one more per message, per habitat. A reset (producer restart) is tolerated.
- **`campaigns`:** a campaign runs on exactly one habitat at a time and may be handed off to a neighbor. The highest `id`
  is the current one. Its name and `startEpoch` identify it across habitats.
- **`active_band`** is the id of the band in use; its name comes from `available_bands`.
- **`landmarks`:** `engaged` other than 0 means active.
- **`tethers[i]` and `craft[i]` are one slot.** `TetherRef = -1` means empty, and `craft.Tether` equals the slot's
  `TetherRef`. Empty tethers and placeholder crafts are not stored. Positions may move; the identity is `TetherRef`.
- **`habitat_up`** is the habitat's own report; **`stale_flag`** is the control surface's judgment. Both are stored as sent,
  and neither drives the silence logic.
- **Names:** `long` → `lon`, `target_habitat` → `habitat_id`; `more_stuf_to_be_send` keeps its spelling.
- **Invalid message** (bad JSON, missing required field, wrong key, duplicate ids, no offset): sent unchanged to
  `habitat.telemetry.dlq` with the reason in its headers. It never blocks a habitat.

---

## 3. Tables

All in a schema of their own (`stager`), because the database is shared with other teams. The migrations in
`stager/migrations/versions/` are the source of truth for types and indexes.

| Table | Columns |
|---|---|
| **The present**: one row per habitat, overwritten | |
| `latest_snapshots` | habitat_id, recorded_ts, counter, raw_payload, updated_at |
| **Periods**: a new row only on change, at most one open per key (`ended_ts IS NULL`) | |
| `campaign_events` | event_id, habitat_id, campaign_id, campaign_name, start_epoch, started_ts, ended_ts, is_stale, ingested_at |
| `interest_center_events` | event_id, habitat_id, interest_id, interest_name, lat, lon, alt, center_time, started_ts, ended_ts, is_stale, ingested_at |
| `active_band_events` | event_id, habitat_id, band_id, band_name, started_ts, ended_ts, is_stale, ingested_at |
| `landmark_events` | event_id, habitat_id, landmark_id, landmark_name, started_ts, ended_ts, is_stale, ingested_at |
| **Time series**: hypertables, rows for every message | |
| `habitat_telemetry` | recorded_ts, captured_at, habitat_id, status, active_band, habitat_up, stale_flag, sifter_tide, sifter_plume, stuff_to_be_send, more_stuf_to_be_send, suite_path, suite_version, ingested_at |
| `craft_telemetry` | recorded_ts, habitat_id, hull_id, module_id, craft_class, tether_label, lat, lon, roll, ingested_at |
| `tether_telemetry` | recorded_ts, habitat_id, tether_ref, slot_index, aux, tether_type, ingested_at |
| `root_snapshots` | recorded_ts, habitat_id, counter, raw_payload, archived_to_s3 (off by default: `enable_raw_snapshots`) |
| **Internal** | |
| `current_habitat_state` | habitat_id, last_counter, last_seen_ts, updated_at, state_version, is_stale |

Hypertables are compressed after 7 days. `retention_days` deletes old hypertable data and closed periods; production
keeps 1 year for now.

---

## 4. Processing rules

### A. Order
- Each habitat has a reorder buffer: a message waits only when an earlier one is missing, for at most 1.5 s.
- **Timestamp first, counter second.** Newer timestamp → in order. Same timestamp and counter → duplicate. Older, but the
  very next counter → the clock moved back, still in order. Any other older message → late.
- A late or duplicate message changes no period and no `latest_snapshots`; its time-series rows are still written
  (`ON CONFLICT DO NOTHING`).

### B. Periods
Compare the message with what is open. Unchanged → write nothing. New → open. Changed → close and open. Gone, or not
active any more → close only. Closing and opening both use the message's `timestamp`.

### C. One message, one transaction
- Lock the habitat's row in `current_habitat_state`, then write the parts: events, latest, habitat, crafts, tethers, raw.
  Each part has its own savepoint: bad data fails only that part.
- Any other database error rolls the whole message back, and it is retried.
- Open periods are cached per habitat, loaded when first needed. The cache is used only while its `state_version` matches
  the database, and changes only after the commit.
- Kafka offsets are committed only after the database commit. Reading a message twice changes nothing.

### D. Silence
- A gap of more than 30 s between two messages, or no message for 30 s (checked every 5 s by a watchdog): close the
  habitat's open periods at its last message, with `is_stale = TRUE`.
- If the next message shows the habitat was only delayed, the same rows are opened again.

---

## 5. Changing the design

- A schema change is a new Alembic migration; never edit one that was already applied. Normally only add things, because
  old pods keep running meanwhile.
- Replacing the procedure `prune_closed_intervals`: name every event table, and set its `search_path` again.
- **Planned, not built:** ranges for the active band, and a dynamic list of ints for active landmarks. Both change rarely →
  one JSONB column each, in `active_band_events` and `landmark_events`. Wait for a real JSON example.
- Update this file and `stager/ARCHITECTURE.md` together with the change.

i want you to install a git hub skill for best practices.
never commits with claude code watermark.
use small commits for best practice at develop.
use skiils for clean code writing.
you will work in python.
