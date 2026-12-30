# Habitat Network: stager

Six seabed stations (*habitats*) each send a JSON snapshot every 5 seconds through Kafka.
The **stager** reads the snapshots and stores them in PostgreSQL + TimescaleDB.

```mermaid
flowchart LR
    G["6 generators<br/>(simulated habitats)"] -->|habitat.telemetry| K[Kafka]
    K --> S["stager<br/>(1 or more pods)"]
    S --> D[(PostgreSQL + TimescaleDB)]
    S -->|invalid messages| Q[habitat.telemetry.dlq]
```

| Folder | What it is |
|---|---|
| `stager/` | The service. Its code structure, migrations and tests: [ARCHITECTURE.md](stager/ARCHITECTURE.md) |
| `generator/` | Simulates the habitats, for development |
| `scripts/` | Preview of a branch, smoke test, migration check |

Contents: [Main logic](#main-logic) · [Settings](#settings) · [Run it locally](#run-it-locally) ·
[Docker](#run-everything-in-docker) · [OpenShift](#deploy-to-openshift) · [Is it working?](#is-it-working) ·
[Common problems](#common-problems)

## Main logic

What happens to one message:

1. **Read.** The Kafka key is the habitat id, so all messages of a habitat reach the same pod.
2. **Check.** An invalid message (bad JSON, missing field, no UTC offset) goes unchanged to the dead-letter topic,
   with the reason in its headers. It never blocks the others.
3. **Put in order.** If an earlier message is missing, wait for it up to 1.5 seconds. A message that is still late
   is added to the time series only.
4. **Compare** with what is open now. No change: no new period is written.
5. **Write** everything in one database transaction. If one part has bad data, only that part is skipped.
6. **Commit to Kafka**, only after the database has saved it. Reading a message twice changes nothing.

### What is stored

| Kind | Tables | A row is written |
|---|---|---|
| The present | `latest_snapshots` | One per habitat: its last full JSON, overwritten |
| Periods, from `started_ts` to `ended_ts` | `campaign_events`, `interest_center_events`, `active_band_events`, `landmark_events` | Only when something changes, and only for what is **active** |
| Time series | `habitat_telemetry`, `craft_telemetry`, `tether_telemetry` | For every message |

Example: band 1 is in use, and at 10:05 the habitat switches to band 2.

| band_id | started_ts | ended_ts |
|---|---|---|
| 1 | 10:00 | 10:05 |
| 2 | 10:05 | *(empty: still active)* |

**A silent habitat:** after 30 seconds without a message, its open periods are closed at its last message and marked
`is_stale`. If it turns out that the messages were only delayed, the same rows are opened again.

**Several pods:** Kafka divides the habitats between them. If a pod stops, the others take over its habitats.

## Settings

| What | Where |
|---|---|
| Everything except secrets | A YAML file named by the variable `CONFIG_FILE`. Template: [config.yaml](stager/config/config.yaml) |
| Secrets: `DATABASE_URL`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Environment variables only |

An environment variable wins over the file, and the file wins over the default. Inside a section, join the names with
two underscores: `INPUT__KAFKA__GROUP_ID`. Every setting is explained in [config.py](stager/stager/config.py).

> [!WARNING]
> `migrate` applies `retention_days`, which **deletes** older data. The template says `1` (one day), for a developer's
> PC. Set your own value before the first `migrate`; for one year: `retention_days: 365` and `chunk_interval_hours: 168`.

The stager has two commands:

| Command | What it does |
|---|---|
| `python -m stager migrate` | Creates or updates the tables, then exits. Run it before each new version |
| `python -m stager run` | The service itself. Runs until it is stopped |

## Run it locally

The stager runs in Python on your PC, so you can debug it. It needs Python 3.12. The commands are for PowerShell.

```powershell
cd stager
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

### Option A: Kafka and the database in Docker

From the main folder, start everything except the stager:

```powershell
docker compose up -d --build kafka kafka-init kafka-ui timescaledb generator-01 generator-02 generator-03 generator-04 generator-05 generator-06
```

If the stager's container is running from before, stop it, or the two will share the messages:
`docker compose stop stager`. Then, in `stager/` with the virtual environment active:

```powershell
$env:DATABASE_URL = "postgresql://stager:stager@localhost:5432/habitat"
$env:RETENTION_DAYS = "1"          # keep one day, as in config.yaml
$env:CHUNK_INTERVAL_HOURS = "1"
python -m stager migrate
python -m stager run
```

Without `RETENTION_DAYS`, `migrate` switches the deletion of old data off.
Kafka needs no setting here: the default is `localhost:9094`. Stop the stager with Ctrl+C.

### Option B: without Docker

Use a Kafka and a TimescaleDB that your PC can reach, for example the dev servers.

1. Copy `stager/local.env.example` to `stager/local.env` and fill it in. Git ignores the copy.
   Use **your own** `DATABASE_SCHEMA` and `INPUT__KAFKA__GROUP_ID`, or you take messages away from the real pods.
2. Load it into the terminal, in `stager/`:

   ```powershell
   Get-Content local.env | Where-Object { $_ -match '^\w+=' } | ForEach-Object { $name, $value = $_ -split '=', 2; Set-Item "env:$name" $value }
   ```
3. `python -m stager migrate`, then `python -m stager run`.

**PyCharm:** module `stager`, parameters `run`, working directory `stager/`, and `local.env` as the environment file.

## Run everything in Docker

For development only. It needs Docker Desktop, and the ports 5432, 8080 and 9094 free.

```powershell
docker compose up -d --build
docker compose ps
```

This starts Kafka, creates the topics, starts the database, runs `migrate`, and starts the stager and 6 generators.

| What | Where |
|---|---|
| Kafka UI | http://localhost:8080 |
| Database | `localhost:5432`, database `habitat`, user and password `stager`, schema `stager` |
| Stager's logs | `docker compose logs -f stager` |

| To do this | Run |
|---|---|
| Run 3 stagers | `docker compose up -d --scale stager=3` |
| Apply a change in `stager/config/config.yaml` | `docker compose up -d --force-recreate stager-migrate stager` |
| Make habitat 3 go silent now and then | Put `HABITAT_03_MODE=stale` in a file `.env`, then `docker compose up -d` |
| Stop, and keep the data | `docker compose down` |
| Stop, and **delete** the data | `docker compose down -v` |

## Deploy to OpenShift

This repository holds the code and the image. The real deployment files belong to the separate Helm project; the YAML
here shows what they must contain. Replace every word in `<...>`.

### 1. What must exist first

- **Kafka 4.0 or newer**, because the stager uses its new consumer group protocol.
- **Both topics**, `habitat.telemetry` and `habitat.telemetry.dlq`. The stager does not create topics. Its user needs
  to read the first, write to the second, and use the consumer group.
- **A PostgreSQL database with TimescaleDB** installed in it, with its functions in the schema `public`.
- **A database user** that may create the schema `stager`, or that schema already created and owned by the user.

### 2. Build and push the image

```powershell
docker build -t <registry>/<project>/habitat-stager:<version> stager
docker push <registry>/<project>/habitat-stager:<version>
```

Use a new version each time, not `latest`, so that you can go back. The image holds no settings and no secrets, and
runs under any user id, as OpenShift requires.

### 3. Settings and secrets

Copy `stager/config/config.yaml`, and change at least the Kafka servers, the login, the topics and `retention_days`.
Put the secrets in a file outside the repository, one `NAME=value` per line, and delete it afterwards.

```powershell
oc create configmap stager-config --from-file=config.yaml=<your-config.yaml>
oc create secret generic stager-secrets --from-env-file=<your-secrets.env>
```

### 4. Create or update the tables

**With the GitLab pipeline (recommended).** [.gitlab-ci.yml](.gitlab-ci.yml) runs `migrate`: `develop` updates the dev
database, and `main` updates production after a person starts the job. The variables to set in GitLab are listed at the
top of that file. It does not build the image or deploy it.

**Without it,** run a Job once for each version:

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: stager-migrate-<version>
spec:
  backoffLimit: 1
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: migrate
          image: <registry>/<project>/habitat-stager:<version>
          command: ["python", "-m", "stager", "migrate"]
          env:
            - { name: CONFIG_FILE, value: /etc/stager/config.yaml }
          envFrom:
            - secretRef: { name: stager-secrets }
          volumeMounts:
            - { name: config, mountPath: /etc/stager, readOnly: true }
      volumes:
        - name: config
          configMap: { name: stager-config }
```

### 5. Run the stager

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: stager
spec:
  replicas: 2
  selector:
    matchLabels: { app: stager }
  template:
    metadata:
      labels: { app: stager }
    spec:
      terminationGracePeriodSeconds: 30     # longer than shutdown_grace_seconds (20)
      containers:
        - name: stager
          image: <registry>/<project>/habitat-stager:<version>
          command: ["python", "-m", "stager", "run"]     # the image's default command is migrate
          env:
            - { name: CONFIG_FILE, value: /etc/stager/config.yaml }
          envFrom:
            - secretRef: { name: stager-secrets }
          ports:
            - { name: health, containerPort: 8081 }
          readinessProbe:
            httpGet: { path: /readyz, port: health }
            periodSeconds: 10
            timeoutSeconds: 5
          livenessProbe:
            httpGet: { path: /healthz, port: health }
            initialDelaySeconds: 30
            periodSeconds: 10
            timeoutSeconds: 5
          volumeMounts:
            - { name: config, mountPath: /etc/stager, readOnly: true }
      volumes:
        - name: config
          configMap: { name: stager-config }
```

- **How many pods:** with 6 habitats, more than 6 pods do nothing. Each pod opens up to `database_pool_size` (10)
  database connections.
- **After changing the ConfigMap or the Secret:** `oc rollout restart deployment/stager`. They are read only at startup.
- **Logs** go to stdout. For a Fluent Bit sidecar, set `log_file` and share an `emptyDir` volume between both
  containers: see [Logs](stager/ARCHITECTURE.md#logs).

### 6. Update to a new version

1. Push the new image.
2. Run `migrate` with it. Normally the old pods keep working meanwhile.
3. Change the image in the Deployment.

> [!WARNING]
> **Migration 007 is an exception.** If the database is at version 006 or lower, stop the stager first
> (`oc scale deployment/stager --replicas=0`), then run `migrate`, then start the new version. Kafka keeps the messages
> meanwhile. 007 permanently deletes the old band table and the rows of inactive landmarks. With the pipeline,
> `migrate` on dev starts by itself after a merge, so stop the stager before merging.

**To go back,** deploy the previous image and do not run its `migrate`. This works only if the tables that the previous
version uses still exist, so not from 007 back to 006.

## Is it working?

The stager answers on port 8081:

| Address | Meaning |
|---|---|
| `/readyz` | `ok`, or the reason it cannot work now (database, Kafka, login) |
| `/healthz` | `ok`, or the reason the pod needs a restart |
| `/metrics` | Numbers for Prometheus |

In the database, each habitat should have a row that is only a few seconds old:

```sql
SELECT habitat_id, counter, now() - updated_at AS age FROM stager.latest_snapshots ORDER BY habitat_id;
```

Tests: `python -m pytest tests/unit` in `stager/`. With real servers: [Tests](stager/ARCHITECTURE.md#tests).

## Common problems

| What you see | Reason and solution |
|---|---|
| `/readyz` says `Kafka refuses the login` | Wrong username, password or `sasl_mechanism` |
| `/readyz` says `the database does not answer` | Check `DATABASE_URL` and the network. In the password, write `@` as `%40` and `/` as `%2F` |
| The stager stops at startup with a settings error | A wrong name or value in the config file; the message names it |
| Errors that a table or column does not exist | `migrate` did not run for this version |
| No rows, but messages in `habitat.telemetry.dlq` | The messages are invalid; the reason is in their headers |
| Old data disappears | `retention_days` is too low; change it and run `migrate` again |
| PowerShell refuses to run `Activate.ps1` | `Set-ExecutionPolicy -Scope Process RemoteSigned`, which counts for this terminal only |
| Only some habitats arrive locally | Another stager uses the same `group_id` and takes the rest |
