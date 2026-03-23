# KYRO

`KYRO` is a lightweight Kafka consumer lag dashboard for operational visibility.

It is designed for near-real-time lag monitoring across multiple clusters with:

- FastAPI backend (async, memory-only runtime state)
- `aiokafka` lag collection
- Svelte SPA with animated lag cards and cluster switching
- Structured cluster onboarding for cloud Kafka auth (`SASL_SSL`, SCRAM, truststores)
- No database
- Optional append-only snapshot logging to `/data/lag-snapshots.log`

`NOTE : ENABLE DEMO STREAMS FROM APP SETTINGS TO SEE IT IN ACTIONS`

<img width="2940" height="1454" alt="image" src="https://github.com/user-attachments/assets/da0ae043-69ed-4219-9c61-b9dfb6c4fbb6" />

<img width="2940" height="1455" alt="image" src="https://github.com/user-attachments/assets/133aa206-49b0-4ee7-9bd0-90395e9d4f64" />


## Core behavior

- Multiple cluster configs persisted in local JSON (`clusters.json`)
- Active cluster switching from left sidebar
- Cluster form supports:
  - multiple bootstrap servers
  - `security_protocol`
  - `sasl_mechanism`
  - SASL username/password
  - truststore upload or manual path entry
  - optional advanced `aiokafka` JSON settings
- Manual refresh for immediate lag fetch
- Unified Auto Mode toggle:
  - ON: auto refresh every 30s + background sampling every 5m
  - OFF: no automatic polling/sampling
- Dashboard shows only lagging topics, with zero-lag grace for 2 refresh cycles
- Topic cards sorted by highest lag first
- Expandable partition details loaded on demand
- Demo stream controls are disabled by default and can be enabled from App Settings

## Stack

- Backend: Python, FastAPI, aiokafka
- Frontend: Svelte + Vite
- Runtime storage: in-memory only
- Optional debug log: JSONL snapshots at `/data/lag-snapshots.log`

## Local development

### 1) Backend

```bash
python3 -m pip install -r requirements.txt
uvicorn main:app --reload
```

Backend defaults to `http://127.0.0.1:8000`.

### 2) Frontend

```bash
cd frontend
npm install
npm run dev
```

Frontend runs on `http://127.0.0.1:5173` and proxies `/api` to the backend.

## API endpoints

- `GET /api/clusters` - list clusters + active cluster + auto mode
- `POST /api/clusters` - add a cluster config
- `POST /api/uploads/truststore` - upload a truststore file and receive its saved path
- `POST /api/clusters/switch` - switch active cluster
- `POST /api/clusters/demo` - add demo cluster (requires demo toggle enabled in UI)
- `GET /api/lag-snapshot?refresh=true|false` - fetch lag snapshot
- `POST /api/auto-mode` - toggle unified auto mode
- `GET /api/topics/{topic}/partitions` - fetch partition details for active cluster

## Config and persistence

- Cluster config file: `clusters.json` (auto-created)
- Snapshot debug file: `/data/lag-snapshots.log` (append-only JSON lines)
- Uploaded truststores directory: `/data/uploads` by default
- If `/data` is missing/unwritable, app still runs (snapshot writes are skipped)

## Cloud Kafka notes

- KYRO accepts PKCS12 truststores (`.pkcs12`, `.p12`, `.pfx`) and PEM-style CA bundles.
- Existing file paths such as `/etc/kafkaui/uploads/<truststore>.pkcs12-<timestamp>` are supported as long as the KYRO process can read that path.
- Java `JKS` truststores are not supported directly. Convert them to PKCS12 or PEM first.
- Advanced JSON accepts `aiokafka` kwargs. For convenience, common Kafka UI / Java keys are translated when possible:
  - `security.protocol`
  - `sasl.mechanism`
  - `sasl.jaas.config`
  - `ssl.truststore.location`
  - `ssl.truststore.password`

## Docker (single container)

The Docker image builds frontend assets and serves them from FastAPI.

```bash
docker build -t kyro .
docker run -p 8091:8091 -v ./data:/data kyro
```

App URL: `http://localhost:8091`

The container works even when `./data` is empty.
