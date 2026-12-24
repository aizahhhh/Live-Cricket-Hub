# Cricket Live Hub — Live Match Centre & Data Pipeline

A distributed live cricket score pipeline and editorial match centre built for **AI-239 Programming for AI (UET Lahore)**.

## Architecture

```
APIs + CSV Inbox ──▶ Ingestor (cron, 5m) ──▶ Staging (raw files) ──▶ RabbitMQ (batches.raw + DLQ)
                                                                            │
                                                                    4x Workers (ack after DB write)
                                                                       │                    │
                                                             Supabase PostgreSQL      Redis Pub/Sub
                                                                       │                    │
                                                            Prometheus + Grafana     FastAPI WebSocket
                                                                                            │
                                                                                Match Centre Web App
```

### Core Components
- **Ingestor (`ingestor/run_once.py`)**: Scheduled every 5 minutes via `cron` (`*/5 * * * *`). Collects from **CricketData API** (enforcing the 100 hits/day cap via `api_budget`), **SportScore API** (public feed with attribution), and **`data/inbox/*.csv`** past match results. Saves raw payloads verbatim into `data/staging/`, records `batches`, publishes one message per batch to RabbitMQ `batches.raw`, and exits.
- **RabbitMQ + Dead-Letter Queue**: Durable `batches.raw` queue routed via `dlx.batches` to `batches.dlq` after 3 failed attempts.
- **4x Transformation Workers (`worker/main.py`)**: Python 3.11 consumers (`prefetch_count=1`) that validate (required fields, wickets `0..10`, balls `1..6` per over), normalize team names, convert overs (`16.2` → `98` legal balls), store timestamps in UTC, compute `run_rate`, `required_run_rate`, `match_status`, and `wicket_flag`, write idempotently (`INSERT ... ON CONFLICT (match_id, innings, legal_balls) DO NOTHING`), acknowledge only after DB commit, and publish events to Redis Pub/Sub.
- **FastAPI Server (`server/main.py`, `api/index.py`) & Build-Free Frontend (`frontend/`)**:
  - Plain HTML, CSS, and JavaScript stadium scoreboard (green, white, and yellow theme) with odometer-style flipping score digits, chase progress ring, interactive SVG run-progress chart, wicket/stalled alerts, searchable past results, animated 8-stage pipeline journey, and a **Pipeline & Workers** tab (KPI cards, worker replicas, `batches` log with Replay, DLQ poison trigger, and live Redis event feed).
  - **Docker / Local Mode**: Serves `frontend/` + persistent `/ws/scores` WebSocket per browser fed by Redis Pub/Sub (zero polling).
  - **Vercel Serverless Mode**: Routes `/api/*`, `/health`, and `/metrics` to `api/index.py`, serves `frontend/` statically from Vercel CDN, and runs pipeline batches against Supabase PostgreSQL (`DATABASE_URL`).
- **Observability (`prometheus/`, `grafana/`)**: Prometheus scrapes all 4 worker replicas (`worker:9101` via Docker Compose embedded DNS), `api:8000`, and `rabbitmq:15692` (with per-queue metrics enabled via `rabbitmq/rabbitmq.conf`) every 15s. Grafana 11.3 provisions the health dashboard and alerts (`WorkerDown`, `QueueBacklog`, `DeadLetterGrowing`).

---

## Supabase Setup (once)

The database is Supabase PostgreSQL. Every mode (Docker, local preview, Vercel) uses it as soon as `DATABASE_URL` is set. Without `DATABASE_URL`, the app uses a local SQLite file.

1. Create a project at https://supabase.com (free plan is enough).
2. Open **Project Settings → Database → Connection string** and copy the URI.
   - For Vercel or any serverless host, use the **Transaction pooler** URI (port `6543`).
   - For Docker Compose or `local_preview.py`, the **Session pooler** or direct URI (port `5432`) also works.
   - Make sure the URI ends with `?sslmode=require`.
3. Create your env file and paste the URI:
   ```bash
   cp .env.example .env
   ```
   Set `DATABASE_URL=<your Supabase URI>` in `.env`. Do not commit `.env`.
   - `SUPABASE_PUBLISHABLE_KEY` and `SUPABASE_SECRET_KEY` in `.env` are the Supabase API keys. They are optional and do **not** replace `DATABASE_URL`. The app connects to the database through `DATABASE_URL` only.
4. Create the tables and check the connection:
   ```bash
   python scripts/setup_supabase.py
   ```
   The app also creates missing tables on startup, so this step only confirms the link and shows row counts.

Expected tables: `batches`, `api_budget`, `matches`, `score_updates`.

### External API keys (proposal Section 3)

- **CricketData API (key required, 100 hits/day on the free plan):** sign up at https://cricketdata.org/signup.aspx, copy the API key from the member dashboard, and set in `.env`:
  ```bash
  CRICKETDATA_API_KEY=<your-cricketdata-key>
  ENABLE_LIVE_EXTERNAL_APIS=true
  ```
  The ingestor checks `api_budget` first and stops calling CricketData when the day reaches `CRICKETDATA_DAILY_LIMIT` (100).
- **SportScore API (no key):** default URL is `https://sportscore.com/api/widget/matches/?sport=cricket&limit=25`. Keep `ENABLE_LIVE_EXTERNAL_APIS=true` to fetch it live. The page shows the required "Powered by SportScore" link.
- With `ENABLE_LIVE_EXTERNAL_APIS=false` (default), the ingestor replays `data/inbox/recorded/` samples for the demo and spends no CricketData hits. Recorded replay is also used when a live call fails.
- On Vercel, add the same variables in **Project Settings → Environment Variables**.

---

## Option 1: Deploy to Vercel (Public Live Demo)

1. Push this repository to GitHub (or deploy directly via Vercel CLI `vercel --prod`).
2. Import the repository in **Vercel** (`vercel.json` is pre-configured to serve `frontend/` + Python `api/index.py`).
3. In **Vercel Project → Settings → Environment Variables**, add:
   - `DATABASE_URL` = your Supabase PostgreSQL **Transaction Pooler** URI (e.g., `postgresql://postgres.<ref>:<password>@aws-0-<region>.pooler.supabase.com:6543/postgres?sslmode=require`)
   - *(Optional)* `CRICKETDATA_API_KEY` and `ENABLE_LIVE_EXTERNAL_APIS=true` (if you want live external feeds instead of recorded replay).
4. Redeploy so the serverless function connects persistently to Supabase PostgreSQL.

*(Note: Vercel runs serverless HTTP functions, so RabbitMQ, Redis, 4-worker daemons, Prometheus, and Grafana require the Docker Compose stack below for the full multi-container viva demo.)*

---

## Option 2: Full Distributed Stack (Docker Compose + Supabase)

1. Complete the Supabase Setup above (`.env` with `DATABASE_URL`).
2. Start all containers (add `--build` only after editing code):
   ```powershell
   cd "D:\Live cricket Hub"
   docker compose up --build -d
   docker compose ps
   ```
3. Open dashboards (wait ~20–30s for `rabbitmq`, `redis`, and `api` to report `healthy`):
   - **Live Match Centre + Pipeline & Workers UI**: http://localhost:8000
   - **Grafana Health Dashboard & Alerts**: http://localhost:3000 (`admin` / `cricket-hub-admin`, under **Dashboards → Cricket Live Hub**)
   - **Prometheus Targets & Alerts**: http://localhost:9090/targets
   - **RabbitMQ Management UI**: http://localhost:15672 (`guest` / `guest`)
4. Stop cleanly when finished:
   ```powershell
   docker compose down
   ```

---

## Option 3: Local Preview Mode (Windows / Without Docker)

Double-click `start_local.bat` or run:
```powershell
cd "D:\Live cricket Hub"
python local_preview.py
```
Then open **http://127.0.0.1:8000**. Local preview uses Supabase PostgreSQL when `DATABASE_URL` is set in `.env`; without it, it uses `data/local_dev.db` (SQLite).

---

## Viva Demonstrations (Proposal Section 8)

Run CLI checks with `python scripts/viva_demo.py <action>` (`scaling`, `idempotency`, `decoupling`, `dlq`, or `all`) or use the **Pipeline & Workers** tab in the UI:

1. **Ingestor cron log (every 5 minutes)**:
   ```powershell
   docker logs --tail 20 cricket-ingestor
   ```
2. **Idempotency**: Click **Replay** twice on any completed batch row in **Pipeline & Workers**, or run:
   ```powershell
   python scripts/viva_demo.py idempotency
   ```
   `score_updates` row count stays unchanged (`UNIQUE (match_id, innings, legal_balls)` + `ON CONFLICT DO NOTHING`).
3. **Scaling**: Compare 8-batch burst throughput with 1 worker vs 4 workers:
   ```powershell
   docker compose up -d --scale worker=1
   python scripts/viva_demo.py scaling

   docker compose up -d --scale worker=4
   python scripts/viva_demo.py scaling
   ```
4. **Decoupling**: Stop workers, queue 4 batches, verify `queue_depth = 4` / `workers_up = 0`, then restart workers to drain to `0`:
   ```powershell
   docker compose stop worker
   Invoke-RestMethod -Method Post "http://localhost:8000/api/demo/burst?count=4" | Out-Null
   # inspect Pipeline & Workers tab or RabbitMQ :15672, then resume:
   docker compose start worker
   ```
5. **Fault Tolerance & Dead-Letter Queue**:
   - **DLQ (3 retries → `batches.dlq`)**: Click **Inject poison (3× → DLQ)** in the UI or run `python scripts/viva_demo.py dlq`.
   - **Worker crash recovery** (triggers Docker `restart: always` immediately):
     ```powershell
     docker exec livecrickethub-worker-4 kill 1
     docker compose ps worker
     ```
   - **Clear the synthetic poison batch after the demo** so alerts return to green:
     ```powershell
     docker exec cricket-rabbitmq rabbitmqctl purge_queue batches.dlq
     ```
6. **Observability**: Show all 6 targets `UP` in Prometheus (`:9090/targets`) and live metrics + alerts (`WorkerDown`, `QueueBacklog`, `DeadLetterGrowing`) in Grafana (`:3000`).

### Saving CricketData API Quota Before the Viva
To rehearse with **0 CricketData hits**, set `ENABLE_LIVE_EXTERNAL_APIS=false` in `.env` and run `docker compose up -d ingestor` so it replays `data/inbox/recorded/` samples. Switch it back to `true` when you want live API data.

### Running Tests
```powershell
python -m pytest -v
```
Tests are isolated from `.env` and verify overs conversion, team normalization, multi-team `"Inning 1"` parsing, comma-joined batting cleanup, invalid row rejection, API budget capping, live/stall timestamps, idempotency, WebSocket streaming, and serverless inline mode (`11 passed`).

### Group Work Division (Proposal Section 2)

| Member | Ownership | Viva Focus |
|---|---|---|
| **Aiza Kashif (`2025-AI-251`)** | `ingestor/`, `data/staging/`, `batches` log, RabbitMQ `batches.raw` + `batches.dlq` (`rabbitmq/`), `worker/main.py` | Scaling & Fault tolerance |
| **Umama Ume Amen (`2025-AI-264`)** | `db/schema.sql` & `shared/db.py`, Redis Pub/Sub, `server/main.py` WebSocket, `frontend/`, `prometheus/`, `grafana/` | Idempotency & Observability |
| **Both** | `docker-compose.yml`, `README.md`, `tests/test_pipeline.py`, `scripts/viva_demo.py` | Decoupling & Full demo |

### Quick Notes on Real API Behavior
- **CricketData API**: Real payloads label both teams' limited-overs entries `"Inning 1"` and sometimes comma-join the batting team (e.g., `"Uttarakhand,Baroda Inning 1"`). `shared/transformations.py` resolves sequential innings (`1`, `2`, ...) and extracts the unseen batting team so no innings is dropped and `required_run_rate` is computed accurately.
- **SportScore API**: The free public widget endpoint provides live match listings/statuses without ball-by-ball runs/overs; recorded replay (`data/inbox/recorded/sportscore_live_sample.json`) includes full scores for offline demos.
- **Prometheus & RabbitMQ**: `prometheus/prometheus.yml` scrapes all Compose replicas via Docker embedded DNS (`worker:9101`), and `rabbitmq/rabbitmq.conf` enables per-queue metrics (`prometheus.return_per_object_metrics = true`).
