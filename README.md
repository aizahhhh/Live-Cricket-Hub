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
  - Plain HTML, CSS, and JavaScript stadium scoreboard (green, white, and yellow theme) with odometer-style flipping score digits, chase progress ring, interactive SVG run-progress chart, wicket/stalled alerts, searchable past results, and animated 8-stage pipeline journey.
  - **Docker / Local Mode**: Serves `frontend/` + persistent `/ws/scores` WebSocket per browser fed by Redis Pub/Sub (zero polling).
  - **Vercel Serverless Mode**: Routes `/api/*`, `/health`, and `/metrics` to `api/index.py`, serves `frontend/` statically from Vercel CDN, and runs pipeline batches against Supabase PostgreSQL (`DATABASE_URL`).
- **Observability (`prometheus/`, `grafana/`)**: Prometheus scrapes all 4 worker replicas (`tasks.worker:9101`), `api:8000`, and `rabbitmq:15692` every 15s. Grafana provisions the health dashboard and alerts (`WorkerDown`, `QueueBacklog`, `DeadLetterGrowing`).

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
2. Start all containers:
   ```bash
   docker compose up --build -d
   ```
3. Open dashboards:
   - **Live Match Centre UI**: http://localhost:8000
   - **Grafana Health Dashboard**: http://localhost:3000 (`admin` / `cricket-hub-admin`)
   - **Prometheus Targets & Alerts**: http://localhost:9090
   - **RabbitMQ Management UI**: http://localhost:15672 (`guest` / `guest`)

---

## Option 3: Local Preview Mode (Windows / Without Docker)

Double-click `start_local.bat` or run:
```powershell
cd path/to/"Live cricket Hub"
python local_preview.py
```
Then open **http://127.0.0.1:8000**. Local preview uses Supabase PostgreSQL when `DATABASE_URL` is set in `.env`; without it, it uses `data/local_dev.db` (SQLite).

---

## Viva Demonstrations (Proposal Section 8)

Run CLI checks with `python scripts/viva_demo.py <action>` (`scaling`, `idempotency`, `decoupling`, `dlq`, or `all`) or use the **Pipeline & Workers** tab in the UI:
1. **Scaling**: Compare 8-batch burst throughput with `--scale worker=1` vs `--scale worker=4`.
2. **Fault Tolerance**: `docker kill` a busy worker container (unacked batch returns to `batches.raw` and Docker restarts the container) or inject a poison batch (3 retries → `batches.dlq`).
3. **Idempotency**: Replay the same batch twice; `score_updates` row count does not change.
4. **Decoupling**: Stop workers while the ingestor runs; batches queue safely in RabbitMQ until workers resume.
5. **Observability**: Monitor `WorkerDown`, `QueueBacklog`, and `DeadLetterGrowing` live in Grafana & Prometheus.
