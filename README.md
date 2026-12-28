# Cricket Live Hub

**Live cricket scores, automatic data cleaning, and a real-time health dashboard — built for AI-239 Programming for AI at UET Lahore.**

> **Vercel Frontend URL:** https://live-cricket-hub-five.vercel.app/ *(connects to the distributed Docker Compose backend via `BACKEND_API_URL`, or shows clearly labelled serverless fallback polling when unset)*  
> **Team:** Aiza Kashif (`2025-AI-251`) & Umama Ume Amen (`2025-AI-264`), Section A  
> **Submitted to:** Sir Shabban Satti, Department of Electrical Engineering, UET Lahore  
> **Proposal:** [Cricket_Live_Hub_Proposal.pdf](Cricket_Live_Hub_Proposal.pdf)

---

## Table of Contents

1. [What Is This Project?](#what-is-this-project)
2. [How It Looks — Project Screenshots](#how-it-looks--project-screenshots)
3. [How a Score Travels to Your Screen](#how-a-score-travels-to-your-screen)
4. [Where the Cricket Data Comes From](#where-the-cricket-data-comes-from)
5. [How the Data Is Cleaned Before You See It](#how-the-data-is-cleaned-before-you-see-it)
6. [The 4 Database Tables (Where Everything Is Saved)](#the-4-database-tables-where-everything-is-saved)
7. [The 5 Big Engineering Goals (Explained Simply)](#the-5-big-engineering-goals-explained-simply)
8. [How to Run the Project](#how-to-run-the-project)
9. [How to Present This Project to the Professor (Viva Guide)](#how-to-present-this-project-to-the-professor-viva-guide)
10. [Who Built What](#who-built-what)
11. [Folder Guide (What Each Folder Does)](#folder-guide-what-each-folder-does)
12. [Common Questions & Troubleshooting](#common-questions--troubleshooting)
13. [Simple Word Glossary](#simple-word-glossary)

---

## What Is This Project?

Imagine running a **live TV cricket commentary room**:

1. **Reporters** check match scores every 5 minutes from two online sports services and a folder of past match spreadsheets.
2. They retain the received payload for replay. If CricketData echoes the API credential in its response, the credential field is removed before the payload is staged.
3. They drop a small ticket for each update into a **waiting line** (a queue).
4. **Four helpers** (workers) pick up tickets from the line one by one. Each helper checks for mistakes, fixes messy team names, calculates useful numbers like run rate, and neatly files the result into a **cloud notebook** (our database).
5. If a helper accidentally steps out or crashes, **nothing is lost** — the ticket goes right back into the waiting line for another helper to finish. If a ticket is badly broken 3 times in a row, it gets moved to a special **"needs review" tray** (the dead-letter queue) instead of blocking everyone else.
6. The moment a helper saves a score, a **bell rings** (Redis) and the **live website** updates every open browser screen instantly — no need to refresh the page!
7. A **control room** (Prometheus & Grafana) watches the whole setup every 15 seconds and raises an alert if a worker goes missing, too many updates pile up, or broken updates land in the review tray.

**Every part runs in its own neat box (Docker container), and one single command starts the whole project.**

---

## How It Looks — Project Screenshots

### 1. Live Scorecard (Main Page)

The main screen opens straight onto a stadium-style scoreboard. You can scroll through matches along the top strip (active matches appear first), view the big flipping score digits, check overs, run rate, required run rate, and see how many runs are needed inside the yellow chase ring. Notice **`Connected · WS`** at the top right — that means the page stays connected for instant updates without refreshing.

![Cricket Live Hub Live Scorecard showing Pakistan vs England 179/5 chase ring and match selector strip](docs/screenshots/01-live-scorecard.png)

---

### 2. Run Progress Chart, Live Alerts & Searchable Past Results

Scroll down on the main page to see:
- **Run progress chart:** compares both teams' scores over time (white line for 1st innings, yellow line for 2nd innings, yellow dots where wickets fell). Hover over the chart to inspect any over.
- **Alerts panel:** automatically notifies you when a wicket falls or when a live match stops sending updates (stalled).
- **Past results table:** displays finished matches and past results from the CSV spreadsheet folder, with a live search box for any team or stadium.

![Run progress chart, wicket and stalled alerts, and searchable past results table](docs/screenshots/02-chart-alerts-results.png)

---

### 3. Pipeline & Workers Tab (Behind-the-Scenes Control Panel)

Click the **Pipeline & Workers** tab to watch the engine working live:
- **5 summary cards:** how many workers are online (`4/4`), updates waiting in line (`0`), broken updates in the review tray (`0`), total clean score rows saved, and today's free API usage meter (out of `100`).
- **Demo buttons:** trigger a fresh data fetch, send a burst of 8 updates at once, test the 3-retry error tray with a fake broken update, or pause/scale workers.
- **Worker Replicas:** shows each running worker container's live network address and green `up` status.
- **Quick Links:** one-click shortcuts to Grafana, Prometheus, RabbitMQ, and raw metrics.

![Pipeline and Workers tab with KPI cards, viva control buttons, 4 worker replicas, and dashboard links](docs/screenshots/03-pipeline-workers.png)

---

### 4. Batch Log (Automatic 5-Minute History)

Every raw file collected by the system is logged here with its exact arrival time, status, number of retries, rows inserted, and rejected rows. Look at the timestamps — **`17:05`, `17:10`, `17:15`, `17:20`, `17:25`, `17:30`, `17:35`** UTC — proving the automatic collector runs every 5 minutes like clockwork. Clicking **Replay** on any row re-sends that exact batch so you can prove duplicates are never added twice.

![Batch Log table showing automatic 5-minute cron runs and per-batch Replay buttons](docs/screenshots/04-batch-log-journey.png)

---

### 5. Grafana Health Dashboard (Control Room)

Grafana provisions a **15-panel** live health dashboard (`Cricket Live Hub — Pipeline & Worker Health`, refreshing every 10s):
- **Top KPI row:** **Workers Up** (`4`), **Queue Depth** (`batches.raw`), **Dead-Letter Queue** (`batches.dlq`), **Batches/min (5m avg)**, **Active WebSocket Clients**, and **CricketData API Budget** (`0–100` gauge).
- **Queue & worker status:** `batches.raw` ready, unacked (`rabbitmq_queue_messages_unacked`), `batches.dlq` depth, active consumers, and per-replica processed batch counts filtered to live worker instances.
- **Throughput, failures & latency:** completed/retrying/dead-lettered batches per min, rows inserted/deduplicated/rejected, plus worker batch processing latency (avg, cumulative avg, and p95).
- **API performance & broker activity:** FastAPI request rate (`2xx/3xx`, `4xx`, `5xx`), HTTP request latency (avg and p95), RabbitMQ received/acked/redelivered/DLQ-rejected rates, and total batches/matches by status.
- **Alerts panel:** live alert rules (**`DeadLetterGrowing`**, **`QueueBacklog`**, **`WorkerDown`**), all green (`Normal`) when the system is healthy.

![Grafana health dashboard showing workers up, queue depth, batches per minute, DLQ count, API budget gauge, charts, and alert statuses](docs/screenshots/05-grafana-dashboard.png)

---

### 6. Prometheus Monitoring (All 6 Health Checks `UP`)

Prometheus automatically checks in on the web server (`cricket-api:8000`), all 4 worker helpers (`cricket-workers:9101` via DNS service discovery), and the message queue (`rabbitmq:15692`) every 15 seconds. Every green **`UP`** badge confirms that component is alive and reporting metrics. FastAPI exposes HTTP request counters/histograms using bounded route templates (`/api/matches/{match_id}/history`) and refreshes DB/broker gauges in the background so `/metrics` never blocks scrapes.

![Prometheus targets page showing cricket-api, all 4 cricket-workers, and rabbitmq all UP](docs/screenshots/06-prometheus-targets.png)

---

### 7. RabbitMQ Queues (The Waiting Line & Error Tray)

RabbitMQ manages the waiting line for updates:
- **`batches.raw`:** the main waiting line holding new updates until a worker picks them up.
- **`batches.dlq`:** the dead-letter queue ("needs review" tray) where any update that fails **3 times** is safely parked.

Both queues show durable (`D`) and `running`, with `0` stuck messages when workers have caught up.

![RabbitMQ Management UI showing batches.raw and batches.dlq queues running cleanly](docs/screenshots/07-rabbitmq-queues.png)

---

## How a Score Travels to Your Screen

```mermaid
flowchart LR
    A["Cricket APIs +<br/>CSV Past Results"] --> B["Ingestor<br/>(Runs every 5 min)"]
    B --> C["Staging Folder<br/>(Raw payloads; echoed key removed)"]
    B --> D["RabbitMQ Queue<br/>(batches.raw)"]
    D --> E["4 Worker Helpers<br/>(Clean & verify)"]
    D -. "After 3 failures" .-> DLQ["Review Tray<br/>(batches.dlq)"]
    E --> F["Supabase Cloud DB<br/>(Safe, no duplicates)"]
    E --> G["Redis Bell<br/>(Pub/Sub alert)"]
    G --> H["FastAPI Server<br/>(Live WebSocket)"]
    H --> I["Your Browser<br/>(Instant scorecard)"]
    E --> J["Prometheus + Grafana<br/>(Health & alerts)"]
```

**Step by step in simple words:**
1. **Collect (`ingestor`):** Every 5 minutes, our automatic collector checks both cricket APIs and the `data/inbox/` folder for CSV files. It preserves provider match data and syncs `api_budget` with CricketData's reported `info.hitsToday`; an echoed `apikey` is removed before staging, and requests stop at the configured daily cap.
2. **Save a backup (`data/staging/`):** The provider payload is staged for replay and listed in `batches`. CricketData's echoed `apikey` field is removed before staging so credentials are not persisted with the match data.
3. **Stand in line (`rabbitmq`):** Exchange `cricket.events` (direct, durable) routes one persistent message per batch into `batches.raw` (`prefetch_count=1`).
4. **Clean & save (`worker × 4`):** Four identical workers pick tickets off the line, clean the data, reject bad numbers, batch-upsert clean rows into Supabase PostgreSQL (minimizing network round trips over a health-checked connection pool with TCP keepalives), and **only check off (*ack*) the ticket AFTER the database confirms it is saved**.
5. **Handle trouble (`batches.dlq`):** If a file is broken or unreadable, the worker republishes with `x-retry-count` up to **`MAX_BATCH_RETRIES=3`**, then calls `basic_nack(requeue=False)` so RabbitMQ routes it through `dlx.batches` into `batches.dlq` without blocking healthy matches.
6. **Ring the bell (`redis` → `api` → browser):** After saving, the worker publishes an event to Redis channel `cricket:score_updates`. FastAPI's non-blocking Redis listener forwards each event immediately over WebSocket (`/ws/scores`) while coalescing background snapshot refreshes across burst updates.
7. **Watch the health (`prometheus` + `grafana`):** Every 15 seconds, Prometheus gathers health stats from all 4 workers, the API, and RabbitMQ, and Grafana draws the 15-panel dashboard and checks 3 alert rules.

**Tech Stack:** Python 3.11 · FastAPI + WebSockets (`uvicorn`) · RabbitMQ 3.13 (AMQP + DLX/DLQ + Prometheus plugin) · Redis 7 (Pub/Sub) · Supabase PostgreSQL (`psycopg` 3) · Prometheus v2.55.1 · Grafana 11.3.1 · Docker Compose · Plain HTML/CSS/JS frontend · Optional Vercel serverless fallback gateway.

---

## Where the Cricket Data Comes From

| Source | What It Gives Us | Key / Limit |
|---|---|---|
| **CricketData API** | Live matches, runs, wickets, overs, venues, and results | API key required — the app enforces a configurable default of **100 calls per UTC day**; provider-plan limits may be lower |
| **SportScore API** | Extra live match listings and match status | No key needed — shows required *"Powered by SportScore"* link on the website |
| **CSV Inbox Folder** (`data/inbox/*.csv`) | Past match results (date, teams, venue, winner) | Local file — unchanged files are skipped automatically so they aren't processed twice |
| **Recorded Replay Files** (`data/inbox/recorded/`, `demo_sequence/`) | Saved sample matches labelled `*_recorded` / `*_demo` in `batches` and UI | Uses **0 API hits** when `ENABLE_LIVE_EXTERNAL_APIS=false` (also fallback if an API fails) |

> **Good to know about SportScore:** SportScore's free public widget endpoint provides match names, times, and status (like *live* or *upcoming*), but does **not** include ball-by-ball runs, wickets, or overs. So live scores come from CricketData API, live match listings/status come from SportScore, and our offline recorded sample includes full SportScore scores so both formats can be demonstrated anytime.

---

## How the Data Is Cleaned Before You See It

Raw internet data is messy — sometimes team names are abbreviated, timestamps use different time zones, or numbers make no sense. Our cleaning engine ([`shared/transformations.py`](shared/transformations.py)) automatically applies four rules:

1. **Reject impossible data:**
   - Required fields must exist.
   - Wickets must be between **0 and 10** (e.g., `11` wickets is rejected and logged).
   - Balls in an over must be **1 to 6** (e.g., `17.8` overs is rejected and logged).
2. **Tidy up & convert:**
   - Trims extra spaces and maps nicknames to full names (e.g., `"  pak  "` → **`Pakistan`**, `"ENG"` → **`England`**).
   - Converts cricket overs notation into total legal balls (e.g., **`16.2` overs → `98` balls**).
   - Stores every timestamp in one shared world time (**UTC**).
   - Automatically untangles real-world CricketData quirks where both teams are labeled `"Inning 1"` or joined with a comma (e.g., `"Uttarakhand,Baroda Inning 1"` → **`Uttarakhand`**, innings **`2`**) so no innings is ever dropped.
3. **Block duplicates:**
   - Every score row is uniquely identified by **(match, innings, ball count)**. If the same update arrives twice, it is ignored cleanly instead of duplicating rows.
4. **Calculate helpful cricket stats:**
   - **Run rate:** runs scored per over.
   - **Required run rate:** runs per over needed to win during a 2nd-innings chase (shows `0.00` once target is reached).
   - **Match status:** neatly grouped into `live` (including `"super over in progress"`), `stalled`, `innings_break`, `upcoming`, or `completed`.
   - **Format detection:** uses `matchType` / `match_format` with match-name fallback (e.g., `"2nd Test"` / `"Four-Day"` → `TEST`), and avoids auto-computing limited-overs `target_runs` for Test matches.
   - **Wicket flag:** marks the exact ball when a wicket falls so the alert feed and chart highlight it.

---

## The 4 Database Tables (Where Everything Is Saved)

All data lives in **Supabase PostgreSQL** (a free cloud database). The schema is in [`db/schema.sql`](db/schema.sql):

| Table Name | Simple Meaning | Key Rule |
|---|---|---|
| **`batches`** | Receipt book for every raw file received | Tracks source, file path, status (`staged` → `queued` → `processing` → `completed` or `dead_letter`), retries, and row counts |
| **`api_budget`** | Daily click counter for CricketData | Enforces the configured per-UTC-day application cap (default **100**) and syncs provider `hitsToday` |
| **`matches`** | One summary card per cricket match | Stores teams, stadium/venue, format (`T20`, `ODI`, `TEST`), target, winner, and last update time |
| **`score_updates`** | Timeline of every clean score update | Protected by **`UNIQUE (match_id, innings, legal_balls)`** — duplicates are blocked automatically using `INSERT ... ON CONFLICT DO NOTHING` |

---

## The 5 Big Engineering Goals (Explained Simply)

These are the 5 required qualities from Section 8 of our proposal and how anyone can see them working:

| Quality | Everyday Meaning | How We Built It |
|---|---|---|
| **1. Scaling** | More workers finish a rush of updates faster (like opening 4 checkout lanes instead of 1). | Docker Compose runs `worker × 4` sharing the `batches.raw` queue. You can switch between 1 and 4 workers in seconds. |
| **2. Fault Tolerance** | If one worker crashes mid-job, the update isn't lost — another worker finishes it. Bad data won't crash the whole system. | Workers only confirm (*ack*) a ticket after the DB save succeeds; crashed workers auto-restart (`restart: always`); broken batches retry 3 times then move to `batches.dlq`. |
| **3. Idempotency** | Sending the exact same score twice leaves only **one** copy — never double scores. | Unique database key `(match_id, innings, legal_balls)` with `ON CONFLICT DO NOTHING`. Replaying a batch keeps the exact same row count. |
| **4. Decoupling** | The collector and the workers work independently — if workers pause, incoming scores wait safely in line instead of disappearing. | Raw files stay in `data/staging/` and messages wait safely inside RabbitMQ until workers start again. |
| **5. Observability** | We don't have to guess if something is broken — live dials and alerts tell us right away. | Prometheus scrapes metrics every 15s and Grafana displays charts plus 3 alerts: **`WorkerDown`**, **`QueueBacklog`**, and **`DeadLetterGrowing`**. |

---

## How to Run the Project

### What You Need (Option A — Full System with Docker, Recommended)
- **Docker Desktop** installed and open (green/running)
- A **Supabase** free database URL in your `.env` file *(already set up on the main project PC — do **not** commit `.env` to GitHub!)*

### Start Everything in 2 Commands

Open PowerShell in the project folder and run:

```powershell
cd "<project-folder>"
docker compose up -d --build
```

All container ports bind to **`127.0.0.1`** by default so RabbitMQ, Redis, Prometheus, and Grafana are never exposed publicly on your local network.

To scale worker replicas for the parallelism demo:

```powershell
docker compose up -d --scale worker=1   # or worker=3 / worker=4
```

*(Wait about **20–30 seconds**; `prometheus` waits for `api` and `rabbitmq` healthchecks automatically.)*

Check status:

```powershell
docker compose ps
```

When `cricket-rabbitmq`, `cricket-redis`, `cricket-api`, `cricket-ingestor`, and `worker-1` through `worker-4` show `(healthy)` and `cricket-prometheus` / `cricket-grafana` show `Up`, open these 4 links in your browser:

| What It Opens | Link | Login |
|---|---|---|
| **Live Scorecard + Pipeline & Workers Tab** | http://localhost:8000 | None needed |
| **Grafana Health Dashboard & Alerts** | http://localhost:3000 *(Dashboards → Cricket Live Hub)* | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` (defaults: `admin` / `cricket-hub-admin`) |
| **Prometheus Health Targets & Alerts** | http://localhost:9090/targets | None needed |
| **RabbitMQ Queues (`batches.raw` & `batches.dlq`)** | http://localhost:15672 | `guest` / `guest` |

To **stop** everything cleanly when done (without deleting volumes or staged data):

```powershell
docker compose down
```

### Environment Variables (`.env.example`)

| Variable | Default / Required | Purpose |
|---|---|---|
| `DATABASE_URL` | **Required** for `distributed` | Supabase PostgreSQL URI (`?sslmode=require`; port `6543` for Vercel, `5432`/`6543` for Docker) |
| `CRICKETDATA_API_KEY` | Optional | Free key for CricketData.org live scores |
| `CRICKETDATA_DAILY_LIMIT` | `100` | Application-side daily cap in `api_budget` (synced with provider `info.hitsToday`); keep at or below your plan quota |
| `SPORTSCORE_API_URL` | Public widget URL | No-key SportScore live match listings feed |
| `ENABLE_LIVE_EXTERNAL_APIS` | `false` | Set `true` to poll real external APIs; `false` replays recorded inbox samples (`0` API hits) |
| `RABBITMQ_URL` | `amqp://guest:guest@rabbitmq:5672/%2F` | Internal Docker AMQP broker URI |
| `RABBITMQ_EXCHANGE` / `RABBITMQ_QUEUE` | `cricket.events` / `batches.raw` | Durable direct exchange and primary work queue |
| `RABBITMQ_DLX` / `RABBITMQ_DLQ` | `dlx.batches` / `batches.dlq` | Dead-letter exchange and queue |
| `MAX_BATCH_RETRIES` | `3` | Failed attempts before routing a batch to `batches.dlq` |
| `REDIS_URL` / `REDIS_CHANNEL` | `redis://redis:6379/0` / `cricket:score_updates` | Redis Pub/Sub connection and channel |
| `STAGING_DIR` / `INBOX_DIR` | `data/staging` / `data/inbox` | Raw staging and CSV/recorded inbox paths (Docker mounts `/data/...`) |
| `RUNTIME_MODE` | `distributed` | `distributed` (Docker), `local` (sandbox fallback), or `serverless` (Vercel) |
| `BACKEND_API_URL` | Empty | Set in Vercel's Production/Preview environments to the public HTTPS URL of the separately hosted distributed FastAPI backend |
| `CORS_ORIGINS` | `*` (when empty) | Set on the FastAPI host to the exact comma-separated Vercel site origins; empty is intended for local development |
| `PROMETHEUS_URL` | `http://prometheus:9090` | Internal Prometheus URL queried for live worker instance status |
| `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` | `admin` / `cricket-hub-admin` | Local Grafana login credentials (override in production) |
| `STALE_MATCH_SECONDS` | `300` | Threshold before a live match without new score rows is flagged stalled |
| `WORKER_METRICS_PORT` / `API_PORT` | `9101` / `8000` | Worker Prometheus port and FastAPI server port |

### API Endpoints

| Method & Path | Purpose |
|---|---|
| `GET /health` | Service health, `runtime_mode`, `database_backend`, active WebSocket count |
| `GET /api/config` | Runtime capabilities (`supports_websocket`, `uses_rabbitmq`, `uses_redis`, `backend_url`) |
| `GET /metrics` | Prometheus exposition (API HTTP metrics, gauges; background-refreshed in distributed mode) |
| `GET /api/snapshot` | Full state bundle: matches, results, latest 40 batches, API budget, stats, pipeline status |
| `GET /api/matches` | All matches enriched with latest score per innings and staleness flags |
| `GET /api/matches/{match_id}/history` | Ordered score history for one match |
| `GET /api/batches` | Latest 60 batch ingestion records |
| `GET /api/budget` | Daily CricketData hit count, limit, and remaining quota |
| `POST /api/demo/ingest` | Run one collect-stage-publish cycle |
| `POST /api/demo/next-ball` | Stage next recorded `demo_sequence` batch (0 external API hits) |
| `POST /api/demo/burst?count=8` | Queue `count` (1–16) recorded demo batches to test scaling |
| `POST /api/demo/replay/{batch_id}` | Requeue an existing staged batch to demonstrate idempotency |
| `POST /api/demo/poison` | Inject a failing batch that retries 3× and routes to `batches.dlq` |
| `POST /api/demo/workers/scale?count=4` | Scale simulated workers in `local` mode (or print Docker Compose scale command) |
| `WS /ws/scores` | Initial snapshot, live Redis-backed event broadcasts, and `ping`/`pong`/`refresh` messages |

---

### Option B — Local Preview Without Docker (Simulated Fallback)

Just double-click **`start_local.bat`** (or run `python local_preview.py`) and open **http://127.0.0.1:8000**.  
This is a **clearly labelled single-process fallback** (in-process simulated queue and 4 async tasks, not RabbitMQ or Redis). It uses PostgreSQL when `DATABASE_URL` is set in `.env`, or a local `data/local_dev.db` SQLite fallback otherwise.  
*(Official `RUNTIME_MODE=distributed` requires a PostgreSQL `DATABASE_URL` and refuses to fall back to SQLite.)*

---

### Option C — Fresh Setup on a New Computer (Setting Up `.env` Once)

1. Copy `.env.example` to `.env`:
   ```powershell
   Copy-Item .env.example .env
   ```
2. Fill in **`DATABASE_URL`** with your free Supabase PostgreSQL connection string (from Supabase → **Project Settings → Database → Connection string**, ending with `?sslmode=require`).
   - Use port **`6543`** (*Transaction pooler*) for Vercel/serverless, or **`5432`** / **`6543`** for Docker and local preview.
   - *(Note: `SUPABASE_PUBLISHABLE_KEY` and `SUPABASE_SECRET_KEY` are optional API keys — they do not replace `DATABASE_URL`.)*
3. *(Optional)* Add a free **`CRICKETDATA_API_KEY`** from https://cricketdata.org/signup.aspx and set `ENABLE_LIVE_EXTERNAL_APIS=true`. Leave `ENABLE_LIVE_EXTERNAL_APIS=false` to replay the built-in demo files with **0 API hits**.
4. Test the database connection and create the 4 tables:
   ```powershell
   python scripts/setup_supabase.py
   ```

---

### Option D — Vercel Frontend Hosting

**Live URL:** https://live-cricket-hub-five.vercel.app/

Vercel hosts the static frontend (`frontend/`) and a lightweight `/api/*` serverless gateway (`api/index.py`):
- **Connected to a distributed backend (when `BACKEND_API_URL` is set):** Set **`BACKEND_API_URL`** in Vercel's Production and Preview environment variables to the public HTTPS base URL of a separately hosted FastAPI API service. Set **`CORS_ORIGINS`** on that backend to the exact Vercel site origin(s), including any preview origin that should be allowed. The browser connects directly to the backend over REST and `wss://.../ws/scores`; a WebSocket disconnect switches the page to HTTP snapshot polling while reconnect attempts continue.
- **Current public deployment (`BACKEND_API_URL` is unset — standalone serverless fallback):** Runs clearly labelled HTTP polling (20s), inline execution (`serverless-inline (not RabbitMQ)`, `workers_up: 0`), and ephemeral `/tmp` staging backed by Supabase PostgreSQL (`DATABASE_URL` port `6543` Transaction pooler). It does **not** run scheduled cron ingestion, persistent raw staging, RabbitMQ workers, Redis Pub/Sub, WebSockets, Prometheus, or Grafana.

Vercel hosts the static frontend (`frontend/`) and optional lightweight `/api/*` serverless fallback gateway. It does **not** host RabbitMQ, Redis, the scheduled ingestor, the four workers, persistent staging, Prometheus, or Grafana. Run those services (and the FastAPI backend) on a separate Docker-capable host with persistent storage and a public HTTPS/WSS endpoint. Do not expose RabbitMQ, Redis, PostgreSQL, Prometheus, or Grafana publicly just to connect the frontend.

To enable genuine external ingestion on the distributed backend, configure **`ENABLE_LIVE_EXTERNAL_APIS=true`** and **`CRICKETDATA_API_KEY`** in the ingestor's environment, with **`CRICKETDATA_DAILY_LIMIT`** set at or below the provider's remaining quota. The app polls on the existing five-minute ingestor schedule. With the flag disabled, or when credentials, provider service, response, network, or quota fail, the ingestor uses the recorded files when available; the CricketData budget cap also falls back to the recorded sample without issuing another request. SportScore is a public listings feed; its current widget response provides match/status metadata, not numeric score updates. No live score is synthesized from that feed.

The Vercel serverless gateway is a clearly labelled fallback, not a substitute for the distributed pipeline. Its Supabase `DATABASE_URL` is needed only if the fallback gateway itself is enabled; setting `BACKEND_API_URL` makes the browser use the separately hosted backend.

| Feature | Local Docker Compose (Official) | Vercel Deployment (Current Fallback) |
|---|---|---|
| Frontend scorecard & Pipeline tab | Yes | Yes |
| Database | Supabase PostgreSQL (required; SQLite blocked) | Supabase PostgreSQL (`DATABASE_URL`) |
| Scheduled 5-min cron + persistent staging | Yes (`ingestor` + `./data/staging`) | No (ephemeral `/tmp`) |
| RabbitMQ (`batches.raw`, 3-retry, `batches.dlq`) | Yes (durable queues, manual ack) | No (inline Python execution) |
| Independent workers | Yes (`worker × 4`, scalable) | No (`workers_up: 0`) |
| Redis Pub/Sub + FastAPI WebSocket | Yes (`ws://localhost:8000/ws/scores`) | No (20s HTTP polling) |
| Prometheus + Grafana + alerts | Yes (`:9090`, `:3000`) | No (Docker only) |

---

## How to Present This Project to the Professor (Viva Guide)

You can run every demo from the **Pipeline & Workers** tab in the browser **or** using `scripts/viva_demo.py`:

| Demo | What to Do | What the Professor Will See |
|---|---|---|
| **Automatic 5-min Collector** | `docker logs --tail 20 cricket-ingestor` | Fresh batches staged every 5 minutes without cleaning |
| **Live WebSocket Update** | Click **Next ball** on http://localhost:8000 | Score digits roll instantly, zero page refresh, bottom pipeline strip lights up left → right |
| **1. Idempotency** | Click **Replay** twice on any batch in **Pipeline & Workers**, or run `python scripts/viva_demo.py idempotency` | `score_updates` row count stays **exactly the same** |
| **2. Scaling (1 vs 4 workers)** | Run `docker compose up -d --scale worker=1` then `python scripts/viva_demo.py scaling`, then repeat with `--scale worker=4` | Compare how much faster 4 workers clear an 8-batch burst |
| **3. Decoupling** | `docker compose stop worker`, then run `Invoke-RestMethod -Method Post "http://localhost:8000/api/demo/burst?count=4"`, then check the UI or RabbitMQ, then `docker compose start worker` | Queue depth jumps to `4` while workers are off (`0/4`), then drains to `0` once workers return |
| **4. Fault Tolerance (DLQ)** | Click **Inject poison (3× → DLQ)** in the UI, or run `python scripts/viva_demo.py dlq` | Batch retries 3 times, moves to `batches.dlq`, and `DeadLetterGrowing` alert fires in Grafana/Prometheus |
| **4b. Worker Crash Recovery** | `docker exec livecrickethub-worker-4 python -c "import os, signal; os.kill(1, signal.SIGTERM)"` then `docker compose ps worker` | Docker automatically restarts the crashed worker (`restart: always`) |
| **5. Observability** | Open Prometheus (`:9090/targets`) and Grafana (`:3000`) | All 6 targets `UP`, live throughput graphs, and alert rules changing state live |

**Clean up after the DLQ demo** so alerts return to green:

```powershell
docker exec cricket-rabbitmq rabbitmqctl purge_queue batches.dlq
```

**Pro tip before the viva:** If you want to practice without spending your daily 100 CricketData API calls, set `ENABLE_LIVE_EXTERNAL_APIS=false` in `.env` and run `docker compose up -d ingestor`. It replays the recorded sample files for free!

**Run the automated tests anytime:**

```powershell
python -m pytest -v
```

All **27 automated tests** pass (including mocked CricketData and SportScore requests, request parameters, echoed-key redaction, invalid credentials, rate limits, timeouts, malformed responses, quota fallback, and the existing pipeline, DLQ, WebSocket, and serverless cases). GitHub Actions CI (`.github/workflows/ci.yml`) runs Ruff lint, syntax checks, `pytest`, `node --check`, `docker compose config`, and Grafana JSON validation on every push and PR to `main`.

### Verified Live Results (Docker Compose + Supabase PostgreSQL)

These are live checks of the local Docker/Supabase environment, not claims that Vercel hosts or is connected to that infrastructure. Values such as queue depth and API budget change over time.

| Check | Verified Result |
|---|---|
| Automated tests (`python -m pytest -v`) | **27 passed**, 1 Starlette/AnyIO deprecation warning |
| Stack health (`docker compose ps`) | All **10** containers up (`api`, `ingestor`, `rabbitmq`, `redis`, `worker × 4` healthy; `prometheus`, `grafana` running; host ports bound to `127.0.0.1`) |
| Scheduled ingestion (`ingestor`) | The most recent live CricketData response was successful (`25` matches, provider-reported `hitsToday=100`); its batch completed in the worker pipeline. The application-side budget is now exhausted (`100/100`), so no further CricketData request is made today and the recorded fallback is used. |
| Worker DB write optimization | Batched multi-row upserts cut CricketData batch duration from **~24.5s** to **~3–5s** (`ConnectionPool` with `check_connection` + TCP keepalives prevents `SSL SYSCALL` EOF drops) |
| Live WebSocket + Redis Pub/Sub | Browser connected to `ws://localhost:8000/ws/scores`; a recorded test batch completed and its worker event appeared in the browser over the Redis-backed WebSocket. |
| Idempotency | The test batch completed with `0` newly inserted score rows, `2` duplicates, `0` rejected rows, and `0` retries. |
| Fault tolerance (DLQ + alert) | Poison batch retried **3×** → `batches.dlq` (`1` msg), DB `status=dead_letter, retries=3`, WS `batch_dead_letter` event received, Prometheus `DeadLetterGrowing` transitioned to `pending` (`1`), then purged cleanly |
| Observability (Prometheus & Grafana) | All **6/6** Prometheus targets `up`; Grafana `11.3.1` dashboard v2 (`15` panels, **35/35** PromQL queries returning live non-empty data); `cricket_hub_worker_up` no longer leaked on `api:8000/metrics` |
| Vercel deployment | `https://live-cricket-hub-five.vercel.app/` — verified HTTP `200` in standalone serverless fallback mode (`is_fallback: true`, `uses_rabbitmq: false`, `uses_redis: false`, `staging_persistent: false`, `supabase_postgres`) |

---

## Who Built What

As divided equally in Section 2 of the proposal:

| Member | What They Own | Viva Focus |
|---|---|---|
| **Aiza Kashif (`2025-AI-251`)** | Automatic collector (`ingestor/`), raw staging folder (`data/staging/`), `batches` log, RabbitMQ queue & dead-letter queue (`rabbitmq/`), and the 4 workers (`worker/main.py`) | **Scaling** & **Fault tolerance** |
| **Umama Ume Amen (`2025-AI-264`)** | Supabase database (`db/schema.sql`, `shared/db.py`), Redis Pub/Sub live notifications, FastAPI WebSocket (`server/main.py`), web dashboard (`frontend/`), Prometheus (`prometheus/`), and Grafana (`grafana/`) | **Idempotency** & **Observability** |
| **Both Together** | `docker-compose.yml`, `README.md`, `tests/test_pipeline.py`, `scripts/viva_demo.py`, and full-system testing | **Decoupling** & **Full end-to-end demo** |

---

## Folder Guide (What Each Folder Does)

| Folder / File | Plain-English Purpose |
|---|---|
| **`frontend/`** | The website you see (`index.html`, `styles.css`, `app.js`, plus offline `demo.js`). No build step needed. |
| **`ingestor/`** | The automatic 5-minute collector (`run_once.py`, `crontab`, `Dockerfile`, `entrypoint.sh`). |
| **`worker/`** | The transformation worker that cleans scores, saves to Supabase, and announces updates (`main.py`, `Dockerfile`). |
| **`server/`** | The FastAPI server that serves the website, handles API buttons, and runs the live WebSocket (`main.py`). |
| **`shared/`** | Reusable toolbox shared across services: settings (`config.py`), data cleaning (`transformations.py`), database (`db.py`), and RabbitMQ/Redis helpers (`messaging.py`). |
| **`db/`** | SQL blueprint for the 4 Supabase tables (`schema.sql`). |
| **`data/`** | Incoming CSV files & recorded samples (`data/inbox/`) and raw unmodified backups (`data/staging/`). |
| **`rabbitmq/`** | RabbitMQ plugin and per-queue metrics config (`enabled_plugins`, `rabbitmq.conf`). |
| **`prometheus/`** | Tells Prometheus which services to watch every 15s and defines alert rules (`prometheus.yml`, `alerts.yml`). |
| **`grafana/`** | Pre-built Grafana dashboard, data source link, and alert rules — loads automatically on startup. |
| **`scripts/`** | Handy helper scripts: `setup_supabase.py` (DB test) and `viva_demo.py` (runnable viva demos). |
| **`tests/`** | 19 automated tests checking that everything works correctly (`test_pipeline.py`). |
| **`api/` & `vercel.json`** | Entry point and routing for the Vercel frontend and serverless fallback gateway. |
| **`docs/screenshots/`** | Screenshots used in this README. |
| **`.github/workflows/ci.yml`** | GitHub Actions CI running Ruff lint, syntax checks, pytest, JS checks, and Compose/Grafana validation. |
| **`docker-compose.yml`** | Master recipe that starts all 10 containers together with one command. |
| **`start_local.bat` / `local_preview.py`** | One-click Windows backup mode if Docker isn't running. |
| **`.env.example`** | Safe template showing which settings go in your private `.env` file (no real passwords inside). |

---

## Common Questions & Troubleshooting

- **Why did older CricketData batches show `SSL SYSCALL error: EOF detected`?**  
  Supabase's pooler closes idle SSL sockets. We added `ConnectionPool.check_connection`, TCP keepalives, and batched multi-row upserts in `shared/db.py` (cutting batch write time from ~24.5s to ~3–5s) so connections are checked before use and never held open unnecessarily.
- **Why do some matches say "Stalled"?**  
  If a live match hasn't received a new score update for over 5 minutes (e.g., rain delay, floodlight check, or recorded demo matches whose timestamps are older), our app flags it as **Stalled** so viewers aren't misled by frozen scores.
- **Why does SportScore not show runs/overs for live matches?**  
  SportScore's free public widget only returns match listings and live status — not ball-by-ball runs or overs. CricketData provides the live scores, and `data/inbox/recorded/sportscore_live_sample.json` provides full scores for offline demos.
- **Why does `CricketData Budget` go up slowly?**  
  The automatic collector runs every 5 minutes when `ENABLE_LIVE_EXTERNAL_APIS=true`. Once it reaches **100/100** for the day, it **skips live CricketData API calls automatically** until midnight UTC (no further quota spent). Set `ENABLE_LIVE_EXTERNAL_APIS=false` to replay recorded samples with **0** API hits.
- **Grafana shows "No data" right after startup?**  
  Wait 15–30 seconds for Prometheus's first check-in, then click the refresh button at the top right of Grafana.
- **Can I commit `.env` to GitHub?**  
  **No!** `.env` holds private passwords/API keys and is blocked automatically by `.gitignore`. Only `.env.example` (with blanks) is stored on GitHub.

---

## Simple Word Glossary

| Word | Simple Explanation |
|---|---|
| **API** | A web link that lets our program ask another website (like CricketData) for the latest cricket scores. |
| **Batch** | One raw file saved from one check (for example, one CricketData response or one CSV spreadsheet). |
| **Cron Job** | An automatic alarm clock inside a computer that runs a task on a schedule — here, every 5 minutes. |
| **Queue (RabbitMQ)** | A digital waiting line so updates wait their turn safely instead of getting lost during a rush. |
| **Dead-Letter Queue (DLQ)** | A separate "needs review" tray where broken updates go after failing 3 tries, so they don't jam the main line. |
| **Worker** | A helper program that picks up updates from the queue, cleans them, and saves them to the database. We run 4 workers side by side. |
| **Idempotency** | A safety rule ensuring that processing the same update twice produces the **exact same result** — no duplicate rows! |
| **Decoupling** | Keeping the collector and workers separate with a waiting line between them, so one can pause without crashing the other. |
| **Supabase / PostgreSQL** | Our free cloud database where all matches, scores, batch logs, and API counts are stored safely. |
| **Redis (Pub/Sub)** | A super-fast bell system: workers announce "new score saved!", and Redis tells the web server immediately. |
| **WebSocket** | A permanent open phone line between the server and your browser so scores appear instantly with no page refresh. |
| **Docker / Compose** | A tool that packs each part of our project into its own tidy box (*container*) and starts all 10 boxes together with one command. |
| **Prometheus** | The health inspector that checks every container every 15 seconds and collects live numbers. |
| **Grafana** | The visual dashboard that turns Prometheus's numbers into easy-to-read dials, graphs, and warning lights. |
