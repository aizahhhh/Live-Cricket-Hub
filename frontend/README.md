# Cricket Live Hub frontend

Plain HTML, CSS and JavaScript. No build step. Includes two tabs: **Live Scorecard** and **Pipeline & Workers** (KPI cards, worker replicas, `batches` log with Replay, DLQ poison trigger, and live Redis event feed).

## Run
    python -m http.server 5500
Open http://localhost:5500. With `wsUrl: "auto"` (the default in `config.js`), the page uses the backend if it answers (or the remote URL configured via `BACKEND_API_URL` / `config.js`) and falls back to a clearly labelled serverless polling mode or offline demo if unavailable. On non-local hosts, internal Grafana/Prometheus/RabbitMQ links and credentials are hidden automatically. Open WebSockets send a `"ping"` heartbeat every 25s.

## Connect to FastAPI
Set `wsUrl: "ws://localhost:8000/ws/scores"` in `config.js`.

On connect, send one snapshot:

    {"type":"snapshot",
     "matches":[ <match> ],
     "results":[{"date":"2026-10-20","team_a":"Pakistan","team_b":"England","venue":"Lahore","winner":"Pakistan"}]}

After each processed batch, the backend sends:

    {"type":"event","event":{...},"snapshot":{...}}

Static demo mode also supports:

    {"type":"match","match": <match>}

A `<match>`:

    {"match_id":"abc","name":"Pakistan v England, T20","team_a":"Pakistan","team_b":"England",
     "venue":"Lahore","status":"live","last_updated":"2026-12-24T07:20:00Z",
     "max_overs":20,
     "score_updates":[
       {"innings":1,"batting":"England","legal_balls":98,"runs":142,"wickets":4,
        "run_rate":8.69,"observed_at":"2026-12-24T07:20:00Z"}]}

- `status` is `"live"` while in play, otherwise the result text.
- `score_updates` may hold the full history or only new rows. Rows are merged on (innings, legal_balls).
- Send the history in the snapshot, or the chart starts from the moment the page opened.
- Timestamps need a timezone (`Z` or `+00:00`).

## Optional fields
- `batting`: who is batting (stored in `score_updates.batting`). Without it the page shows "Innings 1" or "Innings 2".
- `max_overs`: the over limit (derived from `match_format` on the server). Without it required run rate is hidden.

The target is taken as first-innings runs + 1. Send `target` on the match to override it
(for example a rain-revised DLS target).
