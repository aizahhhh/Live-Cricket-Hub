"""Local single-process preview runner when Docker Desktop / Supabase isn't configured yet.

Uses the exact same transformation engine, ingestor, FastAPI WebSocket gateway, and frontend,
backed by Supabase PostgreSQL when DATABASE_URL is set in .env (otherwise a local SQLite
file) and an in-process async 4-worker queue + pub/sub bus.
For full distributed Docker Compose + RabbitMQ + Redis + Prometheus + Grafana + Supabase:
    docker compose up --build
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import uvicorn

PROJECT_ROOT = Path(__file__).resolve().parent
os.chdir(PROJECT_ROOT)
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

os.environ.setdefault("RUNTIME_MODE", "local")
os.environ.setdefault("STALE_MATCH_SECONDS", "300")


def main() -> None:
    port = int(os.getenv("API_PORT", "8000"))
    print(f"Starting Cricket Live Hub at http://127.0.0.1:{port} (root: {PROJECT_ROOT})")
    uvicorn.run("server.main:app", host="127.0.0.1", port=port, reload=False)


if __name__ == "__main__":
    main()
