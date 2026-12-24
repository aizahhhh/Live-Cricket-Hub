#!/bin/sh
set -e

# Safely export container environment variables so cron jobs inherit DATABASE_URL, RABBITMQ_URL, etc.
python -c '
import os, shlex
with open("/etc/container_env.sh", "w", encoding="utf-8") as f:
    for k, v in sorted(os.environ.items()):
        if k and all(c.isalnum() or c == "_" for c in k):
            f.write(f"export {k}={shlex.quote(v)}\n")
'
chmod 600 /etc/container_env.sh

echo "[ingestor] Running initial ingest cycle on startup..."
python -m ingestor.run_once --mode all || echo "[ingestor] Initial ingest cycle failed"

echo "[ingestor] Starting cron daemon (every 5 minutes)..."
exec cron -f
