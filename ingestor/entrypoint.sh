#!/bin/sh
set -e

# Export container environment variables so cron jobs inherit DATABASE_URL, RABBITMQ_URL, etc.
printenv | sed 's/^\([^=]*\)=\(.*\)$/export \1="\2"/' > /etc/container_env.sh
chmod 600 /etc/container_env.sh

echo "[ingestor] Running initial ingest cycle on startup..."
python -m ingestor.run_once --mode all || echo "[ingestor] Initial ingest cycle failed"

echo "[ingestor] Starting cron daemon (every 5 minutes)..."
exec cron -f
