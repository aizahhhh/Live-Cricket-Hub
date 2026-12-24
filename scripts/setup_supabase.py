"""Create the Cricket Live Hub tables in Supabase PostgreSQL and check the connection.

Usage:
    1. Copy .env.example to .env and set DATABASE_URL to your Supabase connection URI.
    2. Run: python scripts/setup_supabase.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from dotenv import load_dotenv

load_dotenv(ROOT_DIR / ".env")

REQUIRED_TABLES = ("batches", "api_budget", "matches", "score_updates")


def main() -> int:
    url = os.getenv("DATABASE_URL", "").strip()
    if not url:
        print("DATABASE_URL is not set.")
        print("Copy .env.example to .env and paste your Supabase connection URI into DATABASE_URL.")
        return 1

    try:
        import psycopg
    except ImportError:
        print("psycopg is not installed. Run: pip install -r requirements.txt")
        return 1

    schema_sql = (ROOT_DIR / "db" / "schema.sql").read_text(encoding="utf-8")

    try:
        # prepare_threshold=None is required for Supabase's transaction pooler (port 6543).
        with psycopg.connect(url, prepare_threshold=None) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT version()")
                version = str(cur.fetchone()[0]).split(",")[0]
                cur.execute(schema_sql)
                cur.execute(
                    """
                    SELECT table_name FROM information_schema.tables
                    WHERE table_schema = 'public' AND table_name = ANY(%s)
                    """,
                    (list(REQUIRED_TABLES),),
                )
                present = {row[0] for row in cur.fetchall()}
            conn.commit()

            missing = [t for t in REQUIRED_TABLES if t not in present]
            if missing:
                print(f"Missing tables after setup: {', '.join(missing)}")
                return 1

            print(f"Connected to Supabase PostgreSQL: {version}")
            print("Tables ready: " + ", ".join(REQUIRED_TABLES))
            with conn.cursor() as cur:
                for table in REQUIRED_TABLES:
                    cur.execute(f"SELECT COUNT(*) FROM {table}")
                    print(f"  {table}: {cur.fetchone()[0]} rows")
    except Exception as exc:
        print(f"Could not set up Supabase: {exc}")
        print("Check that DATABASE_URL is the full connection URI and ends with ?sslmode=require.")
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
