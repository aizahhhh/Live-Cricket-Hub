"""Vercel Python Serverless Function entrypoint for Cricket Live Hub."""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

os.environ.setdefault("RUNTIME_MODE", "serverless")

from server.main import app  # noqa: E402, F401
