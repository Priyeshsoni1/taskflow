"""Vercel entrypoint: the FastAPI app as a Python serverless function.

Vercel has no long-lived processes, so workers, the scheduler and the reaper run
in bounded bursts through ``/internal/tick`` (Vercel Cron or an external cron),
and through the dashboard's "Run workers" button (``POST /v1/tick``).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from taskflow.api.app import create_app

app = create_app()
