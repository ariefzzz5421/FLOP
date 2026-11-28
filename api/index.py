"""Vercel serverless entrypoint.

Vercel's Python runtime imports this module and serves the ASGI `app`
defined here. All traffic is rewritten to this function (see vercel.json).

Local runs don't use this file at all — they use `uvicorn app.main:app`.
"""

import os
import sys

# Make sure the repo root is importable so `app.main` resolves no matter
# what working directory the serverless runtime starts in.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import app  # noqa: E402,F401
