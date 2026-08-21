#!/usr/bin/env python3
"""Hermes Local Router + Autonomous Audit Loop — single entrypoint."""
import uvicorn

from router import app  # noqa: F401

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
