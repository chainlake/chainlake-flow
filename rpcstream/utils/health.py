"""Tiny health HTTP server for realtime observability (Uptime Kuma target).

Exposes ``GET /healthz`` -> JSON with the ingestion watermark and recent lag.
Zero dependencies beyond aiohttp (already in the stack). Runs as a background
task alongside the ingestion engine; never blocks the pipeline.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any

# Watermark progress tracking for staleness detection.
# Updated on every /healthz request when the watermark has advanced.
_last_watermark: int | None = None
_last_advance_ts: float | None = None


async def _handler(request, engine, start_ts: float):
    # aiohttp request handler closed over engine
    global _last_watermark, _last_advance_ts
    now = time.time()
    wm = getattr(engine, "watermark_manager", None)
    cursor = getattr(wm, "cursor", None) if wm else None
    # _last_cursor_observation is updated by the engine on every cursor
    obs = {}
    try:
        # private but stable in this repo; fall back gracefully
        obs = dict(getattr(engine, "_last_cursor_observation", {}) or {})
    except Exception:
        obs = {}
    # progress tracking: watermark must advance periodically
    if _last_advance_ts is None:
        _last_advance_ts = now
    if cursor is not None:
        if _last_watermark is None or cursor != _last_watermark:
            # any change (including reorg rollback) counts as progress
            _last_watermark = cursor
            _last_advance_ts = now
    stale_sec = int(os.getenv("HEALTH_STALE_SEC", "300") or "300")
    stalled = False
    stalled_sec: int | None = None
    if _last_watermark is not None and _last_advance_ts is not None:
        stalled_sec = int(now - _last_advance_ts)
        if stalled_sec > stale_sec:
            stalled = True
    payload: dict[str, Any] = {
        "status": "stalled" if stalled else "ok",
        "uptime_sec": round(now - start_ts, 1),
        "watermark_cursor": cursor,
        "last_cursor": getattr(engine, "_last_cursor", None) if hasattr(engine, "_last_cursor") else None,
        "ingestion_lag_ms": obs.get("ingestion_lag_ms"),
        "chain_lag": obs.get("chain_lag"),
        "sink_inflight": getattr(engine, "sink_inflight_cursors", None) if hasattr(engine, "sink_inflight_cursors") else None,
        "stalled": stalled,
        "stalled_sec": stalled_sec,
        "stale_threshold_sec": stale_sec,
    }
    # strip Nones for cleaner output but keep watermark even if None
    body = json.dumps({k: v for k, v in payload.items() if v is not None or k == "watermark_cursor"}).encode()
    status = 503 if stalled else 200
    return request.app["__aiohttp_response"](body=body, content_type="application/json", status=status)


async def serve_health(engine, host: str = "0.0.0.0", port: int = 8080):
    try:
        from aiohttp import web
    except ImportError:
        return  # aiohttp not installed -> no health endpoint, pipeline still runs

    start_ts = time.time()
    app = web.Application()

    # small helper to avoid importing web.Response in the closure above
    async def _route(request):
        # late import to keep handler signature simple for tests
        from aiohttp.web import Response

        app["__aiohttp_response"] = Response
        return await _handler(request, engine, start_ts)

    app.router.add_get("/healthz", _route)
    app.router.add_get("/health", _route)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    # run forever until cancelled
    try:
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        await runner.cleanup()
        raise
