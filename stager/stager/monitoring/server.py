"""The pod's small web server: GET /healthz (alive?) and /readyz (ready?), 200 for yes and 503 for no;
/metrics, the pod's numbers in the Prometheus text format.

It runs on the pod's event loop on purpose: if the loop freezes, /healthz stops answering too.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiohttp import web
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest

from stager.monitoring.health import Health


def build_app(health: Health, registry: CollectorRegistry) -> web.Application:
    async def healthz(_: web.Request) -> web.Response:
        return _answer(health.why_not_alive())

    async def readyz(_: web.Request) -> web.Response:
        return _answer(await health.why_not_ready())

    async def metrics(_: web.Request) -> web.Response:
        return web.Response(body=generate_latest(registry), headers={"Content-Type": CONTENT_TYPE_LATEST})

    app = web.Application()
    app.add_routes([web.get("/healthz", healthz), web.get("/readyz", readyz), web.get("/metrics", metrics)])
    return app


@asynccontextmanager
async def serve(app: web.Application, port: int) -> AsyncIterator[int]:
    """Serve until the block ends; yields the port (useful when `port` is 0: any free one)."""
    runner = web.AppRunner(app, access_log=None)  # no log line per check
    await runner.setup()
    try:
        await web.TCPSite(runner, "0.0.0.0", port).start()
        yield runner.addresses[0][1]
    finally:
        await runner.cleanup()


def _answer(reasons: list[str]) -> web.Response:
    return web.Response(status=503, text="\n".join(reasons)) if reasons else web.Response(text="ok")
