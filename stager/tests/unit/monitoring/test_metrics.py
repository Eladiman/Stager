"""/metrics through a real local web server: the Prometheus text format, and values read on demand."""
import aiohttp

from stager.monitoring import Metrics, build_app, serve


async def scrape(metrics: Metrics) -> tuple[str, list[str]]:
    app = build_app(health=None, registry=metrics.registry)  # /metrics does not ask the health checks
    async with serve(app, port=0) as port, aiohttp.ClientSession() as session:
        async with session.get(f"http://127.0.0.1:{port}/metrics") as response:
            return response.headers["Content-Type"], (await response.text()).splitlines()


async def test_metrics_are_served_as_prometheus_text():
    metrics = Metrics()
    metrics.messages.labels("habitat_01", "late").inc(3)

    content_type, lines = await scrape(metrics)

    assert content_type.startswith("text/plain")
    assert 'stager_messages_total{habitat_id="habitat_01",result="late"} 3.0' in lines


async def test_watched_value_is_read_at_every_request():
    metrics = Metrics()
    waiting = [5]
    metrics.watch("stager_unfinished_messages", "Waiting", lambda: len(waiting))

    assert "stager_unfinished_messages 1.0" in (await scrape(metrics))[1]
    waiting.append(6)
    assert "stager_unfinished_messages 2.0" in (await scrape(metrics))[1]
