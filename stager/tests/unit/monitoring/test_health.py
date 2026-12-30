"""Health tests: what /healthz and /readyz answer, through a real local web server."""
import time

import aiohttp
import pytest

from stager.monitoring import Health, Metrics, build_app, serve


class Pod:
    """The parts of a pod that the health checks ask, all healthy until a test changes one."""

    def __init__(self) -> None:
        self.last_beat = time.monotonic()
        self.reading = True
        self.login_refused = False
        self.crashed: frozenset[str] = frozenset()
        self.database_error: Exception | None = None

    async def ping(self) -> None:
        if self.database_error:
            raise self.database_error


@pytest.fixture
def pod() -> Pod:
    return Pod()


@pytest.fixture
async def get(pod):
    """GET a path from the pod's web server: (status, text)."""
    health = Health(pod, pod, pod.ping, stuck_after=120)
    async with serve(build_app(health, Metrics().registry), port=0) as port, aiohttp.ClientSession() as session:

        async def get(path: str) -> tuple[int, str]:
            async with session.get(f"http://127.0.0.1:{port}{path}") as response:
                return response.status, await response.text()

        yield get


async def test_healthy_pod(get):
    assert await get("/healthz") == (200, "ok")
    assert await get("/readyz") == (200, "ok")


async def test_stuck_reading_loop_is_not_alive(pod, get):
    pod.last_beat = time.monotonic() - 121

    assert await get("/healthz") == (503, "the reading loop has not moved for 121 s")


async def test_crashed_worker_is_not_alive(pod, get):
    pod.crashed = frozenset({"habitat_03"})

    assert await get("/healthz") == (503, "the worker of habitat_03 crashed")


async def test_database_outage_is_not_ready_but_alive(pod, get):
    pod.database_error = ConnectionError("postgresql://stager:secret@db is unreachable")

    assert await get("/readyz") == (503, "the database does not answer (ConnectionError)")  # no details leak
    assert await get("/healthz") == (200, "ok")  # a restart would not fix it


async def test_not_reading_yet_is_not_ready(pod, get):
    pod.reading = False

    assert await get("/readyz") == (503, "not reading from Kafka yet")


async def test_refused_kafka_login_is_not_ready_but_alive(pod, get):
    pod.login_refused = True

    assert await get("/readyz") == (503, "Kafka refuses the login")
    assert await get("/healthz") == (200, "ok")  # a restart does not fix a password
