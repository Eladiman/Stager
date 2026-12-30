"""When a pod needs a restart (not alive) and when it cannot work right now (not ready).

Both answer with reasons; none means healthy. A database or Kafka outage never makes a pod "not
alive": a restart cannot fix it, and the stager already waits and retries.
"""
from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from typing import Protocol


class Reader(Protocol):
    """The Kafka reading loop; the TelemetryConsumer provides it."""

    @property
    def last_beat(self) -> float: ...  # time.monotonic() when the loop last moved

    @property
    def reading(self) -> bool: ...  # it completed at least one round

    @property
    def login_refused(self) -> bool: ...  # Kafka does not accept the username or password


class Workers(Protocol):
    """The habitats' writers; the Processor provides them."""

    @property
    def crashed(self) -> frozenset[str]: ...  # habitats whose worker stopped on a bug


class Health:
    def __init__(
        self, reader: Reader, workers: Workers, ping: Callable[[], Awaitable[None]], *, stuck_after: float
    ) -> None:
        self._reader = reader
        self._workers = workers
        self._ping = ping
        self._stuck_after = stuck_after

    def why_not_alive(self) -> list[str]:
        """Reasons to restart this pod."""
        reasons = [f"the worker of {habitat} crashed" for habitat in sorted(self._workers.crashed)]
        idle = time.monotonic() - self._reader.last_beat
        if idle > self._stuck_after:
            reasons.append(f"the reading loop has not moved for {idle:.0f} s")
        return reasons

    async def why_not_ready(self) -> list[str]:
        """Reasons this pod cannot work right now. Only an error's type is given: its text may hold
        connection details."""
        reasons = [] if self._reader.reading else ["not reading from Kafka yet"]
        if self._reader.login_refused:
            reasons.append("Kafka refuses the login")
        try:
            await self._ping()
        except Exception as error:
            reasons.append(f"the database does not answer ({type(error).__name__})")
        return reasons
