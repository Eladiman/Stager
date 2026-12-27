"""Closes habitats that went silent, while they are silent.

`ingest` sees a silence only when the next message arrives. The watchdog covers the habitat that
sends nothing more: it calls `close_silent` every WATCHDOG_INTERVAL_SECONDS. Every pod runs one; the
store lets only one of them sweep at a time.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Protocol

logger = logging.getLogger(__name__)


class SilenceStore(Protocol):
    async def close_silent(self) -> tuple[str, ...]: ...


class Watchdog:
    def __init__(self, store: SilenceStore, *, first_after: float, interval: float) -> None:
        self._store = store
        self._first_after = first_after
        self._interval = interval

    async def run(self) -> None:
        """Sweep until cancelled. The first sweep waits, so messages that piled up while the pod was
        down are read before anyone is judged silent."""
        await asyncio.sleep(self._first_after)
        while True:
            try:
                await self._store.close_silent()
            except Exception:
                logger.exception("could not check for silent habitats, trying again in %.0f s", self._interval)
            await asyncio.sleep(self._interval)
