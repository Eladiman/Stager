"""Watchdog tests: when it sweeps. What a sweep does is tested with the repository."""
import asyncio

import pytest

from stager.pipeline import Watchdog


class FakeStore:
    """Records when each sweep happened; the first `failures` sweeps raise."""

    def __init__(self, failures: int = 0) -> None:
        self.sweeps: list[float] = []
        self._failures = failures
        self._enough = asyncio.Event()

    async def close_silent(self) -> tuple[str, ...]:
        self.sweeps.append(asyncio.get_running_loop().time())
        if len(self.sweeps) >= 3:
            self._enough.set()
        if len(self.sweeps) <= self._failures:
            raise ConnectionError("database is down")
        return ()

    async def three_sweeps(self) -> None:
        await asyncio.wait_for(self._enough.wait(), timeout=5)


async def run_until_three_sweeps(store: FakeStore, **times: float) -> None:
    task = asyncio.create_task(Watchdog(store, **times).run())
    try:
        await store.three_sweeps()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):  # stopping it is never swallowed as an error
            await task


async def test_first_sweep_waits_then_one_per_interval():
    store = FakeStore()
    started = asyncio.get_running_loop().time()

    await run_until_three_sweeps(store, first_after=0.3, interval=0.05)

    first, second, third = store.sweeps
    assert first - started >= 0.25          # a little slack for the clock's resolution
    assert second - first >= 0.03 and third - second >= 0.03


async def test_failed_sweep_is_logged_and_tried_again(caplog):
    store = FakeStore(failures=2)

    await run_until_three_sweeps(store, first_after=0, interval=0.01)

    assert len(store.sweeps) == 3
    assert caplog.text.count("could not check for silent habitats") == 2
