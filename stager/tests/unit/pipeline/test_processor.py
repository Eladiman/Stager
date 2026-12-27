"""Processor tests that need no database: a worker that stops on a bug."""
import asyncio
import json

from stager.pipeline import Processor


class BrokenStore:
    """Breaks the contract: `ingest` returns None, so the worker fails outside its retry."""

    async def ingest(self, snapshot, cached):
        return None

    async def last_seen(self, habitat_id):
        return None


async def no_dead_letter(*_) -> None:
    raise AssertionError("the message is valid")


async def test_crashed_worker_is_reported_until_its_partition_is_released(habitat_message, caplog):
    processor = Processor(BrokenStore(), hold_seconds=0.01, max_in_flight=10, dead_letter=no_dead_letter)
    habitat = habitat_message["target_habitat"]
    assert processor.crashed == frozenset()

    await processor.submit(0, 0, habitat, json.dumps(habitat_message))
    async with asyncio.timeout(5):
        while not processor.crashed:
            await asyncio.sleep(0.01)

    assert processor.crashed == {habitat}
    assert f"worker writer {habitat} stopped" in caplog.text
    await processor.release([0], grace=1)
    assert processor.crashed == frozenset()  # its new owner starts a fresh worker
