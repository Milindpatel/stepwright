import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

import pytest

from stepwright import Registry
from stepwright.store import Store
from stepwright.worker import Worker

TEST_DSN = os.getenv(
    "TEST_DATABASE_URL", "postgresql://stepwright:stepwright@localhost:5432/stepwright_test"
)


@pytest.fixture
async def store() -> AsyncIterator[Store]:
    """A real PostgreSQL database, emptied before each test."""
    store = await Store.connect(TEST_DSN, max_size=20)
    await store.migrate()
    await store.pool.execute("TRUNCATE runs CASCADE")
    yield store
    await store.close()


@pytest.fixture
def registry() -> Registry:
    return Registry()


@asynccontextmanager
async def running(store: Store, registry: Registry, count: int = 1, lease: float = 5.0):
    """Run `count` workers for the duration of the block, then drain them."""
    workers = [Worker(store, registry, lease=lease, poll_interval=0.05) for _ in range(count)]
    tasks = [asyncio.create_task(w.run()) for w in workers]
    try:
        yield workers
    finally:
        for worker in workers:
            worker.stop()
        await asyncio.wait_for(asyncio.gather(*tasks), 10)


async def until_closed(store: Store, run_id: UUID, seconds: float = 10) -> dict:
    async with asyncio.timeout(seconds):
        while (run := await store.get_run(run_id))["status"] == "running":
            await asyncio.sleep(0.02)
    return run


async def until_event(store: Store, run_id: UUID, type: str, seconds: float = 10) -> None:
    async with asyncio.timeout(seconds):
        while type not in [e.type for e in await store.history(run_id)]:
            await asyncio.sleep(0.02)
