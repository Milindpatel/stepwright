"""Measure throughput: python scripts/bench.py [runs]. Uses DATABASE_URL."""

import asyncio
import os
import sys
import time

from stepwright import Registry
from stepwright.cli import DEFAULT_DSN
from stepwright.store import Store
from stepwright.worker import Worker

registry = Registry()


@registry.activity
async def noop(ctx):
    return None


@registry.workflow
async def bench(ctx, _):
    for _ in range(3):
        await ctx.activity(noop)


async def main(count: int) -> None:
    store = await Store.connect(os.getenv("DATABASE_URL", DEFAULT_DSN), max_size=25)
    await store.migrate()
    ids = [(await store.start_run("bench", {}))[0]["id"] for _ in range(count)]
    worker = Worker(store, registry)
    started = time.perf_counter()
    task = asyncio.create_task(worker.run())
    open_runs = "SELECT count(*) FROM runs WHERE id = ANY($1) AND status = 'running'"
    while await store.pool.fetchval(open_runs, ids):
        await asyncio.sleep(0.05)
    elapsed = time.perf_counter() - started
    worker.stop()
    await task
    print(f"{count} runs x 3 activities in {elapsed:.1f}s: {count * 3 / elapsed:.0f} activities/s")
    await store.close()


asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 300))
