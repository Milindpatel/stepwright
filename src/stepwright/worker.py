"""The worker: replays workflows, runs activities and fires timers.

Workers are stateless and interchangeable. Any of them can die at any instant;
leases expire and another one carries on from the recorded history.
"""

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import asyncpg

from .errors import NonRetryableError, WorkflowTaskError
from .registry import Registry
from .replay import replay
from .store import CHANNEL, Store
from .types import ActivityContext, ActivityTask, DecisionTask

log = logging.getLogger("stepwright.worker")
_DB_ERRORS = (asyncpg.PostgresError, asyncpg.InterfaceError, OSError)


class Worker:
    def __init__(
        self,
        store: Store,
        registry: Registry,
        *,
        concurrency: int = 10,
        lease: float = 15.0,
        poll_interval: float = 0.5,
    ) -> None:
        self.store = store
        self.registry = registry
        self.concurrency = concurrency
        self.lease = lease
        self.poll_interval = poll_interval
        self._stopping = asyncio.Event()
        self._wakeups: list[asyncio.Event] = []

    def stop(self) -> None:
        """Stop claiming work; run() returns once in-flight work has drained."""
        self._stopping.set()
        self._wake()

    async def run(self) -> None:
        workflows, activities = list(self.registry.workflows), list(self.registry.activities)
        async with asyncio.TaskGroup() as group:
            helpers = [group.create_task(self._listen()), group.create_task(self._housekeeping())]
            pumps = [
                asyncio.create_task(pump)
                for pump in (
                    self._pump(
                        lambda: self.store.claim_decision(workflows, self.lease), self._decide
                    ),
                    self._pump(
                        lambda: self.store.claim_activity(activities, self.lease), self._execute
                    ),
                )
            ]
            try:
                await asyncio.gather(*pumps)
            finally:
                for task in (*pumps, *helpers):
                    task.cancel()

    async def _pump[T](
        self, claim: Callable[[], Awaitable[T | None]], handle: Callable[[T], Awaitable[None]]
    ) -> None:
        """Claim tasks one at a time and handle up to `concurrency` of them at once."""
        slots = asyncio.Semaphore(self.concurrency)
        wakeup = asyncio.Event()
        self._wakeups.append(wakeup)

        async def run_one(task: T) -> None:
            try:
                await handle(task)
            except _DB_ERRORS:
                log.exception("database error; the lease will expire and the task be retried")
            finally:
                slots.release()

        async with asyncio.TaskGroup() as group:
            while not self._stopping.is_set():
                await slots.acquire()
                wakeup.clear()  # before claiming, so a notification in between is not lost
                try:
                    task = await claim()
                except _DB_ERRORS as exc:
                    log.warning("cannot claim work: %s", exc)
                    task = None
                if task is not None:
                    group.create_task(run_one(task))
                    continue
                slots.release()
                if not self._stopping.is_set():
                    await self._wait(wakeup)

    async def _decide(self, task: DecisionTask) -> None:
        try:
            decision = replay(self.registry.workflows[task.workflow], task.run_id, task.history)
        except WorkflowTaskError as exc:
            log.error("run %s is parked: %s", task.run_id, exc)
            await self.store.park_decision(task, f"{type(exc).__name__}: {exc}")
            return
        try:
            await self.store.commit_decision(task, decision)
        except (TypeError, ValueError, asyncpg.DataError) as exc:
            # For example an activity argument that is not JSON.
            await self.store.park_decision(task, f"cannot store decision: {exc}")

    async def _execute(self, task: ActivityTask) -> None:
        # User code and our own SQL are kept apart on purpose: both can raise OSError,
        # and only the user's counts as a failed attempt.
        ctx = ActivityContext(task.run_id, task.command_id, task.attempt)
        body = asyncio.ensure_future(self.registry.activities[task.name](ctx, **task.input))
        heartbeat = asyncio.create_task(self._heartbeat(task, body))
        result, error = None, None
        try:
            async with asyncio.timeout(task.options.timeout) as deadline:
                result = await body
        except asyncio.CancelledError:
            if not body.cancelled() or _being_cancelled():
                raise
            log.info("abandoned %s: lease lost or run closed", task.name)
            return
        except Exception as exc:
            error = exc
            if deadline.expired():
                error = TimeoutError(f"timed out after {task.options.timeout}s")
        finally:
            heartbeat.cancel()

        if error is None:
            try:
                await self.store.complete_activity(task, result)
                return
            except (TypeError, ValueError, asyncpg.DataError) as exc:
                error = NonRetryableError(f"result cannot be stored as JSON: {exc}")
        log.info("%s attempt %d failed: %s", task.name, task.attempt, error)
        message = f"{type(error).__name__}: {error}".replace("\x00", "")
        await self.store.fail_activity(task, message, not isinstance(error, NonRetryableError))

    async def _heartbeat(self, task: ActivityTask, body: "asyncio.Future[Any]") -> None:
        while True:
            await asyncio.sleep(self.lease / 3)
            with contextlib.suppress(*_DB_ERRORS):
                if not await self.store.heartbeat(task, self.lease):
                    body.cancel()
                    return

    async def _housekeeping(self) -> None:
        while True:
            try:
                await self.store.fire_timers()
                await self.store.fail_lost_activities()
            except _DB_ERRORS as exc:
                log.warning("housekeeping failed: %s", exc)
            await asyncio.sleep(self.poll_interval)

    async def _listen(self) -> None:
        """Turn NOTIFY into wakeups. If the connection drops, polling covers the gap."""
        while True:
            try:
                async with self.store.pool.acquire() as conn:
                    lost = asyncio.Event()
                    conn.add_termination_listener(lambda *_, lost=lost: lost.set())
                    await conn.add_listener(CHANNEL, self._wake)
                    try:
                        await lost.wait()
                    finally:
                        if not conn.is_closed():
                            await conn.remove_listener(CHANNEL, self._wake)
            except _DB_ERRORS as exc:
                log.warning("listener lost: %s", exc)
                await asyncio.sleep(self.poll_interval)

    def _wake(self, *_: object) -> None:
        for event in self._wakeups:
            event.set()

    async def _wait(self, wakeup: asyncio.Event) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(wakeup.wait(), self.poll_interval)


def _being_cancelled() -> bool:
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0
