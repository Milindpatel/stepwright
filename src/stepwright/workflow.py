"""The API that workflow code programs against.

Every operation takes effect when it is *called* and returns a future, so running
activities in parallel is just calling several before awaiting any of them.
"""

from collections import defaultdict, deque
from collections.abc import Generator
from datetime import datetime, timedelta
from random import Random
from typing import Any
from uuid import UUID, uuid5

from .errors import ActivityError, SignalTimeout, WorkflowCancelled
from .registry import ActivityFn
from .types import ActivityOptions, Command, RecordMarker, ScheduleActivity, StartTimer


class DurableFuture:
    """An awaitable resolved by a history event, never by the asyncio loop."""

    def __init__(self) -> None:
        self.done = False
        self._value: Any = None
        self._error: Exception | None = None

    def resolve(self, value: Any = None, error: Exception | None = None) -> None:
        if not self.done:
            self.done, self._value, self._error = True, value, error

    def __await__(self) -> Generator["DurableFuture", None, Any]:
        while not self.done:
            yield self
        if self._error is not None:
            raise self._error
        return self._value


class Context:
    def __init__(self, run_id: UUID, markers: set[str]) -> None:
        self.run_id = run_id
        self.random = Random(run_id.int)
        # State below is driven by the replay engine.
        self._now: datetime | None = None
        self._at_tail = False
        self._commands: list[Command] = []
        self._futures: dict[int, DurableFuture] = {}
        self._next_id = 0
        self._uuids = 0
        self._recorded_markers = markers
        self._patches: dict[str, bool] = {}
        self._inbox: defaultdict[str, deque[Any]] = defaultdict(deque)
        self._waiters: defaultdict[str, deque[DurableFuture]] = defaultdict(deque)

    def now(self) -> datetime:
        """Time of the event being processed: the same on every replay."""
        assert self._now is not None
        return self._now

    def uuid(self) -> UUID:
        self._uuids += 1
        return uuid5(self.run_id, str(self._uuids))

    def activity(
        self, fn: ActivityFn | str, *, options: ActivityOptions | None = None, **kwargs: Any
    ) -> DurableFuture:
        """Schedule an activity. It starts whether or not you await it right away."""
        name = fn if isinstance(fn, str) else fn.__name__
        command_id, future = self._allocate()
        self._commands.append(
            ScheduleActivity(command_id, name, kwargs, options or ActivityOptions())
        )
        return future

    def sleep(
        self, delay: timedelta | float, *, _into: DurableFuture | None = None
    ) -> DurableFuture:
        """A timer stored in the database. Sleeping for a month costs one row."""
        delta = delay if isinstance(delay, timedelta) else timedelta(seconds=delay)
        command_id, future = self._allocate(_into)
        self._commands.append(StartTimer(command_id, self.now() + delta))
        return future

    async def gather(self, *futures: DurableFuture) -> list[Any]:
        """Await all futures in order; raises the first error in argument order."""
        return [await future for future in futures]

    async def wait_signal(
        self,
        name: str,
        timeout: timedelta | float | None = None,  # noqa: ASYNC109 (durable, not asyncio)
    ) -> Any:
        """Return the next signal with this name, including ones that arrived early."""
        if self._inbox[name]:
            return self._inbox[name].popleft()
        waiter = DurableFuture()
        self._waiters[name].append(waiter)
        if timeout is not None:
            # Whichever event comes first in history, the signal or the timer, wins.
            self.sleep(timeout, _into=_Expiry(waiter, SignalTimeout(f"no {name!r} signal in time")))
        try:
            return await waiter
        finally:
            waiter.done = True  # if cancelled, an abandoned waiter must not swallow signals

    def patched(self, patch_id: str) -> bool:
        """Guard a code change so that runs already past this point keep the old path.

        True for runs reaching this line live (a marker is then recorded), False when
        replaying history that has no such marker.
        """
        if patch_id not in self._patches:
            if patch_id in self._recorded_markers:
                self._patches[patch_id] = True
            else:
                self._patches[patch_id] = self._at_tail
                if self._at_tail:
                    self._commands.append(RecordMarker(patch_id))
        return self._patches[patch_id]

    def _allocate(self, future: DurableFuture | None = None) -> tuple[int, DurableFuture]:
        self._next_id += 1
        future = future or DurableFuture()
        self._futures[self._next_id] = future
        return self._next_id, future

    def _deliver_signal(self, name: str, payload: Any) -> None:
        waiters = self._waiters[name]
        while waiters:
            waiter = waiters.popleft()
            if not waiter.done:  # a timed-out waiter must not swallow the signal
                waiter.resolve(payload)
                return
        self._inbox[name].append(payload)


class _Expiry(DurableFuture):
    """A timer that fails another future when it fires."""

    def __init__(self, target: DurableFuture, error: Exception) -> None:
        super().__init__()
        self._target, self._timeout_error = target, error

    def resolve(self, value: Any = None, error: Exception | None = None) -> None:
        super().resolve(value, error)
        self._target.resolve(error=self._timeout_error)


class Saga:
    """Collects undo steps and runs them in reverse order.

    Both halves are safe against cancellation, which can arrive at any await: an action
    in flight is always allowed to settle, so its undo step is never forgotten, and a
    rollback that has begun always finishes.
    """

    # Undo steps should eventually succeed, so they get a far more patient policy.
    UNDO_OPTIONS = ActivityOptions(max_attempts=100)

    def __init__(self, ctx: Context) -> None:
        self._ctx = ctx
        self._undo: list[tuple[ActivityFn | str, dict[str, Any]]] = []

    async def step(self, action: DurableFuture, *, undo: ActivityFn | str, arg: str) -> Any:
        """Await `action`; on rollback call the `undo` activity with its result as `arg`."""
        result, cancelled = await self._settle(action)
        self._undo.append((undo, {arg: result}))
        if cancelled:
            raise cancelled
        return result

    async def rollback(self) -> None:
        while self._undo:
            fn, kwargs = self._undo.pop()
            await self._settle(self._ctx.activity(fn, options=self.UNDO_OPTIONS, **kwargs))

    @staticmethod
    async def _settle(future: DurableFuture) -> tuple[Any, WorkflowCancelled | None]:
        try:
            return await future, None
        except WorkflowCancelled as exc:  # thrown at most once per run
            try:
                return await future, exc
            except ActivityError:
                raise exc from None  # nothing happened, so there is nothing to undo
