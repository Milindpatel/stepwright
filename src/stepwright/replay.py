"""Deterministic replay: a pure function from (code, history) to a decision.

There is no I/O here. The coroutine is stepped by hand, one history event at a time,
and always runs until it blocks before the next event is applied. Because of that the
commands it issues depend only on the order of events, not on how the original
execution happened to batch them.
"""

import contextlib
import json
from collections.abc import Sequence
from uuid import UUID

from .errors import ActivityError, NonDeterminismError, WorkflowCancelled, WorkflowTaskError
from .registry import WorkflowFn
from .types import (
    Command,
    Decision,
    Event,
    EventType,
    RecordMarker,
    RunStatus,
    ScheduleActivity,
)
from .workflow import Context, DurableFuture

RESOLVES = {EventType.ACTIVITY_COMPLETED, EventType.ACTIVITY_FAILED, EventType.TIMER_FIRED}
SCHEDULES = {EventType.ACTIVITY_SCHEDULED, EventType.TIMER_STARTED}
CLOSES = {EventType.RUN_COMPLETED, EventType.RUN_FAILED, EventType.RUN_CANCELLED}
# Only these events can unblock workflow code.
WAKES = RESOLVES | {
    EventType.RUN_STARTED,
    EventType.SIGNAL_RECEIVED,
    EventType.CANCEL_REQUESTED,
}


def replay(fn: WorkflowFn, run_id: UUID, history: Sequence[Event]) -> Decision:
    """Run `fn` against `history` and return the commands that are not recorded yet.

    Raises WorkflowTaskError if the code is incompatible with the history.
    """
    if not history or history[0].type is not EventType.RUN_STARTED:
        raise ValueError("history must begin with run_started")

    markers = {e.payload["marker"] for e in history if e.type is EventType.MARKER_RECORDED}
    ctx = Context(run_id, markers)
    wakes = [e for e in history if e.type in WAKES]
    coro = fn(ctx, history[0].payload["input"])
    outcome: Decision | None = None
    try:
        for event in wakes:
            ctx._now = event.at
            ctx._at_tail = event is wakes[-1]
            throw = _apply(ctx, event)
            try:
                blocked_on = coro.throw(throw) if throw else coro.send(None)
            except StopIteration as stop:
                outcome = _completed(stop.value)
            except WorkflowTaskError:
                raise
            except WorkflowCancelled as exc:
                outcome = Decision([], RunStatus.CANCELLED, error=str(exc))
            except Exception as exc:
                outcome = Decision([], RunStatus.FAILED, error=f"{type(exc).__name__}: {exc}")
            else:
                if not isinstance(blocked_on, DurableFuture):
                    raise WorkflowTaskError(
                        f"workflow awaited {type(blocked_on).__name__}; only Context "
                        "operations may be awaited, so move I/O into an activity"
                    )
            if outcome:
                break
        # Snapshot before close(): `finally` blocks may run and must not add commands.
        issued = list(ctx._commands)
    finally:
        with contextlib.suppress(Exception):
            coro.close()

    fresh = _match(issued, history)
    _check_outcome(outcome, fresh, history)
    if outcome is None:
        return Decision(fresh)
    return Decision(fresh, outcome.status, outcome.result, outcome.error)


def _apply(ctx: Context, event: Event) -> Exception | None:
    """Update futures for one event; returns an exception to throw into the workflow."""
    payload = event.payload
    if event.type in RESOLVES:
        command_id = payload["command_id"]
        future = ctx._futures.get(command_id)
        if future is None:
            raise NonDeterminismError(
                f"event {event.seq} ({event.type}) resolves command {command_id}, "
                "which the workflow code never issued"
            )
        if event.type is EventType.ACTIVITY_FAILED:
            future.resolve(error=ActivityError(payload["name"], payload["error"]))
        else:
            future.resolve(payload.get("result"))
    elif event.type is EventType.SIGNAL_RECEIVED:
        ctx._deliver_signal(payload["name"], payload["payload"])
    elif event.type is EventType.CANCEL_REQUESTED:
        return WorkflowCancelled(payload.get("reason") or "cancelled")
    return None


def _completed(value: object) -> Decision:
    try:
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as exc:
        return Decision([], RunStatus.FAILED, error=f"result is not valid JSON: {exc}")
    return Decision([], RunStatus.COMPLETED, result=value)


def _match(issued: list[Command], history: Sequence[Event]) -> list[Command]:
    """Check issued commands against recorded ones and return those not recorded."""
    recorded = {e.payload["command_id"]: e for e in history if e.type in SCHEDULES}
    fresh: list[Command] = []
    for command in issued:
        if isinstance(command, RecordMarker):
            fresh.append(command)
            continue
        event = recorded.pop(command.command_id, None)
        if event is None:
            fresh.append(command)
            continue
        actual = f"activity {command.name}" if isinstance(command, ScheduleActivity) else "timer"
        expected = (
            f"activity {event.payload['name']}"
            if event.type is EventType.ACTIVITY_SCHEDULED
            else "timer"
        )
        if actual != expected:
            raise NonDeterminismError(
                f"command {command.command_id}: history has {expected}, code issued {actual}"
            )
    if recorded:
        raise NonDeterminismError(f"code no longer issues recorded commands {sorted(recorded)}")
    return fresh


def _check_outcome(
    outcome: Decision | None, fresh: list[Command], history: Sequence[Event]
) -> None:
    """For closed runs (replay checks), the code must also finish the same way."""
    closing = next((e for e in history if e.type in CLOSES), None)
    if closing is None:
        return
    actual = outcome.status.value if outcome else RunStatus.RUNNING.value
    expected = closing.type.value.removeprefix("run_")
    if actual != expected:
        raise NonDeterminismError(f"history ended as {expected}, code ended as {actual}")
    if fresh:
        raise NonDeterminismError(f"code issues {len(fresh)} command(s) missing from history")
