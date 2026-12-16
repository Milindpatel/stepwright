"""The replay engine is pure, so these tests need no database."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest
from hypothesis import given
from hypothesis import strategies as st

from stepwright import ActivityError, NonDeterminismError, Saga, SignalTimeout, WorkflowCancelled
from stepwright.errors import WorkflowTaskError
from stepwright.replay import replay
from stepwright.types import Event, EventType, RecordMarker, RunStatus, ScheduleActivity

RUN_ID = UUID(int=7)
T0 = datetime(2026, 1, 1, tzinfo=UTC)


class Sim:
    """An in-memory stand-in for the store: feeds events in and records decisions."""

    def __init__(self, fn: Any, input: Any = None) -> None:
        self.fn = fn
        self.history: list[Event] = []
        self.decision = None
        self.add(EventType.RUN_STARTED, input=input)

    def add(self, type: EventType, **payload: Any) -> None:
        seq = len(self.history) + 1
        self.history.append(Event(seq, type, payload, T0 + timedelta(seconds=seq)))

    def decide(self) -> Any:
        self.decision = replay(self.fn, RUN_ID, self.history)
        for c in self.decision.commands:
            if isinstance(c, RecordMarker):
                self.add(EventType.MARKER_RECORDED, marker=c.marker)
            elif isinstance(c, ScheduleActivity):
                self.add(EventType.ACTIVITY_SCHEDULED, command_id=c.command_id, name=c.name)
            else:
                self.add(EventType.TIMER_STARTED, command_id=c.command_id)
        return self.decision

    def complete(self, command_id: int, result: Any = None) -> None:
        self.add(EventType.ACTIVITY_COMPLETED, command_id=command_id, result=result)

    def fail(self, command_id: int) -> None:
        self.add(EventType.ACTIVITY_FAILED, command_id=command_id, name="x", error="boom")

    def names(self) -> list[str]:
        return [e.payload["name"] for e in self.history if e.type == "activity_scheduled"]


async def sequential(ctx, _):
    a = await ctx.activity("first")
    return a + await ctx.activity("second", previous=a)


def test_sequential_activities_and_result():
    sim = Sim(sequential)
    assert [c.name for c in sim.decide().commands] == ["first"]
    sim.complete(1, 10)
    (command,) = sim.decide().commands
    assert (command.name, command.input) == ("second", {"previous": 10})
    sim.complete(2, 5)
    assert sim.decide().status is RunStatus.COMPLETED
    assert sim.decision.result == 15


def test_replaying_without_news_issues_nothing():
    sim = Sim(sequential)
    sim.decide()
    assert sim.decide().commands == []


def test_activities_start_in_parallel_and_finish_in_any_order():
    async def fan_out(ctx, n):
        return await ctx.gather(*[ctx.activity("square", n=i) for i in range(n)])

    sim = Sim(fan_out, 3)
    assert len(sim.decide().commands) == 3
    for command_id in (3, 1, 2):
        assert sim.decide().status is RunStatus.RUNNING
        sim.complete(command_id, command_id * 10)
    assert sim.decide().result == [10, 20, 30]


def test_activity_failure_is_raised_and_fails_the_run_if_unhandled():
    sim = Sim(sequential)
    sim.decide()
    sim.fail(1)
    assert sim.decide().status is RunStatus.FAILED
    assert sim.decision.error == "ActivityError: x: boom"


def test_signal_that_arrives_early_is_buffered():
    async def flow(ctx, _):
        await ctx.activity("a")
        return await ctx.wait_signal("go")

    sim = Sim(flow)
    sim.decide()
    sim.add(EventType.SIGNAL_RECEIVED, name="go", payload=42)
    assert sim.decide().status is RunStatus.RUNNING
    sim.complete(1)
    assert sim.decide().result == 42


async def wait_twice(ctx, _):
    try:
        await ctx.wait_signal("go", timeout=5)
        return "first"
    except SignalTimeout:
        return await ctx.wait_signal("go")


def test_signal_beats_timeout():
    sim = Sim(wait_twice)
    sim.decide()
    sim.add(EventType.SIGNAL_RECEIVED, name="go", payload=None)
    sim.add(EventType.TIMER_FIRED, command_id=1)
    assert sim.decide().result == "first"


def test_timed_out_wait_does_not_swallow_the_next_signal():
    sim = Sim(wait_twice)
    sim.decide()
    sim.add(EventType.TIMER_FIRED, command_id=1)
    assert sim.decide().status is RunStatus.RUNNING
    sim.add(EventType.SIGNAL_RECEIVED, name="go", payload="second")
    assert sim.decide().result == "second"


def test_now_uuid_and_random_are_stable():
    seen = []

    async def flow(ctx, _):
        seen.append((ctx.now(), ctx.uuid(), ctx.uuid(), ctx.random.random()))
        await ctx.activity("a")

    sim = Sim(flow)
    sim.decide()
    sim.complete(1)
    sim.decide()
    assert seen[0] == seen[1]
    assert seen[0][1] != seen[0][2]


def test_changed_code_is_detected():
    async def renamed(ctx, _):
        await ctx.activity("renamed")

    async def removed(ctx, _):
        return None

    async def timer_instead(ctx, _):
        await ctx.sleep(1)

    sim = Sim(sequential)
    sim.decide()
    for changed in (renamed, removed, timer_instead):
        with pytest.raises(NonDeterminismError):
            replay(changed, RUN_ID, sim.history)


def test_closed_history_must_end_the_same_way():
    sim = Sim(sequential)
    sim.decide()
    sim.fail(1)
    sim.decide()
    sim.add(EventType.RUN_FAILED, error="boom")
    replay(sequential, RUN_ID, sim.history)

    async def now_handles_it(ctx, _):
        try:
            await ctx.activity("first")
        except ActivityError:
            return "handled"

    with pytest.raises(NonDeterminismError, match="ended as failed"):
        replay(now_handles_it, RUN_ID, sim.history)


def test_patched_keeps_old_path_for_old_runs_only():
    async def v1(ctx, _):
        await ctx.activity("old")
        await ctx.activity("end")

    async def v2(ctx, _):
        await ctx.activity("new" if ctx.patched("use-new") else "old")
        await ctx.activity("end")

    old = Sim(v1)
    old.decide()
    old.fn = v2
    old.complete(1)
    old.decide()
    assert old.names() == ["old", "end"]

    new = Sim(v2)
    new.decide()
    new.complete(1)
    new.decide()
    assert new.names() == ["new", "end"]


async def test_awaiting_real_io_is_rejected():
    async def flow(ctx, _):
        await asyncio.sleep(1)

    with pytest.raises(WorkflowTaskError, match="move I/O into an activity"):
        replay(flow, RUN_ID, Sim(flow).history)


def test_finally_blocks_do_not_leak_commands_when_replay_stops():
    async def flow(ctx, _):
        try:
            await ctx.activity("work")
        finally:
            await ctx.activity("cleanup")

    sim = Sim(flow)
    assert [c.name for c in sim.decide().commands] == ["work"]
    sim.complete(1)
    assert [c.name for c in sim.decide().commands] == ["cleanup"]


def test_result_must_be_json():
    async def flow(ctx, _):
        return {1, 2}

    assert Sim(flow).decide().status is RunStatus.FAILED


async def two_step_saga(ctx, _):
    saga = Saga(ctx)
    try:
        await saga.step(ctx.activity("book"), undo="unbook", arg="ref")
        await saga.step(ctx.activity("charge"), undo="refund", arg="ref")
        await ctx.activity("ship")
    except (ActivityError, WorkflowCancelled):
        await saga.rollback()
        raise


def test_saga_undoes_in_reverse_order():
    sim = Sim(two_step_saga)
    for command_id in (1, 2):
        sim.decide()
        sim.complete(command_id, f"ref-{command_id}")
    sim.decide()
    sim.fail(3)
    assert sim.decide().commands[0].input == {"ref": "ref-2"}
    sim.complete(4)
    assert sim.decide().commands[0].input == {"ref": "ref-1"}
    sim.complete(5)
    assert sim.decide().status is RunStatus.FAILED
    assert sim.names() == ["book", "charge", "ship", "refund", "unbook"]


def test_cancel_during_a_step_waits_for_it_and_still_undoes_it():
    sim = Sim(two_step_saga)
    sim.decide()
    sim.add(EventType.CANCEL_REQUESTED, reason="changed my mind")
    assert sim.decide().commands == []  # "book" is in flight: its outcome is unknown
    sim.complete(1, "ref-1")
    assert [c.name for c in sim.decide().commands] == ["unbook"]
    sim.complete(2)
    assert sim.decide().status is RunStatus.CANCELLED


def test_cancel_during_rollback_does_not_interrupt_it():
    sim = Sim(two_step_saga)
    for command_id in (1, 2):
        sim.decide()
        sim.complete(command_id, "ref")
    sim.decide()
    sim.fail(3)
    sim.decide()
    sim.add(EventType.CANCEL_REQUESTED, reason=None)
    assert sim.decide().commands == []
    sim.complete(4)
    assert [c.name for c in sim.decide().commands] == ["unbook"]


async def busy(ctx, _):
    """Control flow that depends on results, signals, timeouts and the clock."""
    total, first = 0, ctx.activity("a")
    for i in range(3):
        try:
            total += await ctx.wait_signal("n", timeout=i + 1)
        except SignalTimeout:
            total += await ctx.activity("fallback", at=ctx.now().isoformat())
        if total % 2:
            ctx.activity("odd", total=total)
    return total + await first


@given(data=st.data())
def test_commands_do_not_depend_on_how_events_were_batched(data):
    """Any live interleaving of events and decisions replays to the same commands."""
    sim = Sim(busy)
    sim.decide()
    fired: set[int] = set()
    for _ in range(data.draw(st.integers(0, 25))):
        if sim.decision.status is not RunStatus.RUNNING:
            break
        open_ids = {
            e.payload["command_id"]: e.type
            for e in sim.history
            if e.type in ("activity_scheduled", "timer_started")
        }
        pending = sorted(set(open_ids) - fired)
        choice = data.draw(st.sampled_from([*pending, "signal", "decide"]))
        if choice == "decide":
            sim.decide()
        elif choice == "signal":
            sim.add(EventType.SIGNAL_RECEIVED, name="n", payload=data.draw(st.integers(0, 9)))
        else:
            fired.add(choice)
            if open_ids[choice] == "timer_started":
                sim.add(EventType.TIMER_FIRED, command_id=choice)
            else:
                sim.complete(choice, data.draw(st.integers(0, 9)))
    sim.decide()  # raises NonDeterminismError if an earlier decision disagrees
    if sim.decision.status is RunStatus.RUNNING:
        assert replay(busy, RUN_ID, sim.history).commands == []
