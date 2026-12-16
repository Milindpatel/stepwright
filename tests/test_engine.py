"""End-to-end tests: real workers against a real PostgreSQL."""

import asyncio
from collections import Counter

import pytest

from stepwright import ActivityOptions, NonRetryableError, WorkflowCancelled
from stepwright.errors import IdempotencyConflict, RunClosed
from stepwright.replay import replay
from stepwright.store import Store
from stepwright.worker import Worker

from .conftest import running, until_closed, until_event

FAST = ActivityOptions(max_attempts=3, initial_interval=0.01)


async def test_many_runs_across_workers_execute_every_step_once(store, registry):
    calls: Counter[str] = Counter()

    @registry.activity
    async def double(ctx, *, n):
        calls[ctx.idempotency_key] += 1
        return n * 2

    @registry.workflow
    async def fan(ctx, input):
        parts = await ctx.gather(*[ctx.activity(double, n=i) for i in range(input["n"])])
        await ctx.sleep(0.01)
        return sum(parts)

    runs = [(await store.start_run("fan", {"n": 4}))[0] for _ in range(25)]
    async with running(store, registry, count=3):
        results = [await until_closed(store, r["id"]) for r in runs]
    assert {r["result"] for r in results} == {12}
    assert len(calls) == 100 and set(calls.values()) == {1}
    for run in runs:
        history = await store.history(run["id"])
        assert [e.seq for e in history] == list(range(1, len(history) + 1))
        replay(fan, run["id"], history)


async def test_retries_then_success_leave_one_result_in_history(store, registry):
    @registry.activity
    async def flaky(ctx):
        if ctx.attempt < 3:
            raise ConnectionError("try later")
        return ctx.attempt

    @registry.workflow
    async def flow(ctx, _):
        return await ctx.activity(flaky, options=FAST)

    run, _ = await store.start_run("flow", {})
    async with running(store, registry):
        assert (await until_closed(store, run["id"]))["result"] == 3
    types = [e.type for e in await store.history(run["id"])]
    assert types == ["run_started", "activity_scheduled", "activity_completed", "run_completed"]


@pytest.mark.parametrize("error, attempts", [(ValueError("x"), 3), (NonRetryableError("x"), 1)])
async def test_failures_respect_the_retry_policy(store, registry, error, attempts):
    seen = []

    @registry.activity
    async def broken(ctx):
        seen.append(ctx.attempt)
        raise error

    @registry.workflow
    async def flow(ctx, _):
        await ctx.activity(broken, options=FAST)

    run, _ = await store.start_run("flow", {})
    async with running(store, registry):
        assert (await until_closed(store, run["id"]))["status"] == "failed"
    assert len(seen) == attempts


async def test_activity_timeout_counts_as_a_failed_attempt(store, registry):
    @registry.activity
    async def slow(ctx):
        if ctx.attempt == 1:
            await asyncio.sleep(30)
        return "ok"

    @registry.workflow
    async def flow(ctx, _):
        return await ctx.activity(slow, options=ActivityOptions(timeout=0.1, initial_interval=0.01))

    run, _ = await store.start_run("flow", {})
    async with running(store, registry):
        assert (await until_closed(store, run["id"]))["result"] == "ok"


async def test_run_survives_a_worker_crash_mid_activity(store, registry):
    started = asyncio.Event()
    calls = Counter()

    @registry.activity
    async def quick(ctx):
        calls["quick"] += 1

    @registry.activity
    async def fragile(ctx):
        calls["fragile"] += 1
        if ctx.attempt == 1:
            started.set()
            await asyncio.sleep(30)
        return "recovered"

    @registry.workflow
    async def flow(ctx, _):
        await ctx.activity(quick)
        return await ctx.activity(fragile)

    run, _ = await store.start_run("flow", {})
    doomed = asyncio.create_task(Worker(store, registry, lease=0.5, poll_interval=0.05).run())
    await asyncio.wait_for(started.wait(), 5)
    doomed.cancel()  # no drain, no lease release: as good as kill -9
    with pytest.raises(asyncio.CancelledError):
        await doomed
    async with running(store, registry):
        assert (await until_closed(store, run["id"]))["result"] == "recovered"
    assert calls == {"quick": 1, "fragile": 2}


async def test_worker_lost_on_final_attempt_fails_the_activity(store, registry):
    @registry.activity
    async def once(ctx):
        raise AssertionError("must not run again")

    @registry.workflow
    async def flow(ctx, _):
        await ctx.activity(once, options=ActivityOptions(max_attempts=1))

    run, _ = await store.start_run("flow", {})
    task = await store.claim_decision(["flow"], 5)
    await store.commit_decision(task, replay(flow, run["id"], task.history))
    assert await store.claim_activity(["once"], lease=0.01)  # claimed, then never heard of
    async with running(store, registry):
        closed = await until_closed(store, run["id"])
    assert "worker lost" in closed["error"]


async def test_zombie_worker_cannot_complete_a_reassigned_activity(store, registry):
    @registry.workflow
    async def flow(ctx, _):
        return await ctx.activity("step")

    run, _ = await store.start_run("flow", {})
    decision = await store.claim_decision(["flow"], 5)
    assert await store.commit_decision(decision, replay(flow, run["id"], decision.history))
    zombie = await store.claim_activity(["step"], lease=0)
    healthy = await store.claim_activity(["step"], lease=5)
    assert (zombie.attempt, healthy.attempt) == (1, 2)
    assert not await store.heartbeat(zombie, 5)
    assert not await store.complete_activity(zombie, "stale")
    assert await store.complete_activity(healthy, "fresh")
    assert (await store.history(run["id"]))[-1].payload["result"] == "fresh"


async def test_stale_decision_is_discarded(store, registry):
    @registry.workflow
    async def flow(ctx, _):
        await ctx.activity("step")

    run, _ = await store.start_run("flow", {})
    slow = await store.claim_decision(["flow"], lease=0)
    fast = await store.claim_decision(["flow"], lease=5)
    decision = replay(flow, run["id"], slow.history)
    assert not await store.commit_decision(slow, decision)
    assert await store.commit_decision(fast, decision)
    assert len(await store.pending_activities(run["id"])) == 1


async def test_signal_arriving_during_the_final_decision_is_not_lost(store, registry):
    @registry.workflow
    async def flow(ctx, _):
        return "done"

    run, _ = await store.start_run("flow", {})
    task = await store.claim_decision(["flow"], 5)
    await store.signal(run["id"], "late", None)
    assert not await store.commit_decision(task, replay(flow, run["id"], task.history))
    again = await store.claim_decision(["flow"], 5)
    assert again.history[-1].type == "signal_received"
    assert await store.commit_decision(again, replay(flow, run["id"], again.history))


async def test_cancel_runs_cleanup_and_closes(store: Store, registry):
    cleaned = asyncio.Event()

    @registry.activity
    async def cleanup(ctx):
        cleaned.set()

    @registry.workflow
    async def flow(ctx, _):
        try:
            await ctx.sleep(3600)
        except WorkflowCancelled:
            await ctx.activity(cleanup)
            raise

    run, _ = await store.start_run("flow", {})
    async with running(store, registry):
        await until_event(store, run["id"], "timer_started")
        await store.cancel(run["id"], "stop")
        await store.cancel(run["id"], "stop again")
        closed = await until_closed(store, run["id"])
    assert (closed["status"], closed["error"]) == ("cancelled", "stop")
    assert cleaned.is_set()
    assert (await store.stats())["pending_timers"] == 0
    with pytest.raises(RunClosed):
        await store.signal(run["id"], "x", None)


async def test_broken_deploy_parks_the_run_until_it_is_fixed(store, registry):
    @registry.activity
    async def step(ctx):
        return "fine"

    async def good(ctx, _):
        await ctx.wait_signal("go")
        return await ctx.activity(step)

    async def bad(ctx, _):
        await ctx.sleep(1)
        await ctx.wait_signal("go")

    registry.workflows["flow"] = good
    run, _ = await store.start_run("flow", {})
    async with running(store, registry):
        async with asyncio.timeout(5):
            while (await store.stats())["running"] and not await store.pool.fetchval(
                "SELECT decided_seq FROM runs"
            ):
                await asyncio.sleep(0.02)
    await store.signal(run["id"], "go", None)
    task = await store.claim_decision(["flow"], 5)
    await store.commit_decision(task, replay(good, run["id"], task.history))

    registry.workflows["flow"] = bad
    async with running(store, registry):
        async with asyncio.timeout(5):
            while not (parked := await store.get_run(run["id"]))["task_error"]:
                await asyncio.sleep(0.02)
    assert parked["status"] == "running"
    assert "NonDeterminismError" in parked["task_error"]

    registry.workflows["flow"] = good
    async with running(store, registry):
        assert (await until_closed(store, run["id"]))["result"] == "fine"


async def test_start_is_idempotent_even_when_concurrent(store):
    outcomes = await asyncio.gather(*[store.start_run("flow", {"a": 1}, "key") for _ in range(10)])
    assert sum(created for _, created in outcomes) == 1
    assert len({run["id"] for run, _ in outcomes}) == 1
    with pytest.raises(IdempotencyConflict):
        await store.start_run("flow", {"a": 2}, "key")


async def test_unserialisable_activity_result_fails_without_retrying(store, registry):
    calls = []

    @registry.activity
    async def bad(ctx):
        calls.append(1)
        return object()

    @registry.workflow
    async def flow(ctx, _):
        await ctx.activity(bad)

    run, _ = await store.start_run("flow", {})
    async with running(store, registry):
        assert "cannot be stored" in (await until_closed(store, run["id"]))["error"]
    assert len(calls) == 1


async def test_heartbeat_keeps_a_long_activity_from_being_reassigned(store, registry):
    calls = []

    @registry.activity
    async def long(ctx):
        calls.append(ctx.attempt)
        await asyncio.sleep(1)

    @registry.workflow
    async def flow(ctx, _):
        await ctx.activity(long)

    run, _ = await store.start_run("flow", {})
    async with running(store, registry, count=2, lease=0.4):
        await until_closed(store, run["id"])
    assert calls == [1]
