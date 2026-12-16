# Stepwright

[![CI](https://github.com/Milindpatel/stepwright/actions/workflows/ci.yml/badge.svg)](https://github.com/Milindpatel/stepwright/actions/workflows/ci.yml)

Stepwright is a durable workflow engine for Python that needs nothing but PostgreSQL. You write a
multi-step business process as one ordinary `async` function. Stepwright records every step, so the
function survives crashes, deploys and month-long waits, and picks up exactly where it left off. It
is a compact, readable take on the ideas behind Temporal and Azure Durable Functions.

```python
@registry.workflow
async def order(ctx: Context, order: dict) -> str:
    saga = Saga(ctx)
    try:
        charge = await saga.step(
            ctx.activity(charge_card, amount=order["total"]), undo=refund_card, arg="charge"
        )
        await ctx.wait_signal("approval", timeout=timedelta(days=2))
        return await ctx.activity(ship_order, charge=charge)
    except (ActivityError, SignalTimeout, WorkflowCancelled):
        await saga.rollback()  # refunds the card, even if this process dies halfway through
        raise
```

## Features

- **Deterministic replay.** Workflow state is rebuilt from an append-only event history.
- **Activities** with retries, exponential backoff, timeouts, heartbeats and stable idempotency keys.
- **Durable timers and signals**, including waits with a timeout. A sleeping workflow costs one row.
- **Cancellation-safe sagas.** An action in flight when a cancel arrives is settled and then undone.
- **Broken deploys do not break runs.** If new code disagrees with a run's history, the run is parked
  and resumes by itself once fixed code ships.
- **Replay checks for CI.** Export real histories and test that your changes can still replay them.
- **Versioning** with `ctx.patched("change-id")`, so old and new runs can share one codebase.
- **Horizontally scalable workers** using leases, fencing tokens and `SKIP LOCKED`.
- **HTTP API and dashboard** with a live timeline of every run.

## Architecture

```mermaid
flowchart LR
    client[Client / dashboard] -->|start, signal, cancel| api[FastAPI]
    api --> runs
    subgraph pg[PostgreSQL]
        runs[(runs)] --- events[(events: append-only)]
        activities[(activities queue)]
        timers[(timers)]
    end
    subgraph worker[Worker x N]
        decide[Decision loop] --> replay[replay: pure function]
        execute[Activity loop]
        house[Timers and lost workers]
    end
    runs -->|claim run with news| decide
    replay -->|commit commands atomically| events
    replay --> activities
    replay --> timers
    activities -->|claim with lease| execute
    execute -->|append result| events
    timers --> house
    house -->|append fired| events
```

A run advances in **decisions**. When an event arrives that could unblock a workflow, a worker claims
the run, replays its function against the whole history, and collects the commands that are not
recorded yet (schedule an activity, start a timer, finish). Those commands, their events and their
queue rows are committed in one transaction, so history and queues can never disagree.

| Module | Responsibility |
| --- | --- |
| `replay.py` | Pure function from code and history to a decision. No I/O, no asyncio loop. |
| `workflow.py` | `Context`, durable futures and `Saga`: what workflow code uses. |
| `store.py` | All SQL: event log, queues, leases and fencing. |
| `worker.py` | Claims work, runs activities, sends heartbeats and drains on shutdown. |
| `api.py`, `static/` | HTTP API and the dashboard. |
| `cli.py` | `api`, `worker`, `export` and `replay` commands. |

**Stack:** Python 3.12+, asyncio, asyncpg, FastAPI, PostgreSQL, pytest, Hypothesis, mypy (strict), Ruff.

## Quick start

With Docker:

```bash
docker compose up --build
```

Without Docker, given a PostgreSQL that matches `DATABASE_URL` in `.env.example`:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e '.[dev]'
stepwright worker &
stepwright api
```

Open <http://localhost:8000>, start an order and watch the timeline. The demo activities simulate
flaky services, so no API keys are needed.

**See it recover from a crash.** Start a small order, then immediately `kill -9` the worker and start
a new one. Within 15 seconds (the lease) the new worker takes over the interrupted step. The steps
that had already finished are not run again.

To run your own workflows, point `STEPWRIGHT_APP` at a module that defines `registry = Registry()`.

### API

```bash
curl localhost:8000/api/runs -H 'content-type: application/json' -d '{
  "workflow": "order_fulfilment", "idempotency_key": "order-42",
  "input": {"customer": "ada@example.com", "items": [{"sku": "desk", "quantity": 3, "price": 500}]}}'

curl localhost:8000/api/runs/$RUN_ID/signals -H 'content-type: application/json' \
  -d '{"name": "approval", "payload": {"approved": true}}'
```

Interactive documentation for every endpoint is at `/docs`.

## Testing

The engine and API tests use a real PostgreSQL database and **empty it before each test**. They
connect to `stepwright_test` on localhost unless you set `TEST_DATABASE_URL`.

```bash
docker compose up -d db
docker compose exec db createdb -U stepwright stepwright_test
pytest
ruff check . && ruff format --check . && mypy
```

- `test_replay.py` covers the pure engine. A Hypothesis property test generates random
  interleavings of events and decisions, and checks that replay always yields the same commands.
- `test_engine.py` covers crashes mid-activity, zombie workers, stale decisions, signals racing with
  completion, bad deploys and three workers sharing one queue.
- `test_api.py` covers the HTTP API, the demo workflows and replay of the recorded histories.

To check a workflow change against real runs before deploying it:

```bash
stepwright export $RUN_ID > tests/histories/my_run.json
stepwright replay tests/histories/*.json   # exits with 1 if any is incompatible
```

`python scripts/bench.py 500` measures throughput. One worker process on a 2-core VM, sharing it with
PostgreSQL, ran about 270 activities per second.

## Design decisions and trade-offs

- **Workflows are stepped by hand, not by asyncio.** The engine applies one event at a time and runs
  the coroutine until it blocks. Commands therefore depend only on event order, never on how events
  were batched. Awaiting real I/O in a workflow is detected and reported.
- **Activities run at least once.** A worker can die after calling a payment provider but before
  recording the result. No engine can close that gap, so each activity gets an idempotency key that
  stays the same across retries.
- **Fencing tokens, not just leases.** A worker that pauses past its lease may come back. Every write
  checks the lease token, so its late result is discarded.
- **A run cannot finish with unread news.** If a signal or cancel arrives while the final decision is
  being computed, that decision is discarded and the workflow sees the event first.
- **One lock order.** Anything that appends events locks the run first, and claims lock one queue row
  with `SKIP LOCKED`. This is what rules out deadlocks.
- **`NOTIFY` is only a hint.** It makes hand-offs fast, and polling covers lost notifications. The cost
  is that PostgreSQL serialises commits that notify, which limits throughput at high volume.
- **Full replay for every decision.** This is simple and stateless, but total work grows with the
  square of history length. It suits runs of up to a few thousand events.
- **No authentication.** Compose binds to localhost only. Put a gateway in front of it otherwise.

## Roadmap

See the [open issues](https://github.com/Milindpatel/stepwright/issues): continue-as-new, child
workflows, cron schedules and OpenTelemetry tracing.

## License

[MIT](LICENSE)
