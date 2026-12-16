"""All SQL lives here.

Lock order: a transaction that appends events locks the `runs` row FIRST, then touches
activities or timers. Claims lock a single queue row with SKIP LOCKED and nothing else.
Keeping to that order is what makes the store deadlock-free.
"""

import json
from collections.abc import Sequence
from importlib.resources import files
from typing import Any
from uuid import UUID, uuid4

import asyncpg

from .errors import IdempotencyConflict, RunClosed, RunNotFound
from .replay import WAKES
from .types import (
    ActivityOptions,
    ActivityTask,
    Decision,
    DecisionTask,
    Event,
    EventType,
    RecordMarker,
    RunStatus,
    ScheduleActivity,
)

CHANNEL = "stepwright"
_MIGRATION_LOCK = 0x57E9
_RUN_COLUMNS = (
    "id, workflow, idempotency_key, input, status, result, error, last_seq, "
    "task_error, task_failures, created_at, closed_at"
)


async def _init_connection(conn: Any) -> None:
    await conn.set_type_codec(
        "jsonb",
        encoder=lambda v: json.dumps(v, allow_nan=False),
        decoder=json.loads,
        schema="pg_catalog",
    )


class Store:
    def __init__(self, pool: Any) -> None:
        self.pool = pool

    @classmethod
    async def connect(cls, dsn: str, max_size: int = 10) -> "Store":
        return cls(
            await asyncpg.create_pool(dsn, min_size=1, max_size=max_size, init=_init_connection)
        )

    async def close(self) -> None:
        await self.pool.close()

    async def migrate(self) -> None:
        sql = files("stepwright").joinpath("schema.sql").read_text()
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", _MIGRATION_LOCK)
            await conn.execute(sql)

    # --- Client operations -------------------------------------------------------

    async def start_run(
        self, workflow: str, input: dict[str, Any], idempotency_key: str | None = None
    ) -> tuple[dict[str, Any], bool]:
        """Start a run. Returns (run, created); a repeated key returns the first run."""
        async with self.pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                f"""INSERT INTO runs (workflow, input, idempotency_key) VALUES ($1, $2, $3)
                    ON CONFLICT (idempotency_key) DO NOTHING RETURNING {_RUN_COLUMNS}""",
                workflow,
                input,
                idempotency_key,
            )
            if row is not None:
                await self._append(
                    conn, row["id"], EventType.RUN_STARTED, {"workflow": workflow, "input": input}
                )
                return dict(row), True
            row = await conn.fetchrow(
                f"SELECT {_RUN_COLUMNS} FROM runs WHERE idempotency_key = $1", idempotency_key
            )
            if row["workflow"] != workflow or row["input"] != input:
                raise IdempotencyConflict(
                    f"key {idempotency_key!r} was already used with a different request"
                )
            return dict(row), False

    async def signal(self, run_id: UUID, name: str, payload: Any) -> None:
        async with self.pool.acquire() as conn, conn.transaction():
            await self._lock_running(conn, run_id)
            await self._append(
                conn, run_id, EventType.SIGNAL_RECEIVED, {"name": name, "payload": payload}
            )

    async def cancel(self, run_id: UUID, reason: str | None = None) -> None:
        """Ask the workflow to stop. Repeating the request has no further effect."""
        async with self.pool.acquire() as conn, conn.transaction():
            await self._lock_running(conn, run_id)
            already = await conn.fetchval(
                "SELECT true FROM events WHERE run_id = $1 AND type = $2",
                run_id,
                EventType.CANCEL_REQUESTED,
            )
            if not already:
                await self._append(conn, run_id, EventType.CANCEL_REQUESTED, {"reason": reason})

    async def get_run(self, run_id: UUID) -> dict[str, Any]:
        row = await self.pool.fetchrow(f"SELECT {_RUN_COLUMNS} FROM runs WHERE id = $1", run_id)
        if row is None:
            raise RunNotFound(str(run_id))
        return dict(row)

    async def list_runs(
        self, status: str | None = None, workflow: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            f"""SELECT {_RUN_COLUMNS} FROM runs
                WHERE ($1::text IS NULL OR status = $1) AND ($2::text IS NULL OR workflow = $2)
                ORDER BY created_at DESC, id DESC LIMIT $3""",
            status,
            workflow,
            limit,
        )
        return [dict(r) for r in rows]

    async def history(self, run_id: UUID) -> list[Event]:
        async with self.pool.acquire() as conn:
            return await self._history(conn, run_id)

    async def pending_activities(self, run_id: UUID) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            """SELECT command_id, name, attempt, max_attempts, claimable_at, last_error,
                      lease_token IS NOT NULL AS running
               FROM activities WHERE run_id = $1 ORDER BY command_id""",
            run_id,
        )
        return [dict(r) for r in rows]

    async def stats(self) -> dict[str, int]:
        row = await self.pool.fetchrow(
            """SELECT count(*) FILTER (WHERE status = 'running') AS running,
                      count(*) FILTER (WHERE status = 'completed') AS completed,
                      count(*) FILTER (WHERE status = 'failed') AS failed,
                      count(*) FILTER (WHERE status = 'cancelled') AS cancelled,
                      count(*) FILTER (WHERE status = 'running' AND task_error IS NOT NULL)
                          AS parked,
                      (SELECT count(*) FROM activities) AS queued_activities,
                      (SELECT count(*) FROM timers) AS pending_timers
               FROM runs"""
        )
        return dict(row)

    # --- Decisions ---------------------------------------------------------------

    async def claim_decision(self, workflows: Sequence[str], lease: float) -> DecisionTask | None:
        async with self.pool.acquire() as conn:
            # The UPDATE holds the run lock until we have read a complete history.
            async with conn.transaction():
                row = await conn.fetchrow(
                    """UPDATE runs SET lease_token = $2,
                              claimable_at = clock_timestamp() + make_interval(secs => $3)
                       WHERE id = (SELECT id FROM runs
                                   WHERE status = 'running' AND wake_seq > decided_seq
                                     AND claimable_at <= clock_timestamp() AND workflow = ANY($1)
                                   ORDER BY claimable_at LIMIT 1 FOR UPDATE SKIP LOCKED)
                       RETURNING id, workflow, lease_token""",
                    list(workflows),
                    uuid4(),
                    lease,
                )
                if row is None:
                    return None
                history = await self._history(conn, row["id"])
            return DecisionTask(row["id"], row["workflow"], row["lease_token"], history)

    async def commit_decision(self, task: DecisionTask, decision: Decision) -> bool:
        """Atomically record a decision. Returns False if it was stale and discarded."""
        seen = task.history[-1].seq
        async with self.pool.acquire() as conn, conn.transaction():
            run = await conn.fetchrow(
                "SELECT status, lease_token, wake_seq FROM runs WHERE id = $1 FOR UPDATE",
                task.run_id,
            )
            if run is None or run["status"] != "running" or run["lease_token"] != task.lease_token:
                return False  # another worker took over after our lease expired
            closing = decision.status is not RunStatus.RUNNING
            if closing and run["wake_seq"] > seen:
                # A signal or cancel request slipped in: the workflow must see it first.
                await self._release(conn, task.run_id)
                return False

            for command in decision.commands:
                if isinstance(command, RecordMarker):
                    await self._append(
                        conn, task.run_id, EventType.MARKER_RECORDED, {"marker": command.marker}
                    )
                elif isinstance(command, ScheduleActivity):
                    options = command.options.to_json()
                    await self._append(
                        conn,
                        task.run_id,
                        EventType.ACTIVITY_SCHEDULED,
                        {
                            "command_id": command.command_id,
                            "name": command.name,
                            "input": command.input,
                            "options": options,
                        },
                    )
                    await conn.execute(
                        """INSERT INTO activities
                               (run_id, command_id, name, input, options, max_attempts)
                           VALUES ($1, $2, $3, $4, $5, $6)""",
                        task.run_id,
                        command.command_id,
                        command.name,
                        command.input,
                        options,
                        command.options.max_attempts,
                    )
                else:
                    await self._append(
                        conn,
                        task.run_id,
                        EventType.TIMER_STARTED,
                        {
                            "command_id": command.command_id,
                            "fire_at": command.fire_at.isoformat(),
                        },
                    )
                    await conn.execute(
                        "INSERT INTO timers (run_id, command_id, fire_at) VALUES ($1, $2, $3)",
                        task.run_id,
                        command.command_id,
                        command.fire_at,
                    )
            if closing:
                await self._close(conn, task.run_id, decision)
            await self._release(conn, task.run_id, decided_seq=seen)
            return True

    async def park_decision(self, task: DecisionTask, error: str) -> None:
        """Workflow code is broken: keep the run alive and retry with backoff."""
        await self.pool.execute(
            """UPDATE runs SET lease_token = NULL, task_error = $3,
                      task_failures = task_failures + 1,
                      claimable_at = clock_timestamp()
                          + make_interval(secs => least(2 ^ least(task_failures, 10), 60))
               WHERE id = $1 AND lease_token = $2 AND status = 'running'""",
            task.run_id,
            task.lease_token,
            error,
        )

    # --- Activities --------------------------------------------------------------

    async def claim_activity(self, names: Sequence[str], lease: float) -> ActivityTask | None:
        row = await self.pool.fetchrow(
            """UPDATE activities SET attempt = attempt + 1, lease_token = $2,
                      claimable_at = clock_timestamp() + make_interval(secs => $3)
               WHERE (run_id, command_id) = (
                   SELECT run_id, command_id FROM activities
                   WHERE claimable_at <= clock_timestamp() AND attempt < max_attempts
                     AND name = ANY($1)
                   ORDER BY claimable_at LIMIT 1 FOR UPDATE SKIP LOCKED)
               RETURNING *""",
            list(names),
            uuid4(),
            lease,
        )
        if row is None:
            return None
        return ActivityTask(
            run_id=row["run_id"],
            command_id=row["command_id"],
            name=row["name"],
            input=row["input"],
            options=ActivityOptions(**row["options"]),
            attempt=row["attempt"],
            lease_token=row["lease_token"],
        )

    async def heartbeat(self, task: ActivityTask, lease: float) -> bool:
        """Extend the lease. False means the task was reassigned or its run closed."""
        tag: str = await self.pool.execute(
            """UPDATE activities SET claimable_at = clock_timestamp() + make_interval(secs => $4)
               WHERE run_id = $1 AND command_id = $2 AND lease_token = $3""",
            task.run_id,
            task.command_id,
            task.lease_token,
            lease,
        )
        return tag == "UPDATE 1"

    async def complete_activity(self, task: ActivityTask, result: Any) -> bool:
        return await self._finish_activity(
            task, EventType.ACTIVITY_COMPLETED, {"result": result, "attempt": task.attempt}
        )

    async def fail_activity(self, task: ActivityTask, error: str, retryable: bool = True) -> bool:
        """Record a failed attempt; the workflow hears about it only when retries run out."""
        if retryable and task.attempt < task.options.max_attempts:
            tag: str = await self.pool.execute(
                """UPDATE activities SET lease_token = NULL, last_error = $4,
                          claimable_at = clock_timestamp() + make_interval(secs => $5)
                   WHERE run_id = $1 AND command_id = $2 AND lease_token = $3""",
                task.run_id,
                task.command_id,
                task.lease_token,
                error,
                task.options.delay_after(task.attempt),
            )
            return tag == "UPDATE 1"
        return await self._finish_activity(
            task, EventType.ACTIVITY_FAILED, {"error": error, "attempt": task.attempt}
        )

    async def _finish_activity(
        self, task: ActivityTask, type: EventType, payload: dict[str, Any]
    ) -> bool:
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute("SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", task.run_id)
            # The token fences off zombies: workers whose lease expired and was reassigned.
            tag = await conn.execute(
                """DELETE FROM activities
                   WHERE run_id = $1 AND command_id = $2 AND lease_token = $3""",
                task.run_id,
                task.command_id,
                task.lease_token,
            )
            if tag != "DELETE 1":
                return False
            await self._append(
                conn,
                task.run_id,
                type,
                {"command_id": task.command_id, "name": task.name, **payload},
            )
            return True

    # --- Housekeeping ------------------------------------------------------------

    async def fire_timers(self, limit: int = 100) -> int:
        due = await self.pool.fetch(
            """SELECT run_id, command_id FROM timers WHERE fire_at <= clock_timestamp()
               ORDER BY fire_at LIMIT $1""",
            limit,
        )
        fired = 0
        for row in due:
            async with self.pool.acquire() as conn, conn.transaction():
                await conn.execute("SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", row["run_id"])
                tag = await conn.execute(
                    "DELETE FROM timers WHERE run_id = $1 AND command_id = $2",
                    row["run_id"],
                    row["command_id"],
                )
                if tag == "DELETE 1":  # otherwise another worker fired it
                    await self._append(
                        conn,
                        row["run_id"],
                        EventType.TIMER_FIRED,
                        {"command_id": row["command_id"]},
                    )
                    fired += 1
        return fired

    async def fail_lost_activities(self, limit: int = 100) -> int:
        """Fail activities whose worker vanished during the last allowed attempt."""
        rows = await self.pool.fetch(
            """SELECT * FROM activities
               WHERE claimable_at <= clock_timestamp() AND attempt >= max_attempts
                 AND lease_token IS NOT NULL LIMIT $1""",
            limit,
        )
        failed = 0
        for row in rows:
            task = ActivityTask(
                row["run_id"],
                row["command_id"],
                row["name"],
                row["input"],
                ActivityOptions(**row["options"]),
                row["attempt"],
                row["lease_token"],
            )
            failed += await self.fail_activity(task, "worker lost during final attempt")
        return failed

    # --- Internals (caller holds the run lock) -----------------------------------

    @staticmethod
    async def _history(conn: Any, run_id: UUID) -> list[Event]:
        rows = await conn.fetch(
            "SELECT seq, type, payload, at FROM events WHERE run_id = $1 ORDER BY seq", run_id
        )
        return [Event(r["seq"], EventType(r["type"]), r["payload"], r["at"]) for r in rows]

    @staticmethod
    async def _lock_running(conn: Any, run_id: UUID) -> None:
        status = await conn.fetchval("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        if status is None:
            raise RunNotFound(str(run_id))
        if status != "running":
            raise RunClosed(f"run {run_id} is already {status}")

    @staticmethod
    async def _append(conn: Any, run_id: UUID, type: EventType, payload: dict[str, Any]) -> None:
        await conn.execute(
            """WITH run AS (
                   UPDATE runs SET last_seq = last_seq + 1,
                          wake_seq = CASE WHEN $4 THEN last_seq + 1 ELSE wake_seq END
                   WHERE id = $1 RETURNING last_seq)
               INSERT INTO events (run_id, seq, type, payload)
               SELECT $1, last_seq, $2, $3 FROM run""",
            run_id,
            type,
            payload,
            type in WAKES,
        )
        # Delivered on commit; only a latency hint, since workers also poll.
        await conn.execute(f"NOTIFY {CHANNEL}")

    @staticmethod
    async def _release(conn: Any, run_id: UUID, decided_seq: int | None = None) -> None:
        await conn.execute(
            """UPDATE runs SET lease_token = NULL, claimable_at = clock_timestamp(),
                      decided_seq = coalesce($2, decided_seq),
                      task_error = NULL, task_failures = 0
               WHERE id = $1""",
            run_id,
            decided_seq,
        )
        await conn.execute(f"NOTIFY {CHANNEL}")

    async def _close(self, conn: Any, run_id: UUID, decision: Decision) -> None:
        payload = (
            {"result": decision.result}
            if decision.status is RunStatus.COMPLETED
            else {"error": decision.error}
        )
        await self._append(conn, run_id, EventType(f"run_{decision.status}"), payload)
        await conn.execute(
            """UPDATE runs SET status = $2, result = $3, error = $4, closed_at = clock_timestamp()
               WHERE id = $1""",
            run_id,
            decision.status,
            decision.result,
            decision.error,
        )
        await conn.execute("DELETE FROM activities WHERE run_id = $1", run_id)
        await conn.execute("DELETE FROM timers WHERE run_id = $1", run_id)
