"""HTTP API and dashboard."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib.resources import files
from typing import Annotated, Any
from uuid import UUID

import asyncpg
from fastapi import FastAPI, Query, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from .errors import IdempotencyConflict, RunClosed, RunNotFound
from .registry import Registry
from .store import Store
from .types import RunStatus


class StartRun(BaseModel):
    workflow: str
    input: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=200)


class SendSignal(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    payload: Any = None


class CancelRun(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


def create_app(registry: Registry, dsn: str | None = None, store: Store | None = None) -> FastAPI:
    """Pass `dsn` to let the app own its connection pool, or `store` to share one."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if store is None:
            assert dsn is not None, "create_app needs a dsn or a store"
            app.state.store = await Store.connect(dsn)
            await app.state.store.migrate()
        yield
        if store is None:
            await app.state.store.close()

    app = FastAPI(title="Stepwright", version="0.1.0", lifespan=lifespan)
    app.state.store = store

    def db() -> Store:
        current: Store = app.state.store
        return current

    def problem(status: int) -> Any:
        async def handler(_: Request, exc: Exception) -> JSONResponse:
            return JSONResponse({"detail": str(exc)}, status)

        return handler

    app.add_exception_handler(RunNotFound, problem(404))
    app.add_exception_handler(RunClosed, problem(409))
    app.add_exception_handler(IdempotencyConflict, problem(409))
    app.add_exception_handler(asyncpg.DataError, problem(422))  # e.g. \u0000 inside JSON

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def dashboard() -> str:
        return files("stepwright").joinpath("static/index.html").read_text()

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        await db().pool.fetchval("SELECT 1")
        return {"status": "ok"}

    @app.get("/api/stats")
    async def stats() -> dict[str, int]:
        return await db().stats()

    @app.get("/api/workflows")
    async def workflows() -> list[dict[str, str | None]]:
        return [{"name": n, "description": f.__doc__} for n, f in registry.workflows.items()]

    @app.post("/api/runs", status_code=201)
    async def start_run(body: StartRun, response: Response) -> Any:
        if body.workflow not in registry.workflows:
            return JSONResponse({"detail": f"unknown workflow {body.workflow!r}"}, 422)
        run, created = await db().start_run(body.workflow, body.input, body.idempotency_key)
        if not created:
            response.status_code = 200
        return run

    @app.get("/api/runs")
    async def list_runs(
        status: RunStatus | None = None,
        workflow: str | None = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> list[dict[str, Any]]:
        return await db().list_runs(status, workflow, limit)

    @app.get("/api/runs/{run_id}")
    async def get_run(run_id: UUID) -> dict[str, Any]:
        run = await db().get_run(run_id)
        return {**run, "pending_activities": await db().pending_activities(run_id)}

    @app.get("/api/runs/{run_id}/history")
    async def history(run_id: UUID) -> list[dict[str, Any]]:
        await db().get_run(run_id)
        return [
            {"seq": e.seq, "type": e.type, "payload": e.payload, "at": e.at}
            for e in await db().history(run_id)
        ]

    @app.post("/api/runs/{run_id}/signals", status_code=202)
    async def signal(run_id: UUID, body: SendSignal) -> dict[str, str]:
        await db().signal(run_id, body.name, body.payload)
        return {"status": "accepted"}

    @app.post("/api/runs/{run_id}/cancel", status_code=202)
    async def cancel(run_id: UUID, body: CancelRun) -> dict[str, str]:
        await db().cancel(run_id, body.reason)
        return {"status": "accepted"}

    return app
