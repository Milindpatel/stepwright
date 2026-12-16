"""Command line entry point: api, worker, export and replay."""

import argparse
import asyncio
import importlib
import json
import logging
import os
import signal
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import uvicorn

from .api import create_app
from .errors import RunNotFound, WorkflowTaskError
from .registry import Registry
from .replay import replay
from .store import Store
from .types import Event, EventType
from .worker import Worker

DEFAULT_DSN = "postgresql://stepwright:stepwright@localhost:5432/stepwright"


def load_registry(module: str) -> Registry:
    registry = getattr(importlib.import_module(module), "registry", None)
    if not isinstance(registry, Registry):
        raise SystemExit(f"module {module!r} must define `registry = Registry()`")
    return registry


def dump_history(workflow: str, run_id: UUID, history: list[Event]) -> dict[str, Any]:
    return {
        "workflow": workflow,
        "run_id": str(run_id),
        "events": [
            {"seq": e.seq, "type": e.type, "payload": e.payload, "at": e.at.isoformat()}
            for e in history
        ],
    }


def check_history(registry: Registry, document: dict[str, Any]) -> None:
    """Raise WorkflowTaskError if the current code cannot replay an exported history."""
    fn = registry.workflows.get(document["workflow"])
    if fn is None:
        raise WorkflowTaskError(f"workflow {document['workflow']!r} is not registered")
    events = [
        Event(e["seq"], EventType(e["type"]), e["payload"], datetime.fromisoformat(e["at"]))
        for e in document["events"]
    ]
    replay(fn, UUID(document["run_id"]), events)


async def run_worker(dsn: str, registry: Registry, concurrency: int) -> None:
    store = await Store.connect(dsn, max_size=concurrency + 5)
    try:
        await store.migrate()
        worker = Worker(store, registry, concurrency=concurrency)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, worker.stop)
        logging.info("worker started with %d workflows", len(registry.workflows))
        await worker.run()
    finally:
        await store.close()


async def export(dsn: str, run_id: UUID) -> None:
    store = await Store.connect(dsn, max_size=1)
    try:
        run = await store.get_run(run_id)
        document = dump_history(run["workflow"], run_id, await store.history(run_id))
        json.dump(document, sys.stdout, indent=2)
        print()
    finally:
        await store.close()


def replay_files(registry: Registry, paths: list[Path]) -> int:
    """Replay exported histories; returns the number that are incompatible."""
    broken = 0
    for path in paths:
        try:
            check_history(registry, json.loads(path.read_text()))
            print(f"ok      {path}")
        except WorkflowTaskError as exc:
            broken += 1
            print(f"BROKEN  {path}: {exc}")
    return broken


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="stepwright", description=__doc__)
    parser.add_argument("--app", default=os.getenv("STEPWRIGHT_APP", "stepwright.examples"))
    parser.add_argument("--dsn", default=os.getenv("DATABASE_URL", DEFAULT_DSN))
    commands = parser.add_subparsers(dest="command", required=True)
    api = commands.add_parser("api", help="serve the HTTP API and dashboard")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)
    worker = commands.add_parser("worker", help="run workflows and activities")
    worker.add_argument("--concurrency", type=int, default=10)
    exporter = commands.add_parser("export", help="print a run's history as JSON")
    exporter.add_argument("run_id", type=UUID)
    checker = commands.add_parser("replay", help="check current code against exported histories")
    checker.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.path.insert(0, os.getcwd())
    if args.command == "export":
        try:
            asyncio.run(export(args.dsn, args.run_id))
        except RunNotFound:
            raise SystemExit(f"no run {args.run_id}") from None
        return
    registry = load_registry(args.app)
    if args.command == "api":
        uvicorn.run(create_app(registry, args.dsn), host=args.host, port=args.port)
    elif args.command == "worker":
        asyncio.run(run_worker(args.dsn, registry, args.concurrency))
    elif replay_files(registry, args.files):
        raise SystemExit(1)
