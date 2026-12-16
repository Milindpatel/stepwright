import json
from pathlib import Path

import httpx
import pytest

from stepwright import examples
from stepwright.api import create_app
from stepwright.cli import check_history, dump_history, replay_files

from .conftest import running, until_closed, until_event

HISTORIES = sorted(Path(__file__).parent.glob("histories/*.json"))
ORDER = {"customer": "ada@example.com", "items": [{"sku": "lamp", "quantity": 2, "price": 40}]}
BIG = {"customer": "ada@example.com", "items": [{"sku": "desk", "quantity": 3, "price": 500}]}


@pytest.fixture
async def client(store):
    transport = httpx.ASGITransport(create_app(examples.registry, store=store))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def start(client, input, workflow="order_fulfilment", **extra):
    response = await client.post("/api/runs", json={"workflow": workflow, "input": input, **extra})
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def test_order_ships(client, store, monkeypatch):
    monkeypatch.setattr(examples.random, "random", lambda: 1.0)
    run_id = await start(client, ORDER)
    async with running(store, examples.registry):
        await until_closed(store, run_id)
    body = (await client.get(f"/api/runs/{run_id}")).json()
    assert body["status"] == "completed"
    assert body["result"]["total"] == 80
    history = (await client.get(f"/api/runs/{run_id}/history")).json()
    assert history[-1]["type"] == "run_completed"
    # What the API exports is what `stepwright replay` consumes.
    document = dump_history("order_fulfilment", run_id, await store.history(run_id))
    check_history(examples.registry, json.loads(json.dumps(document)))


async def test_rejected_large_order_releases_stock(client, store):
    run_id = await start(client, BIG)
    async with running(store, examples.registry):
        await until_event(store, run_id, "timer_started")
        signal = {"name": "approval", "payload": {"approved": False}}
        response = await client.post(f"/api/runs/{run_id}/signals", json=signal)
        assert response.status_code == 202
        assert (await until_closed(store, run_id))["status"] == "failed"
    names = [e.payload["name"] for e in await store.history(run_id) if "name" in e.payload]
    assert "release_stock" in names and "charge_card" not in names


async def test_partial_reservation_failure_undoes_only_what_succeeded(client, store):
    items = [{"sku": s, "quantity": 1, "price": 5} for s in ("lamp", "sold-out", "chair")]
    run_id = await start(client, {"customer": "ada@example.com", "items": items})
    async with running(store, examples.registry):
        await until_closed(store, run_id)
    scheduled = [
        e.payload["name"] for e in await store.history(run_id) if e.type == "activity_scheduled"
    ]
    assert scheduled.count("release_stock") == 2


async def test_trial_nudges_until_upgrade(client, store):
    trial = {"user": "bob@example.com", "nudge_every_seconds": 0.3}
    run_id = await start(client, trial, "trial_onboarding")
    async with running(store, examples.registry):
        await until_event(store, run_id, "timer_fired")
        signal = {"name": "upgraded", "payload": "pro"}
        await client.post(f"/api/runs/{run_id}/signals", json=signal)
        result = (await until_closed(store, run_id))["result"]
    assert result["converted"] is True and result["plan"] == "pro"


async def test_idempotent_start_and_errors(client):
    body = {"workflow": "order_fulfilment", "input": ORDER, "idempotency_key": "order-1"}
    first = await client.post("/api/runs", json=body)
    second = await client.post("/api/runs", json=body)
    assert (first.status_code, second.status_code) == (201, 200)
    assert first.json()["id"] == second.json()["id"]
    assert (await client.post("/api/runs", json={**body, "input": BIG})).status_code == 409
    assert (await client.post("/api/runs", json={"workflow": "nope"})).status_code == 422
    nul = {"workflow": "order_fulfilment", "input": {"x": "\x00"}}
    assert (await client.post("/api/runs", json=nul)).status_code == 422
    missing = "00000000-0000-0000-0000-000000000000"
    assert (await client.get(f"/api/runs/{missing}")).status_code == 404
    assert (await client.get(f"/api/runs/{missing}/history")).status_code == 404
    assert (await client.post(f"/api/runs/{missing}/cancel", json={})).status_code == 404


async def test_listing_stats_health_and_dashboard(client):
    await start(client, ORDER)
    await start(client, {"user": "bob"}, "trial_onboarding")
    runs = (await client.get("/api/runs", params={"workflow": "trial_onboarding"})).json()
    assert [r["workflow"] for r in runs] == ["trial_onboarding"]
    assert (await client.get("/api/stats")).json()["running"] == 2
    assert len((await client.get("/api/workflows")).json()) == 2
    assert (await client.get("/healthz")).json() == {"status": "ok"}
    assert "Stepwright" in (await client.get("/")).text
    assert (await client.get("/api/runs", params={"limit": 0})).status_code == 422


def test_recorded_histories_still_replay():
    """The check you would run in your own CI before deploying workflow changes."""
    assert HISTORIES
    assert replay_files(examples.registry, HISTORIES) == 0


def test_replay_reports_incompatible_history(tmp_path, capsys):
    document = json.loads(HISTORIES[0].read_text())
    scheduled = next(e for e in document["events"] if e["type"] == "activity_scheduled")
    scheduled["payload"]["name"] = "something_else"
    (tmp_path / "old.json").write_text(json.dumps(document))
    assert replay_files(examples.registry, [tmp_path / "old.json"]) == 1
    assert "BROKEN" in capsys.readouterr().out
