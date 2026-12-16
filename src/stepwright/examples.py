"""Demo workflows. The activities simulate flaky external services, so no keys are needed."""

import asyncio
import random
from datetime import timedelta
from typing import Any

from . import (
    ActivityContext,
    ActivityError,
    ActivityOptions,
    Context,
    NonRetryableError,
    Registry,
    Saga,
    SignalTimeout,
    WorkflowCancelled,
)

registry = Registry()
APPROVAL_THRESHOLD = 1000
QUICK = ActivityOptions(max_attempts=5, initial_interval=0.2)


@registry.activity
async def reserve_stock(ctx: ActivityContext, *, sku: str, quantity: int) -> str:
    await asyncio.sleep(0.2)
    if sku == "sold-out":
        raise NonRetryableError("no stock left")
    return f"res-{ctx.run_id.hex[:8]}-{ctx.command_id}"


@registry.activity
async def release_stock(ctx: ActivityContext, *, reservation: str) -> None:
    await asyncio.sleep(0.1)


@registry.activity
async def charge_card(ctx: ActivityContext, *, customer: str, amount: float) -> str:
    """A flaky gateway: about a third of the attempts fail and get retried."""
    await asyncio.sleep(0.3)
    if random.random() < 0.33:
        raise ConnectionError("payment gateway timed out")
    if customer == "declined":
        raise NonRetryableError("card declined")
    # A real gateway would receive ctx.idempotency_key so that retries never double-charge.
    return f"ch-{ctx.idempotency_key[:8]}"


@registry.activity
async def refund_card(ctx: ActivityContext, *, charge: str) -> None:
    await asyncio.sleep(0.2)


@registry.activity
async def ship_order(ctx: ActivityContext, *, reservations: list[str]) -> str:
    await asyncio.sleep(0.4)
    return f"track-{ctx.run_id.hex[:10]}"


@registry.activity
async def recall_shipment(ctx: ActivityContext, *, tracking: str) -> None:
    await asyncio.sleep(0.1)


@registry.activity
async def send_email(ctx: ActivityContext, *, to: str, template: str) -> None:
    await asyncio.sleep(0.1)


@registry.workflow
async def order_fulfilment(ctx: Context, order: dict[str, Any]) -> dict[str, Any]:
    """Reserve, approve if large, charge and ship; undo everything if any step fails."""
    saga = Saga(ctx)
    customer, items = order["customer"], order["items"]
    total = sum(i["price"] * i["quantity"] for i in items)
    try:
        # All reservations run in parallel. Each one is settled before giving up, so
        # that whatever did succeed is undone.
        pending = [
            ctx.activity(reserve_stock, sku=i["sku"], quantity=i["quantity"], options=QUICK)
            for i in items
        ]
        reservations: list[str] = []
        failure: Exception | None = None
        for reservation in pending:
            try:
                reservations.append(
                    await saga.step(reservation, undo=release_stock, arg="reservation")
                )
            except (ActivityError, WorkflowCancelled) as exc:
                failure = exc
        if failure:
            raise failure

        if total >= APPROVAL_THRESHOLD:
            decision = await ctx.wait_signal("approval", timeout=timedelta(hours=24))
            if not decision.get("approved"):
                raise ActivityError("approval", "rejected by reviewer")

        charge = await saga.step(
            ctx.activity(charge_card, customer=customer, amount=total, options=QUICK),
            undo=refund_card,
            arg="charge",
        )
        tracking = await saga.step(
            ctx.activity(ship_order, reservations=reservations, options=QUICK),
            undo=recall_shipment,
            arg="tracking",
        )
    except (ActivityError, SignalTimeout, WorkflowCancelled):
        await saga.rollback()
        await ctx.activity(send_email, to=customer, template="order_cancelled", options=QUICK)
        raise
    await ctx.activity(send_email, to=customer, template="order_shipped", options=QUICK)
    return {"total": total, "charge": charge, "tracking": tracking}


@registry.workflow
async def trial_onboarding(ctx: Context, trial: dict[str, Any]) -> dict[str, Any]:
    """Nudge a trial user on a schedule until they upgrade or the trial runs out."""
    user = trial["user"]
    pause = float(trial.get("nudge_every_seconds", 86_400))
    await ctx.activity(send_email, to=user, template="welcome", options=QUICK)
    for nudge in range(1, 4):
        try:
            plan = await ctx.wait_signal("upgraded", timeout=pause)
            await ctx.activity(send_email, to=user, template="thank_you", options=QUICK)
            return {"converted": True, "plan": plan, "nudges": nudge - 1}
        except SignalTimeout:
            await ctx.activity(send_email, to=user, template=f"nudge_{nudge}", options=QUICK)
    return {"converted": False, "nudges": 3}
