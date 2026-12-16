"""Plain data types shared by the replay engine, the store and the workers."""

from dataclasses import asdict, dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID


class EventType(StrEnum):
    RUN_STARTED = "run_started"
    ACTIVITY_SCHEDULED = "activity_scheduled"
    ACTIVITY_COMPLETED = "activity_completed"
    ACTIVITY_FAILED = "activity_failed"
    TIMER_STARTED = "timer_started"
    TIMER_FIRED = "timer_fired"
    SIGNAL_RECEIVED = "signal_received"
    CANCEL_REQUESTED = "cancel_requested"
    MARKER_RECORDED = "marker_recorded"
    RUN_COMPLETED = "run_completed"
    RUN_FAILED = "run_failed"
    RUN_CANCELLED = "run_cancelled"


class RunStatus(StrEnum):
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class Event:
    seq: int
    type: EventType
    payload: dict[str, Any]
    at: datetime


@dataclass(frozen=True)
class ActivityOptions:
    """Retry and timeout policy. Recorded in history when the activity is scheduled."""

    max_attempts: int = 5
    initial_interval: float = 1.0
    backoff: float = 2.0
    max_interval: float = 60.0
    timeout: float = 30.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.timeout <= 0 or self.initial_interval < 0 or self.backoff < 1:
            raise ValueError("timeout must be > 0, initial_interval >= 0 and backoff >= 1")

    def delay_after(self, attempt: int) -> float:
        """Seconds to wait after the given (1-based) attempt failed."""
        # The exponent is capped so a huge attempt count cannot overflow a float.
        return min(self.initial_interval * self.backoff ** min(attempt - 1, 64), self.max_interval)

    def to_json(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ScheduleActivity:
    command_id: int
    name: str
    input: dict[str, Any]
    options: ActivityOptions


@dataclass(frozen=True)
class StartTimer:
    command_id: int
    fire_at: datetime


@dataclass(frozen=True)
class RecordMarker:
    marker: str


Command = ScheduleActivity | StartTimer | RecordMarker


@dataclass(frozen=True)
class Decision:
    """What a workflow wants to happen next, given its history so far."""

    commands: list[Command]
    status: RunStatus = RunStatus.RUNNING
    result: Any = None
    error: str | None = None


@dataclass(frozen=True)
class ActivityContext:
    run_id: UUID
    command_id: int
    attempt: int

    @property
    def idempotency_key(self) -> str:
        """Stable across retries: pass it to payment providers and the like."""
        return f"{self.run_id}:{self.command_id}"


@dataclass(frozen=True)
class ActivityTask:
    run_id: UUID
    command_id: int
    name: str
    input: dict[str, Any]
    options: ActivityOptions
    attempt: int
    lease_token: UUID


@dataclass(frozen=True)
class DecisionTask:
    run_id: UUID
    workflow: str
    lease_token: UUID
    history: list[Event]
