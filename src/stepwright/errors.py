"""Exceptions, grouped by who is expected to handle them."""


class ActivityError(Exception):
    """Raised inside a workflow when an activity has failed for good."""

    def __init__(self, activity: str, message: str) -> None:
        super().__init__(f"{activity}: {message}")
        self.activity = activity
        self.message = message


class SignalTimeout(Exception):
    """Raised inside a workflow when wait_signal() runs out of time."""


class WorkflowCancelled(Exception):
    """Raised inside a workflow, once, when cancellation is requested."""


class NonRetryableError(Exception):
    """Raise from an activity to fail immediately instead of retrying."""


class WorkflowTaskError(Exception):
    """The workflow *code* is broken. The run is parked, not failed, until a fix ships."""


class NonDeterminismError(WorkflowTaskError):
    """Replaying the code produced different commands from the recorded history."""


class RunNotFound(Exception):
    pass


class RunClosed(Exception):
    """The operation needs a running workflow."""


class IdempotencyConflict(Exception):
    """An idempotency key was reused with a different workflow or input."""
