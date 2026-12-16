"""Maps names to workflow and activity functions."""

from collections.abc import Awaitable, Callable, Coroutine
from inspect import iscoroutinefunction
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .workflow import Context

type WorkflowFn = Callable[["Context", Any], Coroutine[Any, Any, Any]]
type ActivityFn = Callable[..., Awaitable[Any]]


class Registry:
    def __init__(self) -> None:
        self.workflows: dict[str, WorkflowFn] = {}
        self.activities: dict[str, ActivityFn] = {}

    def workflow(self, fn: WorkflowFn) -> WorkflowFn:
        self._add(self.workflows, fn)
        return fn

    def activity(self, fn: ActivityFn) -> ActivityFn:
        self._add(self.activities, fn)
        return fn

    @staticmethod
    def _add(table: dict[str, Any], fn: Any) -> None:
        if not iscoroutinefunction(fn):
            raise TypeError(f"{fn.__name__!r} must be an async function")
        if fn.__name__ in table:
            raise ValueError(f"{fn.__name__!r} is already registered")
        table[fn.__name__] = fn
