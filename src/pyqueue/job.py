from collections.abc import Callable
from enum import Enum
from threading import Event
from typing import Any
from uuid import uuid7


class JobStatus(Enum):
    PENDING = 0
    RUNNING = 1
    COMPLETED = 2
    FAILED = 3
    CANCELLED = 4


class JobCancelledError(Exception):
    pass


class Job:
    def __init__(
        self,
        func: Callable[..., Any],
        *args,
        **kwargs,
    ):
        # self.id = uuid7()
        self.func = func
        self.status: JobStatus = JobStatus.PENDING
        self.args: tuple[Any, ...] = args
        self.kwargs: dict[str, Any] = kwargs
        self.result: Any | None = None
        self.error: Exception | None = None
        self._done = Event()
        self._cancel_requested = Event()

    def mark_done(self) -> None:
        self._done.set()

    def wait(self, timeout: float | None = None) -> bool:
        return self._done.wait(timeout)

    def request_cancel(self) -> None:
        self._cancel_requested.set()

    def is_cancel_requested(self) -> bool:
        return self._cancel_requested.is_set()
