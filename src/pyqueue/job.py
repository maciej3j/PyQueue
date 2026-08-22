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
        self.id = uuid7()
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


class Future:
    def __init__(self, job: Job):
        self._job = job

    @property
    def status(self) -> JobStatus:
        return self._job.status

    def result(self, timeout: float | None = None) -> Any:
        finished = self._job.wait(timeout)
        if not finished:
            raise TimeoutError
        if self._job.status == JobStatus.FAILED:
            if self._job.error is None:
                raise RuntimeError(f"Job failed without an error: {self._job.error}")
            raise self._job.error
        if self._job.status == JobStatus.CANCELLED:
            raise JobCancelledError
        return self._job.result

    def cancel(self) -> bool:
        if self._job.status != JobStatus.PENDING:
            return False

        self._job.request_cancel()
        return True

    def done(self) -> bool:
        return self._job.status in (
            JobStatus.CANCELLED,
            JobStatus.FAILED,
            JobStatus.COMPLETED,
        )
