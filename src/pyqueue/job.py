from collections.abc import Callable
from enum import Enum
from threading import Event, Lock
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
        self.args: tuple[Any, ...] = args
        self.kwargs: dict[str, Any] = kwargs

        self.result: Any | None = None
        self.error: Exception | None = None

        self._done = Event()
        self._state_lock = Lock()
        self._status: JobStatus = JobStatus.PENDING

    @property
    def status(self) -> JobStatus:
        with self._state_lock:
            return self._status

    def try_start(self) -> bool:
        with self._state_lock:
            if self._status != JobStatus.PENDING:
                return False
            self._status = JobStatus.RUNNING
            return True

    def complete(self, result: Any) -> None:
        with self._state_lock:
            if self._status != JobStatus.RUNNING:
                raise RuntimeError(f"Cannot complete job with status: {self._status}")
            self.result = result
            self._status = JobStatus.COMPLETED
            self._done.set()

    def cancel(self) -> bool:
        with self._state_lock:
            if self._status != JobStatus.PENDING:
                return False
            self._status = JobStatus.CANCELLED
            self._done.set()
            return True

    def fail(self, error: Exception) -> None:
        with self._state_lock:
            if self._status != JobStatus.RUNNING:
                raise RuntimeError(f"Cannot fail job with status: {self._status}")

            self.error = error
            self._status = JobStatus.FAILED
            self._done.set()

    def wait(self, timeout: float | None = None) -> bool:
        return self._done.wait(timeout)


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
        return self._job.cancel()

    def done(self) -> bool:
        return self._job.status in (
            JobStatus.CANCELLED,
            JobStatus.FAILED,
            JobStatus.COMPLETED,
        )
