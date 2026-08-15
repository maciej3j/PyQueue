from collections.abc import Callable
from enum import Enum
from typing import Any
from uuid import uuid7


class JobStatus(Enum):
    PENDING = 0
    RUNNING = 1
    COMPLETED = 2
    FAILED = 3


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
