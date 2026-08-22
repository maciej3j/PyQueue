from collections.abc import Callable
from queue import Queue, ShutDown
from typing import Any
from uuid import UUID

from pyqueue.job import Future, Job


class JobQueue:
    def __init__(self) -> None:
        self._fifo: Queue[Job] = Queue()
        self._repo_of_jobs: dict[UUID, Job] = {}

    def submit(self, func: Callable[..., Any], *args, **kwargs) -> Future:
        job = Job(func, *args, **kwargs)
        self._repo_of_jobs[job.id] = job
        self._fifo.put(job)
        return Future(job)

    def get_job(self, job_id: UUID) -> Job | None:
        return self._repo_of_jobs.get(job_id)

    def get_next_job(self) -> Job | None:
        try:
            return self._fifo.get()
        except ShutDown:
            return None

    def wait_until_all_done(self) -> None:
        self._fifo.join()

    def mark_job_done(self) -> None:
        self._fifo.task_done()

    def shutdown(self) -> None:
        self._fifo.shutdown()
