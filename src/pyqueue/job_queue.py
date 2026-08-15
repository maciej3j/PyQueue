from collections.abc import Callable
from queue import Queue
from typing import Any
from uuid import UUID

from pyqueue.job import Job, JobStatus


class JobQueue:
    def __init__(self) -> None:
        self._fifo: Queue[Job] = Queue()
        self._repo_of_jobs: dict[UUID, Job] = {}

    def submit(self, func: Callable[..., Any], *args, **kwargs) -> UUID:
        newjob = Job(func, *args, **kwargs)
        self._repo_of_jobs[newjob.id] = newjob
        self._fifo.put(newjob)
        return newjob.id

    def get_job(self, job_id: UUID) -> Job | None:
        return self._repo_of_jobs.get(job_id)

    def status(self, job_id: UUID) -> JobStatus | None:
        if job := self._repo_of_jobs.get(job_id):
            return job.status
