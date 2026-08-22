from collections.abc import Callable
from queue import Queue, ShutDown
from typing import Any
from uuid import UUID

from pyqueue.job import Job, JobCancelledError, JobStatus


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

    def result(self, job_id: UUID, timeout: float | None = None) -> Any:
        job = self.get_job(job_id)
        if job is None:
            raise ValueError(f"Job {job_id} does not exist")

        finished = job.wait(timeout)
        if not finished:
            raise TimeoutError

        if job.status == JobStatus.FAILED:
            if job.error is None:
                raise RuntimeError("Job failed without an error")
            raise job.error

        if job.status == JobStatus.CANCELLED:
            raise JobCancelledError

        return job.result

    def cancel(self, job_id: UUID) -> bool:
        job = self.get_job(job_id)
        if job is None:
            raise ValueError(f"Job {job_id} does not exist")

        if job.status == JobStatus.PENDING:
            job.request_cancel()
            return True
        elif job.status in (
            JobStatus.CANCELLED,
            JobStatus.COMPLETED,
            JobStatus.RUNNING,
            JobStatus.FAILED,
        ):
            return False

        raise RuntimeError(f"Kaboom with job {job_id}")
