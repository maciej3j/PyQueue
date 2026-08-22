from threading import Thread

from pyqueue.job import JobStatus
from pyqueue.job_queue import JobQueue


class Worker:
    def __init__(self, queue: JobQueue, name: str) -> None:
        self.queue = queue
        self._thread: Thread | None = None
        self._started: bool = False
        self._name = name

    def start(self):
        if not self._started:
            self._thread = Thread(target=self._process_jobs, name=self._name)
            self._thread.start()
            self._started = True

    def _process_jobs(self):
        while True:
            job = self.queue.get_next_job()
            if job is None:
                return
            try:
                if job.is_cancel_requested():
                    job.status = JobStatus.CANCELLED
                    continue

                job.status = JobStatus.RUNNING
                try:
                    job.result = job.func(*job.args, **job.kwargs)
                    job.status = JobStatus.COMPLETED
                except Exception as err:  # noqa
                    job.status = JobStatus.FAILED
                    job.error = err
            finally:
                job.mark_done()
                self.queue.mark_job_done()

    def join(self) -> None:
        if self._thread is not None:
            self._thread.join()


class WorkerPool:
    def __init__(self, queue: JobQueue, workers: int = 1):
        if workers < 1:
            raise ValueError(f"Workers must be greater than 0, got: {workers}")
        self._queue = queue
        self._workers = [Worker(queue, f"worker-{i}") for i in range(workers)]

    def start(self) -> None:
        for worker in self._workers:
            worker.start()

    def join(self):
        for worker in self._workers:
            worker.join()
