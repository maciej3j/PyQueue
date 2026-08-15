from threading import Thread

from pyqueue.job import JobStatus
from pyqueue.job_queue import JobQueue


class Worker:
    def __init__(self, queue: JobQueue) -> None:
        self.queue = queue
        self._thread: Thread | None = None

    def start(self):
        self._thread = Thread(target=self._process_jobs)
        self._thread.start()

    def _process_jobs(self):
        while True:
            job = self.queue.get_next_job()
            if job is None:
                return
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
