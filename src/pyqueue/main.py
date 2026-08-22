import time

from pyqueue.job_queue import JobQueue
from pyqueue.worker import WorkerPool


def add(a: int, b: int) -> int:
    time.sleep(1)
    return a + b


start = time.monotonic()
queue = JobQueue()
pool = WorkerPool(queue, workers=4)
pool.start()

futures = [queue.submit(add, i, i + 1) for i in range(8)]

for future in futures:
    print(future.result())
queue.shutdown()
pool.join()
end = time.monotonic() - start
print("Czas:", end)
