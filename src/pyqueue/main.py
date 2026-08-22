import time
from threading import current_thread

from pyqueue.job_queue import JobQueue
from pyqueue.worker import WorkerPool


def add(a: int, b: int) -> int:
    print(f"{current_thread().name}: starting {a} + {b}")
    time.sleep(1)
    print(f"{current_thread().name}: finished {a} + {b}")
    return a + b


start = time.monotonic()
queue = JobQueue()
pool = WorkerPool(queue, workers=4)
pool.start()

jobs = [queue.submit(add, i, i + 1) for i in range(8)]

for job in jobs:
    print(queue.result(job))
queue.shutdown()
pool.join()
end = time.monotonic() - start
print("Czas:", end)
