import time
from pyqueue.job_queue import JobQueue
from pyqueue.worker import Worker


def add(a: int, b: int) -> int:
    return a + b


def kaboom():
    raise RuntimeError("I am exploding hahaha")


def slowjob():
    time.sleep(3)
    return 42


queue = JobQueue()
worker = Worker(queue)

worker.start()
# job1 = queue.submit(add, 10, 20)
job2 = queue.submit(slowjob)

try:
    print(queue.result(job2, timeout=1))
except TimeoutError:
    print("Too slow")


print("Im no longer waiting")
print(queue.result(job2))

queue.shutdown()
