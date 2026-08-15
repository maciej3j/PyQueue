from pyqueue.job_queue import JobQueue


def add(a: int, b: int) -> int:
    return a + b


queue = JobQueue()

job_id = queue.submit(add, 10, 20)

print(job_id)
print(queue.status(job_id))
print(queue.get(job_id))
