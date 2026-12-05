"""Bounded asynchronous inference with retained, idempotent results."""

from dataclasses import dataclass
from queue import Full, Queue
from threading import Lock, Thread
from time import monotonic


@dataclass
class Job:
    fingerprint: bytes
    expires: float
    status: int = 202
    result: bytes = b"{}"


class Jobs:
    def __init__(self, predict, *, backlog=4, retained=16, ttl=60):
        self.predict = predict
        self.queue = Queue(maxsize=backlog)
        self.retained = retained
        self.ttl = ttl
        self.entries = {}
        self.lock = Lock()
        Thread(target=self.run, daemon=True).start()

    def prune(self):
        now = monotonic()
        for key in [key for key, job in self.entries.items() if job.expires <= now]:
            del self.entries[key]

    def submit(self, key, fingerprint, model, ids, inputs):
        with self.lock:
            self.prune()
            job = self.entries.get(key)
            if job is not None:
                if job.fingerprint != fingerprint:
                    return 409, b"{}"
                return job.status, job.result
            if len(self.entries) >= self.retained:
                return 429, b"{}"
            job = Job(fingerprint, monotonic() + self.ttl)
            try:
                self.queue.put_nowait((key, job, model, ids, inputs))
            except Full:
                return 429, b"{}"
            self.entries[key] = job
            return 202, b"{}"

    def get(self, key):
        with self.lock:
            self.prune()
            job = self.entries.get(key)
            return (job.status, job.result) if job is not None else (404, b"{}")

    def run(self):
        while True:
            key, job, model, ids, inputs = self.queue.get()
            try:
                if job.expires > monotonic():
                    status, result = 200, self.predict(model, ids, inputs)
                else:
                    status, result = 410, b"{}"
            except Exception as error:  # noqa: BLE001 - isolate provider failures to one job
                print(f"Queued inference failed: {type(error).__name__}", flush=True)
                status, result = 500, b"{}"
            with self.lock:
                if self.entries.get(key) is job:
                    job.status, job.result = status, result
            self.queue.task_done()
