#!/usr/bin/env python3
"""Thread pool with futures."""
import threading, queue, time

class Future:
    def __init__(self):
        self._result = None; self._error = None; self._done = threading.Event()
    def set_result(self, val): self._result = val; self._done.set()
    def set_error(self, err): self._error = err; self._done.set()
    def result(self, timeout=None):
        self._done.wait(timeout)
        if self._error: raise self._error
        return self._result
    @property
    def done(self): return self._done.is_set()

class ThreadPool:
    def __init__(self, workers=4):
        self._queue = queue.Queue()
        self._workers = []
        for _ in range(workers):
            t = threading.Thread(target=self._worker, daemon=True)
            t.start()
            self._workers.append(t)

    def _worker(self):
        while True:
            item = self._queue.get()
            if item is None: break
            fn, args, kwargs, future = item
            try: future.set_result(fn(*args, **kwargs))
            except Exception as e: future.set_error(e)

    def submit(self, fn, *args, **kwargs):
        f = Future()
        self._queue.put((fn, args, kwargs, f))
        return f

    def map(self, fn, iterable):
        futures = [self.submit(fn, item) for item in iterable]
        return [f.result() for f in futures]

    def shutdown(self):
        for _ in self._workers: self._queue.put(None)
        for t in self._workers: t.join()

if __name__ == "__main__":
    pool = ThreadPool(2)
    futures = [pool.submit(lambda x: x**2, i) for i in range(5)]
    print([f.result() for f in futures])
    pool.shutdown()

def test():
    pool = ThreadPool(2)
    # Submit
    f = pool.submit(lambda x: x * 2, 21)
    assert f.result() == 42
    assert f.done
    # Map
    results = pool.map(lambda x: x**2, [1, 2, 3, 4])
    assert results == [1, 4, 9, 16]
    # Error
    f2 = pool.submit(lambda: 1/0)
    try: f2.result(); assert False
    except ZeroDivisionError: pass
    pool.shutdown()
    print("  thread_pool2: ALL TESTS PASSED")
