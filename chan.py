#!/usr/bin/env python3
"""Go-style channels for Python. Zero dependencies."""
import threading, queue, sys

class Chan:
    def __init__(self, buffer=0):
        self._q = queue.Queue(maxsize=buffer)
        self._closed = False
        self._lock = threading.Lock()

    def send(self, value):
        if self._closed: raise ValueError("send on closed channel")
        self._q.put(value)

    def recv(self, timeout=None):
        try:
            return self._q.get(timeout=timeout)
        except queue.Empty:
            if self._closed: raise StopIteration
            raise TimeoutError

    def close(self):
        with self._lock:
            self._closed = True

    @property
    def closed(self):
        return self._closed and self._q.empty()

    def __iter__(self):
        while True:
            try:
                yield self._q.get(timeout=0.1)
            except queue.Empty:
                if self._closed and self._q.empty():
                    break

    def __len__(self):
        return self._q.qsize()

def select(*chans, timeout=None):
    start = __import__("time").time()
    while True:
        for i, ch in enumerate(chans):
            try:
                val = ch._q.get_nowait()
                return i, val
            except queue.Empty:
                pass
        if timeout is not None and __import__("time").time() - start > timeout:
            return -1, None
        __import__("time").sleep(0.001)

def go(fn, *args, **kwargs):
    t = threading.Thread(target=fn, args=args, kwargs=kwargs, daemon=True)
    t.start()
    return t

if __name__ == "__main__":
    ch = Chan(10)
    def producer():
        for i in range(5):
            ch.send(i)
        ch.close()
    go(producer)
    for val in ch:
        print(f"Received: {val}")
