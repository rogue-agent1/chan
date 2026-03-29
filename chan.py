#!/usr/bin/env python3
"""Go-style channels for thread communication."""
import threading, queue

class Chan:
    def __init__(self, capacity: int = 0):
        self._q = queue.Queue(maxsize=max(capacity, 1))
        self._closed = False
        self._lock = threading.Lock()

    def send(self, value, timeout=5.0):
        with self._lock:
            if self._closed:
                raise ValueError("send on closed channel")
        self._q.put(value, timeout=timeout)

    def recv(self, timeout=5.0):
        try:
            return self._q.get(timeout=timeout), True
        except queue.Empty:
            return None, False

    def close(self):
        with self._lock:
            self._closed = True

    def __iter__(self):
        while True:
            val, ok = self.recv(timeout=0.5)
            if not ok:
                with self._lock:
                    if self._closed and self._q.empty():
                        break
                continue
            yield val

def select(*cases):
    """Simple select: try each (chan, op) and return first ready."""
    for ch, op in cases:
        if op == "recv":
            val, ok = ch.recv(timeout=0.01)
            if ok:
                return ch, val
    return None, None

def test():
    ch = Chan(5)
    ch.send(1)
    ch.send(2)
    v, ok = ch.recv()
    assert v == 1 and ok
    v2, ok2 = ch.recv()
    assert v2 == 2 and ok2
    # Iter
    ch2 = Chan(3)
    for i in range(3):
        ch2.send(i)
    ch2.close()
    vals = list(ch2)
    assert vals == [0, 1, 2]
    # Closed send
    ch3 = Chan(1)
    ch3.close()
    try:
        ch3.send(1)
        assert False
    except ValueError:
        pass
    # Select
    ch4 = Chan(1)
    ch5 = Chan(1)
    ch4.send(42)
    selected, val = select((ch4, "recv"), (ch5, "recv"))
    assert selected is ch4 and val == 42
    print("  chan: ALL TESTS PASSED")

if __name__ == "__main__":
    test()
