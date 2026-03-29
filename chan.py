#!/usr/bin/env python3
"""chan - Go-style channels for Python threads."""
import sys, threading, collections

class Channel:
    def __init__(self, capacity=0):
        self.capacity = capacity
        self.buffer = collections.deque()
        self.lock = threading.Lock()
        self.not_empty = threading.Condition(self.lock)
        self.not_full = threading.Condition(self.lock)
        self.closed = False
        self.sent = 0
        self.received = 0

    def send(self, value):
        with self.not_full:
            if self.closed:
                raise ValueError("send on closed channel")
            if self.capacity > 0:
                while len(self.buffer) >= self.capacity:
                    self.not_full.wait()
            self.buffer.append(value)
            self.sent += 1
            self.not_empty.notify()

    def recv(self, timeout=None):
        with self.not_empty:
            while not self.buffer:
                if self.closed:
                    return None
                if not self.not_empty.wait(timeout=timeout):
                    return None
            value = self.buffer.popleft()
            self.received += 1
            self.not_full.notify()
            return value

    def close(self):
        with self.lock:
            self.closed = True
            self.not_empty.notify_all()
            self.not_full.notify_all()

    def __iter__(self):
        while True:
            v = self.recv()
            if v is None and self.closed:
                break
            yield v

def test():
    ch = Channel(capacity=3)
    ch.send(1); ch.send(2); ch.send(3)
    assert ch.recv() == 1
    assert ch.recv() == 2
    assert ch.recv() == 3
    results = []
    ch2 = Channel(capacity=1)
    def producer():
        for i in range(5):
            ch2.send(i)
        ch2.close()
    def consumer():
        for v in ch2:
            results.append(v)
    t1 = threading.Thread(target=producer)
    t2 = threading.Thread(target=consumer)
    t1.start(); t2.start()
    t1.join(); t2.join()
    assert results == [0, 1, 2, 3, 4]
    ch3 = Channel(capacity=1)
    ch3.close()
    assert ch3.recv() is None
    try:
        ch3.send(1)
        assert False
    except ValueError:
        pass
    print("All tests passed!")

if __name__ == "__main__":
    test() if "--test" in sys.argv else print("chan: Go-style channels. Use --test")
