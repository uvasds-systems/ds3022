"""
Arguing Threads: Two threads, one process, shared memory.

Both threads read and write the same module-level variables. Each one can
see what the other has done, because threads share the process's memory.
A Lock keeps them from writing at the same moment, and an Event tells both
threads when to stop.
"""

import threading
import time

RUN_SECONDS = 30

# Shared state: both threads see these same objects.
shared = {
    "counter": 0,          # incremented by the producer
    "last_message": "",    # written by the producer, read by the watcher
    "watcher_seen": 0,     # written by the watcher, read by the producer
}
lock = threading.Lock()
stop_event = threading.Event()


def producer():
    """Every 2 seconds, bump the counter and leave a message."""
    while not stop_event.is_set():
        with lock:
            shared["counter"] += 1
            shared["last_message"] = f"producer wrote #{shared['counter']}"
            seen = shared["watcher_seen"]
        print(f"[producer] counter={shared['counter']}  (watcher has seen {seen})")
        time.sleep(2)
    print("[producer] stopping")


def watcher():
    """Every 3 seconds, read what the producer left and record that it was seen."""
    while not stop_event.is_set():
        with lock:
            message = shared["last_message"]
            shared["watcher_seen"] = shared["counter"]
        print(f"[watcher]  read: '{message}'")
        time.sleep(3)
    print("[watcher]  stopping")


def main():
    pass


if __name__ == "__main__":
    main()
