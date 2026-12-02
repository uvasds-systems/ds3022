# Threads vs. Processes in Python

Python can run more than one task at a time in two main ways: several **threads** inside one process, or several separate **processes**. The right choice depends on what the tasks spend their time doing and how much data they need to share.

`main.py` is a small demonstration of threads. Two threads read and write the same `shared` dict, a `Lock` keeps their updates from overlapping, and an `Event` tells both of them when to stop.

```bash
python3 main.py
```

It runs for 30 seconds. You'll see the producer and the watcher each reading what the other one wrote.

## Key Concepts

- Isolation
- Shared state
- Blocking
- I/O-bound vs. CPU-bound
- Concurrency vs. parallelism
- The GIL
- Locks and race conditions

## Processes and Threads

A **process** is a running program. It has its own memory, its own Python interpreter, and its own copy of every variable. The operating system keeps processes **isolated** from each other: one process can't read or change another's memory.

A **thread** runs inside a process. Every thread in a process shares that process's memory, so the threads work on the same **shared state**: a change one thread makes is visible to the others right away. In `main.py`, the producer increments `shared["counter"]` and the watcher reads the new value with no copying or messaging.

Every other difference between threads and processes comes from this one. Shared memory makes threads cheap and lets them communicate easily, but they can also corrupt each other's data. Separate memory makes processes safe, but they cost more to start and have to send data to each other explicitly.

## Blocking: I/O-Bound vs. CPU-Bound

A task **blocks** when it stops and waits for something outside the program: a reply from a server, a read from disk, a message from Kafka, or the end of a `time.sleep()`. While it's blocked, it isn't using the CPU.

- **I/O-bound** work spends most of its time blocked. Calling APIs, reading a WebSocket, and querying Redis are I/O-bound.
- **CPU-bound** work spends most of its time computing. Number crunching, parsing large files, and image processing are CPU-bound.

Which kind of work a task does decides whether threads will help it.

## Concurrency vs. Parallelism

- **Concurrency** means several tasks are in progress during the same stretch of time. They don't have to be running at the same instant: one CPU core can switch between tasks, running one while another is blocked.
- **Parallelism** means several tasks are running at the same instant, on separate CPU cores.

For example, one cook making three dishes is concurrent. They chop vegetables while the water boils, then stir the sauce while the pasta cooks. Three cooks each making one dish is parallel.

I/O-bound work gets faster with concurrency alone, because there's waiting time to fill with other work. CPU-bound work has no waiting to fill, so it only gets faster with parallelism.

## The GIL

In standard Python, the **Global Interpreter Lock (GIL)** lets only one thread run Python code at a time. A thread releases the GIL while it's blocked, so another thread can run in the meantime.

The GIL decides which approach gives you what:

| Approach | Concurrent | Parallel |
|---|---|---|
| Threads (with the GIL) | Yes | No |
| `asyncio` | Yes | No |
| Processes | Yes | Yes |

- **I/O-bound work:** threads help. While one thread waits on the network, another one runs.
- **CPU-bound work:** threads don't help. Only one thread computes at a time, so four threads doing math take about as long as one. Use processes instead. Each process has its own interpreter and its own GIL, so processes really do run in parallel on separate cores.

Python 3.13 and later also ship an optional "free-threaded" build without the GIL. It isn't the default yet, and some libraries don't support it. Assume the GIL is there unless you've deliberately installed the free-threaded build.

## Locks and Race Conditions

Shared state has a cost. A **race condition** happens when two threads change the same data at the same time, and the result depends on which one happens to run first. Even `counter += 1` isn't safe: it reads the value, adds one, and writes the result back, and another thread can run in between those steps. If two threads both read 5, both write 6, and one increment is lost.

A **lock** prevents this. Only one thread can hold a lock at a time, so the code inside a `with lock:` block runs without interruption from other threads that use the same lock. `main.py` holds the lock while it reads and writes `shared`, and releases it before it prints or sleeps, so no thread holds the lock while it's blocked.

Processes don't need locks for their own variables, because they share no memory.

## Pros and Cons

| Aspect | Threads | Processes |
|---|---|---|
| Memory | Shared; any thread can read or write the same objects | Separate; each process has its own copy |
| Communication | Direct, through shared variables | Explicit, through queues, pipes, sockets, files, or an external store (Kafka, Redis) |
| Startup Cost | Low (milliseconds or less) | Higher (a new interpreter, plus re-importing modules) |
| Memory Use | Low; one copy of everything | Higher; each process holds its own copy |
| CPU Parallelism | No, under the GIL | Yes, across cores |
| I/O Concurrency | Yes | Yes |
| Safety | Race conditions are possible; you need locks | Isolated; one process can't corrupt another's memory |
| Failure | A crash in one thread can take down the whole process | A crash in one process leaves the others running |
| Debugging | Harder; bugs depend on timing and can be hard to reproduce | Easier to reason about, but harder to trace across processes |

## When to Use Which

**Use threads when:**
- The work is I/O-bound: HTTP calls, WebSocket reads, database or Redis calls, file I/O.
- The tasks need to share state cheaply, like a cache, counters, or a flag.
- You want something lightweight running in the background, like a heartbeat, a watcher, or a timer.

**Use processes when:**
- The work is CPU-bound and needs more than one core.
- You want isolation, so one task crashing or leaking memory can't affect the others.

**Use `asyncio` when:**
- You have many I/O-bound tasks, hundreds or thousands of connections, and the libraries you use support async. A single thread switches between tasks whenever one of them blocks, and since only one task runs at a time, most state needs no locks.

## In This Project

The DP3 stack uses both approaches.

**Between services, processes.** The producer and the consumer each run in their own container, which is an isolated process. They share no memory. They communicate only through Kafka topics, and they keep shared state in Redis. That isolation is why each service can be restarted or scaled on its own.

**Within the consumer, threads.** The consumer runs four threads in one process: the main detection loop, a reporter, an alert sender, and a note parser. All four are I/O-bound and usually blocked on Kafka, Redis, or HTTP, so concurrency is enough and parallelism isn't needed. Running the slow LLM and grader calls in their own threads keeps them from stalling the main loop. See [`../consumer/README.md`](../consumer/README.md) for details.

## Standard Library Tools

| Need | Module |
|---|---|
| Threads | `threading`, or `concurrent.futures.ThreadPoolExecutor` |
| Processes | `multiprocessing`, or `concurrent.futures.ProcessPoolExecutor` |
| Async I/O | `asyncio` |
| Thread-safe Handoff | `queue.Queue` |
| Process-safe Handoff | `multiprocessing.Queue` |

`concurrent.futures` is usually the simplest place to start. `ThreadPoolExecutor` and `ProcessPoolExecutor` have the same interface, so you can switch between threads and processes by changing one line.
