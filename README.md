# Task Priority Queues in Celery (Redis Broker)

## Table of Contents

1. [Overview](#overview)
2. [What is a Priority Queue?](#what-is-a-priority-queue)
3. [How Celery Handles Priority](#how-celery-handles-priority)
4. [Redis as a Broker — Priority Behavior](#redis-as-a-broker--priority-behavior)
5. [How Priority Affects Scheduling](#how-priority-affects-scheduling)
6. [Priority Levels in Celery](#priority-levels-in-celery)
7. [Configuration](#configuration)
8. [Limitations & Edge Cases](#limitations--edge-cases)
9. [Redis vs RabbitMQ — Priority Comparison](#redis-vs-rabbitmq--priority-comparison)
10. [Key Takeaways](#key-takeaways)

---

## Overview

Celery is a distributed task queue library for Python. It allows applications to offload work to background workers asynchronously. In real-world systems, not all tasks are equal — some are urgent (e.g., sending a password reset email) while others are low priority (e.g., sending a weekly newsletter). **Task priority queues** allow Celery to manage this distinction.

This document covers how priority queues work in Celery specifically when using **Redis** as the message broker.

---

## What is a Priority Queue?

A standard queue follows **FIFO (First In, First Out)** — tasks are processed in the order they arrive.

```
Standard Queue:
[Task A] → [Task B] → [Task C] → Worker picks Task A first
```

A **priority queue** changes this behavior. Tasks with higher priority are picked up before lower priority tasks, regardless of arrival order.

```
Priority Queue:
[Task A - Low] → [Task B - High] → [Task C - Medium]
                     ↓
              Worker picks Task B first (highest priority)
```

---

## How Celery Handles Priority

Celery supports task prioritization, but the actual behavior depends entirely on the **message broker** being used. The broker is the middleman that holds tasks until a worker picks them up.

Two common brokers are:

- **Redis** — simulates priority using multiple queues
- **RabbitMQ** — supports native priority queues

Since this project uses **Redis**, all findings below are specific to Redis-based priority behavior.

---

## Redis as a Broker — Priority Behavior

> **Key Insight:** Redis does **not** natively support priority queues. Celery simulates priority with Redis by creating **multiple separate queues**, one per priority level.

### How It Works

When priority is enabled with Redis, Celery creates a set of queues internally — one for each priority level. Workers are configured to poll these queues in order, starting from the highest priority queue.

```
Priority 9 Queue  ──→  Worker checks here first
Priority 8 Queue  ──→  Then here
Priority 7 Queue  ──→  Then here
...
Priority 0 Queue  ──→  Last resort
```

When a task is submitted with a priority, Celery routes it to the corresponding queue. Workers always drain higher priority queues before moving to lower ones.

### Internal Queue Naming

Celery appends a priority suffix to the queue name internally:

```
celery\x06\x160   ← Priority 0 (lowest)
celery\x06\x161   ← Priority 1
...
celery\x06\x169   ← Priority 9 (highest)
```

This is handled automatically by Celery — you do not manage these queue names manually.

---

## How Priority Affects Scheduling

### Normal Scenario

When a worker finishes a task and polls for the next one, it checks queues from highest to lowest priority:

```
Worker is free → Check Priority 9 → Empty
              → Check Priority 8 → Empty
              → Check Priority 7 → Task found! → Execute it
```

This means a **high priority task submitted after a low priority task** can still run first, as long as a worker is free to pick it up.

### Busy Worker Scenario

Priority does **not** preempt a task already in execution.

```
Worker is busy executing a Low Priority task
  ↓
High Priority task arrives in the queue
  ↓
Worker CANNOT interrupt the current task
  ↓
High Priority task waits until the worker is free
```

This is a fundamental limitation of Celery's priority model with Redis. Priority only affects **which task a worker picks next**, not what it is currently doing.

### Multiple Workers

With multiple workers, scheduling becomes more nuanced:

```
Worker 1: Busy (executing Low Priority Task)
Worker 2: Free → Picks up High Priority Task immediately ✓
```

Having more workers increases the chance that a high priority task is executed promptly.

---

## Priority Levels in Celery

Celery with Redis supports priority values from **0 to 9**:

| Priority Value | Level      | Use Case Example                     |
|----------------|------------|--------------------------------------|
| 9              | Highest    | Password reset emails, payment alerts |
| 7 – 8          | High       | User-triggered actions               |
| 4 – 6          | Medium     | Standard background jobs             |
| 1 – 3          | Low        | Batch processing, report generation  |
| 0              | Lowest     | Cleanup jobs, analytics              |

> **Note:** The default priority in Celery is `0` if none is specified.

---

## Configuration

### Step 1 — Enable Priority Support on the Queue

Priority must be explicitly enabled when defining queues. This tells Celery (and Redis) to use the multi-queue priority mechanism.

```python
from kombu import Queue

app.conf.task_queues = [
    Queue('celery', queue_arguments={'x-max-priority': 10})
]
```

The `x-max-priority` argument defines how many priority levels are supported (1–10).

### Step 2 — Set Worker Prefetch

To ensure workers respect priority ordering, set the prefetch multiplier to 1. This prevents workers from pre-fetching multiple tasks at once, which would bypass priority ordering.

```python
app.conf.worker_prefetch_multiplier = 1
```

### Step 3 — Submit a Task with Priority

When calling a task, pass the `priority` argument:

```python
my_task.apply_async(args=[...], priority=9)   # High priority
my_task.apply_async(args=[...], priority=0)   # Low priority
```

### Step 4 — Set a Default Task Priority (Optional)

You can set a default priority for all tasks:

```python
app.conf.task_default_priority = 5
```

---

## Limitations & Edge Cases

### 1. No Preemption
A running task cannot be interrupted. High priority tasks only jump ahead in the queue — they still wait for the current task to finish.

### 2. Priority is Best-Effort, Not Guaranteed
Because Redis uses multiple queues (not a true priority heap), strict ordering between tasks of similar priority is not guaranteed. Two tasks at Priority 7 will be served in FIFO order among themselves.

### 3. Worker Prefetch Can Break Priority
If `worker_prefetch_multiplier` is greater than 1, workers pre-fetch multiple tasks, which can cause lower priority tasks to be fetched and held before high priority tasks arrive. Always set it to `1` when using priority queues.

### 4. Starvation Risk
If high priority tasks keep arriving continuously, low priority tasks may never get executed. This is known as **priority starvation**. Monitor queue depths to prevent this.

### 5. Redis Memory
Each priority level creates a separate queue in Redis. With many tasks and many priority levels, Redis memory usage increases. Keep the number of priority levels practical (e.g., 3–5 levels instead of 10).

---

## Redis vs RabbitMQ — Priority Comparison

| Feature                        | Redis                        | RabbitMQ                      |
|-------------------------------|------------------------------|-------------------------------|
| Native Priority Support        | No (simulated)               | Yes (native)                  |
| Implementation                 | Multiple queues              | Single queue with heap         |
| Strict Priority Guarantee      | Best-effort                  | Strong                        |
| Preemption of Running Tasks    | No                           | No                            |
| Configuration Complexity       | Moderate                     | Low                           |
| Priority Starvation Risk       | Yes                          | Yes (but more controllable)   |
| Suitable For                   | Most use cases               | High-precision priority needs |

---

## Key Takeaways

- Celery does **not** implement priority internally — it delegates to the broker.
- With Redis, priority is **simulated** using multiple queues (one per priority level), not a native feature.
- Priority only determines **which task a free worker picks next** — it does not interrupt running tasks.
- Always set `worker_prefetch_multiplier = 1` when using priority queues to ensure correct behavior.
- Priority with Redis is **best-effort**, not strictly guaranteed between tasks of the same or similar priority.
- RabbitMQ offers stronger and more native priority support — Redis is a practical choice but comes with trade-offs.
- Watch out for **priority starvation** in high-throughput systems where high priority tasks are frequent.

---

---

## References

- [Celery Official Documentation — Routing Tasks](https://docs.celeryq.dev/en/stable/userguide/routing.html)
- [Celery Configuration Reference](https://docs.celeryq.dev/en/stable/userguide/configuration.html)
- [Celery User Guide — Calling Tasks](https://docs.celeryq.dev/en/stable/userguide/calling.html)
- [Redis Documentation](https://redis.io/docs/)

---

*Module: Celery Module | Task: T5 — Task Priority Queues*
