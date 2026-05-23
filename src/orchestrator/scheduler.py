"""Task Scheduler — Priority-based task queuing and dispatch."""

from collections import deque
import heapq
from threading import RLock
import time
from typing import Any, Deque, Dict, List, Optional
from uuid import uuid4


class PriorityQueue:
    def __init__(self):
        self._queue = []
        self._counter = 0

    def push(self, item: Any, priority: int = 0) -> None:
        heapq.heappush(self._queue, (-priority, self._counter, item))
        self._counter += 1

    def pop(self) -> Optional[Any]:
        if self._queue:
            return heapq.heappop(self._queue)[2]
        return None

    def peek(self) -> Optional[Any]:
        if self._queue:
            return self._queue[0][2]
        return None

    def __len__(self) -> int:
        return len(self._queue)


class TaskScheduler:
    def __init__(
        self,
        max_in_flight_per_queue: Optional[int] = None,
        audit_limit: int = 100,
    ):
        self._queues: Dict[str, PriorityQueue] = {}
        self._scheduled: Dict[str, Dict[str, Any]] = {}
        self._in_flight: Dict[str, Dict] = {}
        self._task_meta: Dict[str, Dict[str, Any]] = {}
        self._audit_records: Deque[Dict[str, Any]] = deque(maxlen=audit_limit)
        self._max_in_flight_per_queue = max_in_flight_per_queue
        self._max_retries = 3
        self._lock = RLock()

    def enqueue(
        self,
        task: Dict,
        queue: str = "default",
        priority: int = 0,
    ) -> str:
        with self._lock:
            task_id = str(uuid4())
            task["id"] = task_id
            task["enqueued_at"] = time.time()
            task["retries"] = 0
            self._push_ready(task, queue, priority)
            self._audit("enqueue", "accepted", "queued", task_id, queue)
            return task_id

    def _push_ready(self, task: Dict, queue: str, priority: int = 0) -> None:
        if queue not in self._queues:
            self._queues[queue] = PriorityQueue()
        self._queues[queue].push(task, priority)
        self._task_meta[task["id"]] = {"queue": queue, "priority": priority}

    def schedule(
        self,
        task: Dict,
        delay: float,
        queue: str = "default",
        priority: int = 0,
    ) -> str:
        with self._lock:
            task_id = str(uuid4())
            task["id"] = task_id
            task["enqueued_at"] = time.time()
            task["retries"] = 0
            self._scheduled[task_id] = {
                "run_at": time.time() + delay,
                "task": task,
                "queue": queue,
                "priority": priority,
            }
            self._task_meta[task_id] = {
                "queue": queue,
                "priority": priority,
                "scheduled": True,
            }
            self._audit("schedule", "accepted", "scheduled", task_id, queue)
            return task_id

    async def dequeue(
        self,
        queue: str = "default",
        timeout: float = 1.0,
    ) -> Optional[Dict]:
        with self._lock:
            self._release_due_scheduled()
            if queue in self._queues and len(self._queues[queue]) > 0:
                if not self._queue_has_capacity(queue):
                    task = self._queues[queue].peek()
                    self._audit(
                        "dequeue",
                        "deferred",
                        "capacity_limit_reached",
                        task["id"] if task else None,
                        queue,
                        in_flight=self._in_flight_count(queue),
                        limit=self._max_in_flight_per_queue,
                    )
                    return None

                task = self._queues[queue].pop()
                if task:
                    self._in_flight[task["id"]] = task
                    priority = self._task_meta.get(task["id"], {}).get(
                        "priority",
                        0,
                    )
                    self._task_meta[task["id"]] = {
                        "queue": queue,
                        "priority": priority,
                    }
                    self._audit(
                        "dequeue",
                        "accepted",
                        "dispatched",
                        task["id"],
                        queue,
                    )
                    return task
        return None

    def complete(self, task_id: str) -> bool:
        with self._lock:
            task = self._in_flight.pop(task_id, None)
            queue = self._task_meta.get(task_id, {}).get("queue", "unknown")
            if task is None:
                self._audit(
                    "complete",
                    "rejected",
                    "stale_or_unknown_task",
                    task_id,
                    queue,
                )
                return False
            self._audit("complete", "accepted", "completed", task_id, queue)
            self._task_meta.pop(task_id, None)
            return True

    def fail(self, task_id: str, queue: str = "default") -> bool:
        with self._lock:
            task = self._in_flight.pop(task_id, None)
            meta = self._task_meta.get(
                task_id,
                {"queue": queue, "priority": 0},
            )
            if task is None:
                self._audit(
                    "fail",
                    "rejected",
                    "stale_or_unknown_task",
                    task_id,
                    meta["queue"],
                )
                return False

            task["retries"] += 1
            if task["retries"] < self._max_retries:
                self._push_ready(
                    task,
                    meta["queue"],
                    priority=meta["priority"],
                )
                self._audit(
                    "fail",
                    "accepted",
                    "retry_scheduled",
                    task_id,
                    meta["queue"],
                )
                return True

            self._audit(
                "fail",
                "rejected",
                "retry_limit_exceeded",
                task_id,
                meta["queue"],
            )
            self._task_meta.pop(task_id, None)
            return False

    def audit_records(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._audit_records)

    def _release_due_scheduled(self) -> None:
        now = time.time()
        due_ids = [
            task_id for task_id, record in self._scheduled.items()
            if record["run_at"] <= now
        ]
        for task_id in due_ids:
            record = self._scheduled.pop(task_id)
            self._push_ready(
                record["task"],
                record["queue"],
                record["priority"],
            )
            self._audit(
                "schedule",
                "accepted",
                "released",
                task_id,
                record["queue"],
            )

    def _queue_has_capacity(self, queue: str) -> bool:
        if self._max_in_flight_per_queue is None:
            return True
        return self._in_flight_count(queue) < self._max_in_flight_per_queue

    def _in_flight_count(self, queue: str) -> int:
        return sum(
            1 for task_id in self._in_flight
            if self._task_meta.get(task_id, {}).get("queue") == queue
        )

    def _audit(
        self,
        action: str,
        decision: str,
        reason: str,
        task_id: Optional[str],
        queue: str,
        **metadata: Any,
    ) -> None:
        record = {
            "at": time.time(),
            "action": action,
            "decision": decision,
            "reason": reason,
            "task_id": task_id,
            "queue": queue,
        }
        record.update(metadata)
        self._audit_records.append(record)

# 2019-04-25T08:37:12 update

# 2019-06-04T16:40:00 update

# 2019-07-11T12:01:28 update

# 2019-08-02T12:20:21 update

# 2019-08-23T10:38:50 update

# 2019-10-31T13:55:52 update

# 2019-11-04T20:12:32 update

# 2019-12-13T12:22:36 update

# 2020-02-01T10:32:37 update

# 2020-02-26T09:44:38 update

# 2020-03-09T19:00:55 update

# 2020-05-01T18:40:34 update

# 2020-05-12T15:10:31 update

# 2020-06-30T13:24:19 update

# 2020-09-22T16:00:45 update

# 2020-10-20T10:52:48 update

# 2020-10-21T12:18:08 update

# 2020-11-06T12:35:01 update

# 2020-12-09T08:09:33 update

# 2021-01-07T08:20:36 update

# 2021-10-02T15:23:16 update

# 2021-10-06T16:14:57 update

# 2021-10-06T09:27:41 update

# 2021-11-19T08:37:40 update

# 2022-03-01T16:39:54 update

# 2022-05-26T13:43:07 update

# 2022-06-02T10:50:58 update

# 2022-06-14T10:46:48 update

# 2022-07-31T16:44:34 update

# 2022-08-30T18:20:12 update

# 2022-11-04T14:47:03 update

# 2022-12-06T10:36:49 update

# 2022-12-22T13:21:12 update

# 2022-12-26T12:24:50 update

# 2023-03-09T08:09:55 update

# 2023-05-01T10:07:37 update

# 2023-06-08T14:32:15 update

# 2023-07-14T17:24:18 update

# 2023-12-14T08:38:31 update

# 2024-02-20T13:43:58 update

# 2024-03-24T08:52:42 update

# 2024-03-28T15:27:17 update

# 2024-03-29T18:10:33 update

# 2024-04-15T20:18:31 update

# 2024-05-27T13:11:52 update

# 2024-05-27T16:42:56 update

# 2024-06-20T13:03:45 update

# 2024-06-28T12:32:58 update

# 2024-07-10T14:10:16 update

# 2024-07-26T14:18:59 update

# 2024-08-12T08:21:05 update

# 2024-08-21T16:58:40 update

# 2024-09-27T19:54:30 update

# 2024-10-21T13:47:42 update

# 2024-11-11T09:19:27 update

# 2024-12-24T08:23:41 update

# 2025-02-14T10:35:15 update

# 2025-03-31T18:09:40 update

# 2025-06-21T17:32:49 update

# 2025-07-21T16:52:28 update

# 2025-08-20T19:45:16 update

# 2025-11-04T18:54:24 update

# 2025-12-09T20:17:36 update

# 2026-01-12T15:42:32 update

# 2026-01-23T14:41:20 update

# 2026-03-18T14:43:07 update

# 2026-04-13T11:43:19 update
