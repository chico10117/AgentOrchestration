"""Task Scheduler — Priority-based task queuing and dispatch."""

import heapq
import time
from typing import Any, Callable, Dict, List, Optional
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

    def remove_matching(self, predicate: Callable[[Any], bool]) -> int:
        kept = []
        removed = 0
        for item in self._queue:
            if predicate(item[2]):
                removed += 1
            else:
                kept.append(item)
        if removed:
            self._queue = kept
            heapq.heapify(self._queue)
        return removed

    def __len__(self) -> int:
        return len(self._queue)


class TaskScheduler:
    def __init__(self):
        self._queues: Dict[str, PriorityQueue] = {}
        self._scheduled: Dict[str, Dict] = {}
        self._in_flight: Dict[str, Dict] = {}
        self._workflow_deletions: Dict[str, Dict[str, Any]] = {}
        self._audit_events: List[Dict[str, Any]] = []
        self._max_retries = 3

    @property
    def audit_events(self) -> List[Dict[str, Any]]:
        return list(self._audit_events)

    def enqueue(
        self,
        task: Dict,
        queue: str = "default",
        priority: int = 0,
    ) -> Optional[str]:
        task_id = str(uuid4())
        task["id"] = task_id
        task["enqueued_at"] = time.time()
        task["retries"] = task.get("retries", 0)
        task["queue"] = queue
        task["priority"] = priority

        if self._reject_deleted_workflow_transition(task, "enqueue"):
            return None

        if queue not in self._queues:
            self._queues[queue] = PriorityQueue()
        self._queues[queue].push(task, priority)
        return task_id

    def schedule(
        self,
        task: Dict,
        delay: float,
        queue: str = "default",
        priority: int = 0,
    ) -> Optional[str]:
        task_id = str(uuid4())
        task["id"] = task_id
        task["enqueued_at"] = time.time()
        task["retries"] = task.get("retries", 0)
        task["queue"] = queue
        task["priority"] = priority

        if self._reject_deleted_workflow_transition(task, "schedule"):
            return None

        self._scheduled[task_id] = {
            "task": task,
            "run_at": time.time() + delay,
            "queue": queue,
            "priority": priority,
        }
        return task_id

    def mark_workflow_deleted(
        self,
        workflow_id: str,
        revision: int = 0,
        attempt: int = 0,
    ) -> int:
        self._workflow_deletions[workflow_id] = {
            "revision": revision,
            "attempt": attempt,
            "deleted_at": time.time(),
        }
        removed = self._remove_workflow_tasks(workflow_id, revision, attempt)
        self._audit_events.append(
            {
                "decision": "workflow_deleted",
                "workflow_id": workflow_id,
                "revision": revision,
                "attempt": attempt,
                "removed_poll_tasks": removed,
            }
        )
        return removed

    async def dequeue(
        self,
        queue: str = "default",
        timeout: float = 1.0,
    ) -> Optional[Dict]:
        now = time.time()
        expired = [
            tid for tid, entry in self._scheduled.items()
            if entry["run_at"] <= now
        ]
        for tid in expired:
            entry = self._scheduled.pop(tid)
            task = entry["task"]
            if self._reject_deleted_workflow_transition(task, "dequeue"):
                continue
            if entry["queue"] not in self._queues:
                self._queues[entry["queue"]] = PriorityQueue()
            self._queues[entry["queue"]].push(task, entry["priority"])

        if queue in self._queues and len(self._queues[queue]) > 0:
            while len(self._queues[queue]) > 0:
                task = self._queues[queue].pop()
                if not task:
                    continue
                if self._reject_deleted_workflow_transition(task, "dequeue"):
                    continue
                self._in_flight[task["id"]] = task
                return task
        return None

    def complete(self, task_id: str) -> bool:
        task = self._in_flight.get(task_id)
        if task and self._reject_deleted_workflow_transition(task, "complete"):
            self._in_flight.pop(task_id, None)
            return False
        return self._in_flight.pop(task_id, None) is not None

    def fail(self, task_id: str, queue: str = "default") -> bool:
        task = self._in_flight.pop(task_id, None)
        if task:
            if self._reject_deleted_workflow_transition(task, "retry"):
                return False
            task["retries"] += 1
            if task["retries"] < self._max_retries:
                task_id = self.enqueue(
                    task,
                    queue,
                    priority=task.get("priority", 0),
                )
                return task_id is not None
        return False

    def _remove_workflow_tasks(
        self,
        workflow_id: str,
        revision: int,
        attempt: int,
    ) -> int:
        removed = 0
        for queue in self._queues.values():
            removed += queue.remove_matching(
                lambda task: self._is_stale_workflow_task(
                    task,
                    workflow_id,
                    revision,
                    attempt,
                )
            )
        for task_id, entry in list(self._scheduled.items()):
            if self._is_stale_workflow_task(
                entry["task"],
                workflow_id,
                revision,
                attempt,
            ):
                self._scheduled.pop(task_id, None)
                removed += 1
        for task_id, task in list(self._in_flight.items()):
            if self._is_stale_workflow_task(
                task,
                workflow_id,
                revision,
                attempt,
            ):
                self._in_flight.pop(task_id, None)
                removed += 1
        return removed

    def _reject_deleted_workflow_transition(
        self,
        task: Dict,
        action: str,
    ) -> bool:
        workflow_id = task.get("workflow_id")
        if not workflow_id or workflow_id not in self._workflow_deletions:
            return False

        deletion = self._workflow_deletions[workflow_id]
        if not self._is_stale_workflow_task(
            task,
            workflow_id,
            deletion["revision"],
            deletion["attempt"],
        ):
            return False

        self._audit_events.append(
            {
                "decision": "rejected",
                "reason": "workflow_deleted",
                "action": action,
                "task_id": task.get("id"),
                "workflow_id": workflow_id,
                "workflow_revision": int(task.get("workflow_revision", 0)),
                "workflow_attempt": int(task.get("workflow_attempt", 0)),
                "lifecycle_state": task.get("lifecycle_state", "unknown"),
                "deleted_revision": deletion["revision"],
                "deleted_attempt": deletion["attempt"],
            }
        )
        return True

    @staticmethod
    def _is_stale_workflow_task(
        task: Dict,
        workflow_id: str,
        revision: int,
        attempt: int,
    ) -> bool:
        if task.get("workflow_id") != workflow_id:
            return False
        lifecycle_state = task.get("lifecycle_state", "running")
        if lifecycle_state in {"deleted", "cancelled", "completed", "failed"}:
            return False
        task_revision = int(task.get("workflow_revision", 0))
        task_attempt = int(task.get("workflow_attempt", 0))
        return task_revision <= revision and task_attempt <= attempt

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
