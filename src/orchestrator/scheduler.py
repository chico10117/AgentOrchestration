"""Task Scheduler — Priority-based task queuing and dispatch."""

import heapq
import time
from typing import Any, Dict, Optional
from uuid import uuid4

from src.common.metrics import metrics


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
        default_lease_seconds: float = 30.0,
        upload_timeout_seconds: float = 300.0,
    ):
        self._queues: Dict[str, PriorityQueue] = {}
        self._scheduled: Dict[str, float] = {}
        self._in_flight: Dict[str, Dict] = {}
        self._uploading: Dict[str, Dict] = {}
        self.default_lease_seconds = default_lease_seconds
        self.upload_timeout_seconds = upload_timeout_seconds
        self._max_retries = 3

    def enqueue(
        self,
        task: Dict,
        queue: str = "default",
        priority: int = 0,
    ) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        task["enqueued_at"] = time.time()
        task["retries"] = 0

        self._push_existing_task(task, queue, priority)
        return task_id

    def _push_existing_task(
        self,
        task: Dict,
        queue: str = "default",
        priority: int = 0,
    ) -> None:
        if queue not in self._queues:
            self._queues[queue] = PriorityQueue()
        self._queues[queue].push(task, priority)

    def schedule(
        self,
        task: Dict,
        delay: float,
        queue: str = "default",
        priority: int = 0,
    ) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        self._scheduled[task_id] = time.time() + delay
        return task_id

    async def dequeue(
        self,
        queue: str = "default",
        timeout: float = 1.0,
    ) -> Optional[Dict]:
        self.recover_expired_uploads(queue=queue)
        now = time.time()
        expired = [tid for tid, t in self._scheduled.items() if t <= now]
        for tid in expired:
            task = self._scheduled.pop(tid)
            if task:
                self.enqueue(task, queue)

        if queue in self._queues and len(self._queues[queue]) > 0:
            task = self._queues[queue].pop()
            if task:
                self._in_flight[task["id"]] = task
                return task
        return None

    def complete(self, task_id: str) -> bool:
        return self._in_flight.pop(task_id, None) is not None

    def begin_artifact_upload(
        self,
        task_id: str,
        queue: str = "default",
        lease_seconds: Optional[float] = None,
        upload_timeout_seconds: Optional[float] = None,
    ) -> bool:
        task = self._in_flight.pop(task_id, None)
        if not task or task_id in self._uploading:
            return False

        now = time.time()
        lease = lease_seconds or self.default_lease_seconds
        timeout = upload_timeout_seconds or self.upload_timeout_seconds
        record = {
            "task": task,
            "queue": queue,
            "priority": task.get("priority", 0),
            "started_at": now,
            "lease_expires_at": now + lease,
            "upload_expires_at": now + timeout,
            "renewals": 0,
        }
        task["upload_state"] = "uploading"
        task["upload_started_at"] = now
        task["upload_lease_expires_at"] = record["lease_expires_at"]
        self._uploading[task_id] = record
        metrics.increment("scheduler.artifact_upload.started")
        metrics.gauge(
            "scheduler.artifact_upload.in_progress",
            len(self._uploading),
        )
        return True

    def renew_artifact_upload_lease(
        self,
        task_id: str,
        lease_seconds: Optional[float] = None,
    ) -> bool:
        record = self._uploading.get(task_id)
        if not record:
            return False

        now = time.time()
        lease = lease_seconds or self.default_lease_seconds
        record["lease_expires_at"] = now + lease
        record["renewals"] += 1
        task = record["task"]
        task["upload_lease_expires_at"] = record["lease_expires_at"]
        task["upload_lease_renewals"] = record["renewals"]
        metrics.increment("scheduler.artifact_upload.lease_renewed")
        metrics.gauge(
            "scheduler.artifact_upload.in_progress",
            len(self._uploading),
        )
        return True

    def complete_artifact_upload(self, task_id: str) -> bool:
        record = self._uploading.pop(task_id, None)
        if not record:
            return False

        task = record["task"]
        task["upload_state"] = "uploaded"
        task["upload_completed_at"] = time.time()
        metrics.increment("scheduler.artifact_upload.completed")
        metrics.gauge(
            "scheduler.artifact_upload.in_progress",
            len(self._uploading),
        )
        return True

    def recover_expired_uploads(
        self,
        queue: str = "default",
        now: Optional[float] = None,
    ) -> Dict[str, str]:
        """Requeue uploads whose lease or upload timeout expired.

        Workers call this from dequeue and may also call it from a periodic
        sweeper. The same task id is requeued once per recovery so storage
        retries are explicit and duplicate execution is avoided while the
        upload is still leased.
        """
        now = time.time() if now is None else now
        recovered: Dict[str, str] = {}
        for task_id, record in list(self._uploading.items()):
            lease_expired = record["lease_expires_at"] <= now
            upload_expired = record["upload_expires_at"] <= now
            if not (lease_expired or upload_expired):
                continue

            self._uploading.pop(task_id, None)
            task = record["task"]
            task["upload_state"] = "expired"
            task["upload_recovery_reason"] = (
                "upload_timeout" if upload_expired else "lease_expired"
            )
            task["retries"] = task.get("retries", 0) + 1
            if task["retries"] < self._max_retries:
                self._push_existing_task(
                    task,
                    record.get("queue", queue),
                    priority=record.get("priority", task.get("priority", 0)),
                )
                recovered[task_id] = task["upload_recovery_reason"]
                metrics.increment("scheduler.artifact_upload.recovered")
            else:
                recovered[task_id] = "max_retries_exceeded"
                metrics.increment("scheduler.artifact_upload.abandoned")
        metrics.gauge(
            "scheduler.artifact_upload.in_progress",
            len(self._uploading),
        )
        return recovered

    def fail(self, task_id: str, queue: str = "default") -> bool:
        task = self._in_flight.pop(task_id, None)
        if task:
            task["retries"] += 1
            if task["retries"] < self._max_retries:
                self.enqueue(task, queue, priority=task.get("priority", 0))
                return True
        return False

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
