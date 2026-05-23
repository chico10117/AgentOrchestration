"""Separate diagnostic storage for orchestrator reducer failures."""

import time
from typing import Dict, List, Optional
from uuid import uuid4


class ReducerErrorStore:
    """Store sanitized reducer diagnostics outside primary lifecycle state."""

    def __init__(self):
        self._errors: List[Dict[str, object]] = []

    def record(
        self,
        *,
        task_id: Optional[str],
        agent_id: Optional[str],
        phase: str,
        attempted_status: Optional[str],
        previous_status: Optional[str],
        revision: int,
        attempt: int,
        error_type: str,
        reason: str,
        decision: str = "rejected",
    ) -> Dict[str, object]:
        record = {
            "id": str(uuid4()),
            "recorded_at": time.time(),
            "task_id": task_id,
            "agent_id": agent_id,
            "phase": phase,
            "attempted_status": attempted_status,
            "previous_status": previous_status,
            "revision": revision,
            "attempt": attempt,
            "error_type": error_type,
            "reason": reason,
            "decision": decision,
        }
        self._errors.append(record)
        return dict(record)

    def list(
        self,
        *,
        task_id: Optional[str] = None,
        agent_id: Optional[str] = None,
    ) -> List[Dict[str, object]]:
        records = self._errors
        if task_id is not None:
            records = [
                record for record in records if record["task_id"] == task_id
            ]
        if agent_id is not None:
            records = [
                record for record in records if record["agent_id"] == agent_id
            ]
        return [dict(record) for record in records]

    def count(self) -> int:
        return len(self._errors)
