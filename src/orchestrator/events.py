"""Version-aware orchestrator event dispatch guards."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


TERMINAL_STATES = {"completed", "failed", "cancelled"}
EVENT_TARGET_STATES = {
    "run.created": "pending",
    "run.started": "running",
    "run.completed": "completed",
    "run.failed": "failed",
    "run.cancelled": "cancelled",
}
ALLOWED_TRANSITIONS = {
    None: {"pending", "running", "completed", "failed", "cancelled"},
    "pending": {"running", "cancelled", "failed"},
    "running": {"completed", "failed", "cancelled"},
    "completed": set(),
    "failed": set(),
    "cancelled": set(),
}


@dataclass(frozen=True)
class EventDispatchResult:
    accepted: bool
    decision: str
    reason: str
    run_id: Optional[str] = None
    state: Optional[str] = None
    revision: Optional[int] = None
    attempt: Optional[int] = None


@dataclass
class RunEventState:
    state: str
    revision: int
    attempt: int
    last_event_type: str
    history: List[Dict[str, Any]] = field(default_factory=list)


class EventDispatcher:
    """Reduce orchestrator lifecycle events with rolling-upgrade guards."""

    def __init__(self):
        self._runs: Dict[str, RunEventState] = {}
        self._audit: List[Dict[str, Any]] = []

    def dispatch(self, event: Dict[str, Any]) -> EventDispatchResult:
        event_type = str(event.get("type") or "")
        run_id = event.get("run_id")
        attempt = event.get("attempt")
        revision = event.get("revision")

        if not run_id:
            return self._reject(
                event,
                "missing_run_id",
                "event missing run_id",
            )
        if event_type not in EVENT_TARGET_STATES:
            return self._reject(
                event,
                "unknown_event_type",
                "unknown event type",
            )
        if not isinstance(attempt, int) or attempt < 1:
            return self._reject(
                event,
                "invalid_attempt",
                "attempt must be a positive integer",
            )
        if not isinstance(revision, int) or revision < 0:
            return self._reject(
                event,
                "invalid_revision",
                "revision must be a non-negative integer",
            )

        current = self._runs.get(str(run_id))
        target_state = EVENT_TARGET_STATES[event_type]

        if current:
            if attempt != current.attempt:
                return self._reject(
                    event,
                    "attempt_mismatch",
                    "event attempt does not own run",
                )
            if revision <= current.revision:
                return self._reject(
                    event,
                    "stale_revision",
                    "event revision is stale",
                )
            if revision > current.revision + 1:
                return self._reject(
                    event,
                    "future_revision_deferred",
                    "event revision has a gap",
                )
            if current.state in TERMINAL_STATES:
                return self._reject(
                    event,
                    "terminal_state",
                    "run already has terminal state",
                )
            if target_state not in ALLOWED_TRANSITIONS[current.state]:
                return self._reject(
                    event,
                    "invalid_lifecycle_transition",
                    "transition is not allowed",
                )
        elif target_state != "pending":
            return self._reject(
                event,
                "missing_initial_state",
                "first event must create the run",
            )

        next_state = RunEventState(
            state=target_state,
            revision=revision,
            attempt=attempt,
            last_event_type=event_type,
            history=(current.history[:] if current else []),
        )
        next_state.history.append({
            "event_type": event_type,
            "revision": revision,
            "attempt": attempt,
            "state": target_state,
        })
        self._runs[str(run_id)] = next_state
        return self._accept(event, next_state)

    def state_for(self, run_id: str) -> Optional[Dict[str, Any]]:
        state = self._runs.get(run_id)
        if not state:
            return None
        return {
            "state": state.state,
            "revision": state.revision,
            "attempt": state.attempt,
            "last_event_type": state.last_event_type,
            "history": state.history[:],
        }

    def audit_log(self) -> List[Dict[str, Any]]:
        return [entry.copy() for entry in self._audit]

    def _accept(
        self,
        event: Dict[str, Any],
        state: RunEventState,
    ) -> EventDispatchResult:
        entry = self._audit_entry(event, "accepted", "accepted")
        entry["state"] = state.state
        self._audit.append(entry)
        return EventDispatchResult(
            accepted=True,
            decision="accepted",
            reason="accepted",
            run_id=str(event.get("run_id")),
            state=state.state,
            revision=state.revision,
            attempt=state.attempt,
        )

    def _reject(
        self,
        event: Dict[str, Any],
        decision: str,
        reason: str,
    ) -> EventDispatchResult:
        current = self._runs.get(str(event.get("run_id")))
        entry = self._audit_entry(event, decision, reason)
        if current:
            entry["state"] = current.state
        self._audit.append(entry)
        return EventDispatchResult(
            accepted=False,
            decision=decision,
            reason=reason,
            run_id=str(event.get("run_id")) if event.get("run_id") else None,
            state=current.state if current else None,
            revision=current.revision if current else None,
            attempt=current.attempt if current else None,
        )

    def _audit_entry(
        self,
        event: Dict[str, Any],
        decision: str,
        reason: str,
    ) -> Dict[str, Any]:
        return {
            "decision": decision,
            "reason": reason,
            "run_id": event.get("run_id"),
            "event_type": event.get("type"),
            "attempt": event.get("attempt"),
            "revision": event.get("revision"),
        }
