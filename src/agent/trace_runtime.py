"""Bounded trace aggregation runtime."""

import json
import threading
import time
from dataclasses import asdict, dataclass
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Optional


DEFAULT_TRACE_MEMORY_LIMIT_BYTES = 4 * 1024 * 1024


class TraceAggregationStatus(Enum):
    OPEN = "open"
    COMPLETED = "completed"
    REJECTED = "rejected"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class TraceTerminalOutcome:
    run_id: str
    status: str
    reason: str
    retained_events: int
    retained_bytes: int
    occurred_at: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class _TraceRunState:
    run_id: str
    events: List[Dict[str, Any]]
    retained_bytes: int = 0


class TraceAggregationError(RuntimeError):
    def __init__(self, outcome: TraceTerminalOutcome):
        super().__init__(outcome.reason)
        self.outcome = outcome


class TraceMemoryLimitExceeded(TraceAggregationError):
    pass


class TraceRunTerminated(TraceAggregationError):
    pass


class TraceOutcomeStore:
    """Thread-safe durable terminal outcome store.

    Callers can inject a persistent implementation with the same methods. The
    default in-memory store is enough for unit tests and local runtimes.
    """

    def __init__(self):
        self._lock = threading.RLock()
        self._outcomes: Dict[str, TraceTerminalOutcome] = {}

    def get(self, run_id: str) -> Optional[TraceTerminalOutcome]:
        with self._lock:
            return self._outcomes.get(run_id)

    def persist_once(self, outcome: TraceTerminalOutcome) -> bool:
        with self._lock:
            if outcome.run_id in self._outcomes:
                return False
            self._outcomes[outcome.run_id] = outcome
            return True

    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            return {
                run_id: outcome.to_dict()
                for run_id, outcome in self._outcomes.items()
            }


class TraceAggregationRuntime:
    def __init__(
        self,
        max_bytes: int = DEFAULT_TRACE_MEMORY_LIMIT_BYTES,
        outcome_store: Optional[TraceOutcomeStore] = None,
        clock: Callable[[], float] = time.time,
    ):
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self.max_bytes = max_bytes
        self.outcome_store = outcome_store or TraceOutcomeStore()
        self._clock = clock
        self._lock = threading.RLock()
        self._runs: Dict[str, _TraceRunState] = {}

    def append_event(self, run_id: str, event: Dict[str, Any]) -> int:
        encoded = _encode_event(event)
        event_bytes = len(encoded)
        with self._lock:
            existing = self.outcome_store.get(run_id)
            if existing:
                self._raise_terminal(existing)

            state = self._runs.setdefault(
                run_id,
                _TraceRunState(run_id=run_id, events=[]),
            )
            if event_bytes > self.max_bytes:
                self._reject_locked(run_id, state)
            if state.retained_bytes + event_bytes > self.max_bytes:
                self._reject_locked(run_id, state)

            state.events.append(json.loads(encoded.decode("utf-8")))
            state.retained_bytes += event_bytes
            return state.retained_bytes

    def append_events(
        self,
        run_id: str,
        events: Iterable[Dict[str, Any]],
    ) -> int:
        retained_bytes = 0
        for event in events:
            retained_bytes = self.append_event(run_id, event)
        return retained_bytes

    def complete(
        self,
        run_id: str,
        emit: Optional[Callable[[TraceTerminalOutcome], None]] = None,
    ) -> TraceTerminalOutcome:
        return self._finish(
            run_id,
            TraceAggregationStatus.COMPLETED,
            "completed",
            emit,
        )

    def cancel(
        self,
        run_id: str,
        reason: str = "cancelled",
        emit: Optional[Callable[[TraceTerminalOutcome], None]] = None,
    ) -> TraceTerminalOutcome:
        return self._finish(
            run_id,
            TraceAggregationStatus.CANCELLED,
            reason,
            emit,
        )

    def aggregate(
        self,
        run_id: str,
        events: Iterable[Dict[str, Any]],
        emit: Optional[Callable[[TraceTerminalOutcome], None]] = None,
    ) -> TraceTerminalOutcome:
        self.append_events(run_id, events)
        return self.complete(run_id, emit=emit)

    def snapshot(self, run_id: str) -> Dict[str, Any]:
        with self._lock:
            state = self._runs.get(run_id)
            outcome = self.outcome_store.get(run_id)
            if not state:
                return {
                    "run_id": run_id,
                    "status": outcome.status if outcome else "missing",
                    "events": [],
                    "retained_bytes": outcome.retained_bytes if outcome else 0,
                    "terminal_outcome": outcome.to_dict() if outcome else None,
                }
            return {
                "run_id": run_id,
                "status": TraceAggregationStatus.OPEN.value,
                "events": list(state.events),
                "retained_bytes": state.retained_bytes,
                "terminal_outcome": outcome.to_dict() if outcome else None,
            }

    def active_run_count(self) -> int:
        with self._lock:
            return len(self._runs)

    def terminal_counts(self) -> Dict[str, int]:
        counts = {status.value: 0 for status in TraceAggregationStatus}
        for outcome in self.outcome_store.snapshot().values():
            counts[outcome["status"]] += 1
        return counts

    def _finish(
        self,
        run_id: str,
        status: TraceAggregationStatus,
        reason: str,
        emit: Optional[Callable[[TraceTerminalOutcome], None]],
    ) -> TraceTerminalOutcome:
        should_emit = False
        with self._lock:
            existing = self.outcome_store.get(run_id)
            if existing:
                return existing

            state = self._runs.pop(
                run_id,
                _TraceRunState(run_id=run_id, events=[]),
            )
            outcome = TraceTerminalOutcome(
                run_id=run_id,
                status=status.value,
                reason=reason,
                retained_events=len(state.events),
                retained_bytes=state.retained_bytes,
                occurred_at=self._clock(),
            )
            should_emit = self.outcome_store.persist_once(outcome)

        if emit and should_emit:
            emit(outcome)
        return outcome

    def _reject_locked(
        self,
        run_id: str,
        state: _TraceRunState,
    ) -> None:
        outcome = TraceTerminalOutcome(
            run_id=run_id,
            status=TraceAggregationStatus.REJECTED.value,
            reason="memory_limit_exceeded",
            retained_events=len(state.events),
            retained_bytes=state.retained_bytes,
            occurred_at=self._clock(),
        )
        self.outcome_store.persist_once(outcome)
        self._runs.pop(run_id, None)
        raise TraceMemoryLimitExceeded(outcome)

    def _raise_terminal(self, outcome: TraceTerminalOutcome) -> None:
        if outcome.status == TraceAggregationStatus.REJECTED.value:
            raise TraceMemoryLimitExceeded(outcome)
        raise TraceRunTerminated(outcome)


def _encode_event(event: Dict[str, Any]) -> bytes:
    return json.dumps(
        event,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
