"""Run event stream service with bounded pagination guards."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional


DEFAULT_EVENT_LIMIT = 100
MAX_EVENT_LIMIT = 500
MAX_EVENT_WINDOW = 5_000


class RunEventError(ValueError):
    """Client-facing run event service error."""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass(frozen=True)
class RunEventPage:
    events: List[Dict[str, Any]]
    cursor: int
    limit: int
    next_cursor: Optional[int]
    has_more: bool


class RunEventService:
    """In-memory run event store used by the API layer.

    Pagination and authorization-shape validation live here so callers cannot
    bypass the guard by calling the service directly instead of the route.
    """

    def __init__(self) -> None:
        self._runs: Dict[str, Dict[str, Any]] = {}
        self.lookup_count = 0

    def clear(self) -> None:
        self._runs.clear()
        self.lookup_count = 0

    def seed_run(
        self,
        run_id: str,
        workspace_id: str,
        events: List[Dict[str, Any]],
    ) -> None:
        self._runs[run_id] = {
            "workspace_id": workspace_id,
            "events": list(events),
        }

    def list_events(
        self,
        run_id: str,
        workspace_id: Optional[str],
        cursor: int = 0,
        limit: int = DEFAULT_EVENT_LIMIT,
    ) -> RunEventPage:
        self._validate_workspace(workspace_id)
        self._validate_pagination(cursor, limit)

        self.lookup_count += 1
        run = self._runs.get(run_id)
        if run is None:
            raise RunEventError(404, "Run not found")
        if run["workspace_id"] != workspace_id:
            raise RunEventError(403, "Run does not belong to workspace")

        events = run["events"]
        end = min(cursor + limit, len(events))
        page_events = events[cursor:end]
        next_cursor = end if end < len(events) else None
        return RunEventPage(
            events=page_events,
            cursor=cursor,
            limit=limit,
            next_cursor=next_cursor,
            has_more=next_cursor is not None,
        )

    def _validate_workspace(self, workspace_id: Optional[str]) -> None:
        if not workspace_id or not workspace_id.strip():
            raise RunEventError(403, "Workspace header is required")

    def _validate_pagination(self, cursor: int, limit: int) -> None:
        if cursor < 0:
            raise RunEventError(
                400,
                "cursor must be greater than or equal to 0",
            )
        if limit <= 0:
            raise RunEventError(400, "limit must be greater than 0")
        if limit > MAX_EVENT_LIMIT:
            raise RunEventError(
                400,
                f"limit must be at most {MAX_EVENT_LIMIT}",
            )
        if cursor + limit > MAX_EVENT_WINDOW:
            raise RunEventError(
                400,
                f"pagination window must not exceed {MAX_EVENT_WINDOW}",
            )
