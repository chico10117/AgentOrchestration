"""API middleware components."""

import time
import logging
import uuid
from collections import OrderedDict
from contextvars import ContextVar
from dataclasses import dataclass
from threading import Lock
from typing import Callable, Optional, Tuple
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RequestContext:
    correlation_id: str
    workspace_id: str
    active_role: str


_current_request_context: ContextVar[Optional[RequestContext]] = ContextVar(
    "current_request_context",
    default=None,
)


def get_request_context() -> Optional[RequestContext]:
    return _current_request_context.get()


def _header_value(request: Request, name: str) -> Optional[str]:
    value = request.headers.get(name)
    return value.strip() if value and value.strip() else None


def _valid_context_value(value: str) -> bool:
    if not 1 <= len(value) <= 128:
        return False
    return all(char.isalnum() or char in "._:-" for char in value)


class RequestContextMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, max_tracked_correlations: int = 2048):
        super().__init__(app)
        self.max_tracked_correlations = max_tracked_correlations
        self._lock = Lock()
        self._correlation_scopes: "OrderedDict[str, Tuple[str, str]]" = (
            OrderedDict()
        )

    async def dispatch(
        self,
        request: Request,
        call_next: Callable,
    ) -> Response:
        supplied_correlation_id = _header_value(request, "X-Correlation-ID")
        supplied_workspace_id = _header_value(request, "X-Workspace-ID")
        supplied_active_role = (
            _header_value(request, "X-Active-Role")
            or _header_value(request, "X-Role")
        )
        correlation_id = supplied_correlation_id or str(uuid.uuid4())
        workspace_id = supplied_workspace_id or "public"
        active_role = supplied_active_role or "anonymous"

        invalid_values = [
            value for value in (correlation_id, workspace_id, active_role)
            if not _valid_context_value(value)
        ]
        if invalid_values:
            logger.warning(
                "request_context_rejected",
                extra={"request_id": "invalid"},
            )
            return self._context_response(
                correlation_id,
                400,
                "Invalid request context",
            )

        if supplied_correlation_id and not (
            supplied_workspace_id and supplied_active_role
        ):
            logger.warning(
                "request_context_missing_scope",
                extra={"request_id": correlation_id},
            )
            return self._context_response(
                correlation_id,
                400,
                "Correlation ID requires workspace and role",
            )

        scope_error = self._record_scope(
            correlation_id,
            workspace_id,
            active_role,
        )
        if scope_error:
            logger.warning(
                "request_context_scope_mismatch",
                extra={"request_id": correlation_id},
            )
            return self._context_response(
                correlation_id,
                409,
                "Correlation ID scope mismatch",
            )

        context = RequestContext(correlation_id, workspace_id, active_role)
        token = _current_request_context.set(context)
        request.state.request_context = context
        try:
            response = await call_next(request)
        except Exception:
            logger.error(
                "request_context_exception",
                extra={"request_id": correlation_id},
            )
            response = Response(
                status_code=500,
                content="Internal Server Error",
            )
        finally:
            _current_request_context.reset(token)

        response.headers["X-Correlation-ID"] = correlation_id
        logger.info(
            "request_context_completed",
            extra={"request_id": correlation_id},
        )
        return response

    def _record_scope(
        self,
        correlation_id: str,
        workspace_id: str,
        active_role: str,
    ) -> bool:
        scope = (workspace_id, active_role)
        with self._lock:
            existing = self._correlation_scopes.get(correlation_id)
            if existing and existing != scope:
                return True
            self._correlation_scopes[correlation_id] = scope
            self._correlation_scopes.move_to_end(correlation_id)
            while (
                len(self._correlation_scopes)
                > self.max_tracked_correlations
            ):
                self._correlation_scopes.popitem(last=False)
        return False

    @staticmethod
    def _context_response(
        correlation_id: str,
        status_code: int,
        content: str,
    ) -> Response:
        response = Response(status_code=status_code, content=content)
        if _valid_context_value(correlation_id):
            response.headers["X-Correlation-ID"] = correlation_id
        return response


class AuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(
        self,
        request: Request,
        call_next: Callable,
    ) -> Response:
        is_api_v2 = request.url.path.startswith("/api/v2")
        is_token_request = request.url.path == "/api/v2/auth/token"
        if is_api_v2 and not is_token_request:
            token = request.headers.get("Authorization", "")
            if not token.startswith("Bearer "):
                return Response(status_code=401, content="Unauthorized")
        return await call_next(request)


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, max_requests: int = 100, window: int = 60):
        super().__init__(app)
        self.max_requests = max_requests
        self.window = window
        self._requests = {}

    async def dispatch(
        self,
        request: Request,
        call_next: Callable,
    ) -> Response:
        client_ip = request.client.host if request.client else "unknown"
        now = time.time()

        if client_ip not in self._requests:
            self._requests[client_ip] = []

        self._requests[client_ip] = [
            t for t in self._requests[client_ip]
            if now - t < self.window
        ]

        if len(self._requests[client_ip]) >= self.max_requests:
            return Response(status_code=429, content="Too many requests")

        self._requests[client_ip].append(now)
        return await call_next(request)


class LoggingMiddleware(BaseHTTPMiddleware):
    async def dispatch(
        self,
        request: Request,
        call_next: Callable,
    ) -> Response:
        start = time.time()
        response = await call_next(request)
        duration = time.time() - start
        logger.info(
            "%s %s %s %.3fs",
            request.method,
            request.url.path,
            response.status_code,
            duration,
        )
        return response

# 2019-03-01T18:35:19 update

# 2019-04-03T13:22:05 update

# 2019-04-30T17:18:49 update

# 2019-08-20T09:29:03 update

# 2019-08-30T15:52:06 update

# 2019-11-23T16:58:42 update

# 2020-02-18T10:04:07 update

# 2020-04-21T17:35:30 update

# 2020-05-22T11:10:34 update

# 2020-07-02T12:31:26 update

# 2020-07-05T13:52:59 update

# 2020-08-21T20:36:45 update

# 2021-01-19T09:17:15 update

# 2021-01-29T11:34:24 update

# 2021-02-04T15:21:21 update

# 2021-04-19T19:23:15 update

# 2021-05-20T16:50:15 update

# 2021-06-22T19:23:44 update

# 2021-09-09T13:44:55 update

# 2021-09-16T09:30:20 update

# 2021-10-14T20:42:33 update

# 2021-12-28T16:39:14 update

# 2022-01-26T19:07:27 update

# 2022-01-28T08:03:41 update

# 2022-03-23T12:17:02 update

# 2022-04-06T12:12:27 update

# 2022-04-21T14:53:01 update

# 2022-06-30T08:37:32 update

# 2022-07-06T10:44:45 update

# 2022-11-02T11:12:47 update

# 2022-11-15T20:54:21 update

# 2022-11-23T14:13:34 update

# 2023-01-26T10:03:44 update

# 2023-02-09T17:08:10 update

# 2023-02-16T10:04:00 update

# 2023-03-14T11:52:03 update

# 2023-04-10T12:42:07 update

# 2023-04-26T10:43:39 update

# 2023-06-27T08:18:07 update

# 2023-08-30T15:30:40 update

# 2023-08-30T14:10:05 update

# 2023-10-09T18:32:46 update

# 2023-11-21T20:35:55 update

# 2024-03-07T19:17:39 update

# 2024-04-01T18:06:19 update

# 2024-07-18T15:37:34 update

# 2024-07-25T09:21:53 update

# 2024-08-12T14:24:22 update

# 2024-11-18T08:50:54 update

# 2025-04-08T12:43:05 update

# 2025-06-03T08:10:47 update

# 2025-06-12T08:37:52 update

# 2025-06-17T08:36:56 update

# 2025-07-02T18:09:42 update

# 2025-07-22T12:39:21 update

# 2025-10-13T12:13:46 update

# 2025-12-05T09:44:22 update

# 2025-12-22T18:34:47 update

# 2026-01-26T15:36:23 update

# 2026-02-13T12:36:40 update

# 2026-02-26T11:07:15 update

# 2026-03-19T11:00:17 update

# 2026-03-27T12:58:53 update

# 2026-05-12T17:19:36 update
