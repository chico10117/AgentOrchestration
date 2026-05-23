import logging

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from src.api.middleware import RequestContextMiddleware, get_request_context


def make_client():
    app = FastAPI()
    app.add_middleware(RequestContextMiddleware)

    @app.get("/context")
    async def context(request: Request):
        context_value = get_request_context()
        state_context = request.state.request_context
        return {
            "correlation_id": context_value.correlation_id,
            "workspace_id": context_value.workspace_id,
            "active_role": context_value.active_role,
            "state_correlation_id": state_context.correlation_id,
        }

    @app.get("/boom")
    async def boom():
        raise RuntimeError("secret-token-from-handler")

    return TestClient(app, raise_server_exceptions=False)


def context_headers(
    correlation_id="corr-1",
    workspace_id="workspace-a",
    role="admin",
):
    return {
        "X-Correlation-ID": correlation_id,
        "X-Workspace-ID": workspace_id,
        "X-Active-Role": role,
        "Authorization": "Bearer secret-token-from-header",
    }


def test_request_context_sets_response_header_and_request_state(caplog):
    client = make_client()
    caplog.set_level(logging.INFO, logger="src.api.middleware")

    response = client.get("/context", headers=context_headers())

    assert response.status_code == 200
    assert response.headers["X-Correlation-ID"] == "corr-1"
    assert response.json() == {
        "correlation_id": "corr-1",
        "workspace_id": "workspace-a",
        "active_role": "admin",
        "state_correlation_id": "corr-1",
    }
    assert get_request_context() is None
    assert "secret-token-from-header" not in caplog.text
    assert any(record.request_id == "corr-1" for record in caplog.records)


def test_correlation_id_cannot_cross_workspace_or_role(caplog):
    client = make_client()
    caplog.set_level(logging.INFO, logger="src.api.middleware")

    first = client.get(
        "/context",
        headers=context_headers(correlation_id="shared-corr"),
    )
    rejected = client.get(
        "/context",
        headers=context_headers(
            correlation_id="shared-corr",
            workspace_id="workspace-b",
        ),
    )
    still_scoped = client.get(
        "/context",
        headers=context_headers(correlation_id="shared-corr"),
    )

    assert first.status_code == 200
    assert rejected.status_code == 409
    assert rejected.headers["X-Correlation-ID"] == "shared-corr"
    assert rejected.text == "Correlation ID scope mismatch"
    assert still_scoped.status_code == 200
    assert get_request_context() is None
    assert any(
        record.message == "request_context_scope_mismatch"
        and record.request_id == "shared-corr"
        for record in caplog.records
    )


def test_supplied_correlation_id_requires_workspace_and_role():
    client = make_client()

    response = client.get(
        "/context",
        headers={"X-Correlation-ID": "unscoped-corr"},
    )

    assert response.status_code == 400
    assert response.headers["X-Correlation-ID"] == "unscoped-corr"
    assert response.text == "Correlation ID requires workspace and role"
    assert get_request_context() is None


def test_request_context_clears_after_exception_without_sensitive_logs(caplog):
    client = make_client()
    caplog.set_level(logging.INFO, logger="src.api.middleware")

    response = client.get(
        "/boom",
        headers=context_headers(correlation_id="boom-corr"),
    )
    after = client.get(
        "/context",
        headers=context_headers(correlation_id="after-corr"),
    )

    assert response.status_code == 500
    assert response.headers["X-Correlation-ID"] == "boom-corr"
    assert response.text == "Internal Server Error"
    assert after.status_code == 200
    assert after.json()["correlation_id"] == "after-corr"
    assert get_request_context() is None
    assert "secret-token-from-handler" not in caplog.text
    assert "secret-token-from-header" not in caplog.text
