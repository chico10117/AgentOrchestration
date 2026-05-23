from fastapi.testclient import TestClient

from src.api.routes import run_event_service
from src.api.server import create_app


def client() -> TestClient:
    run_event_service.clear()
    return TestClient(create_app())


def auth_headers(workspace_id: str = "workspace-a") -> dict[str, str]:
    return {
        "Authorization": "Bearer test-token",
        "X-Workspace-Id": workspace_id,
    }


def test_list_run_events_authorized_page():
    app = client()
    run_event_service.seed_run(
        "run-1",
        "workspace-a",
        [
            {"id": "evt-1", "type": "started"},
            {"id": "evt-2", "type": "progress"},
            {"id": "evt-3", "type": "completed"},
        ],
    )

    response = app.get(
        "/api/v2/runs/run-1/events?cursor=1&limit=1",
        headers=auth_headers(),
    )

    assert response.status_code == 200
    body = response.json()
    assert body["events"] == [{"id": "evt-2", "type": "progress"}]
    assert body["next_cursor"] == 2
    assert body["has_more"] is True
    assert run_event_service.lookup_count == 1


def test_run_events_rejects_unauthenticated_before_lookup():
    app = client()
    run_event_service.seed_run("run-1", "workspace-a", [{"id": "evt-1"}])

    response = app.get(
        "/api/v2/runs/run-1/events?cursor=0&limit=1",
        headers={"X-Workspace-Id": "workspace-a"},
    )

    assert response.status_code == 401
    assert run_event_service.lookup_count == 0


def test_run_events_rejects_missing_workspace_before_lookup():
    app = client()
    run_event_service.seed_run("run-1", "workspace-a", [{"id": "evt-1"}])

    response = app.get(
        "/api/v2/runs/run-1/events?cursor=0&limit=1",
        headers={"Authorization": "Bearer test-token"},
    )

    assert response.status_code == 403
    assert response.json()["detail"] == "Workspace header is required"
    assert run_event_service.lookup_count == 0


def test_run_events_rejects_oversized_window_before_lookup():
    app = client()
    run_event_service.seed_run("run-1", "workspace-a", [{"id": "evt-1"}])

    response = app.get(
        "/api/v2/runs/run-1/events?cursor=4999&limit=2",
        headers=auth_headers(),
    )

    assert response.status_code == 400
    assert response.json()["detail"] == (
        "pagination window must not exceed 5000"
    )
    assert run_event_service.lookup_count == 0


def test_run_events_rejects_cross_workspace_access():
    app = client()
    run_event_service.seed_run("run-1", "workspace-a", [{"id": "evt-1"}])

    response = app.get(
        "/api/v2/runs/run-1/events?cursor=0&limit=1",
        headers=auth_headers("workspace-b"),
    )

    assert response.status_code == 403
    assert response.json()["detail"] == "Run does not belong to workspace"
