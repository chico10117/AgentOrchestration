import base64
import hashlib
import hmac
import json
import time

from fastapi.testclient import TestClient

from src.api.auth import (
    AGENT_WORKER_AUDIENCE,
    BROWSER_AUDIENCE,
    DEFAULT_JWT_SECRET,
    clear_revoked_tokens,
    revoke_token,
)
from src.api.server import create_app


def _b64encode_json(value):
    raw = json.dumps(value, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def make_token(**overrides):
    now = int(time.time())
    payload = {
        "sub": "worker-1",
        "aud": AGENT_WORKER_AUDIENCE,
        "iat": now,
        "exp": now + 300,
        "jti": f"token-{now}",
        "scope": "agents:read",
        "workspace_id": "workspace-1",
        "workspace_role": "worker",
    }
    payload.update(overrides)
    header = {"alg": "HS256", "typ": "JWT"}
    signing_input = f"{_b64encode_json(header)}.{_b64encode_json(payload)}"
    signature = hmac.new(
        DEFAULT_JWT_SECRET.encode("utf-8"),
        signing_input.encode("ascii"),
        hashlib.sha256,
    ).digest()
    encoded_signature = base64.urlsafe_b64encode(signature).rstrip(b"=")
    return f"{signing_input}.{encoded_signature.decode('ascii')}"


class TestAuthMiddleware:
    def setup_method(self):
        clear_revoked_tokens()
        self.client = TestClient(create_app())

    def test_service_token_with_agent_worker_audience_is_authorized(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"Bearer {make_token()}",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 200
        assert "agents" in response.json()

    def test_browser_token_with_browser_audience_is_authorized(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"Bearer {make_token(aud=BROWSER_AUDIENCE)}"
            },
        )

        assert response.status_code == 200

    def test_lowercase_bearer_scheme_is_authorized_consistently(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"bearer {make_token()}",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 200

    def test_mixed_case_bearer_scheme_is_authorized_consistently(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"bEaReR {make_token()}",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 200

    def test_service_call_rejects_browser_audience_token(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"Bearer {make_token(aud=BROWSER_AUDIENCE)}",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 401

    def test_anonymous_request_is_denied(self):
        response = self.client.get("/api/v2/agents")

        assert response.status_code == 401

    def test_stale_token_is_denied(self):
        now = int(time.time())
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": (
                    "Bearer "
                    + make_token(iat=now - 7200, exp=now + 300)
                ),
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 401

    def test_revoked_token_is_denied(self):
        token = make_token(jti="revoked-token")
        revoke_token("revoked-token")

        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"Bearer {token}",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 401

    def test_expired_token_is_denied(self):
        now = int(time.time())
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": (
                    "Bearer "
                    + make_token(iat=now - 30, exp=now - 1)
                ),
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 401

    def test_insufficient_scope_is_denied(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"Bearer {make_token(scope='metrics:read')}",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 403

    def test_insufficient_workspace_role_is_denied(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": (
                    f"Bearer {make_token(workspace_role='guest')}"
                ),
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 403

    def test_malformed_token_is_denied(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": "Bearer not-a-jwt",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 401

    def test_non_bearer_scheme_is_denied(self):
        response = self.client.get(
            "/api/v2/agents",
            headers={
                "Authorization": f"Basic {make_token()}",
                "X-Caller-Type": "service",
            },
        )

        assert response.status_code == 401
