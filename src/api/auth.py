"""JWT authentication helpers for protected API routes."""

import base64
import hashlib
import hmac
import json
import os
import time
from dataclasses import dataclass
from typing import Any, Dict, Iterable, Set


AGENT_WORKER_AUDIENCE = "agent-worker-api"
BROWSER_AUDIENCE = "browser-ui"
JWT_SECRET_ENV = "AO_JWT_SECRET"
DEFAULT_JWT_SECRET = "agent-orchestrator-dev-secret"
MAX_TOKEN_AGE_SECONDS = 60 * 60
REQUIRED_SCOPE = "agents:read"
REQUIRED_WORKSPACE_ROLES = {"admin", "operator", "worker"}


class AuthenticationError(Exception):
    """Raised when bearer credentials cannot authenticate a request."""


class AuthorizationError(Exception):
    """Raised when authenticated credentials lack route permissions."""


@dataclass(frozen=True)
class Principal:
    subject: str
    audience: str
    scopes: Set[str]
    workspace_id: str
    workspace_role: str
    token_id: str


_revoked_token_ids: Set[str] = set()


def revoke_token(token_id: str) -> None:
    _revoked_token_ids.add(token_id)


def clear_revoked_tokens() -> None:
    _revoked_token_ids.clear()


def parse_bearer_token(authorization: str) -> str:
    parts = authorization.strip().split()
    if len(parts) != 2:
        raise AuthenticationError("malformed authorization header")
    scheme, token = parts
    if scheme.lower() != "bearer":
        raise AuthenticationError("unsupported authorization scheme")
    if not token:
        raise AuthenticationError("missing bearer token")
    return token


def _b64decode_json(value: str) -> Dict[str, Any]:
    try:
        padded = value + "=" * (-len(value) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        decoded = json.loads(raw.decode("utf-8"))
    except (ValueError, json.JSONDecodeError) as exc:
        raise AuthenticationError("malformed JWT") from exc
    if not isinstance(decoded, dict):
        raise AuthenticationError("malformed JWT")
    return decoded


def _b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _secret() -> bytes:
    return os.getenv(JWT_SECRET_ENV, DEFAULT_JWT_SECRET).encode("utf-8")


def _signature(message: str) -> str:
    digest = hmac.new(
        _secret(),
        message.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return _b64encode(digest)


def _as_scopes(value: Any) -> Set[str]:
    if isinstance(value, str):
        return {scope for scope in value.split() if scope}
    if isinstance(value, Iterable):
        return {str(scope) for scope in value if str(scope)}
    return set()


class TokenAuthenticator:
    """Validates bearer tokens for route and service-to-service access."""

    def authenticate(self, token: str, expected_audience: str) -> Principal:
        payload = self._decode_and_verify(token)
        now = int(time.time())

        token_id = str(payload.get("jti", ""))
        subject = str(payload.get("sub", ""))
        audience = payload.get("aud")
        issued_at = int(payload.get("iat", 0) or 0)
        expires_at = int(payload.get("exp", 0) or 0)
        workspace_id = str(payload.get("workspace_id", ""))
        workspace_role = str(payload.get("workspace_role", ""))

        if not subject:
            raise AuthenticationError("anonymous principal")
        if not token_id:
            raise AuthenticationError("missing token id")
        if token_id in _revoked_token_ids:
            raise AuthenticationError("revoked token")
        if expires_at <= now:
            raise AuthenticationError("expired token")
        if issued_at > now + 5:
            raise AuthenticationError("token issued in the future")
        if now - issued_at > MAX_TOKEN_AGE_SECONDS:
            raise AuthenticationError("stale token")
        if not self._audience_matches(audience, expected_audience):
            raise AuthenticationError("invalid token audience")
        if not workspace_id:
            raise AuthorizationError("missing workspace")
        if workspace_role not in REQUIRED_WORKSPACE_ROLES:
            raise AuthorizationError("insufficient workspace role")

        scopes = _as_scopes(payload.get("scope", payload.get("scopes", "")))
        if REQUIRED_SCOPE not in scopes:
            raise AuthorizationError("insufficient scope")

        return Principal(
            subject=subject,
            audience=expected_audience,
            scopes=scopes,
            workspace_id=workspace_id,
            workspace_role=workspace_role,
            token_id=token_id,
        )

    def _decode_and_verify(self, token: str) -> Dict[str, Any]:
        parts = token.split(".")
        if len(parts) != 3:
            raise AuthenticationError("malformed JWT")

        header = _b64decode_json(parts[0])
        payload = _b64decode_json(parts[1])
        if header.get("alg") != "HS256":
            raise AuthenticationError("unsupported JWT algorithm")

        signing_input = f"{parts[0]}.{parts[1]}"
        if not hmac.compare_digest(parts[2], _signature(signing_input)):
            raise AuthenticationError("invalid JWT signature")
        return payload

    def _audience_matches(self, audience: Any, expected: str) -> bool:
        if isinstance(audience, str):
            return audience == expected
        if isinstance(audience, list):
            return expected in audience
        return False


authenticator = TokenAuthenticator()
