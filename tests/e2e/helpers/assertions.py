from __future__ import annotations

import base64
import json
import time
from typing import Any, Iterable

import httpx

_STACK_TRACE_MARKERS = (
    "Traceback (most recent call last)",
    "goroutine ",
    "panic:",
    'File "',
)


def _b64url_decode(seg: str) -> bytes:
    pad = "=" * (-len(seg) % 4)
    return base64.urlsafe_b64decode(seg + pad)


def decode_jwt_unverified(token: str) -> tuple[dict[str, Any], dict[str, Any]]:
    parts = token.split(".")
    assert len(parts) == 3, f"Expected 3 JWT segments, got {len(parts)}"
    header = json.loads(_b64url_decode(parts[0]).decode("utf-8"))
    payload = json.loads(_b64url_decode(parts[1]).decode("utf-8"))
    return header, payload


def assert_error_response(
    resp: httpx.Response, expected_status: int | Iterable[int]
) -> dict[str, Any]:
    allowed = (
        {expected_status}
        if isinstance(expected_status, int)
        else set(expected_status)
    )
    assert resp.status_code in allowed, (
        f"Expected status in {sorted(allowed)}, got {resp.status_code}: {resp.text}"
    )
    for marker in _STACK_TRACE_MARKERS:
        assert marker not in resp.text, f"Internal stack trace leaked: {marker!r}"
    data = resp.json()
    assert isinstance(data, dict) and isinstance(data.get("error"), str) and data["error"], (
        f"Expected standardized {{'error': '<message>'}}, got {data!r}"
    )
    return data


def assert_httponly_cookie(resp: httpx.Response, cookie_name: str) -> str:
    set_cookies = resp.headers.get_list("set-cookie")
    matched = [c for c in set_cookies if c.startswith(f"{cookie_name}=")]
    assert matched, f"Missing Set-Cookie header for {cookie_name!r}; got {set_cookies!r}"
    cookie_hdr = matched[-1]
    lower = cookie_hdr.lower()
    assert "httponly" in lower, f"Cookie {cookie_name!r} missing HttpOnly: {cookie_hdr!r}"
    assert "samesite=lax" in lower, f"Cookie {cookie_name!r} missing SameSite=Lax: {cookie_hdr!r}"
    assert "path=/" in lower, f"Cookie {cookie_name!r} missing Path=/: {cookie_hdr!r}"
    val_part = cookie_hdr.split(";", 1)[0]
    return val_part.split("=", 1)[1]


def assert_cookie_cleared(resp: httpx.Response, cookie_name: str) -> None:
    set_cookies = resp.headers.get_list("set-cookie")
    matched = [c for c in set_cookies if c.startswith(f"{cookie_name}=")]
    assert matched, f"Missing clearing Set-Cookie for {cookie_name!r}; got {set_cookies!r}"
    cookie_hdr = matched[-1].lower()
    assert f"{cookie_name.lower()}=;" in cookie_hdr or "max-age=0" in cookie_hdr, (
        f"Cookie {cookie_name!r} was not cleared: {matched[-1]!r}"
    )


def assert_jwt_structure(
    token: str,
    expected_alg: str = "EdDSA",
    expected_typ: str | None = None,
    expected_iss: str = "sync-tool",
    expected_sub: str | None = None,
    expected_ws: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    header, payload = decode_jwt_unverified(token)
    assert header.get("alg") == expected_alg, f"Unexpected JWT alg: {header!r}"
    assert payload.get("iss") == expected_iss, f"Unexpected JWT iss: {payload!r}"
    assert payload.get("jti"), f"Missing jti in JWT: {payload!r}"
    assert payload.get("exp", 0) > payload.get("iat", 0), f"Invalid exp/iat: {payload!r}"
    if expected_typ is not None:
        assert payload.get("typ") == expected_typ, f"Unexpected JWT typ: {payload!r}"
    if expected_sub is not None:
        assert payload.get("sub") == expected_sub, f"Unexpected JWT sub: {payload!r}"
    if expected_ws is not None:
        assert payload.get("ws") == expected_ws, f"Unexpected JWT ws: {payload!r}"
    return header, payload


def assert_no_secret_leak(obj: Any, raw_secrets: Iterable[str]) -> None:
    serialized = obj if isinstance(obj, str) else json.dumps(obj)
    for secret in raw_secrets:
        assert secret not in serialized, "Raw API secret leaked in output!"
    for forbidden_field in ('"encrypted_key"', '"encrypted_dek"'):
        assert forbidden_field not in serialized, (
            f"Sensitive field {forbidden_field} exposed in API output!"
        )


def assert_graph_snapshot_schema(data: dict[str, Any]) -> None:
    required = {
        "workspace_id",
        "branch_id",
        "branch_name",
        "mutation_version",
        "nodes",
        "edges",
        "commits",
        "pending_conflicts_count",
        "cache_status",
    }
    missing = required - set(data.keys())
    assert not missing, f"Graph snapshot missing keys: {sorted(missing)}"
    assert isinstance(data["mutation_version"], int)
    assert isinstance(data["nodes"], list)
    assert isinstance(data["edges"], list)
    assert isinstance(data["commits"], list)
    assert isinstance(data["pending_conflicts_count"], int)
    assert isinstance(data["cache_status"], dict)
    assert isinstance(data["cache_status"].get("version"), int)


def assert_conflict_schema(conflict: dict[str, Any]) -> None:
    required = {
        "id",
        "conflict_type",
        "entity_ids",
        "existing",
        "proposed",
        "base_version",
        "created_at",
    }
    missing = required - set(conflict.keys())
    assert not missing, f"Conflict record missing keys: {sorted(missing)}"
    assert conflict["conflict_type"] in (
        "slug_collision",
        "dependency_cycle",
        "constraint_contradiction",
    )


def assert_ws_event(event: dict[str, Any], expected_type: str) -> None:
    actual = event.get("type") or event.get("event")
    assert actual == expected_type, f"Expected WS event {expected_type!r}, got {event!r}"


def assert_latency_under_ms(elapsed_ms: float, max_ms: float = 5.0) -> None:
    assert elapsed_ms < max_ms, (
        f"Presence broadcast latency {elapsed_ms:.3f}ms exceeded {max_ms:.3f}ms SLA"
    )


def wait_for_ingest_settled(
    platform: Any,
    actor: Any,
    workspace_id: str,
    branch: str = "main",
    prev_version: int | None = None,
    prev_conflicts: int | None = None,
    timeout: float = 10.0,
) -> dict[str, Any] | None:
    """Opaque-box wait until async manual ingestion settles on the branch in live mode."""
    if getattr(platform, "mode", None) == "mock":
        return None
    if prev_version is None and prev_conflicts is None:
        prev_version = 1
        prev_conflicts = 0
    deadline = time.monotonic() + timeout
    last_snap: dict[str, Any] | None = None
    while True:
        resp = platform.request(
            actor,
            "GET",
            f"/api/workspaces/{workspace_id}/branches/{branch}/graph",
        )
        if resp.status_code == 200:
            last_snap = resp.json()
            version_bumped = (
                prev_version is not None
                and last_snap.get("mutation_version", 0) > prev_version
            )
            conflicts_bumped = (
                prev_conflicts is not None
                and last_snap.get("pending_conflicts_count", 0) > prev_conflicts
            )
            if version_bumped or conflicts_bumped:
                return last_snap
        if time.monotonic() >= deadline:
            return last_snap
        time.sleep(0.1)
