from __future__ import annotations

import urllib.parse
from typing import Any

import httpx

from config import E2EConfig
from mocks.crypto_double import (
    Ed25519Signer,
    SanitizedLogCapture,
    VaultTransitDouble,
)
from mocks.gateway_transport import MockGatewayTransport
from mocks.github_oauth_double import GitHubOAuthDouble
from mocks.state_store import StateStore
from mocks.ws_hub_double import ClientIdentity, MockSSEStream, MockWSConnection, WSHubDouble

from .base import ActorSession, PlatformAdapter
from .sync_ws import WSHandshakeError


class _DelegatingTransport(httpx.BaseTransport):
    """Mutable transport wrapper so simulated Gateway restarts update active clients."""

    def __init__(self, inner: MockGatewayTransport) -> None:
        self.inner = inner

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        return self.inner.handle_request(request)

    def close(self) -> None:
        self.inner.close()


class MockPlatformAdapter(PlatformAdapter):
    """In-process pure-synchronous PlatformAdapter backed by contract-faithful doubles."""

    mode = "mock"

    def __init__(self, config: E2EConfig | None = None) -> None:
        self.config = config or E2EConfig.from_env("mock")
        self.ws_hub = WSHubDouble()
        self.store = StateStore(self.ws_hub)
        self.github_oauth = GitHubOAuthDouble()
        self.signer = Ed25519Signer(seed_b64=self.config.jwt_seed)
        self.vault = VaultTransitDouble()
        self.log_capture = SanitizedLogCapture()
        self._transport = MockGatewayTransport(
            store=self.store,
            ws_hub=self.ws_hub,
            github_oauth=self.github_oauth,
            signer=self.signer,
            vault=self.vault,
            log_capture=self.log_capture,
            frontend_url=self.config.frontend_url,
            github_oauth_url=self.config.github_oauth_url,
        )
        self._delegating_transport = _DelegatingTransport(self._transport)
        self._anon_client = httpx.Client(
            transport=self._delegating_transport,
            base_url=self.config.gateway_url,
            follow_redirects=False,
        )
        self._actors: list[ActorSession] = []
        self._open_streams: list[Any] = []

    def _new_client(self) -> httpx.Client:
        return httpx.Client(
            transport=self._delegating_transport,
            base_url=self.config.gateway_url,
            follow_redirects=False,
        )

    def restart_gateway(self) -> None:
        """Simulates a Gateway process restart using the same Ed25519 seed and PG/Redis state."""
        self.signer = Ed25519Signer(seed_b64=self.signer.seed_base64)
        self._transport = MockGatewayTransport(
            store=self.store,
            ws_hub=self.ws_hub,
            github_oauth=self.github_oauth,
            signer=self.signer,
            vault=self.vault,
            log_capture=self.log_capture,
            frontend_url=self.config.frontend_url,
            github_oauth_url=self.config.github_oauth_url,
        )
        self._delegating_transport.inner = self._transport

    def register_github_user(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
    ) -> dict[str, Any]:
        profile = self.github_oauth.register_user(
            login=login, name=name, avatar_url=avatar_url, github_id=github_id
        )
        return profile.to_api_dict()

    def login_via_oauth(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
        redirect: str = "/",
    ) -> ActorSession:
        profile = self.github_oauth.register_user(
            login=login, name=name, avatar_url=avatar_url, github_id=github_id
        )
        code = self.github_oauth.issue_code(profile.github_id)
        client = self._new_client()

        login_resp = client.get("/auth/github/login", params={"redirect": redirect})
        if login_resp.status_code != 302:
            client.close()
            raise RuntimeError(f"Expected 302 from /auth/github/login, got {login_resp.status_code}")

        location = login_resp.headers["location"]
        parsed = urllib.parse.urlparse(location)
        state = urllib.parse.parse_qs(parsed.query)["state"][0]

        cb_resp = client.get("/auth/github/callback", params={"code": code, "state": state})
        if cb_resp.status_code != 302:
            client.close()
            raise RuntimeError(
                f"Expected 302 from /auth/github/callback, got {cb_resp.status_code}: {cb_resp.text}"
            )

        session_jwt = client.cookies.get("sync_session")
        me_resp = client.get("/auth/me")
        if me_resp.status_code != 200:
            client.close()
            raise RuntimeError(f"Expected 200 from /auth/me, got {me_resp.status_code}")
        me_user = me_resp.json()["user"]

        actor = ActorSession(
            user_id=me_user["id"],
            github_id=me_user["github_id"],
            login=me_user["login"],
            name=me_user.get("name"),
            avatar_url=me_user.get("avatar_url"),
            session_jwt=session_jwt,
            client=client,
            web_client=client,
        )
        self._actors.append(actor)
        return actor

    def issue_oauth_code(self, login_or_github_id: str | int) -> str:
        """Helper for tests driving /auth/github/login + /callback manually."""
        return self.github_oauth.issue_code(login_or_github_id)

    def request(
        self,
        actor: ActorSession | None,
        method: str,
        path: str,
        **kwargs: Any,
    ) -> httpx.Response:
        client = actor.client if actor is not None else self._anon_client
        return client.request(method, path, **kwargs)

    def web_get(
        self,
        actor: ActorSession | None,
        path: str,
        **kwargs: Any,
    ) -> httpx.Response:
        client = actor.client if actor is not None else self._anon_client
        return client.get(path, **kwargs)

    def _validate_realtime_handshake(
        self,
        actor: ActorSession | None,
        path: str,
        branch: str | None,
        token: str | None,
        headers: dict[str, str] | None,
    ) -> tuple[dict[str, Any], str]:
        params: dict[str, str] = {}
        if branch is not None:
            params["branch"] = branch
        if token is not None:
            params["token"] = token
        call_headers = dict(headers or {})
        if path.endswith("/sse"):
            call_headers.setdefault("x-handshake-only", "1")
        resp = self.request(actor, "GET", path, params=params, headers=call_headers)
        if resp.status_code not in (101, 200):
            raise WSHandshakeError(resp.status_code, resp.text)

        # Resolve verified identity from the request context
        req_headers = dict(headers or {})
        auth_hdr = req_headers.get("Authorization") or req_headers.get("authorization")
        jwt_tok = None
        if auth_hdr and auth_hdr.startswith("Bearer "):
            jwt_tok = auth_hdr[7:].strip()
        elif actor is not None and actor.client.cookies.get("sync_session"):
            jwt_tok = actor.client.cookies.get("sync_session")
        elif token:
            jwt_tok = token

        claims = self.signer.verify(jwt_tok or "")
        user = self.store.users[str(claims["sub"])]
        branch_id = resp.headers.get("x-resolved-branch-id", "")
        return user, branch_id

    def open_ws(
        self,
        actor: ActorSession | None,
        workspace_id: str,
        branch: str = "main",
        token: str | None = None,
        headers: dict[str, str] | None = None,
        queue_size: int = 64,
    ) -> MockWSConnection:
        user, branch_id = self._validate_realtime_handshake(
            actor,
            f"/api/workspaces/{workspace_id}/ws",
            branch,
            token,
            headers,
        )
        conn = self.ws_hub.connect_ws(
            workspace_id=workspace_id,
            branch_id=branch_id,
            identity=ClientIdentity(
                user_id=user["id"],
                login=user["login"],
                name=user.get("name"),
                avatar_url=user.get("avatar_url"),
            ),
            queue_size=queue_size,
        )
        self._open_streams.append(conn)
        return conn

    def open_sse(
        self,
        actor: ActorSession | None,
        workspace_id: str,
        branch: str = "main",
        token: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> MockSSEStream:
        user, branch_id = self._validate_realtime_handshake(
            actor,
            f"/api/workspaces/{workspace_id}/sse",
            branch,
            token,
            headers,
        )
        conn = self.ws_hub.connect_sse(
            workspace_id=workspace_id,
            branch_id=branch_id,
            identity=ClientIdentity(
                user_id=user["id"],
                login=user["login"],
                name=user.get("name"),
                avatar_url=user.get("avatar_url"),
            ),
        )
        self._open_streams.append(conn)
        return conn

    def publish_mutation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
        nodes_written: int = 0,
        edges_written: int = 0,
    ) -> None:
        self.ws_hub.publish_mutation(
            workspace_id,
            branch_id,
            mutation_version,
            nodes_written=nodes_written,
            edges_written=edges_written,
        )

    def publish_invalidation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
    ) -> None:
        self.ws_hub.publish_invalidation(workspace_id, branch_id, mutation_version)

    def seed_conflict(
        self,
        workspace_id: str,
        branch_id: str,
        conflict_type: str = "slug_collision",
        entity_ids: list[str] | None = None,
        existing: dict[str, Any] | None = None,
        proposed: dict[str, Any] | None = None,
        base_version: int | None = None,
    ) -> dict[str, Any]:
        return self.store.seed_conflict(
            workspace_id=workspace_id,
            branch_id=branch_id,
            conflict_type=conflict_type,
            entity_ids=entity_ids,
            existing=existing,
            proposed=proposed,
            base_version=base_version,
        )

    def set_member_role(
        self, workspace_id: str, user_id: str, role: str | None
    ) -> None:
        self.store.set_member_role(workspace_id, user_id, role)

    def delete_user(self, user_id: str) -> None:
        self.store.delete_user(user_id)

    def preseed_user_without_github_id(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
    ) -> str:
        return self.store.preseed_user_without_github_id(login, name=name, avatar_url=avatar_url)

    def set_fault(self, fault_name: str, value: Any) -> None:
        if fault_name == "vault_down":
            self.vault.vault_down = bool(value)
        elif fault_name == "worker_down":
            self.store.faults["worker_down"] = bool(value)
        elif fault_name == "github_down":
            self.github_oauth.github_down = bool(value)
        elif fault_name == "github_error_code":
            self.github_oauth.github_error_code = int(value) if value is not None else None
        else:
            raise ValueError(f"Unknown fault: {fault_name!r}")

    def get_sanitized_logs(self) -> list[str]:
        return self.log_capture.get_lines()

    def get_byok_db_record(
        self, workspace_id: str, provider: str
    ) -> dict[str, Any] | None:
        return self.store.get_byok_db_record(workspace_id, provider)

    def get_stream_events(self) -> list[dict[str, Any]]:
        return list(self.store.stream_events)

    def get_redis_branch_version(
        self, workspace_id: str, branch_id: str
    ) -> int | None:
        return self.store.redis_branch_versions.get(
            f"branch:{workspace_id}:{branch_id}:version"
        )

    def get_upstream_captures(self) -> list[dict[str, Any]]:
        return list(self.store.upstream_captures)

    def mint_forged_jwt(
        self,
        kind: str,
        sub: str = "00000000-0000-0000-0000-000000000001",
        ws: str = "",
        typ: str = "session",
        jti: str | None = None,
        exp: int | None = None,
    ) -> str:
        return self.signer.mint_forged_jwt(
            kind=kind, sub=sub, ws=ws, typ=typ, jti=jti, exp=exp
        )

    def mint_valid_jwt(
        self,
        sub: str,
        typ: str = "session",
        ws: str = "",
        jti: str | None = None,
        ttl_seconds: int = 3600,
    ) -> str:
        return self.signer.issue(
            sub=sub, typ=typ, ws=ws, jti=jti, ttl_seconds=ttl_seconds
        )

    def reset(self) -> None:
        for stream in self._open_streams:
            try:
                stream.close()
            except Exception:
                pass
        self._open_streams.clear()
        for actor in self._actors:
            try:
                actor.close()
            except Exception:
                pass
        self._actors.clear()
        self.ws_hub.clear()
        self.store.clear()
        self.github_oauth.clear()
        self.vault.vault_down = False
        self.log_capture.clear()

    def close(self) -> None:
        self.reset()
        self._anon_client.close()
