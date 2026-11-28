from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Callable, Protocol, runtime_checkable

import httpx


@dataclass
class ActorSession:
    """Represents an authenticated user with an isolated httpx.Client cookie jar."""

    user_id: str
    github_id: int | None
    login: str
    name: str | None
    avatar_url: str | None
    session_jwt: str | None
    client: httpx.Client
    web_client: httpx.Client | None = None

    def close(self) -> None:
        self.client.close()
        if self.web_client is not None and self.web_client is not self.client:
            self.web_client.close()


@runtime_checkable
class WSConnection(Protocol):
    def send_json(self, payload: dict[str, Any]) -> None: ...
    def send_text(self, text: str) -> None: ...
    def recv(self, timeout: float = 1.0) -> dict[str, Any]: ...
    def recv_until(
        self, predicate: Callable[[dict[str, Any]], bool], timeout: float = 2.0
    ) -> dict[str, Any]: ...
    def drain(self, timeout: float = 0.05) -> list[dict[str, Any]]: ...
    def close(self) -> None: ...


@runtime_checkable
class SSEStream(Protocol):
    def recv(self, timeout: float = 1.0) -> dict[str, Any]: ...
    def recv_until(
        self, predicate: Callable[[dict[str, Any]], bool], timeout: float = 2.0
    ) -> dict[str, Any]: ...
    def drain(self, timeout: float = 0.05) -> list[dict[str, Any]]: ...
    def close(self) -> None: ...


class PlatformAdapter(ABC):
    """Opaque-box dual-mode (mock / live) adapter for the SYNC TOOL Phase 8 platform."""

    mode: str

    @abstractmethod
    def register_github_user(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
    ) -> dict[str, Any]:
        """Registers or updates a GitHub user profile in the OAuth provider."""

    @abstractmethod
    def login_via_oauth(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
        redirect: str = "/",
    ) -> ActorSession:
        """Executes full OAuth2 login -> callback flow and returns an ActorSession."""

    @abstractmethod
    def request(
        self,
        actor: ActorSession | None,
        method: str,
        path: str,
        **kwargs: Any,
    ) -> httpx.Response:
        """Sends an HTTP request to the Gateway using actor's cookie jar (or anonymous)."""

    @abstractmethod
    def web_get(
        self,
        actor: ActorSession | None,
        path: str,
        **kwargs: Any,
    ) -> httpx.Response:
        """Sends an HTTP GET to the Next.js Web frontend (or mock SSR routes)."""

    @abstractmethod
    def open_ws(
        self,
        actor: ActorSession | None,
        workspace_id: str,
        branch: str = "main",
        token: str | None = None,
        headers: dict[str, str] | None = None,
        queue_size: int = 64,
    ) -> WSConnection:
        """Opens a room-scoped WebSocket connection."""

    @abstractmethod
    def open_sse(
        self,
        actor: ActorSession | None,
        workspace_id: str,
        branch: str = "main",
        token: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> SSEStream:
        """Opens a room-scoped SSE stream."""

    @abstractmethod
    def publish_mutation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
        nodes_written: int = 0,
        edges_written: int = 0,
    ) -> None:
        """Publishes a MUTATION_COMMITTED event on Redis liveblocks:mutations."""

    @abstractmethod
    def publish_invalidation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
    ) -> None:
        """Publishes a BRANCH_CACHE_INVALIDATED event on Redis branch:invalidated."""

    @abstractmethod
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
        """Seeds a pending conflict directly in context_conflicts for conflict tests."""

    @abstractmethod
    def set_member_role(
        self, workspace_id: str, user_id: str, role: str | None
    ) -> None:
        """Assigns or updates (or removes if role=None) a user's role in workspace_members."""

    @abstractmethod
    def delete_user(self, user_id: str) -> None:
        """Deletes a user row from users."""

    @abstractmethod
    def preseed_user_without_github_id(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
    ) -> str:
        """Pre-seeds a user row with github_id=NULL (simulating tokenctl user) and returns user_id."""

    @abstractmethod
    def set_fault(self, fault_name: str, value: Any) -> None:
        """Configures fault injection (vault_down, worker_down, github_down, github_error_code)."""

    @abstractmethod
    def get_sanitized_logs(self) -> list[str]:
        """Returns captured Gateway log lines after sanitizer processing."""

    @abstractmethod
    def get_byok_db_record(
        self, workspace_id: str, provider: str
    ) -> dict[str, Any] | None:
        """Returns raw DB row for workspace_provider_keys (ciphertext/nonce verification)."""

    @abstractmethod
    def get_stream_events(self) -> list[dict[str, Any]]:
        """Returns enqueued StreamEvent records from queue:transcripts:completed."""

    @abstractmethod
    def get_redis_branch_version(
        self, workspace_id: str, branch_id: str
    ) -> int | None:
        """Returns branch:{ws}:{br}:version from Redis."""

    @abstractmethod
    def get_upstream_captures(self) -> list[dict[str, Any]]:
        """Returns captured outbound /v1/* upstream proxy metadata."""

    @abstractmethod
    def mint_forged_jwt(
        self,
        kind: str,
        sub: str = "00000000-0000-0000-0000-000000000001",
        ws: str = "",
        typ: str = "session",
        jti: str | None = None,
        exp: int | None = None,
    ) -> str:
        """Mints a forged/expired/invalid JWT for security boundary tests."""

    @abstractmethod
    def mint_valid_jwt(
        self,
        sub: str,
        typ: str = "session",
        ws: str = "",
        jti: str | None = None,
        ttl_seconds: int = 3600,
    ) -> str:
        """Mints a validly signed Ed25519 JWT using the active seed."""

    @abstractmethod
    def reset(self) -> None:
        """Resets test state between tests."""

    @abstractmethod
    def close(self) -> None:
        """Releases adapter resources."""
