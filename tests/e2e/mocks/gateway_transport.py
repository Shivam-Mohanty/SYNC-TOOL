from __future__ import annotations

import hashlib
import json
import re
import time
import urllib.parse
import uuid
from http.cookies import SimpleCookie
from typing import Any, Iterator

import httpx

from .crypto_double import (
    Ed25519Signer,
    InvalidTokenError,
    SanitizedLogCapture,
    VaultTransitDouble,
    VaultUnavailableError,
    decrypt_with_dek,
    encrypt_with_dek,
    wipe_bytes,
)
from .github_oauth_double import GitHubOAuthDouble, GitHubUpstreamError
from .state_store import (
    ROLE_LEVELS,
    ConflictAlreadyResolvedError,
    ConflictNotFoundError,
    StateStore,
)
from .ws_hub_double import ClientIdentity, MockSSEStream, WSHubDouble

SUPPORTED_BYOK_PROVIDERS = {"openai", "anthropic", "gemini"}
SUPPORTED_SOURCE_TYPES = {"transcript", "design_doc", "rfc"}
MAX_INGEST_CONTENT_BYTES = 512 * 1024

_RE_WS_BASE = re.compile(r"^/api/workspaces/([^/]+)$")
_RE_BRANCHES = re.compile(r"^/api/workspaces/([^/]+)/branches$")
_RE_TOKENS = re.compile(r"^/api/workspaces/([^/]+)/tokens$")
_RE_TOKEN_ITEM = re.compile(r"^/api/workspaces/([^/]+)/tokens/([^/]+)$")
_RE_BYOK = re.compile(r"^/api/workspaces/([^/]+)/byok$")
_RE_BYOK_ITEM = re.compile(r"^/api/workspaces/([^/]+)/byok/([^/]+)$")
_RE_INGEST = re.compile(r"^/api/workspaces/([^/]+)/ingest$")
_RE_WS_ROUTE = re.compile(r"^/api/workspaces/([^/]+)/ws$")
_RE_SSE_ROUTE = re.compile(r"^/api/workspaces/([^/]+)/sse$")
_RE_CONFLICT_ACTION = re.compile(
    r"^/api/workspaces/([^/]+)/branches/(.+)/conflicts/([^/]+)/(approve|reject)$"
)
_RE_BRANCH_SUB = re.compile(
    r"^/api/workspaces/([^/]+)/branches/(.+)/(graph|conflicts|queen|blueprint)$"
)


def _is_valid_uuid(val: str) -> bool:
    try:
        uuid.UUID(str(val))
        return True
    except (ValueError, AttributeError):
        return False


def _sanitize_redirect(raw: str | None) -> str:
    if not raw:
        return "/"
    val = raw.strip()
    if val.startswith("/") and not val.startswith("//") and not val.startswith("/\\"):
        return val
    return "/"


class _SSEByteStream(httpx.SyncByteStream):
    """Streams events from MockSSEStream as valid SSE text/event-stream frames."""

    def __init__(self, sse_conn: MockSSEStream) -> None:
        self._conn = sse_conn

    def __iter__(self) -> Iterator[bytes]:
        try:
            while True:
                try:
                    evt = self._conn.recv(timeout=0.25)
                except TimeoutError:
                    yield b": keepalive\n\n"
                    continue
                evt_type = evt.get("type") or evt.get("event") or "message"
                payload = json.dumps(evt)
                chunk = f"event: {evt_type}\ndata: {payload}\n\n".encode("utf-8")
                yield chunk
        except Exception:
            return

    def close(self) -> None:
        self._conn.close()


class MockGatewayTransport(httpx.BaseTransport):
    """Contract-faithful synchronous httpx.BaseTransport double for Go Gateway + Worker + Next.js."""

    def __init__(
        self,
        store: StateStore,
        ws_hub: WSHubDouble,
        github_oauth: GitHubOAuthDouble,
        signer: Ed25519Signer,
        vault: VaultTransitDouble,
        log_capture: SanitizedLogCapture,
        frontend_url: str = "http://localhost:3000",
        github_oauth_url: str = "https://github.com",
    ) -> None:
        self.store = store
        self.ws_hub = ws_hub
        self.github_oauth = github_oauth
        self.signer = signer
        self.vault = vault
        self.log_capture = log_capture
        self.frontend_url = frontend_url.rstrip("/")
        self.github_oauth_url = github_oauth_url.rstrip("/")

    # ── Helpers ────────────────────────────────────────────────────────────────

    def _cors_headers(self) -> list[tuple[str, str]]:
        return [
            ("access-control-allow-origin", self.frontend_url),
            ("access-control-allow-credentials", "true"),
            ("access-control-allow-methods", "GET, POST, PUT, DELETE, OPTIONS"),
            (
                "access-control-allow-headers",
                "Authorization, Content-Type, X-Workspace-Id, X-Branch-Id, X-Provider",
            ),
        ]

    def _json(
        self,
        status: int,
        payload: Any,
        extra_headers: list[tuple[str, str]] | None = None,
    ) -> httpx.Response:
        headers = [("content-type", "application/json")] + self._cors_headers()
        if extra_headers:
            headers.extend(extra_headers)
        return httpx.Response(status_code=status, headers=headers, json=payload)

    def _error(
        self, status: int, message: str, extra_headers: list[tuple[str, str]] | None = None
    ) -> httpx.Response:
        return self._json(status, {"error": message}, extra_headers=extra_headers)

    def _parse_cookies(self, request: httpx.Request) -> dict[str, str]:
        raw = request.headers.get("cookie", "")
        if not raw:
            return {}
        cookie = SimpleCookie()
        cookie.load(raw)
        return {k: v.value for k, v in cookie.items()}

    def _extract_token(
        self, request: httpx.Request, query_params: dict[str, list[str]], allow_query: bool = False
    ) -> tuple[str | None, str | None]:
        """Returns (token, error_message). Bearer takes precedence over sync_session cookie."""
        auth_header = request.headers.get("authorization")
        if auth_header is not None:
            if not auth_header.startswith("Bearer ") or not auth_header[7:].strip():
                return None, "malformed authorization header"
            return auth_header[7:].strip(), None

        cookies = self._parse_cookies(request)
        if "sync_session" in cookies and cookies["sync_session"]:
            return cookies["sync_session"], None

        if allow_query and "token" in query_params and query_params["token"]:
            return query_params["token"][0], None

        return None, "missing credentials"

    def _verify_claims(
        self, token: str, require_typ: str | None = None
    ) -> tuple[dict[str, Any] | None, str | None]:
        try:
            claims = self.signer.verify(token)
        except InvalidTokenError as exc:
            return None, str(exc)
        if require_typ is not None and claims.get("typ") != require_typ:
            return None, f"expected typ={require_typ!r}"
        return claims, None

    def _authorize_workspace(
        self,
        request: httpx.Request,
        workspace_id: str,
        min_role: str,
        allow_query_token: bool = False,
        query_params: dict[str, list[str]] | None = None,
    ) -> tuple[dict[str, Any] | None, str | None, httpx.Response | None]:
        qp = query_params or {}
        token, err = self._extract_token(request, qp, allow_query=allow_query_token)
        if err or not token:
            return None, None, self._error(401, err or "unauthorized")

        claims, verr = self._verify_claims(token)
        if verr or claims is None:
            return None, None, self._error(401, verr or "unauthorized")

        if not _is_valid_uuid(workspace_id):
            return None, None, self._error(400, "invalid workspace uuid")

        user_id = str(claims["sub"])
        if user_id not in self.store.users:
            return None, None, self._error(401, "user not found")

        typ = claims.get("typ")
        if typ == "api":
            if claims.get("ws") != workspace_id:
                return None, None, self._error(403, "api token scoped to different workspace")
            role = self.store.check_api_token(str(claims["jti"]), workspace_id, user_id)
            if role is None:
                return None, None, self._error(403, "api token revoked or forbidden")
        elif typ == "session":
            role = self.store.get_member_role(workspace_id, user_id)
            if role is None:
                return None, None, self._error(403, "workspace membership required")
        else:
            return None, None, self._error(401, "unsupported token type")

        if ROLE_LEVELS.get(role, 0) < ROLE_LEVELS[min_role]:
            return None, None, self._error(403, f"requires role {min_role}")

        return claims, role, None

    def _read_json_body(self, request: httpx.Request) -> tuple[dict[str, Any] | None, httpx.Response | None]:
        try:
            raw = request.content.decode("utf-8")
            data = json.loads(raw) if raw else {}
            if not isinstance(data, dict):
                return None, self._error(400, "json body must be an object")
            return data, None
        except Exception:
            return None, self._error(400, "invalid json body")

    # ── Request Dispatch ───────────────────────────────────────────────────────

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        method = request.method.upper()
        url = request.url
        path = urllib.parse.unquote(url.path)
        qp = urllib.parse.parse_qs(url.query.decode("utf-8") if isinstance(url.query, bytes) else str(url.query))

        self.log_capture.log(
            f"{method} {path} auth={request.headers.get('authorization', '')}"
        )

        if method == "OPTIONS":
            return httpx.Response(204, headers=self._cors_headers())

        # Health
        if method == "GET" and path == "/health":
            return self._json(200, {"status": "ok", "service": "sync-gateway"})

        # OAuth2 & Auth
        if method == "GET" and path == "/auth/github/login":
            return self._handle_github_login(qp)
        if method == "GET" and path == "/auth/github/callback":
            return self._handle_github_callback(request, qp)
        if method == "GET" and path == "/auth/me":
            return self._handle_auth_me(request)
        if method == "POST" and path == "/auth/logout":
            return self._handle_auth_logout()

        # Workspaces list & create
        if path == "/api/workspaces":
            if method == "GET":
                return self._handle_list_workspaces(request)
            if method == "POST":
                return self._handle_create_workspace(request)

        # Branches list & create
        m = _RE_BRANCHES.match(path)
        if m:
            ws_id = m.group(1)
            if method == "GET":
                return self._handle_list_branches(request, ws_id)
            if method == "POST":
                return self._handle_create_branch(request, ws_id)

        # API Tokens
        m = _RE_TOKENS.match(path)
        if m:
            ws_id = m.group(1)
            if method == "GET":
                return self._handle_list_tokens(request, ws_id)
            if method == "POST":
                return self._handle_create_token(request, ws_id)

        m = _RE_TOKEN_ITEM.match(path)
        if m and method == "DELETE":
            return self._handle_revoke_token(request, m.group(1), m.group(2))

        # BYOK
        m = _RE_BYOK.match(path)
        if m:
            ws_id = m.group(1)
            if method == "GET":
                return self._handle_list_byok(request, ws_id)
            if method == "PUT":
                return self._handle_put_byok(request, ws_id)

        m = _RE_BYOK_ITEM.match(path)
        if m and method == "DELETE":
            return self._handle_delete_byok(request, m.group(1), m.group(2))

        # Manual Ingestion
        m = _RE_INGEST.match(path)
        if m and method == "POST":
            return self._handle_ingest(request, m.group(1))

        # WS / SSE handshakes
        m = _RE_WS_ROUTE.match(path)
        if m and method == "GET":
            return self._handle_ws_handshake(request, m.group(1), qp)

        m = _RE_SSE_ROUTE.match(path)
        if m and method == "GET":
            return self._handle_sse_stream(request, m.group(1), qp)

        # Worker-proxied conflict approve / reject
        m = _RE_CONFLICT_ACTION.match(path)
        if m and method == "POST":
            return self._handle_conflict_action(
                request, m.group(1), m.group(2), m.group(3), m.group(4)
            )

        # Worker-proxied branch graph / conflicts / queen / blueprint
        m = _RE_BRANCH_SUB.match(path)
        if m:
            ws_id, br_ref, sub = m.groups()
            if sub == "graph" and method == "GET":
                return self._handle_graph(request, ws_id, br_ref)
            if sub == "conflicts" and method == "GET":
                return self._handle_conflicts_list(request, ws_id, br_ref)
            if sub == "queen" and method == "POST":
                return self._handle_queen(request, ws_id, br_ref)
            if sub == "blueprint" and method == "GET":
                return self._handle_blueprint(request, ws_id, br_ref, qp)

        # LLM Proxy /v1/*
        if path.startswith("/v1/") and method == "POST":
            return self._handle_llm_proxy(request, path)

        # Simulated Next.js App Router pages
        if method == "GET" and path in ("/", "/login", "/conflicts", "/ingest", "/settings"):
            return self._handle_web_route(request, path)

        return self._error(404, f"route not found: {method} {path}")

    # ── Auth Handlers ──────────────────────────────────────────────────────────

    def _handle_github_login(self, qp: dict[str, list[str]]) -> httpx.Response:
        redirect_path = _sanitize_redirect((qp.get("redirect") or ["/"])[0])
        state = uuid.uuid4().hex
        self.store.oauth_states[state] = {
            "redirect": redirect_path,
            "created_at": time.time(),
        }
        authorize_url = (
            f"{self.github_oauth_url}/login/oauth/authorize"
            f"?client_id=sync-tool-e2e&redirect_uri={urllib.parse.quote(self.frontend_url + '/auth/github/callback', safe='')}"
            f"&state={state}&scope=read%3Auser"
        )
        headers = [
            ("location", authorize_url),
            (
                "set-cookie",
                f"sync_oauth_state={state}; HttpOnly; SameSite=Lax; Path=/; Max-Age=600",
            ),
        ] + self._cors_headers()
        return httpx.Response(302, headers=headers)

    def _handle_github_callback(
        self, request: httpx.Request, qp: dict[str, list[str]]
    ) -> httpx.Response:
        if "error" in qp:
            return self._error(401, f"github oauth error: {qp['error'][0]}")

        state = (qp.get("state") or [""])[0]
        code = (qp.get("code") or [""])[0]
        cookies = self._parse_cookies(request)
        cookie_state = cookies.get("sync_oauth_state", "")

        if not state or not cookie_state or state != cookie_state:
            return self._error(403, "oauth state mismatch")
        if state not in self.store.oauth_states:
            return self._error(403, "unknown or expired oauth state")
        if not code:
            return self._error(400, "missing authorization code")

        state_rec = self.store.oauth_states.pop(state)
        redirect_path = _sanitize_redirect(state_rec.get("redirect"))

        try:
            access_token = self.github_oauth.exchange_code(code)
            profile = self.github_oauth.get_user(access_token)
        except GitHubUpstreamError as exc:
            status = 401 if exc.status_code == 401 else 502
            return self._error(status, exc.message)

        user = self.store.upsert_oauth_user(
            github_id=int(profile["id"]),
            login=str(profile["login"]),
            name=profile.get("name"),
            avatar_url=profile.get("avatar_url"),
        )
        session_jwt = self.signer.issue(
            sub=user["id"],
            typ="session",
            ws="",
            ttl_seconds=86400,
        )
        target = f"{self.frontend_url}{redirect_path}"
        headers = [
            ("location", target),
            (
                "set-cookie",
                f"sync_session={session_jwt}; HttpOnly; SameSite=Lax; Path=/",
            ),
            (
                "set-cookie",
                "sync_oauth_state=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0",
            ),
        ] + self._cors_headers()
        return httpx.Response(302, headers=headers)

    def _handle_auth_me(self, request: httpx.Request) -> httpx.Response:
        token, err = self._extract_token(request, {}, allow_query=False)
        if err or not token:
            return self._error(401, err or "unauthorized")

        claims, verr = self._verify_claims(token, require_typ="session")
        if verr or claims is None:
            return self._error(401, verr or "unauthorized")

        user_id = str(claims["sub"])
        user = self.store.users.get(user_id)
        if user is None:
            return self._error(401, "user not found")

        workspaces = self.store.get_user_workspaces(user_id)
        return self._json(
            200,
            {
                "user": {
                    "id": user["id"],
                    "github_id": user["github_id"],
                    "login": user["login"],
                    "name": user["name"],
                    "avatar_url": user["avatar_url"],
                },
                "workspaces": [
                    {"id": w["id"], "name": w["name"], "role": w["role"]}
                    for w in workspaces
                ],
            },
        )

    def _handle_auth_logout(self) -> httpx.Response:
        return self._json(
            200,
            {"ok": True},
            extra_headers=[
                (
                    "set-cookie",
                    "sync_session=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0",
                )
            ],
        )

    # ── Workspaces & Branches ──────────────────────────────────────────────────

    def _handle_list_workspaces(self, request: httpx.Request) -> httpx.Response:
        token, err = self._extract_token(request, {}, allow_query=False)
        if err or not token:
            return self._error(401, err or "unauthorized")
        claims, verr = self._verify_claims(token, require_typ="session")
        if verr or claims is None:
            return self._error(401, verr or "unauthorized")
        user_id = str(claims["sub"])
        if user_id not in self.store.users:
            return self._error(401, "user not found")
        return self._json(200, {"workspaces": self.store.get_user_workspaces(user_id)})

    def _handle_create_workspace(self, request: httpx.Request) -> httpx.Response:
        token, err = self._extract_token(request, {}, allow_query=False)
        if err or not token:
            return self._error(401, err or "unauthorized")
        claims, verr = self._verify_claims(token, require_typ="session")
        if verr or claims is None:
            return self._error(401, verr or "unauthorized")
        user_id = str(claims["sub"])
        if user_id not in self.store.users:
            return self._error(401, "user not found")

        body, berr = self._read_json_body(request)
        if berr or body is None:
            return berr  # type: ignore[return-value]
        name = str(body.get("name", "")).strip()
        if not name or len(name) > 100:
            return self._error(400, "workspace name must be 1-100 characters")

        ws, branch = self.store.create_workspace(name, user_id)
        return self._json(201, {"workspace": ws, "branch": branch})

    def _handle_list_branches(self, request: httpx.Request, ws_id: str) -> httpx.Response:
        _, _, err_resp = self._authorize_workspace(request, ws_id, "viewer")
        if err_resp:
            return err_resp
        branches = [
            {
                "id": b["id"],
                "workspace_id": b["workspace_id"],
                "name": b["name"],
                "mutation_version": b["mutation_version"],
                "is_active": b["is_active"],
            }
            for b in self.store.branches.values()
            if b["workspace_id"] == ws_id
        ]
        return self._json(200, {"branches": branches})

    def _handle_create_branch(self, request: httpx.Request, ws_id: str) -> httpx.Response:
        _, _, err_resp = self._authorize_workspace(request, ws_id, "contributor")
        if err_resp:
            return err_resp
        body, berr = self._read_json_body(request)
        if berr or body is None:
            return berr  # type: ignore[return-value]
        name = str(body.get("name", "")).strip()
        if not name or len(name) > 100:
            return self._error(400, "branch name must be 1-100 characters")
        try:
            branch = self.store.create_branch(ws_id, name)
        except ValueError as exc:
            return self._error(409, str(exc))
        return self._json(201, {"branch": branch})

    # ── API Tokens ─────────────────────────────────────────────────────────────

    def _handle_list_tokens(self, request: httpx.Request, ws_id: str) -> httpx.Response:
        _, _, err_resp = self._authorize_workspace(request, ws_id, "admin")
        if err_resp:
            return err_resp
        return self._json(200, {"tokens": self.store.list_api_tokens(ws_id)})

    def _handle_create_token(self, request: httpx.Request, ws_id: str) -> httpx.Response:
        claims, _, err_resp = self._authorize_workspace(request, ws_id, "admin")
        if err_resp or claims is None:
            return err_resp  # type: ignore[return-value]
        body, berr = self._read_json_body(request)
        if berr or body is None:
            return berr  # type: ignore[return-value]

        name = str(body.get("name", "")).strip()
        if not name or len(name) > 100:
            return self._error(400, "token name must be 1-100 characters")
        try:
            ttl_hours = int(body.get("ttl_hours", 720))
        except (TypeError, ValueError):
            return self._error(400, "ttl_hours must be an integer")
        if ttl_hours <= 0:
            return self._error(400, "ttl_hours must be positive")

        jti = str(uuid.uuid4())
        now = int(time.time())
        exp = now + ttl_hours * 3600
        jwt_str = self.signer.issue(
            sub=str(claims["sub"]),
            typ="api",
            ws=ws_id,
            jti=jti,
            iat=now,
            exp=exp,
        )
        rec = self.store.insert_api_token(jti, ws_id, str(claims["sub"]), name, exp)
        return self._json(
            201,
            {
                "token": jwt_str,
                "jti": jti,
                "name": name,
                "expires_at": rec["expires_at"],
            },
        )

    def _handle_revoke_token(
        self, request: httpx.Request, ws_id: str, jti: str
    ) -> httpx.Response:
        _, _, err_resp = self._authorize_workspace(request, ws_id, "admin")
        if err_resp:
            return err_resp
        if not _is_valid_uuid(jti):
            return self._error(400, "invalid token jti uuid")
        outcome = self.store.revoke_api_token(ws_id, jti)
        if outcome == "not_found":
            return self._error(404, "api token not found")
        if outcome == "already_revoked":
            return self._error(409, "api token already revoked")
        return self._json(200, {"revoked": True, "jti": jti})

    # ── BYOK Vault KMS ─────────────────────────────────────────────────────────

    def _handle_list_byok(self, request: httpx.Request, ws_id: str) -> httpx.Response:
        _, _, err_resp = self._authorize_workspace(request, ws_id, "admin")
        if err_resp:
            return err_resp
        return self._json(200, {"keys": self.store.list_byok_keys(ws_id)})

    def _handle_put_byok(self, request: httpx.Request, ws_id: str) -> httpx.Response:
        claims, _, err_resp = self._authorize_workspace(request, ws_id, "admin")
        if err_resp or claims is None:
            return err_resp  # type: ignore[return-value]
        body, berr = self._read_json_body(request)
        if berr or body is None:
            return berr  # type: ignore[return-value]

        provider = str(body.get("provider", "")).strip().lower()
        api_key = str(body.get("api_key", "")).strip()
        if provider not in SUPPORTED_BYOK_PROVIDERS:
            return self._error(400, f"unsupported provider: {provider!r}")
        if not api_key:
            return self._error(400, "api_key must be non-empty")

        self.log_capture.log(
            f"PUT /byok workspace={ws_id} provider={provider} key={api_key}"
        )

        try:
            dek, wrapped_dek = self.vault.generate_data_key()
        except VaultUnavailableError as exc:
            return self._error(503, str(exc))

        try:
            ciphertext, nonce, key_hash = encrypt_with_dek(
                bytes(dek), api_key.encode("utf-8")
            )
        finally:
            wipe_bytes(dek)

        res = self.store.upsert_byok_key(
            workspace_id=ws_id,
            provider=provider,
            encrypted_dek=wrapped_dek,
            encrypted_key=ciphertext,
            key_nonce=nonce,
            key_hash=key_hash,
            created_by=str(claims["sub"]),
        )
        return self._json(200, res)

    def _handle_delete_byok(
        self, request: httpx.Request, ws_id: str, provider: str
    ) -> httpx.Response:
        _, _, err_resp = self._authorize_workspace(request, ws_id, "admin")
        if err_resp:
            return err_resp
        prov = provider.strip().lower()
        if prov not in SUPPORTED_BYOK_PROVIDERS:
            return self._error(400, f"unsupported provider: {prov!r}")
        deleted = self.store.delete_byok_key(ws_id, prov)
        if not deleted:
            return self._error(404, f"no byok key configured for {prov}")
        return self._json(200, {"deleted": True, "provider": prov})

    # ── Manual Ingestion ───────────────────────────────────────────────────────

    def _handle_ingest(self, request: httpx.Request, ws_id: str) -> httpx.Response:
        claims, _, err_resp = self._authorize_workspace(request, ws_id, "contributor")
        if err_resp or claims is None:
            return err_resp  # type: ignore[return-value]
        body, berr = self._read_json_body(request)
        if berr or body is None:
            return berr  # type: ignore[return-value]

        source_type = str(body.get("source_type", "transcript")).strip().lower()
        if source_type not in SUPPORTED_SOURCE_TYPES:
            return self._error(400, f"invalid source_type: {source_type!r}")

        branch_ref = str(body.get("branch", "main")).strip()
        branch = self.store.resolve_branch(ws_id, branch_ref)
        if branch is None:
            return self._error(404, f"branch not found: {branch_ref}")

        raw_content = body.get("content")
        raw_turns = body.get("turns")

        turns: list[dict[str, Any]] = []
        if isinstance(raw_turns, list) and raw_turns:
            for t in raw_turns:
                if not isinstance(t, dict) or not str(t.get("content", "")).strip():
                    return self._error(400, "each turn must have non-empty content")
                content_str = str(t["content"])
                if len(content_str.encode("utf-8")) > MAX_INGEST_CONTENT_BYTES:
                    return self._error(413, "ingest payload exceeds size limit")
                turn_obj: dict[str, Any] = {
                    "role": str(t.get("role") or "user"),
                    "content": content_str,
                }
                if "timestamp" in t and t["timestamp"] is not None:
                    turn_obj["timestamp"] = int(t["timestamp"])
                turns.append(turn_obj)
        elif isinstance(raw_content, str) and raw_content.strip():
            if len(raw_content.encode("utf-8")) > MAX_INGEST_CONTENT_BYTES:
                return self._error(413, "ingest payload exceeds size limit")
            turns.append({"role": "user", "content": raw_content})
        else:
            return self._error(400, "either non-empty content or turns is required")

        transcript_id = str(uuid.uuid4())
        idempotency_key = str(body.get("idempotency_key") or uuid.uuid4())
        total_chars = sum(len(t["content"]) for t in turns)

        event = {
            "idempotency_key": idempotency_key,
            "workspace_id": ws_id,
            "branch_id": branch["id"],
            "transcript_id": transcript_id,
            "actor_id": str(claims["sub"]),
            "provider": "manual",
            "model": "manual-import",
            "source_type": source_type,
            "title": str(body.get("title", "")),
            "turns": turns,
            "usage": {
                "prompt_tokens": max(1, total_chars // 4),
                "completion_tokens": 0,
            },
            "completed_at_ms": int(time.time() * 1000),
        }
        self.store.enqueue_and_process_stream_event(event)
        return self._json(
            202,
            {
                "accepted": True,
                "transcript_id": transcript_id,
                "branch_id": branch["id"],
                "idempotency_key": idempotency_key,
            },
        )

    # ── Worker-Proxied Routes ──────────────────────────────────────────────────

    def _resolve_worker_context(
        self, request: httpx.Request, ws_id: str, br_ref: str, min_role: str
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None, httpx.Response | None]:
        claims, role, err_resp = self._authorize_workspace(request, ws_id, min_role)
        if err_resp or claims is None or role is None:
            return None, None, None, err_resp
        if self.store.faults.get("worker_down"):
            return None, None, None, self._error(502, "worker service unavailable")
        branch = self.store.resolve_branch(ws_id, br_ref)
        if branch is None:
            return None, None, None, self._error(404, f"branch not found: {br_ref}")
        return claims, branch, role, None

    def _handle_graph(
        self, request: httpx.Request, ws_id: str, br_ref: str
    ) -> httpx.Response:
        _, branch, _, err_resp = self._resolve_worker_context(
            request, ws_id, br_ref, "viewer"
        )
        if err_resp or branch is None:
            return err_resp  # type: ignore[return-value]
        return self._json(200, self.store.get_graph_snapshot(ws_id, branch["id"]))

    def _handle_conflicts_list(
        self, request: httpx.Request, ws_id: str, br_ref: str
    ) -> httpx.Response:
        _, branch, _, err_resp = self._resolve_worker_context(
            request, ws_id, br_ref, "viewer"
        )
        if err_resp or branch is None:
            return err_resp  # type: ignore[return-value]
        return self._json(200, {"conflicts": self.store.list_conflicts(ws_id, branch["id"])})

    def _handle_conflict_action(
        self,
        request: httpx.Request,
        ws_id: str,
        br_ref: str,
        conflict_id: str,
        action: str,
    ) -> httpx.Response:
        claims, branch, _, err_resp = self._resolve_worker_context(
            request, ws_id, br_ref, "admin"
        )
        if err_resp or claims is None or branch is None:
            return err_resp  # type: ignore[return-value]
        if not _is_valid_uuid(conflict_id):
            return self._error(400, "invalid conflict uuid")

        actor_id = str(claims["sub"])
        try:
            if action == "approve":
                res = self.store.approve_conflict(conflict_id, ws_id, branch["id"], actor_id)
            else:
                res = self.store.reject_conflict(conflict_id, ws_id, branch["id"], actor_id)
        except ConflictNotFoundError as exc:
            return self._error(404, str(exc))
        except ConflictAlreadyResolvedError as exc:
            return self._error(409, str(exc))

        return self._json(200, res)

    def _handle_queen(
        self, request: httpx.Request, ws_id: str, br_ref: str
    ) -> httpx.Response:
        _, branch, _, err_resp = self._resolve_worker_context(
            request, ws_id, br_ref, "viewer"
        )
        if err_resp or branch is None:
            return err_resp  # type: ignore[return-value]
        body, berr = self._read_json_body(request)
        if berr or body is None:
            return berr  # type: ignore[return-value]
        query = str(body.get("query", ""))
        synthesize = bool(body.get("synthesize", True))
        try:
            res = self.store.ask_queen(ws_id, branch["id"], query, synthesize=synthesize)
        except ValueError as exc:
            return self._error(400, str(exc))
        return self._json(200, res)

    def _handle_blueprint(
        self,
        request: httpx.Request,
        ws_id: str,
        br_ref: str,
        qp: dict[str, list[str]],
    ) -> httpx.Response:
        _, branch, _, err_resp = self._resolve_worker_context(
            request, ws_id, br_ref, "viewer"
        )
        if err_resp or branch is None:
            return err_resp  # type: ignore[return-value]
        raw_budget = (qp.get("budget") or ["2000"])[0]
        try:
            budget = int(raw_budget)
        except ValueError:
            return self._error(400, "invalid budget parameter")
        return self._json(200, self.store.export_blueprint(ws_id, branch["id"], budget))

    # ── WS / SSE Handshake Routes ──────────────────────────────────────────────

    def _handle_ws_handshake(
        self,
        request: httpx.Request,
        ws_id: str,
        qp: dict[str, list[str]],
    ) -> httpx.Response:
        claims, _, err_resp = self._authorize_workspace(
            request, ws_id, "viewer", allow_query_token=True, query_params=qp
        )
        if err_resp or claims is None:
            return err_resp  # type: ignore[return-value]
        br_ref = (qp.get("branch") or ["main"])[0]
        branch = self.store.resolve_branch(ws_id, br_ref)
        if branch is None:
            return self._error(404, f"branch not found: {br_ref}")
        return httpx.Response(
            101,
            headers=[
                ("upgrade", "websocket"),
                ("connection", "Upgrade"),
                ("x-resolved-branch-id", branch["id"]),
            ]
            + self._cors_headers(),
        )

    def _handle_sse_stream(
        self,
        request: httpx.Request,
        ws_id: str,
        qp: dict[str, list[str]],
    ) -> httpx.Response:
        claims, _, err_resp = self._authorize_workspace(
            request, ws_id, "viewer", allow_query_token=True, query_params=qp
        )
        if err_resp or claims is None:
            return err_resp  # type: ignore[return-value]
        br_ref = (qp.get("branch") or ["main"])[0]
        branch = self.store.resolve_branch(ws_id, br_ref)
        if branch is None:
            return self._error(404, f"branch not found: {br_ref}")
        if request.headers.get("x-handshake-only") == "1":
            return httpx.Response(
                200,
                headers=[
                    ("content-type", "text/event-stream"),
                    ("cache-control", "no-cache"),
                    ("x-resolved-branch-id", branch["id"]),
                ]
                + self._cors_headers(),
            )
        user = self.store.users[str(claims["sub"])]
        sse_conn = self.ws_hub.connect_sse(
            workspace_id=ws_id,
            branch_id=branch["id"],
            identity=ClientIdentity(
                user_id=user["id"],
                login=user["login"],
                name=user.get("name"),
                avatar_url=user.get("avatar_url"),
            ),
        )
        return httpx.Response(
            200,
            headers=[
                ("content-type", "text/event-stream"),
                ("cache-control", "no-cache"),
                ("x-resolved-branch-id", branch["id"]),
            ]
            + self._cors_headers(),
            stream=_SSEByteStream(sse_conn),
        )

    # ── LLM Proxy /v1/* ────────────────────────────────────────────────────────

    def _handle_llm_proxy(self, request: httpx.Request, path: str) -> httpx.Response:
        auth_header = request.headers.get("authorization", "")
        if not auth_header.startswith("Bearer ") or not auth_header[7:].strip():
            return self._error(401, "missing bearer token")
        token = auth_header[7:].strip()

        claims, verr = self._verify_claims(token)
        if verr or claims is None:
            return self._error(401, verr or "invalid token")

        if claims.get("typ") != "api" or not claims.get("ws"):
            return self._error(401, "api token required for /v1 proxy")

        ws_id = str(claims["ws"])
        header_ws = request.headers.get("x-workspace-id")
        if header_ws and header_ws != ws_id:
            return self._error(403, "workspace mismatch")

        user_id = str(claims["sub"])
        role = self.store.check_api_token(str(claims["jti"]), ws_id, user_id)
        if role is None or ROLE_LEVELS.get(role, 0) < ROLE_LEVELS["contributor"]:
            return self._error(403, "api token revoked or insufficient role")

        body, berr = self._read_json_body(request)
        if berr or body is None:
            return berr  # type: ignore[return-value]

        model = str(body.get("model", "gpt-4o-mini"))
        provider = request.headers.get("x-provider", "").strip().lower()
        if not provider:
            if model.startswith("claude"):
                provider = "anthropic"
            elif model.startswith("gemini"):
                provider = "gemini"
            else:
                provider = "openai"

        byok_used = False
        decrypted_sha256 = None
        byok_rec = self.store.get_byok_db_record(ws_id, provider)
        if byok_rec is not None:
            try:
                dek = self.vault.decrypt_data_key(byok_rec["encrypted_dek"])
            except VaultUnavailableError as exc:
                return self._error(503, str(exc))
            try:
                raw_key = decrypt_with_dek(
                    bytes(dek), byok_rec["encrypted_key"], byok_rec["key_nonce"]
                )
                decrypted_sha256 = hashlib.sha256(raw_key).hexdigest()
                byok_used = True
                self.log_capture.log(
                    f"Proxy upstream call ws={ws_id} provider={provider} key={raw_key.decode('utf-8', 'ignore')}"
                )
            finally:
                wipe_bytes(dek)

        # Capture sanitized upstream headers & key hash (mirrors SanitizeUpstreamHeaders)
        forwarded_headers = {
            k.lower(): v
            for k, v in request.headers.items()
            if k.lower()
            not in ("authorization", "x-workspace-id", "x-branch-id", "x-provider", "x-actor-id", "host")
        }
        self.store.upstream_captures.append(
            {
                "path": path,
                "workspace_id": ws_id,
                "provider": provider,
                "model": model,
                "byok_used": byok_used,
                "decrypted_key_sha256": decrypted_sha256,
                "forwarded_headers": forwarded_headers,
            }
        )

        return self._json(
            200,
            {
                "id": f"chatcmpl-{uuid.uuid4().hex[:12]}",
                "object": "chat.completion",
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": "Synchronized proxy response",
                        },
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 12, "completion_tokens": 6, "total_tokens": 18},
            },
        )

    # ── Simulated Next.js App Router Routes ────────────────────────────────────

    def _handle_web_route(self, request: httpx.Request, path: str) -> httpx.Response:
        cookies = self._parse_cookies(request)
        session_jwt = cookies.get("sync_session", "")
        user: dict[str, Any] | None = None
        workspaces: list[dict[str, Any]] = []

        if session_jwt:
            claims, verr = self._verify_claims(session_jwt, require_typ="session")
            if not verr and claims is not None:
                user = self.store.users.get(str(claims["sub"]))
                if user is not None:
                    workspaces = self.store.get_user_workspaces(user["id"])

        if path == "/login":
            if user is not None:
                return httpx.Response(302, headers=[("location", "/")])
            html = (
                "<!doctype html><html><head><title>Login - SYNC TOOL</title></head>"
                "<body><main data-testid='login-page'>"
                "<h1>SYNC TOOL</h1>"
                "<a href='/auth/github/login' data-testid='github-login-btn'>Sign in with GitHub</a>"
                "</main></body></html>"
            )
            return httpx.Response(200, headers=[("content-type", "text/html; charset=utf-8")], text=html)

        if user is None:
            return httpx.Response(302, headers=[("location", "/login")])

        active_ws = workspaces[0] if workspaces else {"id": "", "name": "None", "role": "viewer"}
        role = active_ws["role"]
        titles = {
            "/": "Knowledge Graph Canvas",
            "/conflicts": "Conflict Resolution Dashboard",
            "/ingest": "Manual Ingestion Portal",
            "/settings": "Settings & BYOK Management",
        }
        html = (
            f"<!doctype html><html><head><title>{titles[path]} - SYNC TOOL</title></head>"
            f"<body><div data-testid='app-shell' data-route='{path}' data-user='{user['login']}' "
            f"data-role='{role}' data-workspace='{active_ws['id']}'>"
            f"<header data-testid='topbar'><span>{user['login']}</span><span>{active_ws['name']}</span></header>"
            f"<main><h1>{titles[path]}</h1></main>"
            f"<footer data-testid='timeline-bar'>Version</footer>"
            f"</div></body></html>"
        )
        return httpx.Response(200, headers=[("content-type", "text/html; charset=utf-8")], text=html)
