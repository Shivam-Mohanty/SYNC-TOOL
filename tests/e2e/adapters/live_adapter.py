from __future__ import annotations

import json
import queue
import threading
import time
import urllib.parse
from typing import Any, Callable

import httpx
import psycopg
import redis

from config import E2EConfig
from mocks.crypto_double import Ed25519Signer

from .base import ActorSession, PlatformAdapter
from .sync_ws import SyncWebSocketClient, WSHandshakeError


class LiveSSEStream:
    """Synchronous SSE stream backed by a dedicated httpx.Client + background reader thread."""

    def __init__(self, client: httpx.Client, url: str, headers: dict[str, str]) -> None:
        self._queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=256)
        self._closed = threading.Event()
        self._ready = threading.Event()
        self._handshake_error: WSHandshakeError | None = None
        self._connect_error: Exception | None = None
        self._resp: httpx.Response | None = None
        client_kwargs: dict[str, Any] = {
            "base_url": client.base_url,
            "headers": dict(client.headers),
            "cookies": httpx.Cookies(client.cookies),
            "timeout": client.timeout,
            "follow_redirects": client.follow_redirects,
        }
        if not isinstance(client._transport, httpx.HTTPTransport):
            client_kwargs["transport"] = client._transport
        self._client = httpx.Client(**client_kwargs)
        self._thread = threading.Thread(
            target=self._run, args=(url, headers), daemon=True
        )
        self._thread.start()
        ready = self._ready.wait(timeout=5.0)
        if self._handshake_error is not None:
            self.close()
            raise self._handshake_error
        if self._connect_error is not None:
            self.close()
            raise self._connect_error
        if not ready:
            self.close()
            raise TimeoutError("Timed out opening live SSE stream")

    def _run(self, url: str, headers: dict[str, str]) -> None:
        try:
            with self._client.stream("GET", url, headers=headers, timeout=None) as resp:
                self._resp = resp
                if resp.status_code != 200:
                    body = resp.read().decode("utf-8", errors="replace")
                    self._handshake_error = WSHandshakeError(resp.status_code, body)
                    self._ready.set()
                    return
                self._ready.set()
                data_lines: list[str] = []
                for line in resp.iter_lines():
                    if self._closed.is_set():
                        break
                    if line == "":
                        if data_lines:
                            raw = "\n".join(data_lines)
                            data_lines.clear()
                            try:
                                evt = json.loads(raw)
                                self._queue.put_nowait(evt)
                            except Exception:
                                pass
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].strip())
        except Exception as exc:
            if not self._ready.is_set():
                self._connect_error = exc
            self._ready.set()
        finally:
            self._resp = None

    def recv(self, timeout: float = 1.0) -> dict[str, Any]:
        try:
            return self._queue.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError("Timed out waiting for live SSE event") from exc

    def recv_until(
        self, predicate: Callable[[dict[str, Any]], bool], timeout: float = 2.0
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Timed out waiting for matching live SSE event")
            evt = self.recv(timeout=remaining)
            if predicate(evt):
                return evt

    def drain(self, timeout: float = 0.05) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                items.append(self._queue.get(timeout=min(remaining, 0.02)))
            except queue.Empty:
                break
        return items

    def close(self) -> None:
        self._closed.set()
        resp = self._resp
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass
        try:
            self._client.close()
        except Exception:
            pass


class LivePlatformAdapter(PlatformAdapter):
    """Live-stack PlatformAdapter targeting running Gateway, Worker, Web, Redis, PG, and Vault."""

    mode = "live"

    def __init__(self, config: E2EConfig | None = None) -> None:
        self.config = config or E2EConfig.from_env("live")
        self._anon_client = httpx.Client(
            base_url=self.config.gateway_url, follow_redirects=False, timeout=10.0
        )
        self._anon_web_client = httpx.Client(
            base_url=self.config.web_url, follow_redirects=False, timeout=10.0
        )
        self._signer = Ed25519Signer(seed_b64=self.config.jwt_seed)
        self._actors: list[ActorSession] = []
        self._open_streams: list[Any] = []

    def preflight_check(self) -> tuple[bool, list[str]]:
        errors: list[str] = []
        try:
            r = self._anon_client.get("/health", timeout=3.0)
            if r.status_code != 200:
                errors.append(f"Gateway /health returned HTTP {r.status_code}")
        except Exception as exc:
            errors.append(f"Gateway unreachable at {self.config.gateway_url}: {exc}")

        try:
            r = httpx.get(f"{self.config.worker_url}/health", timeout=3.0)
            if r.status_code != 200:
                errors.append(f"Worker /health returned HTTP {r.status_code}")
        except Exception as exc:
            errors.append(f"Worker unreachable at {self.config.worker_url}: {exc}")

        try:
            r = self._anon_web_client.get("/login", timeout=3.0)
            if r.status_code not in (200, 302, 307):
                errors.append(f"Web /login returned HTTP {r.status_code}")
        except Exception as exc:
            errors.append(f"Web unreachable at {self.config.web_url}: {exc}")

        return len(errors) == 0, errors

    def register_github_user(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
    ) -> dict[str, Any]:
        resp = httpx.post(
            f"{self.config.github_oauth_url}/__test/register",
            json={
                "login": login,
                "name": name,
                "avatar_url": avatar_url,
                "id": github_id,
            },
            timeout=5.0,
        )
        resp.raise_for_status()
        return resp.json()

    def login_via_oauth(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
        redirect: str = "/",
    ) -> ActorSession:
        self.register_github_user(login, name=name, avatar_url=avatar_url, github_id=github_id)
        client = httpx.Client(
            base_url=self.config.gateway_url, follow_redirects=False, timeout=10.0
        )
        web_client = httpx.Client(
            base_url=self.config.web_url, follow_redirects=False, timeout=10.0
        )
        login_resp = client.get("/auth/github/login", params={"redirect": redirect})
        if login_resp.status_code != 302:
            client.close()
            web_client.close()
            raise RuntimeError(f"Expected 302 from /auth/github/login, got {login_resp.status_code}")

        authorize_url = login_resp.headers["location"]
        auth_resp = httpx.get(
            authorize_url,
            params={"login": login},
            follow_redirects=False,
            timeout=5.0,
        )
        if auth_resp.status_code != 302:
            client.close()
            web_client.close()
            raise RuntimeError(f"Expected 302 from OAuth authorize mock, got {auth_resp.status_code}")

        parsed = urllib.parse.urlparse(auth_resp.headers["location"])
        qs = urllib.parse.parse_qs(parsed.query)
        cb_resp = client.get(
            "/auth/github/callback",
            params={"code": qs["code"][0], "state": qs["state"][0]},
        )
        if cb_resp.status_code != 302:
            client.close()
            web_client.close()
            raise RuntimeError(f"Expected 302 from /auth/github/callback, got {cb_resp.status_code}")

        session_jwt = client.cookies.get("sync_session")
        if session_jwt:
            web_client.cookies.set("sync_session", session_jwt)

        me = client.get("/auth/me").json()["user"]
        actor = ActorSession(
            user_id=me["id"],
            github_id=me["github_id"],
            login=me["login"],
            name=me.get("name"),
            avatar_url=me.get("avatar_url"),
            session_jwt=session_jwt,
            client=client,
            web_client=web_client,
        )
        self._actors.append(actor)
        return actor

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
        client = (
            (actor.web_client or actor.client)
            if actor is not None
            else self._anon_web_client
        )
        return client.get(path, **kwargs)

    def open_ws(
        self,
        actor: ActorSession | None,
        workspace_id: str,
        branch: str = "main",
        token: str | None = None,
        headers: dict[str, str] | None = None,
        queue_size: int = 64,
    ) -> SyncWebSocketClient:
        del queue_size
        ws_base = self.config.gateway_url.replace("https://", "wss://").replace("http://", "ws://")
        qp: dict[str, str] = {}
        if branch is not None:
            qp["branch"] = branch
        if token is not None:
            qp["token"] = token
        query = f"?{urllib.parse.urlencode(qp)}" if qp else ""
        url = f"{ws_base}/api/workspaces/{workspace_id}/ws{query}"

        hdrs = dict(headers or {})
        lower_keys = {k.lower() for k in hdrs}
        if actor is not None and actor.session_jwt and "cookie" not in lower_keys and "authorization" not in lower_keys:
            hdrs["Cookie"] = f"sync_session={actor.session_jwt}"

        conn = SyncWebSocketClient(url, headers=hdrs)
        self._open_streams.append(conn)
        return conn

    def open_sse(
        self,
        actor: ActorSession | None,
        workspace_id: str,
        branch: str = "main",
        token: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> LiveSSEStream:
        qp: dict[str, str] = {}
        if branch is not None:
            qp["branch"] = branch
        if token is not None:
            qp["token"] = token
        query = f"?{urllib.parse.urlencode(qp)}" if qp else ""
        url = f"{self.config.gateway_url}/api/workspaces/{workspace_id}/sse{query}"
        hdrs = dict(headers or {})
        lower_keys = {k.lower() for k in hdrs}
        if actor is not None and actor.session_jwt and "cookie" not in lower_keys and "authorization" not in lower_keys:
            hdrs["Cookie"] = f"sync_session={actor.session_jwt}"
        client = actor.client if actor is not None else self._anon_client
        stream = LiveSSEStream(client, url, hdrs)
        self._open_streams.append(stream)
        return stream

    def publish_mutation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
        nodes_written: int = 0,
        edges_written: int = 0,
    ) -> None:
        r = redis.Redis.from_url(self.config.redis_url)
        try:
            r.publish(
                "liveblocks:mutations",
                json.dumps(
                    {
                        "type": "MUTATION_COMMITTED",
                        "workspace_id": workspace_id,
                        "branch_id": branch_id,
                        "mutation_version": mutation_version,
                        "nodes_written": nodes_written,
                        "edges_written": edges_written,
                        "timestamp_ms": int(time.time() * 1000),
                    }
                ),
            )
        finally:
            r.close()

    def publish_invalidation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
    ) -> None:
        r = redis.Redis.from_url(self.config.redis_url)
        try:
            r.publish(
                "branch:invalidated",
                json.dumps(
                    {
                        "event": "BRANCH_CACHE_INVALIDATED",
                        "workspace_id": workspace_id,
                        "branch_id": branch_id,
                        "mutation_version": mutation_version,
                        "timestamp": time.time(),
                    }
                ),
            )
        finally:
            r.close()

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
        ents = entity_ids or ["auth-service"]
        ex = existing or {
            "node_type": "Component",
            "name": "AuthService",
            "description": "Legacy OAuth handler",
        }
        prop = proposed or {
            "has_meaningful_context": True,
            "nodes": [
                {
                    "id": ents[0],
                    "node_type": "Component",
                    "name": "AuthService",
                    "description": "Ed25519 JWT and GitHub OAuth2 engine",
                }
            ],
            "edges": [],
        }
        with psycopg.connect(self.config.database_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                if base_version is None:
                    cur.execute("SELECT mutation_version FROM branches WHERE id = %s;", (branch_id,))
                    base_version = int(cur.fetchone()[0])
                cur.execute(
                    """
                    INSERT INTO context_conflicts
                        (workspace_id, branch_id, conflict_type, entity_ids, existing, proposed, base_version, status)
                    VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, 'pending')
                    RETURNING id::text, created_at;
                    """,
                    (
                        workspace_id,
                        branch_id,
                        conflict_type,
                        ents,
                        json.dumps(ex),
                        json.dumps(prop),
                        base_version,
                    ),
                )
                cid, created_at = cur.fetchone()
                return {
                    "id": cid,
                    "conflict_type": conflict_type,
                    "entity_ids": ents,
                    "existing": ex,
                    "proposed": prop,
                    "base_version": base_version,
                    "created_at": created_at.isoformat(),
                }

    def set_member_role(
        self, workspace_id: str, user_id: str, role: str | None
    ) -> None:
        with psycopg.connect(self.config.database_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                if role is None:
                    cur.execute(
                        "DELETE FROM workspace_members WHERE workspace_id = %s AND user_id = %s;",
                        (workspace_id, user_id),
                    )
                else:
                    cur.execute(
                        """
                        INSERT INTO workspace_members (workspace_id, user_id, role)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (workspace_id, user_id) DO UPDATE SET role = EXCLUDED.role;
                        """,
                        (workspace_id, user_id, role),
                    )

    def delete_user(self, user_id: str) -> None:
        with psycopg.connect(self.config.database_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM users WHERE id = %s;", (user_id,))

    def preseed_user_without_github_id(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
    ) -> str:
        with psycopg.connect(self.config.database_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (login, name, avatar_url)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (login) DO UPDATE SET name = EXCLUDED.name
                    RETURNING id::text;
                    """,
                    (login, name, avatar_url),
                )
                return cur.fetchone()[0]

    def set_fault(self, fault_name: str, value: Any) -> None:
        raise NotImplementedError(f"Fault injection {fault_name!r} is mock-only")

    def get_sanitized_logs(self) -> list[str]:
        raise NotImplementedError("White-box log capture is mock-only")

    def get_byok_db_record(
        self, workspace_id: str, provider: str
    ) -> dict[str, Any] | None:
        with psycopg.connect(self.config.database_url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT provider, encrypted_dek, encrypted_key, key_nonce, key_hash, created_by::text, created_at, updated_at
                    FROM workspace_provider_keys
                    WHERE workspace_id = %s AND provider = %s;
                    """,
                    (workspace_id, provider),
                )
                row = cur.fetchone()
                if not row:
                    return None
                return {
                    "provider": row[0],
                    "encrypted_dek": row[1],
                    "encrypted_key": bytes(row[2]),
                    "key_nonce": bytes(row[3]),
                    "key_hash": row[4],
                    "created_by": row[5],
                    "created_at": row[6].isoformat(),
                    "updated_at": row[7].isoformat(),
                }

    def get_stream_events(self) -> list[dict[str, Any]]:
        r = redis.Redis.from_url(self.config.redis_url)
        try:
            entries = r.xrange("queue:transcripts:completed", count=100)
            out = []
            for entry_id, fields in entries:
                raw = fields.get(b"data") or fields.get("data")
                data = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
                out.append(
                    {
                        "stream": "queue:transcripts:completed",
                        "id": entry_id.decode("utf-8") if isinstance(entry_id, bytes) else entry_id,
                        "data": data,
                    }
                )
            return out
        finally:
            r.close()

    def get_redis_branch_version(
        self, workspace_id: str, branch_id: str
    ) -> int | None:
        r = redis.Redis.from_url(self.config.redis_url)
        try:
            val = r.get(f"branch:{workspace_id}:{branch_id}:version")
            return int(val) if val is not None else None
        finally:
            r.close()

    def get_upstream_captures(self) -> list[dict[str, Any]]:
        raise NotImplementedError("Upstream header capture is mock-only")

    def mint_forged_jwt(
        self,
        kind: str,
        sub: str = "00000000-0000-0000-0000-000000000001",
        ws: str = "",
        typ: str = "session",
        jti: str | None = None,
        exp: int | None = None,
    ) -> str:
        return self._signer.mint_forged_jwt(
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
        return self._signer.issue(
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

    def close(self) -> None:
        self.reset()
        self._anon_client.close()
        self._anon_web_client.close()
