"""Synchronous ASGI tests for Milestone M3 Worker HTTP API (services/worker/src/api.py)."""
import datetime
import importlib
import json
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

import psycopg
import pytest

from services.worker.src.api import create_app
from services.worker.src.config import WorkerConfig
from services.worker.src.export.blueprint import fetch_branch_snapshot
from services.worker.src.models import ContextExtractionResult, ExtractedNode, NodeType
from services.worker.src.orchestration.conflicts import ConflictAlreadyResolved
from services.worker.src.storage.graph import ZERO_UUID


WS_ID = "11111111-1111-1111-1111-111111111111"
BR_ID = "22222222-2222-2222-2222-222222222222"
ACTOR_ID = "33333333-3333-3333-3333-333333333333"
CONFLICT_ID = "44444444-4444-4444-4444-444444444444"
COMMIT_ID = "55555555-5555-5555-5555-555555555555"
TX_ID = "66666666-6666-6666-6666-666666666666"


# ---------- Synchronous ASGI Test Driver ----------

def _run_coro_sync(coro):
    """Drives an async coroutine that does not yield Futures/Tasks to completion."""
    try:
        yielded = coro.send(None)
    except StopIteration as done:
        return done.value
    raise RuntimeError(f"Coroutine yielded unexpectedly in sync ASGI test: {yielded!r}")


def _asgi_request(
    app,
    method: str,
    path: str,
    *,
    headers: Optional[Dict[str, str]] = None,
    body: Optional[bytes] = None,
    json_body: Any = None,
    query_string: str = "",
) -> Tuple[int, Dict[str, str], Any]:
    if json_body is not None:
        raw_body = json.dumps(json_body).encode("utf-8")
        hdrs = {"content-type": "application/json", **(headers or {})}
    else:
        raw_body = body or b""
        hdrs = dict(headers or {})

    raw_headers = [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in hdrs.items()]
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method.upper(),
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("utf-8"),
        "query_string": query_string.encode("latin-1"),
        "headers": raw_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 8000),
    }

    sent_body = False
    events: List[dict] = []

    async def receive():
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": raw_body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        events.append(message)

    _run_coro_sync(app(scope, receive, send))

    start = next(e for e in events if e["type"] == "http.response.start")
    resp_headers = {
        k.decode("latin-1").lower(): v.decode("latin-1")
        for k, v in start.get("headers", [])
    }
    resp_bytes = b"".join(e.get("body", b"") for e in events if e["type"] == "http.response.body")
    try:
        parsed = json.loads(resp_bytes.decode("utf-8")) if resp_bytes else None
    except Exception:
        parsed = resp_bytes.decode("utf-8", errors="replace")
    return start["status"], resp_headers, parsed


# ---------- Minimal Fake DB & Redis ----------

class _Result:
    def __init__(self, rows=None):
        self._rows = rows if isinstance(rows, list) else ([] if rows is None else [rows])

    async def fetchall(self):
        return self._rows

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class _Cursor:
    def __init__(self, queries, responder):
        self._queries = queries
        self._responder = responder
        self._res = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def execute(self, sql, params=None):
        self._queries.append((sql.strip(), params))
        self._res = self._responder(sql, params)

    async def fetchone(self):
        if isinstance(self._res, list):
            return self._res[0] if self._res else None
        return self._res

    async def fetchall(self):
        return self._res if isinstance(self._res, list) else []


class _FakeConn:
    def __init__(self, responder):
        self._responder = responder
        self.queries: List[Tuple[str, Any]] = []
        self.committed = False
        self.rolled_back = False
        self.closed = False

    class _Tx:
        def __init__(self, conn):
            self.conn = conn

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, *_):
            if exc_type is not None:
                self.conn.rolled_back = True
            else:
                self.conn.committed = True

    def transaction(self):
        return self._Tx(self)

    def cursor(self, row_factory=None):
        return _Cursor(self.queries, self._responder)

    async def execute(self, sql, params=None):
        self.queries.append((sql.strip(), params))
        return _Result(self._responder(sql, params))

    async def close(self):
        self.closed = True


class _FakeRedis:
    def __init__(self, store: Optional[Dict[str, Any]] = None, *, error: Optional[Exception] = None):
        self.store = dict(store or {})
        self.error = error
        self.deleted: List[str] = []
        self.published: List[Tuple[str, str]] = []
        self.closed = False

    async def get(self, key: str):
        if self.error:
            raise self.error
        return self.store.get(key)

    async def set(self, key: str, value: Any, **kwargs):
        if self.error:
            raise self.error
        self.store[key] = value
        return True

    async def delete(self, key: str):
        self.deleted.append(key)
        self.store.pop(key, None)

    async def publish(self, channel: str, payload: str):
        self.published.append((channel, payload))

    async def lrange(self, key: str, start: int, end: int):
        return self.store.get(key, [])

    async def lpush(self, key: str, value: str):
        self.store.setdefault(key, []).insert(0, value)

    async def ltrim(self, key: str, start: int, end: int):
        pass

    async def expire(self, key: str, ttl: int):
        pass

    async def aclose(self):
        self.closed = True


# ---------- Config & Blueprint SQL Tests ----------

def test_worker_config_api_fields_and_env_precedence(monkeypatch):
    import services.worker.src.config as cfg_mod

    monkeypatch.delenv("WORKER_API_HOST", raising=False)
    monkeypatch.delenv("WORKER_API_PORT", raising=False)
    monkeypatch.delenv("PORT", raising=False)
    importlib.reload(cfg_mod)
    assert cfg_mod.config.api_host == "0.0.0.0"
    assert cfg_mod.config.api_port == 8000
    assert isinstance(cfg_mod.config, cfg_mod.WorkerConfig)
    assert cfg_mod.config.stream_name == "queue:transcripts:completed"

    monkeypatch.setenv("WORKER_API_HOST", "127.0.0.1")
    monkeypatch.setenv("PORT", "9090")
    monkeypatch.setenv("WORKER_API_PORT", "")
    importlib.reload(cfg_mod)
    assert cfg_mod.config.api_host == "127.0.0.1"
    assert cfg_mod.config.api_port == 9090

    monkeypatch.setenv("WORKER_API_PORT", "8123")
    importlib.reload(cfg_mod)
    assert cfg_mod.config.api_port == 8123

    monkeypatch.delenv("WORKER_API_HOST", raising=False)
    monkeypatch.delenv("WORKER_API_PORT", raising=False)
    monkeypatch.delenv("PORT", raising=False)
    importlib.reload(cfg_mod)


def test_blueprint_select_includes_mutation_version():
    def responder(sql, params):
        if "FROM branches" in sql:
            return {"name": "main", "mutation_version": 4}
        if "FROM entity_embeddings" in sql:
            return [
                {
                    "id": "svc-auth",
                    "node_type": "Component",
                    "name": "Auth Service",
                    "description": "Issues JWTs",
                    "mutation_version": 3,
                }
            ]
        if "cypher(" in sql:
            return []
        return []

    conn = _FakeConn(responder)
    with patch("services.worker.src.export.blueprint.list_branch_conflicts", AsyncMock(return_value=[])):
        snap = _run_coro_sync(fetch_branch_snapshot(conn, WS_ID, BR_ID))

    select_sql = next(sql for sql, _ in conn.queries if "FROM entity_embeddings" in sql)
    assert "mutation_version" in select_sql
    assert snap["entities"][0]["mutation_version"] == 3


# ---------- Health Endpoint ----------

def test_health_endpoint():
    app = create_app()
    status, headers, body = _asgi_request(app, "GET", "/health")
    assert status == 200
    assert headers["content-type"].startswith("application/json")
    assert body == {"status": "ok", "service": "sync-worker-api"}


# ---------- Graph Endpoint ----------

def test_graph_endpoint_normalizes_nodes_edges_commits_and_redis_version():
    readonly_calls: List[bool] = []

    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "FROM branches" in sql:
            return {"name": "feat/stripe-v3", "mutation_version": 7}
        if "FROM entity_embeddings" in sql:
            return [
                {
                    "id": "api-gw",
                    "node_type": "Component",
                    "name": "API Gateway",
                    "description": "Go Chi gateway",
                    "mutation_version": 6,
                },
                {
                    "id": "jwt-rule",
                    "node_type": "Constraint",
                    "name": "Ed25519 Only",
                    "description": "Reject HS256",
                    # Omit mutation_version to verify fallback to branch version
                },
            ]
        if "cypher(" in sql:
            return [
                (json.dumps("api-gw"), json.dumps("API Gateway"), json.dumps("CONSTRAINED_BY"),
                 json.dumps("jwt-rule"), json.dumps("Ed25519 Only"))
            ]
        if "FROM context_conflicts" in sql:
            return [
                (CONFLICT_ID, "slug_collision", ["api-gw"], {"description": "old"}, {"nodes": []}, 5,
                 datetime.datetime(2026, 11, 27, 12, 0, tzinfo=datetime.timezone.utc))
            ]
        if "FROM context_commits" in sql:
            return [
                {
                    "id": COMMIT_ID,
                    "transcript_id": TX_ID,
                    "mutation_version": 7,
                    "nodes_written": 2,
                    "edges_written": 1,
                    "created_at": datetime.datetime(2026, 11, 27, 12, 30, tzinfo=datetime.timezone.utc),
                }
            ]
        return []

    conn = _FakeConn(responder)
    redis = _FakeRedis({f"branch:{WS_ID}:{BR_ID}:version": b"7"})

    def conn_factory(readonly: bool):
        readonly_calls.append(readonly)
        return conn

    app = create_app(db_conn_factory=conn_factory, redis_client=redis)
    status, _, body = _asgi_request(
        app,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/feat/stripe-v3/graph",
        headers={"X-Workspace-Id": WS_ID, "X-Branch-Id": BR_ID},
        query_string="commits_limit=500",  # should clamp to 100
    )

    assert status == 200
    assert readonly_calls == [True]
    assert conn.closed is True
    assert body["workspace_id"] == WS_ID
    assert body["branch_id"] == BR_ID
    assert body["branch_name"] == "feat/stripe-v3"
    assert body["mutation_version"] == 7
    assert body["pending_conflicts_count"] == 1
    assert body["cache_status"] == {"version": 7}
    assert body["nodes"] == [
        {
            "id": "api-gw",
            "node_type": "Component",
            "name": "API Gateway",
            "description": "Go Chi gateway",
            "mutation_version": 6,
        },
        {
            "id": "jwt-rule",
            "node_type": "Constraint",
            "name": "Ed25519 Only",
            "description": "Reject HS256",
            "mutation_version": 7,
        },
    ]
    assert body["edges"] == [
        {
            "id": "api-gw:CONSTRAINED_BY:jwt-rule",
            "source": "api-gw",
            "target": "jwt-rule",
            "edge_type": "CONSTRAINED_BY",
            "source_name": "API Gateway",
            "target_name": "Ed25519 Only",
        }
    ]
    assert body["commits"] == [
        {
            "id": COMMIT_ID,
            "transcript_id": TX_ID,
            "mutation_version": 7,
            "nodes_written": 2,
            "edges_written": 1,
            "created_at": "2026-11-27T12:30:00+00:00",
        }
    ]
    commit_query = next((sql, params) for sql, params in conn.queries if "FROM context_commits" in sql)
    assert commit_query[1][-1] == 100


def test_graph_endpoint_redis_fallback_and_empty_age_graph():
    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "FROM branches" in sql:
            return {"name": "main", "mutation_version": 3}
        if "FROM entity_embeddings" in sql:
            return []  # empty branch: AGE cypher must not even fail
        if "FROM context_conflicts" in sql:
            return []
        if "FROM context_commits" in sql:
            return []
        return []

    # 1) Redis miss (None) falls back to branch mutation_version
    app_miss = create_app(db_conn_factory=lambda ro: _FakeConn(responder), redis_client=_FakeRedis())
    status, _, body = _asgi_request(app_miss, "GET", f"/internal/workspaces/{WS_ID}/branches/main/graph")
    assert status == 200
    assert body["nodes"] == []
    assert body["edges"] == []
    assert body["commits"] == []
    assert body["pending_conflicts_count"] == 0
    assert body["cache_status"] == {"version": 3}

    # 2) Redis connection error falls back cleanly to branch mutation_version
    app_err = create_app(
        db_conn_factory=lambda ro: _FakeConn(responder),
        redis_client=_FakeRedis(error=ConnectionError("redis unavailable")),
    )
    status2, _, body2 = _asgi_request(app_err, "GET", f"/internal/workspaces/{WS_ID}/branches/main/graph")
    assert status2 == 200
    assert body2["cache_status"] == {"version": 3}


def test_graph_endpoint_handles_missing_age_graph_error():
    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "FROM branches" in sql:
            return {"name": "main", "mutation_version": 2}
        if "FROM entity_embeddings" in sql:
            return [{"id": "n1", "node_type": "Component", "name": "N1", "description": "Desc", "mutation_version": 2}]
        if "cypher(" in sql:
            raise psycopg.errors.UndefinedTable('graph "workspace_graph_x" does not exist')
        return []

    app = create_app(db_conn_factory=lambda ro: _FakeConn(responder), redis_client=_FakeRedis())
    status, _, body = _asgi_request(app, "GET", f"/internal/workspaces/{WS_ID}/branches/main/graph")
    assert status == 200
    assert len(body["nodes"]) == 1
    assert body["edges"] == []


# ---------- Scope & Header Validation ----------

def test_scope_validation_and_header_mismatch_errors():
    def missing_branch_responder(sql, params):
        return None

    app_missing = create_app(db_conn_factory=lambda ro: _FakeConn(missing_branch_responder))

    # Bad workspace ID -> 400
    st, _, body = _asgi_request(app_missing, "GET", "/internal/workspaces/bad$ws/branches/main/conflicts")
    assert st == 400
    assert "error" in body

    # X-Workspace-Id mismatch -> 400
    st, _, body = _asgi_request(
        app_missing,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts",
        headers={"X-Workspace-Id": "99999999-9999-9999-9999-999999999999"},
    )
    assert st == 400
    assert "X-Workspace-Id" in body["error"]

    # Bad X-Org-Id -> 400
    st, _, body = _asgi_request(
        app_missing,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts",
        headers={"X-Org-Id": "bad/org"},
    )
    assert st == 400
    assert "org_id" in body["error"]

    # Empty/whitespace branch -> 400
    st, _, body = _asgi_request(
        app_missing,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/   /conflicts",
    )
    assert st == 400

    # Unknown branch -> 404
    st, _, body = _asgi_request(
        app_missing,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/nonexistent/conflicts",
    )
    assert st == 404

    # X-Branch-Id mismatch against resolved branch UUID -> 400
    app_found = create_app(
        db_conn_factory=lambda ro: _FakeConn(
            lambda sql, params: {"id": BR_ID} if "FROM branches" in sql else []
        )
    )
    st, _, body = _asgi_request(
        app_found,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts",
        headers={"X-Branch-Id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"},
    )
    assert st == 400
    assert "X-Branch-Id" in body["error"]

    # psycopg.DataError during resolve_branch_id -> 400
    def data_err_responder(sql, params):
        raise psycopg.DataError("invalid input syntax for type uuid")

    app_data_err = create_app(db_conn_factory=lambda ro: _FakeConn(data_err_responder))
    st, _, _ = _asgi_request(app_data_err, "GET", f"/internal/workspaces/{WS_ID}/branches/main/conflicts")
    assert st == 400


# ---------- Conflicts List Endpoint ----------

def test_conflicts_list_endpoint():
    created = datetime.datetime(2026, 11, 27, 10, 0, tzinfo=datetime.timezone.utc)

    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "FROM context_conflicts" in sql:
            return [
                (
                    CONFLICT_ID,
                    "dependency_cycle",
                    ["svc-a", "svc-b"],
                    {"edge_type": "BLOCKS", "path": ["svc-b", "svc-a"]},
                    {"nodes": [], "edges": [{"source_id": "svc-a", "target_id": "svc-b", "edge_type": "BLOCKS"}]},
                    4,
                    created,
                )
            ]
        return []

    conn = _FakeConn(responder)
    app = create_app(db_conn_factory=lambda ro: conn)
    st, _, body = _asgi_request(
        app,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts",
        query_string="limit=10",
    )
    assert st == 200
    assert len(body["conflicts"]) == 1
    assert body["conflicts"][0]["id"] == CONFLICT_ID
    assert body["conflicts"][0]["base_version"] == 4
    assert body["conflicts"][0]["created_at"] == "2026-11-27T10:00:00+00:00"

    st_bad, _, _ = _asgi_request(
        app,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts",
        query_string="limit=notanint",
    )
    assert st_bad == 400


# ---------- Conflict Approve & Reject Endpoints ----------

def test_approve_conflict_success_actor_precedence_and_errors():
    readonly_flags: List[bool] = []
    proposed = {
        "nodes": [
            {
                "id": "api-gw",
                "name": "API Gateway",
                "node_type": "Component",
                "summary": "Updated summary",
                "confidence": 0.95,
            }
        ],
        "edges": [],
    }

    def ok_responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "SELECT proposed" in sql:
            return {"proposed": proposed, "transcript_id": TX_ID, "base_version": 5, "status": "pending"}
        if "UPDATE branches" in sql:
            return {"mutation_version": 8}
        if "UPDATE context_conflicts" in sql:
            return {"id": CONFLICT_ID}
        return None

    def ok_factory(readonly: bool):
        readonly_flags.append(readonly)
        return _FakeConn(ok_responder)

    redis = _FakeRedis()
    app = create_app(db_conn_factory=ok_factory, redis_client=redis)

    with patch("services.worker.src.storage.graph.generate_embeddings", AsyncMock(return_value=[[0.1] * 384])):
        st, _, body = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/approve",
            headers={"X-Actor-Id": ACTOR_ID, "X-Org-Id": "org-acme"},
            json_body={"actor_id": "ignored-body-actor"},
        )

    assert st == 200
    assert readonly_flags == [False]
    assert body == {
        "mutation_version": 8,
        "nodes_written": 1,
        "edges_written": 0,
        "conflicts_raised": 0,
        "versions_behind": 2,
        "conflict_id": CONFLICT_ID,
    }
    assert redis.store[f"branch:{WS_ID}:{BR_ID}:version"] == "8"
    assert any(ch == "liveblocks:mutations" for ch, _ in redis.published)

    # Already resolved (ConflictAlreadyResolved subclass of ValueError) -> 409
    def resolved_responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "SELECT proposed" in sql:
            return {"proposed": proposed, "transcript_id": TX_ID, "base_version": 5, "status": "approved"}
        return None

    app_resolved = create_app(db_conn_factory=lambda ro: _FakeConn(resolved_responder), redis_client=_FakeRedis())
    st_409, _, err_409 = _asgi_request(
        app_resolved,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/approve",
    )
    assert st_409 == 409
    assert "already approved" in err_409["error"]

    # Missing conflict -> 404
    def missing_conflict_responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        return None

    app_missing = create_app(db_conn_factory=lambda ro: _FakeConn(missing_conflict_responder))
    st_404, _, _ = _asgi_request(
        app_missing,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/approve",
    )
    assert st_404 == 404

    # Invalid JSON -> 400
    st_bad_json, _, _ = _asgi_request(
        app_missing,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/approve",
        body=b"{not-json",
    )
    assert st_bad_json == 400


def test_reject_conflict_200_409_404_and_actor_fallback():
    readonly_flags: List[bool] = []

    def ok_responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "UPDATE context_conflicts" in sql:
            return {"id": CONFLICT_ID}
        return None

    conn_ok = _FakeConn(ok_responder)

    def ok_factory(readonly: bool):
        readonly_flags.append(readonly)
        return conn_ok

    app_ok = create_app(db_conn_factory=ok_factory)
    st, _, body = _asgi_request(
        app_ok,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/reject",
    )
    assert st == 200
    assert readonly_flags == [False]
    assert body == {"rejected": True, "conflict_id": CONFLICT_ID}
    update_q = next(params for sql, params in conn_ok.queries if "UPDATE context_conflicts" in sql)
    assert update_q[0] == ZERO_UUID

    # False + existing row -> 409
    def already_rejected_responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "UPDATE context_conflicts" in sql:
            return None
        if "SELECT status" in sql:
            return {"status": "rejected"}
        return None

    app_409 = create_app(db_conn_factory=lambda ro: _FakeConn(already_rejected_responder))
    st_409, _, err_409 = _asgi_request(
        app_409,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/reject",
        json_body={"actor_id": ACTOR_ID},
    )
    assert st_409 == 409
    assert "already rejected" in err_409["error"]

    # False + missing row -> 404
    def missing_responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        return None

    app_404 = create_app(db_conn_factory=lambda ro: _FakeConn(missing_responder))
    st_404, _, _ = _asgi_request(
        app_404,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/reject",
    )
    assert st_404 == 404


# ---------- Queen & Blueprint Endpoints ----------

def test_queen_endpoint_success_and_validation():
    conn = _FakeConn(lambda sql, params: {"id": BR_ID} if "FROM branches" in sql else None)
    redis = _FakeRedis()
    fake_llm = object()

    mock_queen = AsyncMock(
        return_value={
            "answer": "Use Ed25519 tokens.",
            "context": "[Constraint] Ed25519 Only: Reject HS256",
            "conflicts": [],
            "mutation_version": 7,
            "cache_hit": True,
        }
    )

    app = create_app(db_conn_factory=lambda ro: conn, redis_client=redis, llm_client=fake_llm)
    with patch("services.worker.src.api.ask_queen", mock_queen):
        st, _, body = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/queen",
            json_body={"query": "How does auth work?", "synthesize": False},
        )

    assert st == 200
    assert body == {
        "answer": "Use Ed25519 tokens.",
        "context": "[Constraint] Ed25519 Only: Reject HS256",
        "conflicts": [],
        "mutation_version": 7,
        "cache_hit": True,
    }
    assert mock_queen.await_args.kwargs["llm"] is None
    assert mock_queen.await_args.kwargs["synthesize"] is False
    assert mock_queen.await_args.kwargs["redis_client"] is redis

    mock_queen.reset_mock()
    with patch("services.worker.src.api.ask_queen", mock_queen):
        st_synth, _, _ = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/queen",
            json_body={"query": "How does auth work?", "synthesize": True},
        )
    assert st_synth == 200
    assert mock_queen.await_args.kwargs["llm"] is fake_llm
    assert mock_queen.await_args.kwargs["synthesize"] is True

    # Invalid JSON / missing query / invalid synthesize -> 400
    st_empty, _, _ = _asgi_request(app, "POST", f"/internal/workspaces/{WS_ID}/branches/main/queen")
    assert st_empty == 400

    st_bad_type, _, _ = _asgi_request(
        app,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/queen",
        json_body={"query": 123},
    )
    assert st_bad_type == 400

    st_bad_synth, _, _ = _asgi_request(
        app,
        "POST",
        f"/internal/workspaces/{WS_ID}/branches/main/queen",
        json_body={"query": "ok", "synthesize": "yes"},
    )
    assert st_bad_synth == 400

    # ask_queen ValueError (empty query) -> 400; Branch not found -> 404
    with patch("services.worker.src.api.ask_queen", AsyncMock(side_effect=ValueError("Query must be 1-2000 characters"))):
        st_q, _, _ = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/queen",
            json_body={"query": "   "},
        )
        assert st_q == 400

    with patch("services.worker.src.api.ask_queen", AsyncMock(side_effect=ValueError(f"Branch not found: {BR_ID}"))):
        st_b, _, _ = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/queen",
            json_body={"query": "valid"},
        )
        assert st_b == 404


def test_blueprint_endpoint_success_and_invalid_budget():
    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "FROM branches" in sql:
            return {"name": "main", "mutation_version": 9}
        if "FROM entity_embeddings" in sql:
            return [
                {
                    "id": "svc-gw",
                    "node_type": "Component",
                    "name": "Gateway",
                    "description": "Chi HTTP router",
                    "mutation_version": 9,
                }
            ]
        if "cypher(" in sql:
            return []
        if "FROM context_conflicts" in sql:
            return []
        return []

    app = create_app(db_conn_factory=lambda ro: _FakeConn(responder))
    st, _, body = _asgi_request(
        app,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/main/blueprint",
        query_string="token_budget=1500",
    )
    assert st == 200
    assert body["branch_name"] == "main"
    assert body["mutation_version"] == 9
    assert "# Workspace Context Blueprint" in body["markdown"]
    assert "Gateway" in body["markdown"]

    st_bad, _, _ = _asgi_request(
        app,
        "GET",
        f"/internal/workspaces/{WS_ID}/branches/main/blueprint",
        query_string="token_budget=nope",
    )
    assert st_bad == 400


# ---------- Owned Connection autocommit & readonly Options ----------

def test_owned_psycopg_connections_use_autocommit_and_readonly_options():
    connect_calls: List[Tuple[str, Dict[str, Any]]] = []

    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "UPDATE context_conflicts" in sql:
            return {"id": CONFLICT_ID}
        return []

    async def fake_connect(dsn, **kwargs):
        connect_calls.append((dsn, kwargs))
        return _FakeConn(responder)

    app = create_app(db_url="postgresql://user:pass@db:5432/sync_tool")
    with patch("services.worker.src.api.psycopg.AsyncConnection.connect", side_effect=fake_connect):
        st_read, _, _ = _asgi_request(app, "GET", f"/internal/workspaces/{WS_ID}/branches/main/conflicts")
        st_write, _, _ = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/reject",
        )

    assert st_read == 200
    assert st_write == 200
    assert connect_calls[0] == (
        "postgresql://user:pass@db:5432/sync_tool",
        {"autocommit": True, "options": "-c default_transaction_read_only=on"},
    )
    assert connect_calls[1] == (
        "postgresql://user:pass@db:5432/sync_tool",
        {"autocommit": True},
    )


def test_post_synthesis_false_never_invokes_injected_llm_client():
    import types as py_types
    from services.worker.src.orchestration import queen as queen_mod

    conn = _FakeConn(lambda sql, params: {"id": BR_ID} if "FROM branches" in sql else None)
    redis = _FakeRedis()

    generate_content = AsyncMock(
        return_value=py_types.SimpleNamespace(text="SHOULD NOT BE CALLED")
    )
    fake_llm = py_types.SimpleNamespace(
        aio=py_types.SimpleNamespace(
            models=py_types.SimpleNamespace(generate_content=generate_content)
        )
    )

    async def fake_ainvoke(state, config=None):
        full_state = {
            **state,
            "mutation_version": 7,
            "query_vector": [0.1] * 384,
            "cache_hit": False,
            "context": "[Component] Auth: JWT",
            "conflicts": [],
        }
        res = await queen_mod.synthesis(full_state, config)
        return {**full_state, **res}

    app = create_app(db_conn_factory=lambda ro: conn, redis_client=redis, llm_client=fake_llm)
    with patch.object(queen_mod.queen, "ainvoke", side_effect=fake_ainvoke):
        st, _, body = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/queen",
            json_body={"query": "How does auth work?", "synthesize": False},
        )
        direct = _run_coro_sync(
            queen_mod.ask_queen(
                query="How does auth work?",
                workspace_id=WS_ID,
                branch_id=BR_ID,
                conn=conn,
                redis_client=redis,
                llm=fake_llm,
                synthesize=False,
            )
        )

    assert st == 200
    assert body["answer"] == "[Component] Auth: JWT"
    assert direct["answer"] == "[Component] Auth: JWT"
    assert generate_content.await_count == 0

    with patch.object(queen_mod.queen, "ainvoke", side_effect=fake_ainvoke):
        st_true, _, body_true = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/queen",
            json_body={"query": "How does auth work?", "synthesize": True},
        )
    assert st_true == 200
    assert body_true["answer"] == "SHOULD NOT BE CALLED"
    assert generate_content.await_count == 1


def test_blueprint_snapshot_graph_and_blueprint_handle_mixed_none_triple_names():
    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "FROM branches" in sql:
            return {"name": "main", "mutation_version": 5}
        if "FROM entity_embeddings" in sql:
            return [
                {
                    "id": "a",
                    "node_type": "Component",
                    "name": "Alpha",
                    "description": "Node A",
                    "mutation_version": 5,
                },
                {
                    "id": "b",
                    "node_type": "Component",
                    "name": "Beta",
                    "description": "Node B",
                    "mutation_version": 5,
                },
            ]
        if "cypher(" in sql:
            return [
                (json.dumps("a"), None, json.dumps("DEPENDS_ON"), json.dumps("b"), None),
                (json.dumps("a"), json.dumps("Alpha"), json.dumps("DEPENDS_ON"), json.dumps("c"), json.dumps("Gamma")),
                (json.dumps("a"), None, json.dumps("DEPENDS_ON"), json.dumps("d"), json.dumps("Delta")),
            ]
        if "FROM context_conflicts" in sql:
            return []
        if "FROM context_commits" in sql:
            return []
        return []

    snap = _run_coro_sync(fetch_branch_snapshot(_FakeConn(responder), WS_ID, BR_ID))
    assert len(snap["triples"]) == 3
    assert snap["triples"][0] == ("a", None, "DEPENDS_ON", "b", None)
    assert snap["triples"][1] == ("a", None, "DEPENDS_ON", "d", "Delta")
    assert snap["triples"][2] == ("a", "Alpha", "DEPENDS_ON", "c", "Gamma")

    app = create_app(db_conn_factory=lambda ro: _FakeConn(responder), redis_client=_FakeRedis())
    st_g, _, body_g = _asgi_request(app, "GET", f"/internal/workspaces/{WS_ID}/branches/main/graph")
    assert st_g == 200
    assert body_g["edges"] == [
        {
            "id": "a:DEPENDS_ON:b",
            "source": "a",
            "target": "b",
            "edge_type": "DEPENDS_ON",
            "source_name": "a",
            "target_name": "b",
        },
        {
            "id": "a:DEPENDS_ON:d",
            "source": "a",
            "target": "d",
            "edge_type": "DEPENDS_ON",
            "source_name": "a",
            "target_name": "Delta",
        },
        {
            "id": "a:DEPENDS_ON:c",
            "source": "a",
            "target": "c",
            "edge_type": "DEPENDS_ON",
            "source_name": "Alpha",
            "target_name": "Gamma",
        },
    ]

    st_bp, _, body_bp = _asgi_request(app, "GET", f"/internal/workspaces/{WS_ID}/branches/main/blueprint")
    assert st_bp == 200
    assert "(a)-[DEPENDS_ON]->(b)" in body_bp["markdown"]
    assert "(Alpha)-[DEPENDS_ON]->(Gamma)" in body_bp["markdown"]


def test_approve_conflict_acquires_and_closes_owned_redis_without_lifespan():
    proposed = {
        "nodes": [
            {
                "id": "api-gw",
                "name": "API Gateway",
                "node_type": "Component",
                "summary": "Updated summary",
                "confidence": 0.95,
            }
        ],
        "edges": [],
    }

    def responder(sql, params):
        if "FROM branches" in sql and "is_active" in sql:
            return {"id": BR_ID}
        if "SELECT proposed" in sql:
            return {"proposed": proposed, "transcript_id": TX_ID, "base_version": 5, "status": "pending"}
        if "UPDATE branches" in sql:
            return {"mutation_version": 8}
        if "UPDATE context_conflicts" in sql:
            return {"id": CONFLICT_ID}
        return None

    owned_redis = _FakeRedis()
    from_url_calls: List[str] = []

    def fake_from_url(url, **kwargs):
        from_url_calls.append(url)
        return owned_redis

    app = create_app(
        db_conn_factory=lambda ro: _FakeConn(responder),
        redis_url="redis://custom-host:6399/9",
    )
    with patch("services.worker.src.api.aioredis.from_url", side_effect=fake_from_url), patch(
        "services.worker.src.storage.graph.generate_embeddings", AsyncMock(return_value=[[0.1] * 384])
    ):
        st, _, body = _asgi_request(
            app,
            "POST",
            f"/internal/workspaces/{WS_ID}/branches/main/conflicts/{CONFLICT_ID}/approve",
            headers={"X-Actor-Id": ACTOR_ID},
        )

    assert st == 200
    assert body["conflict_id"] == CONFLICT_ID
    assert from_url_calls == ["redis://custom-host:6399/9"]
    assert owned_redis.store[f"branch:{WS_ID}:{BR_ID}:version"] == "8"
    assert any(ch == "liveblocks:mutations" for ch, _ in owned_redis.published)
    assert owned_redis.closed is True
