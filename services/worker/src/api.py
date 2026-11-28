"""
Internal HTTP API for the SYNC TOOL Python Worker (Phase 8).

Exposes branch graph snapshots, conflict listing/approval/rejection, Queen Agent
queries, and Markdown blueprint exports over Starlette + Uvicorn for the Go
Gateway reverse proxy.
"""
import asyncio
import inspect
import json
import logging
import sys
from contextlib import asynccontextmanager
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

import psycopg
from psycopg.rows import dict_row
import redis.asyncio as aioredis
from starlette.applications import Starlette
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from .config import config as worker_config
from .export.blueprint import DEFAULT_TOKEN_BUDGET, fetch_branch_snapshot, render_blueprint
from .orchestration.conflicts import (
    ConflictAlreadyResolved,
    approve_conflict,
    list_branch_conflicts,
    reject_conflict,
)
from .orchestration.queen import ask_queen
from .storage.graph import ZERO_UUID, resolve_branch_id, safe_branch_id, safe_org_id

logger = logging.getLogger("worker.api")


class _ApiError(Exception):
    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


async def _api_error_handler(request: Request, exc: _ApiError) -> JSONResponse:
    return JSONResponse({"error": exc.detail}, status_code=exc.status_code)


async def _http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    return JSONResponse({"error": exc.detail}, status_code=exc.status_code, headers=exc.headers)


async def _unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception("Unhandled error in worker API: %s", exc)
    return JSONResponse({"error": "Internal server error"}, status_code=500)


@asynccontextmanager
async def _open_conn(app: Starlette, *, readonly: bool):
    factory = app.state.db_conn_factory
    if factory is not None:
        conn = factory(readonly)
        if inspect.isawaitable(conn):
            conn = await conn
    else:
        kwargs: Dict[str, Any] = {"autocommit": True}
        if readonly:
            kwargs["options"] = "-c default_transaction_read_only=on"
        conn = await psycopg.AsyncConnection.connect(app.state.db_url, **kwargs)
    try:
        yield conn
    finally:
        close_fn = getattr(conn, "close", None)
        if close_fn is not None:
            closed = close_fn()
            if inspect.isawaitable(closed):
                await closed


def _acquire_redis(app: Starlette) -> Tuple[Optional[aioredis.Redis], bool]:
    if app.state.redis_client is not None:
        return app.state.redis_client, False
    if app.state.redis_url:
        return aioredis.from_url(app.state.redis_url), True
    return None, False


async def _close_if_owned(redis_client: Optional[aioredis.Redis], owned: bool) -> None:
    if owned and redis_client is not None:
        try:
            await redis_client.aclose()
        except Exception:
            pass


async def _resolve_scope(request: Request, conn: Any) -> Tuple[str, str, Optional[str]]:
    ws = request.path_params.get("ws", "")
    try:
        safe_org_id(ws)
    except ValueError as exc:
        raise _ApiError(400, str(exc)) from exc

    hdr_ws = (request.headers.get("X-Workspace-Id") or "").strip()
    if hdr_ws and hdr_ws != ws:
        raise _ApiError(400, "X-Workspace-Id header does not match path workspace")

    org_id = (request.headers.get("X-Org-Id") or "").strip() or None
    if org_id is not None:
        try:
            safe_org_id(org_id)
        except ValueError as exc:
            raise _ApiError(400, str(exc)) from exc

    raw_branch = (request.path_params.get("branch") or "").strip()
    if not raw_branch:
        raise _ApiError(400, "Branch parameter must not be empty")

    try:
        branch_id = await resolve_branch_id(ws, raw_branch, conn=conn)
    except ValueError as exc:
        raise _ApiError(404, str(exc)) from exc
    except psycopg.DataError as exc:
        raise _ApiError(400, f"Invalid workspace or branch identifier: {exc}") from exc

    try:
        safe_branch_id(branch_id)
    except ValueError as exc:
        raise _ApiError(400, str(exc)) from exc

    hdr_br = (request.headers.get("X-Branch-Id") or "").strip()
    if hdr_br:
        try:
            safe_branch_id(hdr_br)
        except ValueError as exc:
            raise _ApiError(400, str(exc)) from exc
        if hdr_br != branch_id:
            raise _ApiError(400, "X-Branch-Id header does not match resolved branch")

    return ws, branch_id, org_id


def _parse_int_param(
    request: Request,
    name: str,
    default: int,
    *,
    min_val: Optional[int] = None,
    max_val: Optional[int] = None,
    clamp: bool = False,
) -> int:
    raw = request.query_params.get(name)
    if raw is None or raw == "":
        return default
    try:
        val = int(raw)
    except ValueError as exc:
        raise _ApiError(400, f"Invalid integer query parameter '{name}': {raw!r}") from exc
    if clamp:
        if min_val is not None:
            val = max(min_val, val)
        if max_val is not None:
            val = min(max_val, val)
    else:
        if min_val is not None and val < min_val:
            raise _ApiError(400, f"Query parameter '{name}' must be >= {min_val}")
        if max_val is not None and val > max_val:
            raise _ApiError(400, f"Query parameter '{name}' must be <= {max_val}")
    return val


async def _read_optional_json(request: Request) -> Dict[str, Any]:
    raw = await request.body()
    if not raw or not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise _ApiError(400, f"Invalid JSON body: {exc}") from exc
    if not isinstance(data, dict):
        raise _ApiError(400, "JSON body must be an object")
    return data


async def _read_required_json(request: Request) -> Dict[str, Any]:
    raw = await request.body()
    if not raw or not raw.strip():
        raise _ApiError(400, "Request JSON body is required")
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise _ApiError(400, f"Invalid JSON body: {exc}") from exc
    if not isinstance(data, dict):
        raise _ApiError(400, "JSON body must be an object")
    return data


def _extract_actor_id(request: Request, body: Dict[str, Any]) -> str:
    hdr_actor = (request.headers.get("X-Actor-Id") or "").strip()
    if hdr_actor:
        return hdr_actor
    raw_body_actor = body.get("actor_id")
    if isinstance(raw_body_actor, str) and raw_body_actor.strip():
        return raw_body_actor.strip()
    return ZERO_UUID


async def health(request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "sync-worker-api"}, status_code=200)


async def get_branch_graph(request: Request) -> JSONResponse:
    commits_limit = _parse_int_param(request, "commits_limit", 20, min_val=1, max_val=100, clamp=True)

    async with _open_conn(request.app, readonly=True) as conn:
        ws, branch_id, org_id = await _resolve_scope(request, conn)
        try:
            snapshot = await fetch_branch_snapshot(conn, ws, branch_id, org_id=org_id)
        except ValueError as exc:
            status = 404 if "not found" in str(exc).lower() else 400
            raise _ApiError(status, str(exc)) from exc

        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT id::text AS id, transcript_id::text AS transcript_id,
                       mutation_version, nodes_written, edges_written, created_at
                FROM context_commits
                WHERE workspace_id = %s AND branch_id = %s
                ORDER BY mutation_version DESC, created_at DESC
                LIMIT %s;
                """,
                (ws, branch_id, commits_limit),
            )
            raw_commits = await cur.fetchall()

    commits = []
    for row in raw_commits or []:
        if isinstance(row, dict):
            cid = row["id"]
            tid = row.get("transcript_id")
            mv = row["mutation_version"]
            nw = row["nodes_written"]
            ew = row["edges_written"]
            ca = row["created_at"]
        else:
            cid, tid, mv, nw, ew, ca = row
        commits.append(
            {
                "id": str(cid),
                "transcript_id": str(tid) if tid is not None else None,
                "mutation_version": int(mv),
                "nodes_written": int(nw),
                "edges_written": int(ew),
                "created_at": ca.isoformat() if hasattr(ca, "isoformat") else str(ca),
            }
        )

    branch_version = int(snapshot["mutation_version"])
    cache_version = branch_version
    redis_client, owned_redis = _acquire_redis(request.app)
    try:
        if redis_client is not None:
            raw_ver = await redis_client.get(f"branch:{ws}:{branch_id}:version")
            if raw_ver is not None:
                cache_version = int(raw_ver)
    except Exception as exc:
        logger.warning("Redis cache version lookup failed for %s/%s: %s", ws, branch_id, exc)
    finally:
        await _close_if_owned(redis_client, owned_redis)

    nodes = [
        {
            "id": e["id"],
            "node_type": e["node_type"],
            "name": e["name"],
            "description": e["description"],
            "mutation_version": (
                int(e["mutation_version"])
                if e.get("mutation_version") is not None
                else branch_version
            ),
        }
        for e in (snapshot.get("entities") or [])
    ]

    edges = [
        {
            "id": f"{a_id}:{rel}:{b_id}",
            "source": a_id,
            "target": b_id,
            "edge_type": rel,
            "source_name": a_name or a_id,
            "target_name": b_name or b_id,
        }
        for a_id, a_name, rel, b_id, b_name in (snapshot.get("triples") or [])
    ]

    conflicts = snapshot.get("conflicts") or []
    return JSONResponse(
        {
            "workspace_id": snapshot["workspace_id"],
            "branch_id": snapshot["branch_id"],
            "branch_name": snapshot["branch_name"],
            "mutation_version": branch_version,
            "nodes": nodes,
            "edges": edges,
            "commits": commits,
            "pending_conflicts_count": len(conflicts),
            "cache_status": {"version": cache_version},
        },
        status_code=200,
    )


async def get_branch_conflicts(request: Request) -> JSONResponse:
    limit = _parse_int_param(request, "limit", 50, min_val=1, max_val=100, clamp=True)

    async with _open_conn(request.app, readonly=True) as conn:
        ws, branch_id, _ = await _resolve_scope(request, conn)
        conflicts = await list_branch_conflicts(conn, ws, branch_id, limit=limit)

    return JSONResponse({"conflicts": conflicts}, status_code=200)


async def post_approve_conflict(request: Request) -> JSONResponse:
    conflict_id = (request.path_params.get("conflict_id") or "").strip()
    if not conflict_id:
        raise _ApiError(400, "conflict_id is required")

    body = await _read_optional_json(request)
    actor_id = _extract_actor_id(request, body)

    redis_client, owned_redis = _acquire_redis(request.app)
    try:
        async with _open_conn(request.app, readonly=False) as conn:
            ws, branch_id, org_id = await _resolve_scope(request, conn)
            try:
                result = await approve_conflict(
                    conflict_id=conflict_id,
                    workspace_id=ws,
                    branch_id=branch_id,
                    actor_id=actor_id,
                    org_id=org_id,
                    conn=conn,
                    redis_client=redis_client,
                )
            except ConflictAlreadyResolved as exc:
                raise _ApiError(409, str(exc)) from exc
            except ValueError as exc:
                status = 404 if "not found" in str(exc).lower() else 400
                raise _ApiError(status, str(exc)) from exc
            except psycopg.DataError as exc:
                raise _ApiError(400, f"Invalid identifier: {exc}") from exc
    finally:
        await _close_if_owned(redis_client, owned_redis)

    return JSONResponse(result, status_code=200)


async def post_reject_conflict(request: Request) -> JSONResponse:
    conflict_id = (request.path_params.get("conflict_id") or "").strip()
    if not conflict_id:
        raise _ApiError(400, "conflict_id is required")

    body = await _read_optional_json(request)
    actor_id = _extract_actor_id(request, body)

    async with _open_conn(request.app, readonly=False) as conn:
        ws, branch_id, _ = await _resolve_scope(request, conn)
        try:
            rejected = await reject_conflict(
                conflict_id=conflict_id,
                workspace_id=ws,
                branch_id=branch_id,
                actor_id=actor_id,
                conn=conn,
            )
        except psycopg.DataError as exc:
            raise _ApiError(400, f"Invalid identifier: {exc}") from exc

        if rejected:
            return JSONResponse({"rejected": True, "conflict_id": conflict_id}, status_code=200)

        try:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT status
                    FROM context_conflicts
                    WHERE id = %s AND workspace_id = %s AND branch_id = %s;
                    """,
                    (conflict_id, ws, branch_id),
                )
                row = await cur.fetchone()
        except psycopg.DataError as exc:
            raise _ApiError(400, f"Invalid identifier: {exc}") from exc

    if row is not None:
        status = row["status"] if isinstance(row, dict) else row[0]
        return JSONResponse(
            {"error": f"Conflict {conflict_id} is already {status}"},
            status_code=409,
        )
    return JSONResponse({"error": f"Conflict not found: {conflict_id}"}, status_code=404)


async def post_queen(request: Request) -> JSONResponse:
    body = await _read_required_json(request)
    query = body.get("query")
    if not isinstance(query, str):
        raise _ApiError(400, "'query' must be a string")

    synthesize = body.get("synthesize", True)
    if not isinstance(synthesize, bool):
        raise _ApiError(400, "'synthesize' must be a boolean")

    redis_client, owned_redis = _acquire_redis(request.app)
    try:
        async with _open_conn(request.app, readonly=True) as conn:
            ws, branch_id, org_id = await _resolve_scope(request, conn)
            try:
                result = await ask_queen(
                    query=query,
                    workspace_id=ws,
                    branch_id=branch_id,
                    org_id=org_id,
                    conn=conn,
                    redis_client=redis_client,
                    llm=request.app.state.llm_client if synthesize else None,
                    synthesize=synthesize,
                )
            except ValueError as exc:
                status = 404 if "branch not found" in str(exc).lower() else 400
                raise _ApiError(status, str(exc)) from exc
            except psycopg.DataError as exc:
                raise _ApiError(400, f"Invalid identifier: {exc}") from exc
    finally:
        await _close_if_owned(redis_client, owned_redis)

    return JSONResponse(result, status_code=200)


async def get_branch_blueprint(request: Request) -> JSONResponse:
    token_budget = _parse_int_param(request, "token_budget", DEFAULT_TOKEN_BUDGET)

    async with _open_conn(request.app, readonly=True) as conn:
        ws, branch_id, org_id = await _resolve_scope(request, conn)
        try:
            snapshot = await fetch_branch_snapshot(conn, ws, branch_id, org_id=org_id)
        except ValueError as exc:
            status = 404 if "not found" in str(exc).lower() else 400
            raise _ApiError(status, str(exc)) from exc

    markdown = render_blueprint(snapshot, token_budget=token_budget)
    return JSONResponse(
        {
            "markdown": markdown,
            "branch_name": snapshot["branch_name"],
            "mutation_version": int(snapshot["mutation_version"]),
        },
        status_code=200,
    )


def create_app(
    *,
    db_conn_factory: Optional[Callable[[bool], Awaitable[Any]]] = None,
    redis_client: Optional[aioredis.Redis] = None,
    llm_client: Optional[Any] = None,
    db_url: Optional[str] = None,
    redis_url: Optional[str] = None,
) -> Starlette:
    @asynccontextmanager
    async def lifespan(app: Starlette):
        if app.state.redis_client is None and app.state.redis_url:
            app.state.redis_client = aioredis.from_url(app.state.redis_url)
            app.state.owns_redis = True
        try:
            yield
        finally:
            if app.state.owns_redis and app.state.redis_client is not None:
                try:
                    await app.state.redis_client.aclose()
                finally:
                    app.state.redis_client = None
                    app.state.owns_redis = False

    routes = [
        Route("/health", health, methods=["GET"]),
        Route("/internal/workspaces/{ws}/branches/{branch:path}/graph", get_branch_graph, methods=["GET"]),
        Route("/internal/workspaces/{ws}/branches/{branch:path}/conflicts", get_branch_conflicts, methods=["GET"]),
        Route(
            "/internal/workspaces/{ws}/branches/{branch:path}/conflicts/{conflict_id}/approve",
            post_approve_conflict,
            methods=["POST"],
        ),
        Route(
            "/internal/workspaces/{ws}/branches/{branch:path}/conflicts/{conflict_id}/reject",
            post_reject_conflict,
            methods=["POST"],
        ),
        Route("/internal/workspaces/{ws}/branches/{branch:path}/queen", post_queen, methods=["POST"]),
        Route("/internal/workspaces/{ws}/branches/{branch:path}/blueprint", get_branch_blueprint, methods=["GET"]),
    ]

    app = Starlette(
        routes=routes,
        lifespan=lifespan,
        exception_handlers={
            _ApiError: _api_error_handler,
            StarletteHTTPException: _http_exception_handler,
            Exception: _unhandled_exception_handler,
        },
    )
    app.state.db_conn_factory = db_conn_factory
    app.state.redis_client = redis_client
    app.state.llm_client = llm_client
    app.state.db_url = db_url or worker_config.db_url
    app.state.redis_url = redis_url or worker_config.redis_url
    app.state.owns_redis = False
    return app


def main() -> None:
    if sys.platform == "win32":
        try:
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        except Exception:
            pass
    import uvicorn

    uvicorn.run(
        create_app(),
        host=worker_config.api_host,
        port=worker_config.api_port,
    )


if __name__ == "__main__":
    main()
