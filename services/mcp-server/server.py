"""
Mode A: Read-Only MCP Server for SYNC TOOL.

Connects IDEs (Cursor, VS Code, Windsurf, Claude Code) directly to the team knowledge graph.
Strictly read-only: Postgres sessions enforce `default_transaction_read_only=on` and no mutation tools exist.
"""
import argparse
import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, List, Optional

# Ensure repo root is importable regardless of the IDE's working directory.
_REPO_ROOT = str(Path(__file__).resolve().parents[2])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import psycopg
from psycopg.rows import dict_row
import redis.asyncio as aioredis
from mcp.server.mcpserver import MCPServer

from services.worker.src.config import config as worker_config
from services.worker.src.export.blueprint import DEFAULT_TOKEN_BUDGET, export_blueprint
from services.worker.src.orchestration.conflicts import list_branch_conflicts, list_pending_conflicts
from services.worker.src.orchestration.queen import ask_queen
from services.worker.src.retrieval.graphrag import expand
from services.worker.src.storage.graph import graph_name_for, safe_branch_id, safe_slug, use_age

# ponytail: workspace/branch scoping via env/args for v1; wire Phase 8 Ed25519 JWT RBAC middleware here once Auth ships.
mcp = MCPServer(
    "sync-tool",
    instructions=(
        "Read-only access to the team's architectural knowledge graph (components, decisions, "
        "constraints, tasks, dependencies, and pending conflicts). Never mutates graph state."
    ),
)


def _resolve_scope(
    workspace_id: Optional[str], branch_id: Optional[str], org_id: Optional[str] = None
) -> tuple[str, str, Optional[str]]:
    ws = (workspace_id or os.getenv("SYNC_WORKSPACE_ID", "")).strip()
    br = (branch_id or os.getenv("SYNC_BRANCH_ID", "")).strip()
    org = (org_id or os.getenv("SYNC_ORG_ID", "")).strip() or None
    if not ws:
        raise ValueError("workspace_id is required (pass argument or set SYNC_WORKSPACE_ID)")
    if not br:
        raise ValueError("branch_id is required (pass argument or set SYNC_BRANCH_ID)")
    safe_branch_id(br)
    graph_name_for(org or ws)  # validates org/ws slug safety upfront
    return ws, br, org


@asynccontextmanager
async def _ro_conn(conn: Optional[psycopg.AsyncConnection] = None):
    """Yields a DB-enforced read-only Postgres connection (or caller-provided mock/conn)."""
    if conn is not None:
        yield conn
        return
    c = await psycopg.AsyncConnection.connect(
        worker_config.db_url,
        autocommit=True,
        options="-c default_transaction_read_only=on",
    )
    try:
        yield c
    finally:
        await c.close()


async def fetch_task_spec(
    task_id: str,
    workspace_id: str,
    branch_id: str,
    org_id: Optional[str] = None,
    conn: Optional[psycopg.AsyncConnection] = None,
) -> dict:
    """Core logic for `get_task_spec`: fetches a task, its 2-hop prerequisites/blockers/constraints, and conflicts."""
    tid = safe_slug(task_id.strip().lower())
    safe_branch_id(branch_id)
    graph_name = graph_name_for(org_id or workspace_id)

    async with _ro_conn(conn) as c:
        async with c.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT graph_node_id AS id, node_type, name, description
                FROM entity_embeddings
                WHERE workspace_id = %s AND branch_id = %s AND graph_node_id = %s;
                """,
                (workspace_id, branch_id, tid),
            )
            task = await cur.fetchone()
            if not task:
                return {"found": False, "error": f"Task '{tid}' not found on branch '{branch_id}'."}

        await use_age(c)
        try:
            triples = await expand(c, graph_name, branch_id, [tid], hops=2)
        except psycopg.Error as e:
            if "does not exist" not in str(e):
                raise
            triples = []

        related_ids = sorted({tid} | {t[0] for t in triples} | {t[3] for t in triples})
        async with c.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT graph_node_id AS id, node_type, name, description
                FROM entity_embeddings
                WHERE workspace_id = %s AND branch_id = %s AND graph_node_id = ANY(%s);
                """,
                (workspace_id, branch_id, related_ids),
            )
            nodes_by_id: Dict[str, dict] = {row["id"]: row for row in await cur.fetchall()}

        conflicts = await list_pending_conflicts(c, workspace_id, branch_id, related_ids)

    def _entry(nid: str, fallback_name: Optional[str]) -> dict:
        return nodes_by_id.get(nid, {"id": nid, "node_type": "Unknown", "name": fallback_name or nid, "description": ""})

    buckets: Dict[str, Dict[str, dict]] = {
        "prerequisites": {},
        "blocked_by": {},
        "blocks": {},
        "constraints": {},
        "decisions": {},
        "modifies": {},
    }
    for a, an, rel, b, bn in triples:
        if rel == "DEPENDS_ON" and b != tid:
            buckets["prerequisites"][b] = _entry(b, bn)
        elif rel == "BLOCKS" and b == tid:
            buckets["blocked_by"][a] = _entry(a, an)
        elif rel == "BLOCKS" and a == tid:
            buckets["blocks"][b] = _entry(b, bn)
        elif rel == "CONSTRAINED_BY":
            buckets["constraints"][b] = _entry(b, bn)
        elif rel == "DECIDED_IN":
            buckets["decisions"][b] = _entry(b, bn)
        elif rel == "MODIFIES" and b != tid:
            buckets["modifies"][b] = _entry(b, bn)

    return {
        "found": True,
        "task": task,
        **{k: list(v.values()) for k, v in buckets.items()},
        "relations": [f"({an or a})-[{rel}]->({bn or b})" for a, an, rel, b, bn in triples],
        "pending_conflicts": conflicts,
    }


@mcp.tool()
async def get_workspace_context(
    workspace_id: Optional[str] = None,
    branch_id: Optional[str] = None,
    org_id: Optional[str] = None,
    token_budget: int = DEFAULT_TOKEN_BUDGET,
) -> str:
    """Retrieve active architectural decisions, constraints, components, tasks, and pending conflicts as a Markdown blueprint."""
    ws, br, org = _resolve_scope(workspace_id, branch_id, org_id)
    async with _ro_conn() as c:
        return await export_blueprint(ws, br, org_id=org, token_budget=token_budget, conn=c)


@mcp.tool()
async def query_knowledge_graph(
    query: str,
    workspace_id: Optional[str] = None,
    branch_id: Optional[str] = None,
    org_id: Optional[str] = None,
    synthesize: bool = False,
) -> str:
    """Semantic search over components, decisions, constraints, and dependencies using Hybrid GraphRAG + semantic cache."""
    ws, br, org = _resolve_scope(workspace_id, branch_id, org_id)
    redis_client = aioredis.from_url(worker_config.redis_url)
    try:
        async with _ro_conn() as c:
            res = await ask_queen(
                query=query,
                workspace_id=ws,
                branch_id=br,
                org_id=org,
                conn=c,
                redis_client=redis_client,
                synthesize=synthesize,
            )
        return json.dumps(res, indent=2)
    finally:
        await redis_client.aclose()


@mcp.tool()
async def get_task_spec(
    task_id: str,
    workspace_id: Optional[str] = None,
    branch_id: Optional[str] = None,
    org_id: Optional[str] = None,
) -> str:
    """Fetch a task's summary, prerequisite components, blockers, governing constraints, decisions, and touching conflicts."""
    ws, br, org = _resolve_scope(workspace_id, branch_id, org_id)
    spec = await fetch_task_spec(task_id, ws, br, org_id=org)
    return json.dumps(spec, indent=2)


@mcp.tool()
async def list_active_conflicts(
    workspace_id: Optional[str] = None,
    branch_id: Optional[str] = None,
    limit: int = 50,
) -> str:
    """List pending architectural conflicts on the active branch so developers see disputed decisions before coding."""
    ws, br, _ = _resolve_scope(workspace_id, branch_id)
    limit = max(1, min(int(limit), 100))
    async with _ro_conn() as c:
        conflicts = await list_branch_conflicts(c, ws, br, limit=limit)
    return json.dumps({"workspace_id": ws, "branch_id": br, "count": len(conflicts), "conflicts": conflicts}, indent=2)


def main() -> None:
    if sys.platform == "win32":
        try:
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        except Exception:
            pass
    p = argparse.ArgumentParser(description="SYNC TOOL Read-Only MCP Server")
    p.add_argument("--transport", choices=("stdio", "streamable-http"), default="stdio")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8090)
    args = p.parse_args()

    if args.transport == "streamable-http":
        mcp.run(transport="streamable-http", host=args.host, port=args.port)
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()

