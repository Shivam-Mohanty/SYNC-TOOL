"""
Context Conflict Engine.

Splits an incoming extraction into a clean part (safe to merge) and conflicts
(withheld and stored in context_conflicts for human sign-off). No silent auto-merges.

Rules:
  slug_collision           same slug already on branch with a different type or divergent meaning
  dependency_cycle         new BLOCKS / DEPENDS_ON edge closes a cycle
  constraint_contradiction entity gains a constraint that is near-identical in topic to one it already has
"""
import json
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
import redis.asyncio as aioredis

from ..config import config
from ..models import ContextExtractionResult, EdgeType
from ..storage.vector import cosine

DIVERGENCE_THRESHOLD = 0.80     # same slug, summary similarity below this => divergent meaning
CONTRADICTION_THRESHOLD = 0.85  # two different constraints on one entity at/above this => same topic, likely contradiction
CYCLIC_TYPES = {EdgeType.BLOCKS.value, EdgeType.DEPENDS_ON.value}
CONSTRAINED_BY = EdgeType.CONSTRAINED_BY.value


class ConflictAlreadyResolved(ValueError):
    """Raised when attempting to approve/resolve a conflict that is no longer pending."""


@dataclass
class Conflict:
    conflict_type: str
    entity_ids: List[str]
    existing: dict
    proposed: dict


@dataclass
class BranchState:
    nodes: Dict[str, dict] = field(default_factory=dict)            # id -> {node_type, description, embedding}
    edges: List[Tuple[str, str, str]] = field(default_factory=list)  # (source_id, edge_type, target_id)


def _path(adj: Dict[str, Set[str]], start: str, goal: str) -> Optional[List[str]]:
    """BFS path start -> goal in a directed adjacency map, or None."""
    prev, queue = {start: None}, [start]
    for node in queue:
        if node == goal:
            path = []
            while node is not None:
                path.append(node)
                node = prev[node]
            return path[::-1]
        for nxt in adj.get(node, ()):
            if nxt not in prev:
                prev[nxt] = node
                queue.append(nxt)
    return None


def detect_conflicts(
    extraction: ContextExtractionResult,
    vectors: Dict[str, List[float]],
    state: BranchState,
) -> Tuple[ContextExtractionResult, List[Conflict]]:
    """Pure function: returns (clean extraction to merge, conflicts to park for review)."""
    conflicts: List[Conflict] = []
    withheld: Set[str] = set()

    for node in extraction.nodes:
        old = state.nodes.get(node.id)
        if old is None:
            continue
        if old["node_type"] != node.node_type.value or cosine(old["embedding"], vectors[node.id]) < DIVERGENCE_THRESHOLD:
            withheld.add(node.id)
            conflicts.append(Conflict(
                "slug_collision", [node.id],
                existing={"node_type": old["node_type"], "description": old["description"]},
                proposed={
                    "nodes": [node.model_dump(mode="json")],
                    "edges": [e.model_dump(mode="json") for e in extraction.edges
                              if node.id in (e.source_id, e.target_id)],
                },
            ))

    adj: Dict[str, Dict[str, Set[str]]] = defaultdict(lambda: defaultdict(set))
    constrained: Dict[str, Set[str]] = defaultdict(set)
    for src, etype, tgt in state.edges:
        if etype in CYCLIC_TYPES:
            adj[etype][src].add(tgt)
        elif etype == CONSTRAINED_BY:
            constrained[src].add(tgt)

    clean_edges = []
    for edge in extraction.edges:
        if edge.source_id in withheld or edge.target_id in withheld:
            continue  # already carried inside the slug_collision proposal
        etype = edge.edge_type.value
        proposed = {"nodes": [], "edges": [edge.model_dump(mode="json")]}

        if etype in CYCLIC_TYPES:
            cycle = _path(adj[etype], edge.target_id, edge.source_id)
            if cycle:
                conflicts.append(Conflict("dependency_cycle", cycle,
                                          existing={"edge_type": etype, "path": cycle}, proposed=proposed))
                continue
            adj[etype][edge.source_id].add(edge.target_id)

        elif etype == CONSTRAINED_BY:
            new_vec = vectors.get(edge.target_id) or state.nodes.get(edge.target_id, {}).get("embedding")
            rival = next((
                c for c in constrained[edge.source_id] - {edge.target_id}
                if new_vec and c in state.nodes
                and cosine(new_vec, state.nodes[c]["embedding"]) >= CONTRADICTION_THRESHOLD
            ), None)
            if rival:
                # ponytail: similarity heuristic can't tell "duplicate" from "contradiction"; a human decides either way.
                conflicts.append(Conflict(
                    "constraint_contradiction", [edge.source_id, rival, edge.target_id],
                    existing={"constraint_id": rival, "description": state.nodes[rival]["description"]},
                    proposed=proposed,
                ))
                continue
            constrained[edge.source_id].add(edge.target_id)

        clean_edges.append(edge)

    clean = ContextExtractionResult(
        has_meaningful_context=extraction.has_meaningful_context,
        nodes=[n for n in extraction.nodes if n.id not in withheld],
        edges=clean_edges,
    )
    return clean, conflicts


async def load_branch_state(
    conn: psycopg.AsyncConnection, graph_name: str, branch_id: str, extraction: ContextExtractionResult
) -> BranchState:
    """Reads the slice of the branch graph the rules need. Caller must have validated graph_name/branch_id."""
    # ponytail: loads every BLOCKS/DEPENDS_ON/CONSTRAINED_BY edge on the branch; scope to a k-hop neighbourhood if branches get huge.
    cur = await conn.execute(f"""
        SELECT * FROM cypher('{graph_name}', $$
            MATCH (a)-[r]->(b)
            WHERE a.branch_id = '{branch_id}' AND b.branch_id = '{branch_id}' AND r.branch_id = '{branch_id}'
              AND type(r) IN ['BLOCKS', 'DEPENDS_ON', 'CONSTRAINED_BY']
            RETURN a.id, type(r), b.id
        $$) AS (src agtype, rel agtype, tgt agtype);
    """)
    edges = [tuple(json.loads(x) for x in row) for row in await cur.fetchall()]

    sources = {e.source_id for e in extraction.edges}
    ids = {n.id for n in extraction.nodes}
    ids |= {e.source_id for e in extraction.edges} | {e.target_id for e in extraction.edges}
    ids |= {t for s, r, t in edges if r == CONSTRAINED_BY and s in sources}

    cur = await conn.execute("""
        SELECT graph_node_id, node_type, description, embedding::text
        FROM entity_embeddings
        WHERE branch_id = %s AND graph_node_id = ANY(%s);
    """, (branch_id, list(ids)))
    nodes = {
        nid: {"node_type": ntype, "description": desc, "embedding": json.loads(emb)}
        for nid, ntype, desc, emb in await cur.fetchall()
    }
    return BranchState(nodes=nodes, edges=edges)


async def record_conflicts(
    conn: psycopg.AsyncConnection,
    workspace_id: str,
    branch_id: str,
    transcript_id: Optional[str],
    base_version: int,
    conflicts: List[Conflict],
) -> None:
    for c in conflicts:
        await conn.execute("""
            INSERT INTO context_conflicts
                (workspace_id, branch_id, transcript_id, conflict_type, entity_ids, existing, proposed, base_version)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
        """, (workspace_id, branch_id, transcript_id or None, c.conflict_type, c.entity_ids,
              Jsonb(c.existing), Jsonb(c.proposed), base_version))


async def list_pending_conflicts(
    conn: psycopg.AsyncConnection, workspace_id: str, branch_id: str, entity_ids: List[str]
) -> List[dict]:
    """Pending conflicts touching any of the given entities."""
    if not entity_ids:
        return []
    cur = await conn.execute("""
        SELECT id::text, conflict_type, entity_ids
        FROM context_conflicts
        WHERE workspace_id = %s AND branch_id = %s AND status = 'pending' AND entity_ids && %s::text[]
        ORDER BY created_at DESC
        LIMIT 20;
    """, (workspace_id, branch_id, list(entity_ids)))
    return [{"id": cid, "conflict_type": ctype, "entity_ids": ents} for cid, ctype, ents in await cur.fetchall()]


async def list_branch_conflicts(
    conn: psycopg.AsyncConnection, workspace_id: str, branch_id: str, limit: int = 50
) -> List[dict]:
    """All pending conflicts on a branch (with diff payload), newest first."""
    cur = await conn.execute("""
        SELECT id::text, conflict_type, entity_ids, existing, proposed, base_version, created_at
        FROM context_conflicts
        WHERE workspace_id = %s AND branch_id = %s AND status = 'pending'
        ORDER BY created_at DESC
        LIMIT %s;
    """, (workspace_id, branch_id, limit))
    return [
        {
            "id": cid,
            "conflict_type": ctype,
            "entity_ids": ents,
            "existing": existing,
            "proposed": proposed,
            "base_version": int(ver),
            "created_at": created.isoformat() if hasattr(created, "isoformat") else str(created),
        }
        for cid, ctype, ents, existing, proposed, ver, created in await cur.fetchall()
    ]


async def approve_conflict(
    conflict_id: str,
    workspace_id: str,
    branch_id: str,
    actor_id: str,
    org_id: Optional[str] = None,
    db_url: Optional[str] = None,
    conn: Optional[psycopg.AsyncConnection] = None,
    redis_client: Optional[aioredis.Redis] = None,
) -> dict:
    """Atomically approves a pending conflict proposal and commits it without re-running conflict detection."""
    from ..storage.graph import commit_to_graph_and_vector

    own_conn = conn is None
    if conn is None:
        conn = await psycopg.AsyncConnection.connect(db_url or config.db_url)

    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT proposed, transcript_id::text AS transcript_id, base_version, status
                FROM context_conflicts
                WHERE id = %s AND workspace_id = %s AND branch_id = %s;
                """,
                (conflict_id, workspace_id, branch_id),
            )
            row = await cur.fetchone()

        if not row:
            raise ValueError(f"Conflict not found: {conflict_id}")
        if row["status"] != "pending":
            raise ConflictAlreadyResolved(
                f"Conflict {conflict_id} is already {row['status']}"
            )

        raw_proposed = row["proposed"]
        payload = dict(json.loads(raw_proposed) if isinstance(raw_proposed, str) else raw_proposed)
        payload.setdefault("has_meaningful_context", True)
        extraction = ContextExtractionResult.model_validate(payload)

        result = await commit_to_graph_and_vector(
            workspace_id=workspace_id,
            branch_id=branch_id,
            transcript_id=row.get("transcript_id") or "",
            extraction=extraction,
            org_id=org_id,
            db_url=db_url,
            conn=conn,
            redis_client=redis_client,
            actor_id=actor_id,
            provider="approval",
            model="human-review",
            resolve_conflict_id=conflict_id,
        )
        result["versions_behind"] = max(0, (result["mutation_version"] - 1) - int(row["base_version"]))
        result["conflict_id"] = conflict_id
        return result
    finally:
        if own_conn:
            await conn.close()


async def reject_conflict(
    conflict_id: str,
    workspace_id: str,
    branch_id: str,
    actor_id: str,
    db_url: Optional[str] = None,
    conn: Optional[psycopg.AsyncConnection] = None,
) -> bool:
    """Marks a pending conflict as rejected. Returns False if missing or already resolved."""
    own_conn = conn is None
    if conn is None:
        conn = await psycopg.AsyncConnection.connect(db_url or config.db_url)

    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                UPDATE context_conflicts
                SET status = 'rejected', resolved_by = %s, resolved_at = NOW()
                WHERE id = %s AND workspace_id = %s AND branch_id = %s AND status = 'pending'
                RETURNING id;
                """,
                (actor_id, conflict_id, workspace_id, branch_id),
            )
            row = await cur.fetchone()
        return row is not None
    finally:
        if own_conn:
            await conn.close()
