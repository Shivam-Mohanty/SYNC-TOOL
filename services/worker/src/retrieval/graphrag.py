"""
Hybrid GraphRAG retrieval, always scoped to one (workspace_id, branch_id):
  1. pgvector k-NN entry points
  2. cross-encoder re-rank -> top N seeds
  3. Apache AGE 1-2 hop expansion from the seeds
  4. minified triples: (AuthService)-[DEPENDS_ON]->(PostgreSQL)
"""
import asyncio
import json
from functools import lru_cache
from typing import List, Optional, Tuple

import psycopg
from psycopg.rows import dict_row

from ..storage.graph import graph_name_for, safe_branch_id, safe_slug

RERANK_MODEL = "Xenova/ms-marco-MiniLM-L-6-v2"
MAX_TRIPLES = 30  # keeps synthesis context inside the ~600-token budget

Triple = Tuple[str, Optional[str], str, str, Optional[str]]  # (a_id, a_name, rel, b_id, b_name)


@lru_cache(maxsize=1)
def _reranker():
    from fastembed.rerank.cross_encoder import TextCrossEncoder
    return TextCrossEncoder(RERANK_MODEL)


async def rerank(query: str, docs: List[str]) -> List[float]:
    if not docs:
        return []
    return await asyncio.to_thread(lambda: [float(s) for s in _reranker().rerank(query, docs)])


async def knn_entry_points(
    conn: psycopg.AsyncConnection, workspace_id: str, branch_id: str, query_vector: List[float], k: int = 10
) -> List[dict]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("""
            SELECT graph_node_id AS id, node_type, name, description,
                   1 - (embedding <=> %(v)s::vector) AS score
            FROM entity_embeddings
            WHERE workspace_id = %(ws)s AND branch_id = %(br)s
            ORDER BY embedding <=> %(v)s::vector
            LIMIT %(k)s;
        """, {"v": query_vector, "ws": workspace_id, "br": branch_id, "k": k})
        return await cur.fetchall()


async def expand(
    conn: psycopg.AsyncConnection, graph_name: str, branch_id: str, seed_ids: List[str], hops: int = 2
) -> List[Triple]:
    """Breadth-first 1..hops expansion over branch-tagged edges, both directions."""
    triples, seen = set(), set(seed_ids)
    frontier = set(seed_ids)
    for _ in range(hops):
        if not frontier or len(triples) >= MAX_TRIPLES:
            break
        ids = ", ".join(f"'{safe_slug(i)}'" for i in sorted(frontier))
        cur = await conn.execute(f"""
            SELECT * FROM cypher('{graph_name}', $$
                MATCH (a)-[r]->(b)
                WHERE r.branch_id = '{branch_id}' AND a.branch_id = '{branch_id}' AND b.branch_id = '{branch_id}'
                  AND (a.id IN [{ids}] OR b.id IN [{ids}])
                RETURN a.id, a.name, type(r), b.id, b.name
                LIMIT {MAX_TRIPLES}
            $$) AS (a_id agtype, a_name agtype, rel agtype, b_id agtype, b_name agtype);
        """)
        rows = {tuple(json.loads(x) for x in row) for row in await cur.fetchall()}
        triples |= rows
        reached = {r[0] for r in rows} | {r[3] for r in rows}
        frontier = reached - seen
        seen |= reached
    return sorted(triples)[:MAX_TRIPLES]


def format_context(seeds: List[dict], triples: List[Triple]) -> str:
    lines = [f"[{s['node_type']}] {s['name']}: {s['description']}" for s in seeds]
    lines += [f"({an or a})-[{rel}]->({bn or b})" for a, an, rel, b, bn in triples]
    return "\n".join(lines)


async def retrieve(
    conn: psycopg.AsyncConnection,
    workspace_id: str,
    branch_id: str,
    query: str,
    query_vector: List[float],
    org_id: Optional[str] = None,
    k: int = 10,
    top_n: int = 5,
) -> dict:
    """Caller must have run storage.graph.use_age(conn)."""
    graph_name = graph_name_for(org_id or workspace_id)
    safe_branch_id(branch_id)

    candidates = await knn_entry_points(conn, workspace_id, branch_id, query_vector, k)
    if not candidates:
        return {"seeds": [], "triples": [], "context": ""}

    scores = await rerank(query, [f"{c['name']}: {c['description']}" for c in candidates])
    ranked = sorted(zip(scores, range(len(candidates))), reverse=True)[:top_n]
    seeds = [candidates[i] for _, i in ranked]

    triples = await expand(conn, graph_name, branch_id, [s["id"] for s in seeds])
    return {"seeds": seeds, "triples": triples, "context": format_context(seeds, triples)}
