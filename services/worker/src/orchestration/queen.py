"""
Queen Agent: LangGraph coordinator for team-context queries.

  query_analysis --(cache hit)--> END
        | miss
  context_retrieval -> conflict_check -> synthesis -> END

Runtime deps (conn, redis, llm) travel in config["configurable"], not in graph state.
"""
from typing import List, Optional, TypedDict

import psycopg
import redis.asyncio as aioredis
from google import genai
from google.genai import types
from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph

from ..config import config as worker_config
from ..retrieval import cache as semcache
from ..retrieval.graphrag import retrieve
from ..storage.graph import use_age
from ..storage.vector import embed_query
from .conflicts import list_pending_conflicts

MAX_QUERY_CHARS = 2000
NO_CONTEXT_ANSWER = "No team context found for this query on this branch."

SYNTHESIS_PROMPT = """You are the Queen Agent, the architectural memory of a software team.
Answer the developer's question using ONLY the team context provided.
Context lines are entities `[Type] Name: summary` and relations `(A)-[REL]->(B)`.
If pending conflicts are listed, say explicitly which entities are disputed and awaiting human sign-off.
If the context does not answer the question, say so. Be concise (max 150 words)."""


class QueenState(TypedDict, total=False):
    query: str
    workspace_id: str
    branch_id: str
    org_id: Optional[str]
    query_vector: List[float]
    mutation_version: int
    cache_hit: bool
    seeds: list
    triples: list
    context: str
    conflicts: list
    answer: str


def _deps(config: RunnableConfig):
    c = config["configurable"]
    return c["conn"], c["redis"], c.get("llm")


async def query_analysis(state: QueenState, config: RunnableConfig) -> dict:
    conn, redis_client, _ = _deps(config)
    ws, br = state["workspace_id"], state["branch_id"]
    qv = await embed_query(state["query"])
    version = await semcache.branch_version(redis_client, conn, ws, br)
    hit = await semcache.lookup(redis_client, ws, br, version, qv)
    if hit:
        return {"query_vector": qv, "mutation_version": version, "cache_hit": True, **hit}
    return {"query_vector": qv, "mutation_version": version, "cache_hit": False}


async def context_retrieval(state: QueenState, config: RunnableConfig) -> dict:
    conn, _, _ = _deps(config)
    await use_age(conn)
    return await retrieve(conn, state["workspace_id"], state["branch_id"], state["query"],
                          state["query_vector"], org_id=state.get("org_id"))


async def conflict_check(state: QueenState, config: RunnableConfig) -> dict:
    conn, _, _ = _deps(config)
    ids = {s["id"] for s in state.get("seeds", [])}
    ids |= {t[0] for t in state.get("triples", [])} | {t[3] for t in state.get("triples", [])}
    return {"conflicts": await list_pending_conflicts(conn, state["workspace_id"], state["branch_id"], sorted(ids))}


async def synthesis(state: QueenState, config: RunnableConfig) -> dict:
    _, redis_client, llm = _deps(config)
    context, conflicts = state.get("context", ""), state.get("conflicts", [])

    if not context:
        answer = NO_CONTEXT_ANSWER
    elif llm is None:
        answer = context  # no Gemini key: hand back the minified sub-graph itself
    else:
        disputed = "\n".join(f"- {c['conflict_type']}: {', '.join(c['entity_ids'])}" for c in conflicts) or "none"
        resp = await llm.aio.models.generate_content(
            model=worker_config.gemini_model,
            contents=f"TEAM CONTEXT:\n{context}\n\nPENDING CONFLICTS:\n{disputed}\n\nQUESTION:\n{state['query']}",
            config=types.GenerateContentConfig(
                system_instruction=SYNTHESIS_PROMPT, temperature=0.2, max_output_tokens=600,
            ),
        )
        answer = resp.text or context

    await semcache.store(redis_client, state["workspace_id"], state["branch_id"], state["mutation_version"],
                         state["query_vector"], {"answer": answer, "context": context, "conflicts": conflicts})
    return {"answer": answer}


def _build():
    g = StateGraph(QueenState)
    g.add_node("query_analysis", query_analysis)
    g.add_node("context_retrieval", context_retrieval)
    g.add_node("conflict_check", conflict_check)
    g.add_node("synthesis", synthesis)
    g.add_edge(START, "query_analysis")
    g.add_conditional_edges("query_analysis", lambda s: END if s.get("cache_hit") else "context_retrieval")
    g.add_edge("context_retrieval", "conflict_check")
    g.add_edge("conflict_check", "synthesis")
    g.add_edge("synthesis", END)
    return g.compile()


queen = _build()


async def ask_queen(
    query: str,
    workspace_id: str,
    branch_id: str,
    org_id: Optional[str] = None,
    conn: Optional[psycopg.AsyncConnection] = None,
    redis_client: Optional[aioredis.Redis] = None,
    llm: Optional[genai.Client] = None,
    synthesize: bool = True,
) -> dict:
    """Answers a team-context query for one branch. Returns answer, context, conflicts, version, cache_hit."""
    query = (query or "").strip()
    if not query or len(query) > MAX_QUERY_CHARS:
        raise ValueError(f"Query must be 1-{MAX_QUERY_CHARS} characters")

    own_conn, own_redis = conn is None, redis_client is None
    conn = conn or await psycopg.AsyncConnection.connect(worker_config.db_url, autocommit=True)
    redis_client = redis_client or aioredis.from_url(worker_config.redis_url)
    if not synthesize:
        llm = None
    elif llm is None and worker_config.gemini_api_key:
        llm = genai.Client(api_key=worker_config.gemini_api_key)

    try:
        state = await queen.ainvoke(
            {"query": query, "workspace_id": workspace_id, "branch_id": branch_id, "org_id": org_id},
            config={"configurable": {"conn": conn, "redis": redis_client, "llm": llm}},
        )
        return {k: state.get(k) for k in ("answer", "context", "conflicts", "mutation_version", "cache_hit")}
    finally:
        if own_conn:
            await conn.close()
        if own_redis:
            await redis_client.aclose()
