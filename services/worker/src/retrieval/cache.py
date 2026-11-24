"""
Semantic cache: (workspace_id, branch_id, query_vector, mutation_version) -> response.

Entries live in a per-version Redis list, so a branch version bump makes old entries
unreachable (they expire via TTL) with no explicit invalidation needed.
"""
import json
import logging
from typing import List, Optional

import psycopg
import redis.asyncio as aioredis

from ..storage.vector import cosine

logger = logging.getLogger(__name__)

SIM_THRESHOLD = 0.92
MAX_ENTRIES = 128
TTL_SECONDS = 86400


def _key(workspace_id: str, branch_id: str, version: int) -> str:
    return f"semcache:{workspace_id}:{branch_id}:v{version}"


async def branch_version(
    redis_client: aioredis.Redis, conn: psycopg.AsyncConnection, workspace_id: str, branch_id: str
) -> int:
    """Current mutation_version: Redis key maintained by storage.cache, falling back to Postgres."""
    ver_key = f"branch:{workspace_id}:{branch_id}:version"
    try:
        v = await redis_client.get(ver_key)
        if v is not None:
            return int(v)
    except Exception as e:
        logger.warning("Redis version lookup failed, using Postgres: %s", e)

    cur = await conn.execute("SELECT mutation_version FROM branches WHERE id = %s;", (branch_id,))
    row = await cur.fetchone()
    if not row:
        raise ValueError(f"Branch not found: {branch_id}")
    try:
        await redis_client.set(ver_key, str(row[0]))
    except Exception:
        pass
    return int(row[0])


async def lookup(
    redis_client: aioredis.Redis, workspace_id: str, branch_id: str, version: int, query_vector: List[float]
) -> Optional[dict]:
    """Best cached response with cosine >= SIM_THRESHOLD at this exact version, else None. Errors = miss."""
    try:
        raw = await redis_client.lrange(_key(workspace_id, branch_id, version), 0, -1)
    except Exception as e:
        logger.warning("Semantic cache lookup failed (treated as miss): %s", e)
        return None
    # ponytail: linear scan over <= MAX_ENTRIES; move to a Redis vector index if per-branch query volume grows.
    best, best_sim = None, SIM_THRESHOLD
    for item in raw:
        entry = json.loads(item)
        sim = cosine(query_vector, entry["v"])
        if sim >= best_sim:
            best, best_sim = entry["r"], sim
    return best


async def store(
    redis_client: aioredis.Redis, workspace_id: str, branch_id: str, version: int,
    query_vector: List[float], response: dict,
) -> None:
    key = _key(workspace_id, branch_id, version)
    try:
        await redis_client.lpush(key, json.dumps({"v": [round(x, 5) for x in query_vector], "r": response}))
        await redis_client.ltrim(key, 0, MAX_ENTRIES - 1)
        await redis_client.expire(key, TTL_SECONDS)
    except Exception as e:
        logger.warning("Semantic cache store failed: %s", e)
