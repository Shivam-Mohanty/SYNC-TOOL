"""Pre-Phase-8 Hardening tests: Fixes B (branch resolution), C (atomic approve/reject), D (per-branch vertices + backfill)."""
import json
from unittest.mock import AsyncMock, patch

import pytest

from infrastructure.scripts.backfill_branch_vertices import backfill_graph
from services.worker.src.export.blueprint import fetch_branch_snapshot
from services.worker.src.main import process_transcript
from services.worker.src.models import (
    ContextExtractionResult,
    EdgeType,
    ExtractedEdge,
    ExtractedNode,
    NodeType,
)
from services.worker.src.orchestration.conflicts import (
    ConflictAlreadyResolved,
    approve_conflict,
    load_branch_state,
    reject_conflict,
)
from services.worker.src.retrieval.graphrag import expand
from services.worker.src.storage.graph import commit_to_graph_and_vector, resolve_branch_id


class _Result:
    def __init__(self, rows=None):
        self._rows = rows or []

    async def fetchall(self):
        return self._rows


class _Cursor:
    def __init__(self, log, responder):
        self.log = log
        self.responder = responder
        self._res = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def execute(self, sql, params=None):
        self.log.append((sql.strip(), params))
        self._res = self.responder(sql, params)

    async def fetchone(self):
        return self._res

    async def fetchall(self):
        return self._res if isinstance(self._res, list) else []


class _Conn:
    def __init__(self, responder):
        self.responder = responder
        self.queries = []
        self.committed = False
        self.rolled_back = False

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
        return _Cursor(self.queries, self.responder)

    async def execute(self, sql, params=None):
        self.queries.append((sql.strip(), params))
        res = self.responder(sql, params)
        return _Result(res if isinstance(res, list) else [])

    async def close(self):
        pass


# ---------- Fix B: Branch Name -> UUID Resolution ----------

@pytest.mark.asyncio
async def test_resolve_branch_id_name_uuid_and_missing():
    branch_uuid = "11111111-1111-1111-1111-111111111111"

    conn_found = _Conn(lambda sql, params: {"id": branch_uuid} if "FROM branches" in sql else None)
    assert await resolve_branch_id("ws-1", "main", conn=conn_found) == branch_uuid
    assert await resolve_branch_id("ws-1", branch_uuid, conn=conn_found) == branch_uuid

    conn_missing = _Conn(lambda sql, params: None)
    with pytest.raises(ValueError, match="Unknown branch"):
        await resolve_branch_id("ws-1", "nonexistent", conn=conn_missing)
    with pytest.raises(ValueError, match="Unknown branch"):
        await resolve_branch_id("ws-1", "", conn=conn_missing)


@pytest.mark.asyncio
async def test_process_transcript_resolves_branch_before_llm_extraction():
    redis = AsyncMock()
    redis.set.return_value = True
    extractor = AsyncMock()
    extractor.extract_context.return_value = ContextExtractionResult(
        has_meaningful_context=True,
        nodes=[ExtractedNode(id="auth", name="Auth", node_type=NodeType.COMPONENT, summary="Auth svc", confidence=0.9)],
        edges=[],
    )
    commit_fn = AsyncMock()

    async def bad_resolve(ws, br):
        raise ValueError(f"Unknown branch {br!r}")

    event = {
        "idempotency_key": "ws-1:ghost:1",
        "workspace_id": "ws-1",
        "branch_id": "ghost",
        "transcript_id": "tx-1",
        "turns": [{"role": "user", "content": "Adopt Redis for caching"}],
    }
    with pytest.raises(ValueError, match="Unknown branch"):
        await process_transcript(event, redis, extractor, commit_fn=commit_fn, resolve_branch_fn=bad_resolve)
    assert extractor.extract_context.await_count == 0
    assert commit_fn.await_count == 0

    redis.set.return_value = True
    resolved_uuid = "22222222-2222-2222-2222-222222222222"
    with patch("services.worker.src.main.get_last_extraction_ts", AsyncMock(return_value=None)):
        ok = await process_transcript(
            {**event, "idempotency_key": "ws-1:main:2", "branch_id": "main"},
            redis,
            extractor,
            commit_fn=commit_fn,
            resolve_branch_fn=AsyncMock(return_value=resolved_uuid),
        )
    assert ok is True
    assert commit_fn.await_args.kwargs["branch_id"] == resolved_uuid


# ---------- Fix C: Atomic Conflict Approve / Reject ----------

@pytest.mark.asyncio
async def test_approve_conflict_skips_detection_and_is_atomic():
    conflict_id = "cccccccc-cccc-cccc-cccc-cccccccccccc"
    ws_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    br_id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"

    # Note: proposed JSONB stored by detect_conflicts omits has_meaningful_context
    proposed = {
        "nodes": [{
            "id": "api-gw", "name": "API Gateway", "node_type": "Component",
            "summary": "Updated Go gateway summary", "confidence": 0.95,
        }],
        "edges": [],
    }

    def responder(sql, params):
        if "SELECT proposed" in sql:
            return {"proposed": proposed, "transcript_id": "tx-old", "base_version": 5, "status": "pending"}
        if "UPDATE branches" in sql:
            return {"mutation_version": 8}
        if "UPDATE context_conflicts" in sql:
            return {"id": conflict_id}
        return None

    conn = _Conn(responder)
    redis = AsyncMock()
    with patch("services.worker.src.storage.graph.generate_embeddings", AsyncMock(return_value=[[0.1] * 384])), \
         patch("services.worker.src.storage.graph.detect_conflicts") as mock_detect, \
         patch("services.worker.src.storage.graph.invalidate_branch_cache", AsyncMock()), \
         patch("services.worker.src.storage.graph.broadcast_mutation", AsyncMock()):
        res = await approve_conflict(
            conflict_id, ws_id, br_id, actor_id="dddddddd-dddd-dddd-dddd-dddddddddddd",
            conn=conn, redis_client=redis,
        )

    mock_detect.assert_not_called()
    assert conn.committed is True and conn.rolled_back is False
    assert res["mutation_version"] == 8
    assert res["versions_behind"] == 2  # (8 - 1) - 5
    assert res["nodes_written"] == 1
    assert res["conflicts_raised"] == 0
    assert any("SET status = 'approved'" in sql for sql, _ in conn.queries)


@pytest.mark.asyncio
async def test_double_approve_rolls_back_without_cache_or_broadcast():
    extraction = ContextExtractionResult(
        has_meaningful_context=True,
        nodes=[ExtractedNode(id="n1", name="N1", node_type=NodeType.COMPONENT, summary="S", confidence=1.0)],
        edges=[],
    )

    def responder(sql, params):
        if "UPDATE branches" in sql:
            return {"mutation_version": 10}
        if "UPDATE context_conflicts" in sql:
            return None  # already resolved -> 0 rows updated
        return None

    conn = _Conn(responder)
    with patch("services.worker.src.storage.graph.generate_embeddings", AsyncMock(return_value=[[0.1] * 384])), \
         patch("services.worker.src.storage.graph.invalidate_branch_cache", AsyncMock()) as mock_inv, \
         patch("services.worker.src.storage.graph.broadcast_mutation", AsyncMock()) as mock_bcast:
        with pytest.raises(ConflictAlreadyResolved):
            await commit_to_graph_and_vector(
                workspace_id="ws-1", branch_id="br-1", transcript_id="tx-1",
                extraction=extraction, conn=conn, resolve_conflict_id="c-1",
            )

    assert conn.rolled_back is True and conn.committed is False
    mock_inv.assert_not_called()
    mock_bcast.assert_not_called()


@pytest.mark.asyncio
async def test_reject_conflict_is_idempotent():
    results = [{"id": "c-1"}, None]
    conn = _Conn(lambda sql, params: results.pop(0) if "UPDATE context_conflicts" in sql else None)
    assert await reject_conflict("c-1", "ws-1", "br-1", "actor-1", conn=conn) is True
    assert await reject_conflict("c-1", "ws-1", "br-1", "actor-1", conn=conn) is False


# ---------- Fix D: Per-Branch Vertices & Readers + Backfill ----------

@pytest.mark.asyncio
async def test_per_branch_cypher_writes_and_readers():
    extraction = ContextExtractionResult(
        has_meaningful_context=True,
        nodes=[
            ExtractedNode(id="svc-a", name="Svc A", node_type=NodeType.COMPONENT, summary="A", confidence=0.9),
            ExtractedNode(id="svc-b", name="Svc B", node_type=NodeType.COMPONENT, summary="B", confidence=0.9),
        ],
        edges=[ExtractedEdge(source_id="svc-a", target_id="svc-b", edge_type=EdgeType.DEPENDS_ON)],
    )
    conn = _Conn(lambda sql, params: {"mutation_version": 2} if "UPDATE branches" in sql else None)
    with patch("services.worker.src.storage.graph.generate_embeddings", AsyncMock(return_value=[[0.1] * 384, [0.2] * 384])), \
         patch("services.worker.src.storage.graph.invalidate_branch_cache", AsyncMock()), \
         patch("services.worker.src.storage.graph.broadcast_mutation", AsyncMock()):
        await commit_to_graph_and_vector("ws1", "br-main", "tx1", extraction, conn=conn)

    cypher = [sql for sql, _ in conn.queries if "SELECT * FROM cypher" in sql]
    vertex_queries = [q for q in cypher if "MERGE (v:Component" in q]
    edge_queries = [q for q in cypher if "MERGE (a)-[r:DEPENDS_ON" in q]
    assert len(vertex_queries) == 2
    assert all("{id: 'svc-" in q and "branch_id: 'br-main'}" in q for q in vertex_queries)
    assert len(edge_queries) == 1
    assert "MATCH (a {id:'svc-a', branch_id:'br-main'}), (b {id:'svc-b', branch_id:'br-main'})" in edge_queries[0]

    # Readers must filter both endpoints by branch_id
    def reader_responder(sql, params):
        if "cypher(" in sql:
            return []
        if "FROM branches" in sql:
            return {"name": "main", "mutation_version": 1}
        if "embedding::text" in sql:
            return [("svc-a", "Component", "A", "[0.1, 0.2]")]
        return [{"id": "svc-a", "node_type": "Component", "name": "Svc A", "description": "A"}]

    r_conn = _Conn(reader_responder)
    await load_branch_state(r_conn, "workspace_graph_ws1", "br-main", extraction)
    await expand(r_conn, "workspace_graph_ws1", "br-main", ["svc-a"], hops=1)
    with patch("services.worker.src.export.blueprint.list_branch_conflicts", AsyncMock(return_value=[])):
        await fetch_branch_snapshot(r_conn, "ws1", "br-main")

    reader_cyphers = [sql for sql, _ in r_conn.queries if "MATCH (a)-[r]->(b)" in sql]
    assert len(reader_cyphers) == 3
    for q in reader_cyphers:
        assert "a.branch_id = 'br-main'" in q
        assert "b.branch_id = 'br-main'" in q
        assert "r.branch_id = 'br-main'" in q


@pytest.mark.asyncio
async def test_backfill_graph_dry_run_and_rewrite():
    sample_row = tuple(json.dumps(x) for x in (
        42, "DEPENDS_ON", "br-feat",
        "svc-a", ["Component"], "Svc A", "old",
        "svc-b", ["Component"], "Svc B", "old-b",
    ))

    def responder(sql, params):
        if "WHERE a.branch_id <> r.branch_id" in sql:
            return [sample_row]
        if "FROM entity_embeddings" in sql:
            return {"node_type": "Component", "name": "Svc A Feat", "description": "Feat branch summary"}
        return []

    dry_conn = _Conn(responder)
    dry_stats = await backfill_graph(dry_conn, "workspace_graph_ws1", dry_run=True)
    assert dry_stats == {"graph": "workspace_graph_ws1", "vertices_cloned": 2, "edges_migrated": 1, "dry_run": True}
    assert dry_conn.rolled_back is True and dry_conn.committed is False

    real_conn = _Conn(responder)
    real_stats = await backfill_graph(real_conn, "workspace_graph_ws1", dry_run=False)
    assert real_stats["edges_migrated"] == 1 and real_conn.committed is True
    sqls = [s for s, _ in real_conn.queries]
    assert any("MERGE (v:Component {id: 'svc-a', branch_id: 'br-feat'})" in s for s in sqls)
    assert any("WHERE id(r) = 42" in s and "DELETE r" in s for s in sqls)

