"""Phase 6: conflict engine, semantic cache, GraphRAG formatting, Queen Agent flow. No DB/model/network needed."""
import pytest
from unittest.mock import AsyncMock, patch

from services.worker.src.models import (
    ContextExtractionResult, ExtractedNode, ExtractedEdge, NodeType, EdgeType,
)
from services.worker.src.orchestration.conflicts import BranchState, detect_conflicts
from services.worker.src.retrieval import cache as semcache
from services.worker.src.retrieval.graphrag import format_context
from services.worker.src.orchestration import queen as queen_mod

A, B, C = [1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]
NEAR_C = [0.0, 0.2, 0.98]  # cosine with C ~0.98


def node(nid, ntype=NodeType.COMPONENT, summary="s"):
    return ExtractedNode(id=nid, name=nid, node_type=ntype, summary=summary, confidence=0.9)


def edge(s, t, et):
    return ExtractedEdge(source_id=s, target_id=t, edge_type=et)


# ---------- conflict engine ----------

def test_clean_extraction_passes_through():
    ext = ContextExtractionResult(has_meaningful_context=True, nodes=[node("api")],
                                  edges=[edge("api", "db", EdgeType.DEPENDS_ON)])
    clean, conflicts = detect_conflicts(ext, {"api": A}, BranchState())
    assert conflicts == []
    assert [n.id for n in clean.nodes] == ["api"] and len(clean.edges) == 1


def test_slug_collision_withholds_node_and_its_edges():
    state = BranchState(nodes={"api": {"node_type": "Component", "description": "old", "embedding": A}})
    ext = ContextExtractionResult(has_meaningful_context=True, nodes=[node("api"), node("db")],
                                  edges=[edge("api", "db", EdgeType.DEPENDS_ON)])
    clean, conflicts = detect_conflicts(ext, {"api": B, "db": C}, state)  # A vs B: divergent
    assert [c.conflict_type for c in conflicts] == ["slug_collision"]
    assert conflicts[0].existing["description"] == "old"
    assert len(conflicts[0].proposed["edges"]) == 1
    assert [n.id for n in clean.nodes] == ["db"] and clean.edges == []


def test_same_slug_same_meaning_is_not_a_conflict():
    state = BranchState(nodes={"api": {"node_type": "Component", "description": "old", "embedding": A}})
    ext = ContextExtractionResult(has_meaningful_context=True, nodes=[node("api")])
    _, conflicts = detect_conflicts(ext, {"api": A}, state)
    assert conflicts == []


def test_type_change_is_a_collision():
    state = BranchState(nodes={"api": {"node_type": "Component", "description": "x", "embedding": A}})
    ext = ContextExtractionResult(has_meaningful_context=True, nodes=[node("api", NodeType.TASK)])
    _, conflicts = detect_conflicts(ext, {"api": A}, state)
    assert conflicts[0].conflict_type == "slug_collision"


def test_blocks_cycle_detected_with_path():
    state = BranchState(edges=[("t1", "BLOCKS", "t2"), ("t2", "BLOCKS", "t3")])
    ext = ContextExtractionResult(has_meaningful_context=True,
                                  edges=[edge("t3", "t1", EdgeType.BLOCKS), edge("t3", "t4", EdgeType.BLOCKS)])
    clean, conflicts = detect_conflicts(ext, {}, state)
    assert [c.conflict_type for c in conflicts] == ["dependency_cycle"]
    assert conflicts[0].entity_ids == ["t1", "t2", "t3"]
    assert [(e.source_id, e.target_id) for e in clean.edges] == [("t3", "t4")]


def test_cycle_within_same_extraction_and_self_loop():
    ext = ContextExtractionResult(has_meaningful_context=True, edges=[
        edge("a", "b", EdgeType.DEPENDS_ON), edge("b", "a", EdgeType.DEPENDS_ON), edge("c", "c", EdgeType.DEPENDS_ON),
    ])
    clean, conflicts = detect_conflicts(ext, {}, BranchState())
    assert len(conflicts) == 2 and len(clean.edges) == 1
    # BLOCKS and DEPENDS_ON are tracked separately: a mixed loop is not a cycle
    ext2 = ContextExtractionResult(has_meaningful_context=True,
                                   edges=[edge("a", "b", EdgeType.DEPENDS_ON), edge("b", "a", EdgeType.BLOCKS)])
    assert detect_conflicts(ext2, {}, BranchState())[1] == []


def test_constraint_contradiction():
    state = BranchState(
        nodes={"retries-3": {"node_type": "Constraint", "description": "max retries 3", "embedding": C}},
        edges=[("payments", "CONSTRAINED_BY", "retries-3")],
    )
    ext = ContextExtractionResult(
        has_meaningful_context=True,
        nodes=[node("retries-5", NodeType.CONSTRAINT), node("tls-only", NodeType.CONSTRAINT)],
        edges=[edge("payments", "retries-5", EdgeType.CONSTRAINED_BY),
               edge("payments", "tls-only", EdgeType.CONSTRAINED_BY)],
    )
    clean, conflicts = detect_conflicts(ext, {"retries-5": NEAR_C, "tls-only": A}, state)
    assert [c.conflict_type for c in conflicts] == ["constraint_contradiction"]
    assert conflicts[0].entity_ids == ["payments", "retries-3", "retries-5"]
    assert [e.target_id for e in clean.edges] == ["tls-only"]


# ---------- semantic cache ----------

class FakeRedis:
    def __init__(self):
        self.kv, self.lists = {}, {}

    async def get(self, k): return self.kv.get(k)
    async def set(self, k, v): self.kv[k] = v
    async def lpush(self, k, v): self.lists.setdefault(k, []).insert(0, v)
    async def ltrim(self, k, a, b): self.lists[k] = self.lists.get(k, [])[a:b + 1]
    async def expire(self, k, t): pass
    async def lrange(self, k, a, b): return list(self.lists.get(k, []))
    async def aclose(self): pass


@pytest.mark.asyncio
async def test_semantic_cache_hit_miss_and_version_isolation():
    r = FakeRedis()
    await semcache.store(r, "ws", "br", 7, A, {"answer": "cached"})
    assert await semcache.lookup(r, "ws", "br", 7, [0.99, 0.05, 0.0]) == {"answer": "cached"}  # sim > 0.92
    assert await semcache.lookup(r, "ws", "br", 7, B) is None                                   # dissimilar
    assert await semcache.lookup(r, "ws", "br", 8, A) is None                                   # version bumped


@pytest.mark.asyncio
async def test_semantic_cache_redis_failure_is_a_miss():
    broken = AsyncMock()
    broken.lrange.side_effect = ConnectionError("down")
    assert await semcache.lookup(broken, "ws", "br", 1, A) is None


@pytest.mark.asyncio
async def test_semantic_cache_caps_entries():
    r = FakeRedis()
    for _ in range(semcache.MAX_ENTRIES + 10):
        await semcache.store(r, "ws", "br", 1, A, {"answer": "x"})
    assert len(r.lists["semcache:ws:br:v1"]) == semcache.MAX_ENTRIES


# ---------- GraphRAG formatting ----------

def test_format_context_minified_triples():
    seeds = [{"id": "auth", "node_type": "Component", "name": "AuthService", "description": "Issues JWTs"}]
    triples = [("auth", "AuthService", "DEPENDS_ON", "pg", "PostgreSQL"), ("x", None, "BLOCKS", "y", None)]
    assert format_context(seeds, triples) == (
        "[Component] AuthService: Issues JWTs\n"
        "(AuthService)-[DEPENDS_ON]->(PostgreSQL)\n"
        "(x)-[BLOCKS]->(y)"
    )


# ---------- Queen Agent ----------

@pytest.mark.asyncio
async def test_queen_miss_then_cache_hit():
    r = FakeRedis()
    r.kv["branch:ws:br:version"] = "3"
    llm = AsyncMock()
    llm.aio.models.generate_content.return_value = AsyncMock(text="AuthService depends on PostgreSQL.")
    retrieved = {
        "seeds": [{"id": "auth", "node_type": "Component", "name": "AuthService", "description": "JWT"}],
        "triples": [("auth", "AuthService", "DEPENDS_ON", "pg", "PostgreSQL")],
        "context": "(AuthService)-[DEPENDS_ON]->(PostgreSQL)",
    }
    pending = [{"id": "c1", "conflict_type": "slug_collision", "entity_ids": ["pg"]}]

    with patch.object(queen_mod, "embed_query", AsyncMock(return_value=A)), \
         patch.object(queen_mod, "use_age", AsyncMock()), \
         patch.object(queen_mod, "retrieve", AsyncMock(return_value=retrieved)) as m_ret, \
         patch.object(queen_mod, "list_pending_conflicts", AsyncMock(return_value=pending)) as m_conf:

        first = await queen_mod.ask_queen("What does auth use?", "ws", "br", conn=AsyncMock(), redis_client=r, llm=llm)
        assert first["cache_hit"] is False
        assert first["answer"] == "AuthService depends on PostgreSQL."
        assert first["conflicts"] == pending and first["mutation_version"] == 3
        assert sorted(m_conf.await_args.args[3]) == ["auth", "pg"]
        prompt = llm.aio.models.generate_content.await_args.kwargs["contents"]
        assert "slug_collision: pg" in prompt and "(AuthService)-[DEPENDS_ON]->(PostgreSQL)" in prompt

        second = await queen_mod.ask_queen("What does auth use?", "ws", "br", conn=AsyncMock(), redis_client=r, llm=llm)
        assert second["cache_hit"] is True and second["answer"] == first["answer"]
        assert m_ret.await_count == 1 and llm.aio.models.generate_content.await_count == 1  # 0 tokens on hit


@pytest.mark.asyncio
async def test_queen_empty_branch_and_no_llm():
    r = FakeRedis()
    r.kv["branch:ws:br:version"] = "1"
    empty = {"seeds": [], "triples": [], "context": ""}
    with patch.object(queen_mod, "embed_query", AsyncMock(return_value=A)), \
         patch.object(queen_mod, "use_age", AsyncMock()), \
         patch.object(queen_mod, "retrieve", AsyncMock(return_value=empty)), \
         patch.object(queen_mod, "list_pending_conflicts", AsyncMock(return_value=[])), \
         patch.object(queen_mod.worker_config, "gemini_api_key", ""):
        out = await queen_mod.ask_queen("anything", "ws", "br", conn=AsyncMock(), redis_client=r)
    assert out["answer"] == queen_mod.NO_CONTEXT_ANSWER


@pytest.mark.asyncio
async def test_queen_rejects_bad_query():
    with pytest.raises(ValueError):
        await queen_mod.ask_queen("   ", "ws", "br", conn=AsyncMock(), redis_client=FakeRedis())
