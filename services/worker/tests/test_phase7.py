"""Phase 7: Mode B blueprint exporter + Mode A read-only MCP server. No DB/network needed."""
import importlib.util
import json
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from services.worker.src.export.blueprint import render_blueprint
from services.worker.src.minimizer import AVG_CHARS_PER_TOKEN
from services.worker.src.orchestration import queen as queen_mod

_MCP_SERVER_PATH = Path(__file__).resolve().parents[2] / "mcp-server" / "server.py"
_spec = importlib.util.spec_from_file_location("sync_mcp_server", _MCP_SERVER_PATH)
mcp_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mcp_mod)


# ---------- Mode B: Markdown blueprint renderer ----------

def test_render_blueprint_empty_branch():
    snap = {
        "workspace_id": "ws-1", "branch_id": "br-1", "branch_name": "main",
        "mutation_version": 1, "entities": [], "triples": [], "conflicts": [],
    }
    md = render_blueprint(snap)
    assert "Workspace Context Blueprint" in md
    assert "`main`" in md and "`v1`" in md
    assert "No architectural context" in md


def test_render_blueprint_orders_sections_and_enforces_token_budget():
    snap = {
        "workspace_id": "ws-1",
        "branch_id": "br-1",
        "branch_name": "feat-auth",
        "mutation_version": 7,
        "conflicts": [
            {"id": "c1", "conflict_type": "slug_collision", "entity_ids": ["auth-service"], "base_version": 7},
        ],
        "entities": [
            {"id": "t1", "node_type": "Task", "name": "Build Login", "description": "Implement OAuth callback " + "x" * 200},
            {"id": "comp1", "node_type": "Component", "name": "AuthService", "description": "Signs Ed25519 JWTs " + "y" * 200},
            {"id": "dec1", "node_type": "Decision", "name": "Use Ed25519", "description": "Local JWT verification without JWKS"},
            {"id": "con1", "node_type": "Constraint", "name": "Max Retries 3", "description": "Cap webhook retries at 3"},
        ],
        "triples": [
            ("comp1", "AuthService", "CONSTRAINED_BY", "con1", "Max Retries 3"),
            ("t1", "Build Login", "MODIFIES", "comp1", "AuthService"),
        ],
    }

    full = render_blueprint(snap, token_budget=2000)
    # Priority ordering: Conflicts -> Constraints -> Decisions -> Components -> Tasks -> Relationships
    order = [
        full.index("## Pending Conflicts"),
        full.index("## Constraints"),
        full.index("## Decisions"),
        full.index("## Components"),
        full.index("## Tasks"),
        full.index("## Relationships"),
    ]
    assert order == sorted(order)
    assert "(AuthService)-[CONSTRAINED_BY]->(Max Retries 3)" in full
    assert "omitted" not in full

    # Tight budget (200 tokens = 800 chars): must preserve header + conflicts + constraints and truncate tail cleanly
    tight = render_blueprint(snap, token_budget=200)
    assert len(tight) <= 200 * AVG_CHARS_PER_TOKEN
    assert "## Pending Conflicts" in tight
    assert "Max Retries 3" in tight
    assert "omitted to fit 200-token budget" in tight


# ---------- Queen synthesize=False guard ----------

@pytest.mark.asyncio
async def test_ask_queen_synthesize_false_skips_gemini_even_with_key():
    from services.worker.tests.test_phase6 import FakeRedis

    r = FakeRedis()
    r.kv["branch:ws:br:version"] = "2"
    retrieved = {
        "seeds": [{"id": "auth", "node_type": "Component", "name": "Auth", "description": "JWT"}],
        "triples": [("auth", "Auth", "DEPENDS_ON", "pg", "PG")],
        "context": "[Component] Auth: JWT\n(Auth)-[DEPENDS_ON]->(PG)",
    }
    with patch.object(queen_mod, "embed_query", AsyncMock(return_value=[1.0, 0.0])), \
         patch.object(queen_mod, "use_age", AsyncMock()), \
         patch.object(queen_mod, "retrieve", AsyncMock(return_value=retrieved)), \
         patch.object(queen_mod, "list_pending_conflicts", AsyncMock(return_value=[])), \
         patch.object(queen_mod.worker_config, "gemini_api_key", "AIza-fake-key"), \
         patch.object(queen_mod.genai, "Client") as mock_client:
        out = await queen_mod.ask_queen("auth?", "ws", "br", conn=AsyncMock(), redis_client=r, synthesize=False)
    mock_client.assert_not_called()
    assert out["answer"] == retrieved["context"]


# ---------- Mode A: Read-Only MCP Server ----------

def test_resolve_scope_env_fallback_and_validation(monkeypatch):
    monkeypatch.setenv("SYNC_WORKSPACE_ID", "ws-env-1")
    monkeypatch.setenv("SYNC_BRANCH_ID", "br-env-1")
    monkeypatch.setenv("SYNC_ORG_ID", "org-env-1")
    assert mcp_mod._resolve_scope(None, None) == ("ws-env-1", "br-env-1", "org-env-1")
    assert mcp_mod._resolve_scope("ws-arg", "br-arg", "org-arg") == ("ws-arg", "br-arg", "org-arg")

    with pytest.raises(ValueError, match="Unsafe branch_id"):
        mcp_mod._resolve_scope("ws-1", "br'; DROP TABLE branches; --")

    monkeypatch.delenv("SYNC_WORKSPACE_ID")
    with pytest.raises(ValueError, match="workspace_id is required"):
        mcp_mod._resolve_scope(None, "br-1")


class _FakeCursor:
    def __init__(self, responses):
        self._responses = responses
        self._cur = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def execute(self, sql, params=None):
        self._cur = self._responses.pop(0)

    async def fetchone(self):
        return self._cur

    async def fetchall(self):
        return self._cur


class _FakeConn:
    def __init__(self, responses):
        self._responses = list(responses)

    def cursor(self, row_factory=None):
        return _FakeCursor(self._responses)


@pytest.mark.asyncio
async def test_fetch_task_spec_groups_neighbors_and_rejects_bad_slug():
    with pytest.raises(ValueError, match="Unsafe node or edge slug"):
        await mcp_mod.fetch_task_spec("bad'; DROP TABLE", "ws-1", "br-1", conn=_FakeConn([]))

    # Missing task returns structured found=False
    missing = await mcp_mod.fetch_task_spec("no-such-task", "ws-1", "br-1", conn=_FakeConn([None]))
    assert missing["found"] is False

    task_row = {"id": "task-oauth", "node_type": "Task", "name": "OAuth Flow", "description": "Add GitHub OAuth2"}
    related_rows = [
        task_row,
        {"id": "auth-svc", "node_type": "Component", "name": "AuthService", "description": "Signs JWTs"},
        {"id": "blocker-1", "node_type": "Task", "name": "Vault Setup", "description": "Provision keys"},
        {"id": "con-tls", "node_type": "Constraint", "name": "TLS Only", "description": "Enforce TLS 1.3"},
        {"id": "dec-jwt", "node_type": "Decision", "name": "Ed25519 JWT", "description": "In-memory verify"},
    ]
    triples = [
        ("task-oauth", "OAuth Flow", "DEPENDS_ON", "auth-svc", "AuthService"),
        ("blocker-1", "Vault Setup", "BLOCKS", "task-oauth", "OAuth Flow"),
        ("auth-svc", "AuthService", "CONSTRAINED_BY", "con-tls", "TLS Only"),
        ("task-oauth", "OAuth Flow", "DECIDED_IN", "dec-jwt", "Ed25519 JWT"),
    ]
    conflicts = [{"id": "c1", "conflict_type": "slug_collision", "entity_ids": ["auth-svc"]}]

    with patch.object(mcp_mod, "use_age", AsyncMock()), \
         patch.object(mcp_mod, "expand", AsyncMock(return_value=triples)), \
         patch.object(mcp_mod, "list_pending_conflicts", AsyncMock(return_value=conflicts)):
        spec = await mcp_mod.fetch_task_spec(
            "task-oauth", "ws-1", "br-1", conn=_FakeConn([task_row, related_rows])
        )

    assert spec["found"] is True
    assert [x["id"] for x in spec["prerequisites"]] == ["auth-svc"]
    assert [x["id"] for x in spec["blocked_by"]] == ["blocker-1"]
    assert [x["id"] for x in spec["constraints"]] == ["con-tls"]
    assert [x["id"] for x in spec["decisions"]] == ["dec-jwt"]
    assert spec["pending_conflicts"] == conflicts


@pytest.mark.asyncio
async def test_mcp_registers_exact_four_read_only_tools_and_dispatches():
    tools = await mcp_mod.mcp.list_tools()
    names = sorted(t.name for t in tools)
    assert names == [
        "get_task_spec",
        "get_workspace_context",
        "list_active_conflicts",
        "query_knowledge_graph",
    ]

    # Exercise MCP call_tool end-to-end with mocked storage
    fake_conflicts = [{"id": "c1", "conflict_type": "dependency_cycle", "entity_ids": ["a", "b"],
                       "existing": {}, "proposed": {}, "base_version": 4, "created_at": "2026-11-24T00:00:00"}]
    with patch.object(mcp_mod, "_ro_conn") as mock_ro, \
         patch.object(mcp_mod, "list_branch_conflicts", AsyncMock(return_value=fake_conflicts)):
        mock_ro.return_value.__aenter__.return_value = AsyncMock()
        res = await mcp_mod.mcp.call_tool(
            "list_active_conflicts", {"workspace_id": "ws-1", "branch_id": "br-1"}
        )
    payload = json.loads(res.content[0].text)
    assert payload["count"] == 1 and payload["conflicts"][0]["conflict_type"] == "dependency_cycle"

