"""Tier 1 happy-path E2E tests for Phase 8 Web App, Conflict, Ingestion, BYOK & API (F12–F22)."""

from __future__ import annotations

import hashlib
from typing import Any, Callable

import pytest

from adapters.base import ActorSession, PlatformAdapter
from config import E2EConfig
from helpers.assertions import (
    assert_conflict_schema,
    assert_graph_snapshot_schema,
    assert_no_secret_leak,
    wait_for_ingest_settled,
)
from helpers.fixtures_data import (
    SAMPLE_BYOK_KEYS,
    SAMPLE_CONFLICT_COLLISION_DOC,
    SAMPLE_CONSTRAINT_CONTRADICTION_DOC,
    SAMPLE_CYCLE_DOC,
    SAMPLE_DESIGN_DOC,
    SAMPLE_RFC_DOC,
)

pytestmark = pytest.mark.tier1


def _ingest(
    platform: PlatformAdapter,
    actor: ActorSession,
    workspace_id: str,
    content: str,
    branch: str = "main",
    source_type: str = "design_doc",
    title: str = "Doc",
) -> dict[str, Any]:
    prev_ver: int | None = None
    prev_conf: int | None = None
    if platform.mode != "mock":
        pre = platform.request(
            actor,
            "GET",
            f"/api/workspaces/{workspace_id}/branches/{branch}/graph",
        )
        if pre.status_code == 200:
            pre_data = pre.json()
            prev_ver = pre_data.get("mutation_version")
            prev_conf = pre_data.get("pending_conflicts_count")
    resp = platform.request(
        actor,
        "POST",
        f"/api/workspaces/{workspace_id}/ingest",
        json={
            "branch": branch,
            "title": title,
            "source_type": source_type,
            "content": content,
        },
    )
    assert resp.status_code == 202, resp.text
    wait_for_ingest_settled(
        platform,
        actor,
        workspace_id,
        branch=branch,
        prev_version=prev_ver,
        prev_conflicts=prev_conf,
    )
    return resp.json()


# ── F12: Next.js 15 App Router Foundation ─────────────────────────────────────


class TestF12NextJsAppFoundationTier1:
    def test_f12_unauthenticated_protected_routes_redirect_to_login(
        self,
        platform: PlatformAdapter,
    ) -> None:
        for route in ("/", "/conflicts", "/ingest", "/settings"):
            resp = platform.web_get(None, route)
            assert resp.status_code in (302, 307), f"Route {route} returned {resp.status_code}"
            assert "/login" in resp.headers.get("location", "")

    def test_f12_login_page_renders_github_oauth_entry(
        self,
        platform: PlatformAdapter,
    ) -> None:
        resp = platform.web_get(None, "/login")
        assert resp.status_code == 200
        assert "Sign in with GitHub" in resp.text
        assert "/auth/github/login" in resp.text

    def test_f12_authenticated_app_routes_render_shell(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin = seeded_workspace["admin"]
        for route in ("/", "/conflicts", "/ingest", "/settings"):
            resp = platform.web_get(admin, route)
            assert resp.status_code == 200, f"Route {route} returned {resp.status_code}"
            assert admin.login in resp.text or "SYNC TOOL" in resp.text

    def test_f12_cors_headers_match_frontend_url_with_credentials(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin = seeded_workspace["admin"]
        resp = platform.request(
            admin,
            "GET",
            "/auth/me",
            headers={"Origin": e2e_config.frontend_url},
        )
        assert resp.status_code == 200
        origin = resp.headers.get("access-control-allow-origin")
        assert origin == e2e_config.frontend_url.rstrip("/")
        assert origin != "*"
        assert resp.headers.get("access-control-allow-credentials") == "true"

    def test_f12_logout_clears_session_and_web_redirects_to_login(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        assert platform.web_get(actor, "/").status_code == 200
        logout = platform.request(actor, "POST", "/auth/logout")
        assert logout.status_code == 200
        if actor.web_client is not None and actor.web_client is not actor.client:
            actor.web_client.cookies.clear()
        after = platform.web_get(actor, "/")
        assert after.status_code in (302, 307)
        assert "/login" in after.headers.get("location", "")


# ── F13: Workspace/Branch Switcher, Header & Timeline Bar ─────────────────────


class TestF13WorkspaceBranchSwitcherTimelineTier1:
    def test_f13_workspace_list_and_create_for_switcher(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin = seeded_workspace["admin"]
        create_resp = platform.request(
            admin, "POST", "/api/workspaces", json={"name": "Payments Platform"}
        )
        assert create_resp.status_code == 201
        new_ws = create_resp.json()["workspace"]
        listed = platform.request(admin, "GET", "/api/workspaces").json()["workspaces"]
        assert len(listed) == 2
        assert any(w["id"] == new_ws["id"] and w["name"] == "Payments Platform" for w in listed)

    def test_f13_contributor_creates_and_switches_branch(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        resp = platform.request(
            contrib, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/stripe-v3"}
        )
        assert resp.status_code == 201
        branches = platform.request(
            contrib, "GET", f"/api/workspaces/{ws_id}/branches"
        ).json()["branches"]
        names = {b["name"] for b in branches}
        assert {"main", "feat/stripe-v3"}.issubset(names)

    def test_f13_presence_counter_increments_on_peer_join(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        ws1 = platform.open_ws(admin, ws_id, branch="main")
        s1 = ws1.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        assert len(s1["users"]) == 1

        ws2 = platform.open_ws(viewer, ws_id, branch="main")
        s2 = ws2.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        assert len(s2["users"]) == 2
        ws1.recv_until(lambda e: e.get("type") == "PRESENCE_JOIN")

        ws2.close()
        ws1.recv_until(lambda e: e.get("type") == "PRESENCE_LEAVE")

    def test_f13_timeline_bar_updates_version_and_commits_on_ingest(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert_graph_snapshot_schema(snap)
        assert snap["mutation_version"] == 2
        assert snap["cache_status"]["version"] == 2
        assert len(snap["commits"]) == 1
        assert snap["commits"][0]["mutation_version"] == 2
        assert snap["commits"][0]["nodes_written"] >= 5
        assert snap["commits"][0]["edges_written"] >= 3

    def test_f13_commits_ordered_newest_first(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert len(snap["commits"]) == 2
        assert snap["commits"][0]["mutation_version"] > snap["commits"][1]["mutation_version"]


# ── F14: Interactive Knowledge Graph Canvas ───────────────────────────────────


class TestF14KnowledgeGraphCanvasTier1:
    def test_f14_graph_snapshot_returns_all_four_node_types_and_edges(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        node_types = {n["node_type"] for n in snap["nodes"]}
        assert node_types == {"Component", "Decision", "Constraint", "Task"}
        edge_types = {e["edge_type"] for e in snap["edges"]}
        assert {"DEPENDS_ON", "DECIDED_IN", "CONSTRAINED_BY"}.issubset(edge_types)

    def test_f14_graph_snapshot_schema_and_web_canvas_route(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert platform.web_get(admin, "/").status_code == 200
        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert_graph_snapshot_schema(snap)

    def test_f14_live_ws_mutation_precedes_updated_graph_snapshot(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        ws_conn = platform.open_ws(admin, ws_id, branch="main")
        ws_conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")
        mut = ws_conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED", timeout=5.0)
        assert mut["mutation_version"] == 2

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        ids = {n["id"] for n in snap["nodes"]}
        assert {"stripewebhook", "paymentgateway"}.issubset(ids)

    def test_f14_branch_switch_returns_isolated_graph_nodes(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/ui"}
        )

        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC, branch="main")
        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, branch="feat/ui", source_type="rfc")

        main_ids = {
            n["id"]
            for n in platform.request(
                admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
            ).json()["nodes"]
        }
        feat_ids = {
            n["id"]
            for n in platform.request(
                admin, "GET", f"/api/workspaces/{ws_id}/branches/feat/ui/graph"
            ).json()["nodes"]
        }
        assert "authservice" in main_ids and "stripewebhook" not in main_ids
        assert "stripewebhook" in feat_ids and "authservice" not in feat_ids

    def test_f14_graph_nodes_include_mutation_version_and_descriptions(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        for node in snap["nodes"]:
            assert node["id"]
            assert node["name"]
            assert node["description"]
            assert isinstance(node["mutation_version"], int) and node["mutation_version"] >= 2


# ── F15: Node Type Filtering & Search Sidebar ─────────────────────────────────


class TestF15NodeTypeFilterSearchTier1:
    def test_f15_graph_nodes_support_accurate_per_type_counts(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        nodes = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()["nodes"]
        counts: dict[str, int] = {}
        for n in nodes:
            counts[n["node_type"]] = counts.get(n["node_type"], 0) + 1
        assert counts["Component"] >= 2
        assert counts["Decision"] >= 1
        assert counts["Constraint"] >= 1
        assert counts["Task"] >= 1
        assert sum(counts.values()) == len(nodes)

    def test_f15_filter_by_node_type_excludes_other_types_and_dangling_edges(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()

        visible_nodes = [n for n in snap["nodes"] if n["node_type"] == "Task"]
        visible_ids = {n["id"] for n in visible_nodes}
        visible_edges = [
            e for e in snap["edges"] if e["source"] in visible_ids and e["target"] in visible_ids
        ]
        assert len(visible_nodes) == 1
        assert visible_nodes[0]["id"] == "wirehub"
        assert visible_edges == []

    def test_f15_case_insensitive_search_matches_name_slug_description(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")
        nodes = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()["nodes"]

        query = "stripe"
        matched = [
            n
            for n in nodes
            if query in f"{n['id']} {n['name']} {n['description']}".lower()
        ]
        matched_ids = {n["id"] for n in matched}
        assert {"stripewebhook", "stripeidempotency"}.issubset(matched_ids)
        assert "paymentgateway" not in matched_ids

    def test_f15_combined_type_filter_and_search_intersection(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")
        nodes = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()["nodes"]

        matched = [
            n
            for n in nodes
            if n["node_type"] == "Decision"
            and "stripe" in f"{n['id']} {n['name']} {n['description']}".lower()
        ]
        assert [n["id"] for n in matched] == ["stripeidempotency"]

    def test_f15_queen_retrieval_filters_relevant_context_by_query(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")

        queen = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "Stripe webhook idempotency", "synthesize": False},
        )
        assert queen.status_code == 200
        ctx = queen.json()["context"]
        assert "Stripe" in ctx


# ── F16: Metadata Sidebar & Queen/Blueprint Drawer ────────────────────────────


class TestF16MetadataQueenBlueprintTier1:
    def test_f16_selected_node_metadata_and_connected_edges(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        auth_node = next(n for n in snap["nodes"] if n["id"] == "authservice")
        assert auth_node["node_type"] == "Component"
        assert "Ed25519" in auth_node["description"]
        connected = [
            e
            for e in snap["edges"]
            if e["source"] in ("authservice", "auth-service")
            or e["target"] in ("authservice", "auth-service")
        ]
        assert len(connected) >= 1

    def test_f16_queen_query_returns_synthesized_answer_cache_miss_first(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "How does AuthService use Ed25519?", "synthesize": True},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["answer"]
        assert body["context"]
        assert body["conflicts"] == []
        assert body["mutation_version"] == 2
        assert body["cache_hit"] is False

    def test_f16_queen_repeat_query_hits_semantic_cache(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        q = {"query": "What is MaxRetries constraint?", "synthesize": True}
        first = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/queen", json=q
        ).json()
        second = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/queen", json=q
        ).json()
        assert first["cache_hit"] is False
        assert second["cache_hit"] is True
        assert second["answer"] == first["answer"]
        assert second["mutation_version"] == first["mutation_version"]

    def test_f16_export_blueprint_markdown_structure(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        bp = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
        )
        assert bp.status_code == 200
        data = bp.json()
        assert data["branch_name"] == "main"
        assert data["mutation_version"] == 2
        md = data["markdown"]
        for heading in (
            "# Workspace Context Blueprint",
            "## Constraints",
            "## Decisions",
            "## Components",
            "## Tasks",
            "## Relationships",
        ):
            assert heading in md

    def test_f16_queen_and_blueprint_surface_pending_conflicts(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        platform.seed_conflict(
            ws_id,
            br_id,
            conflict_type="slug_collision",
            entity_ids=["authservice"],
        )

        queen = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "AuthService details", "synthesize": True},
        ).json()
        assert len(queen["conflicts"]) == 1

        bp = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
        ).json()
        assert "## Pending Conflicts" in bp["markdown"]


# ── F17: Live Cursors & Presence Overlay on Canvas ────────────────────────────


class TestF17LiveCursorsPresenceOverlayTier1:
    def test_f17_two_users_cursor_move_broadcasts_coordinates(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_a.send_json({"type": "CURSOR_MOVE", "x": 250.5, "y": 180.25, "focused_node_id": None})
        evt = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        assert evt["user_id"] == alice.user_id
        assert evt["x"] == pytest.approx(250.5)
        assert evt["y"] == pytest.approx(180.25)

    def test_f17_focused_node_id_broadcast_for_node_badge(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_a.send_json(
            {"type": "CURSOR_MOVE", "x": 310.0, "y": 420.0, "focused_node_id": "stripe-webhook"}
        )
        evt = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        assert evt["focused_node_id"] == "stripe-webhook"
        assert evt["name"] == alice.name

    def test_f17_late_joiner_receives_existing_focus_in_presence_state(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_a.send_json(
            {"type": "CURSOR_MOVE", "x": 100.0, "y": 200.0, "focused_node_id": "authservice"}
        )

        ws_b = platform.open_ws(bob, ws_id, branch="main")
        state = ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        alice_entry = next(u for u in state["users"] if u["user_id"] == alice.user_id)
        assert alice_entry["focused_node_id"] == "authservice"
        assert alice_entry["x"] == pytest.approx(100.0)
        assert alice_entry["y"] == pytest.approx(200.0)

    def test_f17_cursor_vanishes_on_presence_leave(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_a.close()
        leave = ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_LEAVE")
        assert leave["user_id"] == alice.user_id

    def test_f17_three_collaborators_distinct_presence_entries(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")
        carol = actor_factory(workspace_id=ws_id, role="contributor")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_c = platform.open_ws(carol, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        state_c = ws_c.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ids = {u["user_id"] for u in state_c["users"]}
        assert ids == {alice.user_id, bob.user_id, carol.user_id}


# ── F18: Branching & Conflict Resolution Dashboard (Diff Viewer) ──────────────


class TestF18ConflictDashboardDiffTier1:
    def test_f18_slug_collision_conflict_diff_fields(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")

        conflicts = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        assert len(conflicts) == 1
        c = conflicts[0]
        assert_conflict_schema(c)
        assert c["conflict_type"] == "slug_collision"
        assert c["entity_ids"] == ["authservice"]
        assert "Ed25519" in c["existing"]["description"]
        assert "SAML2" in c["proposed"]["nodes"][0]["description"]

    def test_f18_dependency_cycle_conflict_diff_fields(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_CYCLE_DOC, source_type="rfc")

        conflicts = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        cycle_conflicts = [c for c in conflicts if c["conflict_type"] == "dependency_cycle"]
        assert len(cycle_conflicts) == 1
        c = cycle_conflicts[0]
        assert_conflict_schema(c)
        assert c["conflict_type"] == "dependency_cycle"
        assert c["existing"]["edge_type"] == "BLOCKS"
        assert isinstance(c["existing"]["path"], list)
        assert c["proposed"]["edges"][0]["edge_type"] == "BLOCKS"

    def test_f18_constraint_contradiction_conflict_diff_fields(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_CONSTRAINT_CONTRADICTION_DOC, source_type="rfc")

        conflicts = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        assert len(conflicts) == 1
        c = conflicts[0]
        assert_conflict_schema(c)
        assert c["conflict_type"] == "constraint_contradiction"
        assert c["existing"]["constraint_id"] == "maxretries"
        assert "maxretries" in c["entity_ids"]

    def test_f18_empty_conflicts_returns_empty_list_and_web_route(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert platform.web_get(admin, "/conflicts").status_code == 200
        resp = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts")
        assert resp.status_code == 200
        assert resp.json() == {"conflicts": []}

    def test_f18_stale_base_version_detectable_after_subsequent_commit(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")
        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        conflicts = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        assert len(conflicts) == 1
        assert snap["mutation_version"] > conflicts[0]["base_version"]


# ── F19: Admin Conflict Approve / Reject Workflow ─────────────────────────────


class TestF19ConflictApproveRejectTier1:
    def test_f19_admin_approves_slug_collision_updates_graph_and_clears_pending(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")

        cid = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"][0]["id"]

        app = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{cid}/approve"
        )
        assert app.status_code == 200, app.text
        res = app.json()
        assert res["conflict_id"] == cid
        assert res["conflicts_raised"] == 0
        assert res["nodes_written"] >= 1

        remaining = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        assert remaining == []

        nodes = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()["nodes"]
        auth = next(n for n in nodes if n["id"] == "authservice")
        assert "SAML2" in auth["description"]

    def test_f19_admin_approves_cycle_emits_ws_mutation(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        ws_conn = platform.open_ws(admin, ws_id, branch="main")
        ws_conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        ws_conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        _ingest(platform, admin, ws_id, SAMPLE_CYCLE_DOC, source_type="rfc")
        ws_conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")

        conflicts = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        cid = next(c["id"] for c in conflicts if c["conflict_type"] == "dependency_cycle")

        app = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{cid}/approve"
        )
        assert app.status_code == 200
        assert app.json()["edges_written"] >= 1
        mut = ws_conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED", timeout=5.0)
        assert mut["edges_written"] >= 1

    def test_f19_admin_rejects_conflict_preserves_existing_graph_and_version(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")

        before = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        cid = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"][0]["id"]

        rej = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{cid}/reject"
        )
        assert rej.status_code == 200
        assert rej.json() == {"rejected": True, "conflict_id": cid}

        after = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert after["mutation_version"] == before["mutation_version"]
        auth = next(n for n in after["nodes"] if n["id"] == "authservice")
        assert "Ed25519" in auth["description"]

    def test_f19_approve_stale_conflict_reports_exact_versions_behind(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
        _ingest(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")
        _ingest(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")

        cid = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"][0]["id"]
        app = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{cid}/approve"
        )
        assert app.status_code == 200
        assert app.json()["versions_behind"] == 1

    def test_f19_seed_conflict_and_approve_via_uuid_branch_ref(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        c = platform.seed_conflict(ws_id, br_id)

        app = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/{br_id}/conflicts/{c['id']}/approve"
        )
        assert app.status_code == 200
        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/{br_id}/graph"
        ).json()
        assert snap["pending_conflicts_count"] == 0


# ── F20: Manual Ingestion Portal ──────────────────────────────────────────────


class TestF20ManualIngestionPortalTier1:
    def test_f20_contributor_ingests_design_doc_returns_202_and_stream_event(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")

        res = _ingest(platform, contrib, ws_id, SAMPLE_DESIGN_DOC, source_type="design_doc")
        assert res["accepted"] is True
        assert res["branch_id"] == br_id
        assert res["transcript_id"]
        assert res["idempotency_key"]

        if platform.mode == "mock":
            events = platform.get_stream_events()
            assert len(events) >= 1
            ev = events[-1]["data"]
            assert ev["provider"] == "manual"
            assert ev["model"] == "manual-import"
            assert ev["turns"][0]["role"] == "user"

    def test_f20_ingest_commits_nodes_and_broadcasts_ws_mutation(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        ws_conn = platform.open_ws(contrib, ws_id, branch="main")
        ws_conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        _ingest(platform, contrib, ws_id, SAMPLE_DESIGN_DOC)
        mut = ws_conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED", timeout=5.0)
        assert mut["nodes_written"] >= 5

        snap = platform.request(
            contrib, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert len(snap["nodes"]) >= 5

    def test_f20_ingest_to_feature_branch_isolates_from_main(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        platform.request(
            contrib, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/auth"}
        )

        _ingest(platform, contrib, ws_id, SAMPLE_RFC_DOC, branch="feat/auth", source_type="rfc")
        main_snap = platform.request(
            contrib, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        feat_snap = platform.request(
            contrib, "GET", f"/api/workspaces/{ws_id}/branches/feat/auth/graph"
        ).json()
        assert main_snap["mutation_version"] == 1
        assert main_snap["nodes"] == []
        assert any(n["id"] == "stripewebhook" for n in feat_snap["nodes"])

    def test_f20_ingest_structured_turns_array(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        resp = platform.request(
            contrib,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Billing Transcript",
                "source_type": "transcript",
                "turns": [
                    {
                        "role": "user",
                        "content": "[Component] BillingAPI: Handles invoices and ledger exports",
                        "timestamp": 1700000000,
                    }
                ],
            },
        )
        assert resp.status_code == 202
        if platform.mode == "mock":
            ev = platform.get_stream_events()[-1]["data"]
            assert ev["turns"][0]["timestamp"] == 1700000000
        wait_for_ingest_settled(
            platform,
            contrib,
            ws_id,
            branch="main",
            prev_version=1,
            prev_conflicts=0,
        )

        nodes = platform.request(
            contrib, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()["nodes"]
        assert any(n["id"] == "billingapi" for n in nodes)

    def test_f20_ingest_web_route_renders_for_contributor(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        resp = platform.web_get(contrib, "/ingest")
        assert resp.status_code == 200
        assert "Manual Ingestion" in resp.text


# ── F21: Settings & BYOK Management (Vault KMS) ───────────────────────────────


class TestF21BYOKSettingsVaultKMSTier1:
    def test_f21_admin_puts_and_lists_byok_key_masked(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        raw_key = SAMPLE_BYOK_KEYS["openai"]
        expected_hash = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()

        put = platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": "openai", "api_key": raw_key},
        )
        assert put.status_code == 200
        assert put.json()["provider"] == "openai"
        assert put.json()["key_hash"] == expected_hash

        listed = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/byok")
        assert listed.status_code == 200
        assert listed.json()["keys"][0]["key_hash"] == expected_hash
        assert_no_secret_leak(listed.json(), [raw_key])

    def test_f21_stored_byok_key_decrypts_on_v1_proxy_call(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        raw_key = SAMPLE_BYOK_KEYS["openai"]
        expected_hash = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()

        assert (
            platform.request(
                admin,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "openai", "api_key": raw_key},
            ).status_code
            == 200
        )
        tok = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "byok-proxy"}
        ).json()["token"]

        proxy = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {tok}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
        )
        assert proxy.status_code == 200
        if platform.mode == "mock":
            cap = platform.get_upstream_captures()[-1]
            assert cap["byok_used"] is True
            assert cap["decrypted_key_sha256"] == expected_hash

    def test_f21_key_rotation_updates_hash_nonce_and_ciphertext(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        key1 = SAMPLE_BYOK_KEYS["openai"]
        key2 = SAMPLE_BYOK_KEYS["openai_rotated"]

        r1 = platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": "openai", "api_key": key1},
        ).json()
        db1 = platform.get_byok_db_record(ws_id, "openai") if platform.mode == "mock" else None

        r2 = platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": "openai", "api_key": key2},
        ).json()
        assert r2["key_hash"] != r1["key_hash"]
        assert r2["key_hash"] == hashlib.sha256(key2.encode("utf-8")).hexdigest()

        if platform.mode == "mock":
            db2 = platform.get_byok_db_record(ws_id, "openai")
            assert db1 is not None and db2 is not None
            assert db2["key_nonce"] != db1["key_nonce"]
            assert db2["encrypted_key"] != db1["encrypted_key"]

    def test_f21_admin_deletes_byok_key(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": "anthropic", "api_key": SAMPLE_BYOK_KEYS["anthropic"]},
        )
        dele = platform.request(admin, "DELETE", f"/api/workspaces/{ws_id}/byok/anthropic")
        assert dele.status_code == 200
        assert dele.json() == {"deleted": True, "provider": "anthropic"}
        assert platform.request(admin, "GET", f"/api/workspaces/{ws_id}/byok").json()["keys"] == []

    def test_f21_gateway_logs_scrub_raw_byok_and_bearer_secrets(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert platform.web_get(admin, "/settings").status_code == 200

        for prov in ("openai", "anthropic", "gemini"):
            assert (
                platform.request(
                    admin,
                    "PUT",
                    f"/api/workspaces/{ws_id}/byok",
                    json={"provider": prov, "api_key": SAMPLE_BYOK_KEYS[prov]},
                ).status_code
                == 200
            )
        tok = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "log-test"}
        ).json()["token"]
        platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {tok}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
        )

        if platform.mode == "mock":
            logs = "\n".join(platform.get_sanitized_logs())
            assert_no_secret_leak(
                logs,
                [
                    SAMPLE_BYOK_KEYS["openai"],
                    SAMPLE_BYOK_KEYS["anthropic"],
                    SAMPLE_BYOK_KEYS["gemini"],
                    tok,
                ],
            )


# ── F22: Workspace, Branch & Graph Read/API Endpoints ─────────────────────────


class TestF22WorkspaceBranchGraphAPITier1:
    def test_f22_create_workspace_provisions_main_branch_and_admin_role(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin = seeded_workspace["admin"]
        resp = platform.request(admin, "POST", "/api/workspaces", json={"name": "Platform Core"})
        assert resp.status_code == 201
        data = resp.json()
        assert data["workspace"]["name"] == "Platform Core"
        assert data["branch"]["name"] == "main"
        assert data["branch"]["mutation_version"] == 1

        listed = platform.request(admin, "GET", "/api/workspaces").json()["workspaces"]
        match = next(w for w in listed if w["id"] == data["workspace"]["id"])
        assert match["role"] == "admin"

    def test_f22_create_and_list_branches(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        cr = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/api-v2"}
        )
        assert cr.status_code == 201
        br = cr.json()["branch"]
        assert br["mutation_version"] == 1
        assert br["is_active"] is True

        listed = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/branches").json()[
            "branches"
        ]
        assert {"main", "feat/api-v2"}.issubset({b["name"] for b in listed})

    def test_f22_graph_snapshot_by_branch_name_equals_by_uuid(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        by_name = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        by_uuid = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/{br_id}/graph"
        ).json()
        assert by_name == by_uuid

    def test_f22_queen_endpoint_cache_hit_transitions_false_to_true(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        r1 = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "Describe PostgresDB usage", "synthesize": True},
        ).json()
        r2 = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "Describe PostgresDB usage", "synthesize": True},
        ).json()
        assert r1["cache_hit"] is False
        assert r2["cache_hit"] is True
        assert r1["mutation_version"] == r2["mutation_version"]

    def test_f22_blueprint_endpoint_returns_valid_markdown_and_version(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        resp = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["branch_name"] == "main"
        assert data["mutation_version"] == 2
        assert "# Workspace Context Blueprint" in data["markdown"]
