"""Tier 2 boundary, corner-case, and negative E2E tests for Phase 8 Web App & APIs (F12–F22)."""

from __future__ import annotations

import hashlib
import uuid
from typing import Any, Callable

import httpx
import pytest

from adapters.base import ActorSession, PlatformAdapter
from config import E2EConfig
from helpers.assertions import (
    assert_error_response,
    assert_graph_snapshot_schema,
    wait_for_ingest_settled,
)
from helpers.fixtures_data import (
    SAMPLE_BYOK_KEYS,
    SAMPLE_DESIGN_DOC,
    SAMPLE_INJECTION_PAYLOADS,
    SAMPLE_TRIVIAL_CHAT,
)

pytestmark = pytest.mark.tier2


def _ingest(
    platform: PlatformAdapter,
    actor: ActorSession,
    workspace_id: str,
    content: str,
    branch: str = "main",
    source_type: str = "design_doc",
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
        json={"branch": branch, "source_type": source_type, "content": content},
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


# ── F12: Next.js 15 App Router Foundation (Tier 2) ────────────────────────────


class TestF12NextJsAppFoundationTier2:
    def test_f12_t2_expired_or_tampered_cookie_on_web_redirects_to_login(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
        seeded_workspace: dict[str, Any],
    ) -> None:
        bad_tok = platform.mint_forged_jwt("expired", sub=seeded_workspace["admin"].user_id)
        if platform.mode == "mock":
            client = httpx.Client(
                transport=platform._anon_client._transport,  # type: ignore[attr-defined]
                base_url=e2e_config.gateway_url,
                follow_redirects=False,
            )
        else:
            client = httpx.Client(base_url=e2e_config.web_url, follow_redirects=False, timeout=10.0)
        try:
            client.cookies.set("sync_session", bad_tok)
            for route in ("/", "/conflicts", "/ingest", "/settings"):
                resp = client.get(route)
                assert resp.status_code in (302, 307), f"Route {route} returned {resp.status_code}"
                assert "/login" in resp.headers.get("location", "")
        finally:
            client.close()

    def test_f12_t2_authenticated_user_on_login_redirects_to_root(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin = seeded_workspace["admin"]
        resp = platform.web_get(admin, "/login")
        assert resp.status_code in (200, 302, 307)
        if resp.status_code in (302, 307):
            assert resp.headers.get("location", "").endswith("/")

    def test_f12_t2_unknown_web_route_returns_404_no_stack_trace(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        resp = platform.web_get(seeded_workspace["admin"], "/nonexistent-route-xyz")
        assert resp.status_code == 404
        assert "Traceback" not in resp.text
        assert "panic:" not in resp.text

    def test_f12_t2_worker_down_returns_502_on_api_without_crashing_web(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert platform.web_get(admin, "/").status_code == 200

        if platform.mode == "mock":
            platform.set_fault("worker_down", True)
            try:
                err = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph")
                assert_error_response(err, (502, 503))
                assert platform.web_get(admin, "/").status_code == 200
            finally:
                platform.set_fault("worker_down", False)

    def test_f12_t2_viewer_web_shell_reflects_viewer_role_and_api_blocks_mutations(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")
        assert platform.web_get(viewer, "/settings").status_code == 200
        assert platform.web_get(viewer, "/ingest").status_code == 200
        assert_error_response(
            platform.request(
                viewer,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
            ),
            403,
        )


# ── F13: Workspace/Branch Switcher, Header & Timeline Bar (Tier 2) ────────────


class TestF13WorkspaceBranchSwitcherTimelineTier2:
    def test_f13_t2_viewer_blocked_from_creating_branch(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")
        resp = platform.request(
            viewer, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/nope"}
        )
        assert_error_response(resp, 403)

    def test_f13_t2_duplicate_branch_name_returns_409(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert_error_response(
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "main"}
            ),
            409,
        )
        assert (
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/dup"}
            ).status_code
            == 201
        )
        assert_error_response(
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/dup"}
            ),
            409,
        )

    def test_f13_t2_empty_branch_snapshot_has_v1_and_zero_commits(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert_graph_snapshot_schema(snap)
        assert snap["mutation_version"] == 1
        assert snap["commits"] == []
        assert snap["nodes"] == []
        assert snap["edges"] == []
        assert snap["pending_conflicts_count"] == 0

    def test_f13_t2_invalid_branch_name_empty_or_over_100_chars_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        for bad_name in ("", "   ", "b" * 101):
            resp = platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": bad_name}
            )
            assert_error_response(resp, 400)

    def test_f13_t2_unknown_branch_in_switcher_returns_404(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/does-not-exist/graph"
        )
        assert_error_response(resp, 404)


# ── F14: Interactive Knowledge Graph Canvas (Tier 2) ──────────────────────────


class TestF14KnowledgeGraphCanvasTier2:
    def test_f14_t2_empty_branch_graph_snapshot_clean_arrays(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph")
        assert resp.status_code == 200
        snap = resp.json()
        assert_graph_snapshot_schema(snap)
        assert snap["nodes"] == []
        assert snap["edges"] == []

    def test_f14_t2_large_graph_50_plus_nodes_renders_cleanly(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        lines = [f"[Component] Service{i:02d}: Core microservice unit {i}" for i in range(1, 56)]
        lines += [f"(service{i:02d})-[DEPENDS_ON]->(service{i+1:02d})" for i in range(1, 46)]
        _ingest(platform, admin, ws_id, "\n".join(lines))

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert_graph_snapshot_schema(snap)
        assert len(snap["nodes"]) == 55
        assert len(snap["edges"]) == 45

    def test_f14_t2_edge_referencing_unlisted_node_auto_creates_safe_endpoint(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(
            platform,
            admin,
            ws_id,
            "[Component] FrontendWeb: UI app\n(frontendweb)-[DEPENDS_ON]->(gateway-edge)",
        )
        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        node_ids = {n["id"] for n in snap["nodes"]}
        for edge in snap["edges"]:
            assert edge["source"] in node_ids
            assert edge["target"] in node_ids

    def test_f14_t2_long_node_name_and_description_handled_safely(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        long_name = "LongComponent_" + ("x" * 55)
        long_desc = "Detailed architectural contract " + ("y" * 450)
        _ingest(platform, admin, ws_id, f"[Component] {long_name}: {long_desc}")

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert len(snap["nodes"]) == 1
        assert len(snap["nodes"][0]["description"]) >= 450

    def test_f14_t2_ws_reconnect_converges_via_graph_snapshot(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]

        ws1 = platform.open_ws(admin, ws_id, branch="main")
        ws1.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws1.close()

        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        ws2 = platform.open_ws(admin, ws_id, branch="main")
        ws2.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert snap["mutation_version"] == 2
        assert len(snap["nodes"]) >= 5


# ── F15: Node Type Filtering & Search Sidebar (Tier 2) ────────────────────────


class TestF15NodeTypeFilterSearchTier2:
    def test_f15_t2_zero_match_search_yields_empty_results_cleanly(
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

        term = "zzzz_nonexistent_999"
        matched = [n for n in nodes if term in f"{n['id']} {n['name']} {n['description']}".lower()]
        assert matched == []

    def test_f15_t2_empty_type_selection_yields_zero_visible_nodes(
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

        allowed_types: set[str] = set()
        vis_nodes = [n for n in snap["nodes"] if n["node_type"] in allowed_types]
        vis_ids = {n["id"] for n in vis_nodes}
        vis_edges = [e for e in snap["edges"] if e["source"] in vis_ids and e["target"] in vis_ids]
        assert vis_nodes == []
        assert vis_edges == []

    def test_f15_t2_special_regex_chars_in_search_do_not_error(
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

        for needle in ("[auth]", "(test).*", "a+b\\"):
            matched = [
                n for n in nodes if needle.lower() in f"{n['id']} {n['name']} {n['description']}".lower()
            ]
            assert matched == []
            q_resp = platform.request(
                admin,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/queen",
                json={"query": needle, "synthesize": False},
            )
            assert q_resp.status_code == 200

    def test_f15_t2_whitespace_padded_mixed_case_search_matches(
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

        normalized = "  AUTH  ".strip().lower()
        matched = [
            n for n in nodes if normalized in f"{n['id']} {n['name']} {n['description']}".lower()
        ]
        assert any(n["id"] == "authservice" for n in matched)

    def test_f15_t2_xss_and_cypher_injection_strings_in_search_and_ingest_safe(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        for payload in SAMPLE_INJECTION_PAYLOADS:
            q_resp = platform.request(
                admin,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/queen",
                json={"query": payload, "synthesize": True},
            )
            assert q_resp.status_code in (200, 400)
            ing_resp = platform.request(
                admin,
                "POST",
                f"/api/workspaces/{ws_id}/ingest",
                json={"branch": "main", "source_type": "transcript", "content": payload},
            )
            assert ing_resp.status_code in (202, 400)

        # Ensure DB and auth still intact after adversarial inputs
        assert platform.request(admin, "GET", "/auth/me").status_code == 200
        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert any(n["id"] == "authservice" for n in snap["nodes"])


# ── F16: Metadata Sidebar & Queen/Blueprint Drawer (Tier 2) ───────────────────


class TestF16MetadataQueenBlueprintTier2:
    def test_f16_t2_queen_empty_or_whitespace_query_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        for bad in ("", "   \n\t  "):
            resp = platform.request(
                admin,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/queen",
                json={"query": bad, "synthesize": True},
            )
            assert_error_response(resp, 400)

    def test_f16_t2_queen_query_over_2000_chars_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        ok_resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "a" * 2000, "synthesize": False},
        )
        assert ok_resp.status_code == 200

        too_long = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "a" * 2001, "synthesize": False},
        )
        assert_error_response(too_long, 400)

    def test_f16_t2_queen_query_on_empty_branch_returns_empty_notice(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/queen",
            json={"query": "Any services defined?", "synthesize": True},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["answer"] == "No team context found for this query on this branch."
        assert body["context"] == ""

    def test_f16_t2_blueprint_on_empty_branch_returns_placeholder(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
        )
        assert resp.status_code == 200
        assert "_No architectural context recorded on this branch yet._" in resp.json()["markdown"]

    def test_f16_t2_queen_synthesize_false_returns_raw_context(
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
            json={"query": "AuthService", "synthesize": False},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["context"]
        assert body["answer"] == body["context"]


# ── F17: Live Cursors & Presence Overlay on Canvas (Tier 2) ────────────────────


class TestF17LiveCursorsPresenceOverlayTier2:
    def test_f17_t2_rapid_cursor_burst_delivered_without_crash(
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

        for i in range(25):
            ws_a.send_json(
                {"type": "CURSOR_MOVE", "x": float(i * 10), "y": float(i * 20), "focused_node_id": None}
            )
        final = ws_b.recv_until(
            lambda e: e.get("type") == "CURSOR_MOVE" and e.get("x") == pytest.approx(240.0)
        )
        assert final["y"] == pytest.approx(480.0)

    def test_f17_t2_sender_does_not_receive_own_cursor_move_echo(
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
        ws_a.drain(timeout=0.02)

        ws_a.send_json({"type": "CURSOR_MOVE", "x": 99.0, "y": 88.0, "focused_node_id": None})
        ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        echoes = [
            e
            for e in ws_a.drain(timeout=0.05)
            if e.get("type") == "CURSOR_MOVE" and e.get("user_id") == alice.user_id
        ]
        assert echoes == []

    def test_f17_t2_focused_node_id_not_in_graph_handled_cleanly(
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
            {"type": "CURSOR_MOVE", "x": 40.0, "y": 50.0, "focused_node_id": "filtered-out-node"}
        )
        evt = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        assert evt["focused_node_id"] == "filtered-out-node"

    def test_f17_t2_null_name_user_presence_preserves_login_fallback(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        handle = f"noname-cursor-{uuid.uuid4().hex[:6]}"
        null_user = platform.login_via_oauth(login=handle, name=None)
        platform.set_member_role(ws_id, null_user.user_id, "viewer")

        ws_admin = platform.open_ws(admin, ws_id, branch="main")
        ws_admin.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_null = platform.open_ws(null_user, ws_id, branch="main")
        ws_null.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        join = ws_admin.recv_until(lambda e: e.get("type") == "PRESENCE_JOIN")
        assert join["login"] == handle
        assert join["name"] is None

    def test_f17_t2_ws_disconnect_clears_room_presence_entry(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")
        carol = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_a.close()
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_LEAVE")

        ws_c = platform.open_ws(carol, ws_id, branch="main")
        state_c = ws_c.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ids = {u["user_id"] for u in state_c["users"]}
        assert ids == {bob.user_id, carol.user_id}


# ── F18: Branching & Conflict Resolution Dashboard (Tier 2) ───────────────────


class TestF18ConflictDashboardDiffTier2:
    def test_f18_t2_viewer_and_contributor_can_read_conflicts_but_cannot_resolve(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conflict = platform.seed_conflict(ws_id, br_id)

        for role in ("viewer", "contributor"):
            user = actor_factory(workspace_id=ws_id, role=role)
            lst = platform.request(
                user, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
            )
            assert lst.status_code == 200
            assert len(lst.json()["conflicts"]) == 1
            assert_error_response(
                platform.request(
                    user,
                    "POST",
                    f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/approve",
                ),
                403,
            )
            assert_error_response(
                platform.request(
                    user,
                    "POST",
                    f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/reject",
                ),
                403,
            )

    def test_f18_t2_conflicts_isolated_per_branch(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        platform.seed_conflict(ws_id, br_id)
        platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/clean"}
        )

        main_c = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        clean_c = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/feat/clean/conflicts"
        ).json()["conflicts"]
        assert len(main_c) == 1
        assert clean_c == []

    def test_f18_t2_fresh_conflict_not_stale_when_base_version_equals_current(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        platform.seed_conflict(ws_id, br_id)

        snap = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        conflicts = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        assert conflicts[0]["base_version"] == snap["mutation_version"]

    def test_f18_t2_long_conflict_descriptions_over_400_chars_preserved(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        ex_desc = "Old " + ("A" * 596)
        pr_desc = "New " + ("B" * 596)
        platform.seed_conflict(
            ws_id,
            br_id,
            existing={"node_type": "Component", "name": "AuthService", "description": ex_desc},
            proposed={
                "has_meaningful_context": True,
                "nodes": [
                    {
                        "id": "auth-service",
                        "node_type": "Component",
                        "name": "AuthService",
                        "description": pr_desc,
                    }
                ],
                "edges": [],
            },
        )
        c = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"][0]
        assert len(c["existing"]["description"]) == 600
        assert len(c["proposed"]["nodes"][0]["description"]) == 600

    def test_f18_t2_resolving_one_conflict_preserves_other_pending_conflict(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        c1 = platform.seed_conflict(ws_id, br_id, entity_ids=["node-one"])
        c2 = platform.seed_conflict(ws_id, br_id, entity_ids=["node-two"])

        assert (
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{c1['id']}/reject"
            ).status_code
            == 200
        )
        remaining = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        assert [c["id"] for c in remaining] == [c2["id"]]


# ── F19: Admin Conflict Approve / Reject Workflow (Tier 2) ────────────────────


class TestF19ConflictApproveRejectTier2:
    def test_f19_t2_non_admin_approve_or_reject_returns_403_and_keeps_pending(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        c = platform.seed_conflict(ws_id, br_id)

        assert_error_response(
            platform.request(
                contrib,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{c['id']}/approve",
            ),
            403,
        )
        assert_error_response(
            platform.request(
                contrib,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{c['id']}/reject",
            ),
            403,
        )
        pending = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        assert len(pending) == 1

    def test_f19_t2_double_approve_returns_409(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        c = platform.seed_conflict(ws_id, br_id)

        first = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{c['id']}/approve"
        )
        assert first.status_code == 200
        second = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{c['id']}/approve"
        )
        assert_error_response(second, 409)

    def test_f19_t2_reject_after_approve_or_double_reject_returns_409(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        c1 = platform.seed_conflict(ws_id, br_id, entity_ids=["e1"])
        c2 = platform.seed_conflict(ws_id, br_id, entity_ids=["e2"])

        assert (
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{c1['id']}/approve"
            ).status_code
            == 200
        )
        assert_error_response(
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{c1['id']}/reject"
            ),
            (404, 409),
        )

        assert (
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{c2['id']}/reject"
            ).status_code
            == 200
        )
        assert_error_response(
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches/main/conflicts/{c2['id']}/reject"
            ),
            (404, 409),
        )

    def test_f19_t2_cross_workspace_and_cross_branch_conflict_action_404(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        br_a = seeded_workspace["branch_id"]
        admin_a = seeded_workspace["admin"]
        c = platform.seed_conflict(ws_a, br_a)
        platform.request(
            admin_a, "POST", f"/api/workspaces/{ws_a}/branches", json={"name": "feat/other"}
        )

        # Wrong branch within same workspace
        assert_error_response(
            platform.request(
                admin_a,
                "POST",
                f"/api/workspaces/{ws_a}/branches/feat/other/conflicts/{c['id']}/approve",
            ),
            404,
        )

        # Wrong workspace
        admin_b = actor_factory()
        ws_b = platform.request(admin_b, "GET", "/api/workspaces").json()["workspaces"][0]["id"]
        assert_error_response(
            platform.request(
                admin_b,
                "POST",
                f"/api/workspaces/{ws_b}/branches/main/conflicts/{c['id']}/approve",
            ),
            404,
        )

        # Random unknown UUID
        assert_error_response(
            platform.request(
                admin_a,
                "POST",
                f"/api/workspaces/{ws_a}/branches/main/conflicts/{uuid.uuid4()}/reject",
            ),
            404,
        )

    def test_f19_t2_invalid_conflict_uuid_returns_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        for action in ("approve", "reject"):
            resp = platform.request(
                admin,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/not-a-uuid/{action}",
            )
            assert_error_response(resp, 400)


# ── F20: Manual Ingestion Portal (Tier 2) ─────────────────────────────────────


class TestF20ManualIngestionPortalTier2:
    def test_f20_t2_viewer_forbidden_on_ingest_403(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")
        resp = platform.request(
            viewer,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={"branch": "main", "source_type": "design_doc", "content": SAMPLE_DESIGN_DOC},
        )
        assert_error_response(resp, 403)
        if platform.mode == "mock":
            assert platform.get_stream_events() == []

    def test_f20_t2_empty_content_and_empty_turns_returns_400_and_oversized_413(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        for bad in (
            {"branch": "main", "source_type": "design_doc", "content": "   "},
            {"branch": "main", "source_type": "design_doc", "turns": []},
            {
                "branch": "main",
                "source_type": "design_doc",
                "turns": [{"role": "user", "content": ""}],
            },
        ):
            assert_error_response(
                platform.request(admin, "POST", f"/api/workspaces/{ws_id}/ingest", json=bad),
                400,
            )

        oversized = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "source_type": "design_doc",
                "content": "A" * (600 * 1024),
            },
        )
        assert_error_response(oversized, (400, 413))

    def test_f20_t2_invalid_source_type_returns_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={"branch": "main", "source_type": "unknown_type", "content": SAMPLE_DESIGN_DOC},
        )
        assert_error_response(resp, 400)

    def test_f20_t2_nonexistent_target_branch_returns_404(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "missing-branch",
                "source_type": "rfc",
                "content": SAMPLE_DESIGN_DOC,
            },
        )
        assert_error_response(resp, (400, 404))

    def test_f20_t2_trivial_chitchat_and_duplicate_idempotency_key_no_bogus_commit(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        triv = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={"branch": "main", "source_type": "transcript", "turns": SAMPLE_TRIVIAL_CHAT},
        )
        assert triv.status_code == 202
        snap_after_triv = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert snap_after_triv["mutation_version"] == 1
        assert snap_after_triv["nodes"] == []

        idem = str(uuid.uuid4())
        payload = {
            "branch": "main",
            "source_type": "design_doc",
            "content": SAMPLE_DESIGN_DOC,
            "idempotency_key": idem,
        }
        assert (
            platform.request(admin, "POST", f"/api/workspaces/{ws_id}/ingest", json=payload).status_code
            == 202
        )
        wait_for_ingest_settled(
            platform,
            admin,
            ws_id,
            branch="main",
            prev_version=1,
            prev_conflicts=0,
        )
        assert (
            platform.request(admin, "POST", f"/api/workspaces/{ws_id}/ingest", json=payload).status_code
            == 202
        )
        snap_after_dup = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).json()
        assert snap_after_dup["mutation_version"] == 2


# ── F21: Settings & BYOK Management (Vault KMS) (Tier 2) ──────────────────────


class TestF21BYOKSettingsVaultKMSTier2:
    def test_f21_t2_non_admin_forbidden_on_all_byok_routes(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        for role in ("viewer", "contributor"):
            user = actor_factory(workspace_id=ws_id, role=role)
            assert_error_response(
                platform.request(user, "GET", f"/api/workspaces/{ws_id}/byok"), 403
            )
            assert_error_response(
                platform.request(
                    user,
                    "PUT",
                    f"/api/workspaces/{ws_id}/byok",
                    json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
                ),
                403,
            )
            assert_error_response(
                platform.request(user, "DELETE", f"/api/workspaces/{ws_id}/byok/openai"), 403
            )

    def test_f21_t2_unsupported_provider_or_empty_api_key_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert_error_response(
            platform.request(
                admin,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "cohere", "api_key": "sk-cohere-123456"},
            ),
            (400, 422),
        )
        assert_error_response(
            platform.request(
                admin,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "openai", "api_key": "   "},
            ),
            (400, 422),
        )
        assert_error_response(
            platform.request(admin, "DELETE", f"/api/workspaces/{ws_id}/byok/cohere"),
            (400, 404, 422),
        )

    def test_f21_t2_vault_unavailable_returns_503_without_corrupting_db(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        orig_key = SAMPLE_BYOK_KEYS["openai"]
        orig_hash = hashlib.sha256(orig_key.encode("utf-8")).hexdigest()
        assert (
            platform.request(
                admin,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "openai", "api_key": orig_key},
            ).status_code
            == 200
        )

        if platform.mode == "mock":
            platform.set_fault("vault_down", True)
            try:
                err = platform.request(
                    admin,
                    "PUT",
                    f"/api/workspaces/{ws_id}/byok",
                    json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai_rotated"]},
                )
                assert_error_response(err, (502, 503))
            finally:
                platform.set_fault("vault_down", False)
        else:
            bad = platform.request(
                admin,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "openai", "api_key": ""},
            )
            assert_error_response(bad, (400, 422))

        keys = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/byok").json()["keys"]
        assert len(keys) == 1
        assert keys[0]["key_hash"] == orig_hash

    def test_f21_t2_delete_missing_byok_provider_returns_404(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(admin, "DELETE", f"/api/workspaces/{ws_id}/byok/gemini")
        assert_error_response(resp, 404)

    def test_f21_t2_byok_keys_isolated_across_workspaces(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        admin_a = seeded_workspace["admin"]
        admin_b = actor_factory()
        ws_b = platform.request(admin_b, "GET", "/api/workspaces").json()["workspaces"][0]["id"]

        key_a = SAMPLE_BYOK_KEYS["openai"]
        key_b = SAMPLE_BYOK_KEYS["openai_rotated"]
        hash_b = hashlib.sha256(key_b.encode("utf-8")).hexdigest()

        platform.request(
            admin_a,
            "PUT",
            f"/api/workspaces/{ws_a}/byok",
            json={"provider": "openai", "api_key": key_a},
        )
        platform.request(
            admin_b,
            "PUT",
            f"/api/workspaces/{ws_b}/byok",
            json={"provider": "openai", "api_key": key_b},
        )
        platform.request(admin_a, "DELETE", f"/api/workspaces/{ws_a}/byok/openai")

        keys_a = platform.request(admin_a, "GET", f"/api/workspaces/{ws_a}/byok").json()["keys"]
        keys_b = platform.request(admin_b, "GET", f"/api/workspaces/{ws_b}/byok").json()["keys"]
        assert keys_a == []
        assert len(keys_b) == 1 and keys_b[0]["key_hash"] == hash_b


# ── F22: Workspace, Branch & Graph Read/API Endpoints (Tier 2) ────────────────


class TestF22WorkspaceBranchGraphAPITier2:
    def test_f22_t2_spoofed_trusted_headers_cannot_bypass_tenant_rbac(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        admin_a = seeded_workspace["admin"]
        mallory = actor_factory()
        ws_b = platform.request(mallory, "GET", "/api/workspaces").json()["workspaces"][0]["id"]

        resp = platform.request(
            mallory,
            "GET",
            f"/api/workspaces/{ws_a}/branches/main/graph",
            headers={
                "X-Workspace-Id": ws_b,
                "X-Actor-Id": admin_a.user_id,
                "X-User-Role": "admin",
            },
        )
        assert_error_response(resp, 403)

    def test_f22_t2_cross_workspace_branch_uuid_returns_404(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        admin_a = seeded_workspace["admin"]
        admin_b = actor_factory()
        ws_b = platform.request(admin_b, "GET", "/api/workspaces").json()["workspaces"][0]["id"]
        br_b = platform.request(
            admin_b, "POST", f"/api/workspaces/{ws_b}/branches", json={"name": "feat/b"}
        ).json()["branch"]["id"]

        resp = platform.request(
            admin_a, "GET", f"/api/workspaces/{ws_a}/branches/{br_b}/graph"
        )
        assert_error_response(resp, 404)

    def test_f22_t2_empty_workspace_name_400_and_duplicate_branch_409(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert_error_response(
            platform.request(admin, "POST", "/api/workspaces", json={"name": ""}), 400
        )
        assert_error_response(
            platform.request(admin, "POST", "/api/workspaces", json={"name": "w" * 101}), 400
        )
        assert_error_response(
            platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "main"}
            ),
            409,
        )

    def test_f22_t2_worker_unavailable_returns_502_no_stack_trace(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        if platform.mode == "mock":
            platform.set_fault("worker_down", True)
            try:
                for method, path, kwargs in (
                    ("GET", f"/api/workspaces/{ws_id}/branches/main/graph", {}),
                    ("GET", f"/api/workspaces/{ws_id}/branches/main/conflicts", {}),
                    (
                        "POST",
                        f"/api/workspaces/{ws_id}/branches/main/queen",
                        {"json": {"query": "test"}},
                    ),
                    ("GET", f"/api/workspaces/{ws_id}/branches/main/blueprint", {}),
                ):
                    r = platform.request(admin, method, path, **kwargs)
                    assert_error_response(r, (502, 503))
            finally:
                platform.set_fault("worker_down", False)
        else:
            r = platform.request(admin, "GET", "/api/workspaces/not-a-uuid/branches/main/graph")
            assert_error_response(r, 400)

    def test_f22_t2_blueprint_budget_clamping_and_invalid_budget_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        _ingest(platform, admin, ws_id, SAMPLE_DESIGN_DOC)

        low = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint", params={"budget": 50}
        )
        high = platform.request(
            admin,
            "GET",
            f"/api/workspaces/{ws_id}/branches/main/blueprint",
            params={"budget": 99999},
        )
        assert low.status_code == 200 and "# Workspace Context Blueprint" in low.json()["markdown"]
        assert high.status_code == 200 and "# Workspace Context Blueprint" in high.json()["markdown"]

        bad = platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint", params={"budget": "abc"}
        )
        assert_error_response(bad, 400)
