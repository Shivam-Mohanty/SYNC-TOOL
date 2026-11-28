"""Tier 1 happy-path E2E tests for Phase 8 Real-Time Hub & Native Auth Engine (F1–F11)."""

from __future__ import annotations

import hashlib
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

import httpx
import pytest

from adapters.base import ActorSession, PlatformAdapter
from config import E2EConfig
from helpers.assertions import (
    assert_cookie_cleared,
    assert_error_response,
    assert_graph_snapshot_schema,
    assert_httponly_cookie,
    assert_jwt_structure,
    assert_latency_under_ms,
    assert_no_secret_leak,
    assert_ws_event,
)
from helpers.fixtures_data import SAMPLE_BYOK_KEYS, SAMPLE_DESIGN_DOC

pytestmark = pytest.mark.tier1


def _new_raw_client(platform: PlatformAdapter, e2e_config: E2EConfig) -> httpx.Client:
    if platform.mode == "mock":
        return httpx.Client(
            transport=platform._anon_client._transport,  # type: ignore[attr-defined]
            base_url=e2e_config.gateway_url,
            follow_redirects=False,
        )
    return httpx.Client(
        base_url=e2e_config.gateway_url,
        follow_redirects=False,
        timeout=10.0,
    )


def _complete_manual_oauth(
    platform: PlatformAdapter,
    e2e_config: E2EConfig,
    login: str,
    name: str | None = None,
    avatar_url: str | None = None,
    redirect: str = "/",
) -> tuple[httpx.Client, httpx.Response, httpx.Response]:
    platform.register_github_user(login=login, name=name, avatar_url=avatar_url)
    client = _new_raw_client(platform, e2e_config)
    login_resp = client.get("/auth/github/login", params={"redirect": redirect})
    assert login_resp.status_code == 302, login_resp.text
    location = login_resp.headers["location"]
    parsed = urllib.parse.urlparse(location)
    state = urllib.parse.parse_qs(parsed.query)["state"][0]

    if platform.mode == "mock":
        code = platform.issue_oauth_code(login)  # type: ignore[attr-defined]
    else:
        auth_resp = httpx.get(
            location, params={"login": login}, follow_redirects=False, timeout=5.0
        )
        assert auth_resp.status_code == 302, auth_resp.text
        code = urllib.parse.parse_qs(urllib.parse.urlparse(auth_resp.headers["location"]).query)[
            "code"
        ][0]

    cb_resp = client.get("/auth/github/callback", params={"code": code, "state": state})
    return client, login_resp, cb_resp


# ── F1: In-House Go WebSocket/SSE Hub ─────────────────────────────────────────


class TestF1WebSocketSSEHubTier1:
    def test_f1_two_ws_clients_same_room_receive_broadcast(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        ws1 = platform.open_ws(admin, ws_id, branch="main")
        ws2 = platform.open_ws(viewer, ws_id, branch="main")
        ws1.recv_until(lambda e: (e.get("type") or e.get("event")) == "PRESENCE_STATE")
        ws2.recv_until(lambda e: (e.get("type") or e.get("event")) == "PRESENCE_STATE")

        platform.publish_mutation(ws_id, br_id, mutation_version=2, nodes_written=3, edges_written=2)

        evt1 = ws1.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        evt2 = ws2.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert evt1["workspace_id"] == ws_id
        assert evt1["branch_id"] == br_id
        assert evt1["mutation_version"] == 2
        assert evt1["nodes_written"] == 3
        assert evt2["mutation_version"] == 2
        assert evt2["edges_written"] == 2

    def test_f1_ws_and_sse_clients_receive_same_room_events(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")
        peer = actor_factory(workspace_id=ws_id, role="viewer")

        ws_conn = platform.open_ws(admin, ws_id, branch="main")
        sse_conn = platform.open_sse(viewer, ws_id, branch="main")
        ws_conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        sse_conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        peer_ws = platform.open_ws(peer, ws_id, branch="main")
        peer_ws.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_join = ws_conn.recv_until(
            lambda e: e.get("type") == "PRESENCE_JOIN" and e.get("user_id") == peer.user_id
        )
        sse_join = sse_conn.recv_until(
            lambda e: e.get("type") == "PRESENCE_JOIN" and e.get("user_id") == peer.user_id
        )
        assert ws_join["login"] == peer.login
        assert sse_join["login"] == peer.login

        platform.publish_mutation(ws_id, br_id, mutation_version=3, nodes_written=1, edges_written=0)
        ws_mut = ws_conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        sse_mut = sse_conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert ws_mut["mutation_version"] == 3
        assert sse_mut["mutation_version"] == 3

    def test_f1_branch_room_isolation(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        main_br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        br_resp = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/isolated"}
        )
        assert br_resp.status_code == 201, br_resp.text

        ws_main = platform.open_ws(admin, ws_id, branch="main")
        ws_feat = platform.open_ws(viewer, ws_id, branch="feat/isolated")
        ws_main.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_feat.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation(ws_id, main_br_id, mutation_version=4, nodes_written=2, edges_written=1)

        evt = ws_main.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert evt["branch_id"] == main_br_id
        leaked = [e for e in ws_feat.drain(timeout=0.08) if e.get("type") == "MUTATION_COMMITTED"]
        assert leaked == []

    def test_f1_workspace_tenant_room_isolation(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        br_a = seeded_workspace["branch_id"]
        admin_a = seeded_workspace["admin"]

        admin_b = actor_factory()
        ws_b_resp = platform.request(admin_b, "GET", "/api/workspaces")
        assert ws_b_resp.status_code == 200
        ws_b = ws_b_resp.json()["workspaces"][0]["id"]

        conn_a = platform.open_ws(admin_a, ws_a, branch="main")
        conn_b = platform.open_ws(admin_b, ws_b, branch="main")
        conn_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        conn_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation(ws_a, br_a, mutation_version=2, nodes_written=1, edges_written=0)
        evt_a = conn_a.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert evt_a["workspace_id"] == ws_a

        leaked = [e for e in conn_b.drain(timeout=0.08) if e.get("type") == "MUTATION_COMMITTED"]
        assert leaked == []

    def test_f1_ws_ping_returns_pong_and_keeps_connection_open(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]

        conn = platform.open_ws(admin, ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        conn.send_json({"type": "PING"})
        pong = conn.recv_until(lambda e: e.get("type") == "PONG")
        assert_ws_event(pong, "PONG")

        platform.publish_mutation(ws_id, br_id, mutation_version=2, nodes_written=1, edges_written=0)
        mut = conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert mut["mutation_version"] == 2


# ── F2: Redis Pub/Sub Mutation Subscription ───────────────────────────────────


class TestF2RedisMutationPubSubTier1:
    def test_f2_mutation_committed_exact_schema_to_ws(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation(ws_id, br_id, mutation_version=7, nodes_written=4, edges_written=3)
        evt = conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert evt["type"] == "MUTATION_COMMITTED"
        assert evt["workspace_id"] == ws_id
        assert evt["branch_id"] == br_id
        assert evt["mutation_version"] == 7
        assert evt["nodes_written"] == 4
        assert evt["edges_written"] == 3
        assert isinstance(evt["timestamp_ms"], int) and evt["timestamp_ms"] > 0

    def test_f2_mutation_committed_delivered_to_sse(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        sse = platform.open_sse(seeded_workspace["admin"], ws_id, branch="main")
        sse.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation(ws_id, br_id, mutation_version=5, nodes_written=2, edges_written=1)
        evt = sse.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert evt["mutation_version"] == 5
        assert evt["nodes_written"] == 2
        assert evt["edges_written"] == 1

    def test_f2_mutation_fanout_to_five_concurrent_clients(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conns = [platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")]
        for _ in range(4):
            viewer = actor_factory(workspace_id=ws_id, role="viewer")
            conns.append(platform.open_ws(viewer, ws_id, branch="main"))
        for c in conns:
            c.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation(ws_id, br_id, mutation_version=9, nodes_written=5, edges_written=4)
        for c in conns:
            evt = c.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
            assert evt["mutation_version"] == 9
            assert evt["nodes_written"] == 5

    def test_f2_ingest_pipeline_triggers_mutation_committed_e2e(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        conn = platform.open_ws(admin, ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Core Auth Design",
                "source_type": "design_doc",
                "content": SAMPLE_DESIGN_DOC,
            },
        )
        assert resp.status_code == 202, resp.text
        evt = conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED", timeout=5.0)
        assert evt["workspace_id"] == ws_id
        assert evt["branch_id"] == br_id
        assert evt["mutation_version"] >= 2
        assert evt["nodes_written"] >= 1

    def test_f2_sequential_mutations_delivered_in_order(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        for ver in (2, 3, 4):
            platform.publish_mutation(ws_id, br_id, mutation_version=ver, nodes_written=1, edges_written=0)

        versions = [
            conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")["mutation_version"]
            for _ in range(3)
        ]
        assert versions == [2, 3, 4]


# ── F3: Redis Pub/Sub Cache Invalidation Subscription ─────────────────────────


class TestF3RedisInvalidationPubSubTier1:
    def test_f3_branch_cache_invalidated_relayed_to_ws(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_invalidation(ws_id, br_id, mutation_version=5)
        evt = conn.recv_until(
            lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        )
        assert_ws_event(evt, "BRANCH_CACHE_INVALIDATED")
        assert evt["workspace_id"] == ws_id
        assert evt["branch_id"] == br_id
        assert evt["mutation_version"] == 5

    def test_f3_branch_cache_invalidated_relayed_to_sse(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        sse = platform.open_sse(seeded_workspace["admin"], ws_id, branch="main")
        sse.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_invalidation(ws_id, br_id, mutation_version=6)
        evt = sse.recv_until(
            lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        )
        assert_ws_event(evt, "BRANCH_CACHE_INVALIDATED")
        assert evt["mutation_version"] == 6

    def test_f3_ingest_triggers_cache_invalidation_and_redis_version_bump(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        conn = platform.open_ws(admin, ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={"branch": "main", "source_type": "design_doc", "content": SAMPLE_DESIGN_DOC},
        )
        assert resp.status_code == 202, resp.text
        inv = conn.recv_until(
            lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED",
            timeout=5.0,
        )
        assert inv["mutation_version"] >= 2
        assert platform.get_redis_branch_version(ws_id, br_id) == inv["mutation_version"]

    def test_f3_cache_invalidation_isolated_to_target_branch(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        main_br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        br_resp = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/other"}
        )
        assert br_resp.status_code == 201

        ws_main = platform.open_ws(admin, ws_id, branch="main")
        ws_other = platform.open_ws(viewer, ws_id, branch="feat/other")
        ws_main.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_other.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_invalidation(ws_id, main_br_id, mutation_version=8)
        ws_main.recv_until(
            lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        )
        leaked = [
            e
            for e in ws_other.drain(timeout=0.08)
            if (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        ]
        assert leaked == []

    def test_f3_sse_http_response_headers_valid(
        self,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        with admin.client.stream(
            "GET", f"/api/workspaces/{ws_id}/sse", params={"branch": "main"}
        ) as resp:
            assert resp.status_code == 200
            assert "text/event-stream" in resp.headers.get("content-type", "").lower()
            assert "no-cache" in resp.headers.get("cache-control", "").lower()


# ── F4: Live Cursor & User Presence Broadcast ─────────────────────────────────


class TestF4LiveCursorPresenceTier1:
    def test_f4_presence_state_and_join_lifecycle(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(login="bob-presence", name="Bob Presence", workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        state_a = ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        assert any(u["user_id"] == alice.user_id for u in state_a["users"])

        ws_b = platform.open_ws(bob, ws_id, branch="main")
        state_b = ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        user_ids_b = {u["user_id"] for u in state_b["users"]}
        assert {alice.user_id, bob.user_id}.issubset(user_ids_b)

        join_a = ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_JOIN")
        assert join_a["user_id"] == bob.user_id
        assert join_a["login"] == "bob-presence"

    def test_f4_cursor_move_broadcast_with_verified_identity(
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
            {"type": "CURSOR_MOVE", "x": 120.5, "y": 340.0, "focused_node_id": "auth-service"}
        )
        evt = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        assert evt["user_id"] == alice.user_id
        assert evt["login"] == alice.login
        assert evt["name"] == alice.name
        assert evt["x"] == pytest.approx(120.5)
        assert evt["y"] == pytest.approx(340.0)
        assert evt["focused_node_id"] == "auth-service"

    def test_f4_cursor_clear_focused_node_id_null(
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

        ws_a.send_json({"type": "CURSOR_MOVE", "x": 10.0, "y": 20.0, "focused_node_id": "db-node"})
        ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE" and e.get("focused_node_id") == "db-node")

        ws_a.send_json({"type": "CURSOR_MOVE", "x": 15.0, "y": 25.0, "focused_node_id": None})
        cleared = ws_b.recv_until(
            lambda e: e.get("type") == "CURSOR_MOVE" and e.get("x") == 15.0
        )
        assert cleared["focused_node_id"] is None

    def test_f4_presence_leave_on_disconnect_and_state_cleanup(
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

        ws_b.close()
        leave = ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_LEAVE")
        assert leave["user_id"] == bob.user_id
        assert leave["login"] == bob.login

        ws_c = platform.open_ws(carol, ws_id, branch="main")
        state_c = ws_c.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        present_ids = {u["user_id"] for u in state_c["users"]}
        assert alice.user_id in present_ids
        assert carol.user_id in present_ids
        assert bob.user_id not in present_ids

    def test_f4_presence_cursor_broadcast_latency_under_5ms(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        conns = [platform.open_ws(alice, ws_id, branch="main")]
        for _ in range(19):
            peer = actor_factory(workspace_id=ws_id, role="viewer")
            conns.append(platform.open_ws(peer, ws_id, branch="main"))
        for c in conns:
            c.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
            c.drain(timeout=0.01)

        latencies_ms: list[float] = []
        for idx in range(10):
            x_val = float(100 + idx)
            t0 = time.perf_counter()
            conns[0].send_json({"type": "CURSOR_MOVE", "x": x_val, "y": 50.0, "focused_node_id": None})
            evt = conns[1].recv_until(lambda e: e.get("type") == "CURSOR_MOVE" and e.get("x") == x_val)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            assert evt["user_id"] == alice.user_id
            latencies_ms.append(elapsed_ms)

        # Ensure all 19 peers received the final frame
        for peer_conn in conns[2:]:
            last_evt = peer_conn.recv_until(
                lambda e: e.get("type") == "CURSOR_MOVE" and e.get("x") == 109.0
            )
            assert last_evt["user_id"] == alice.user_id

        latencies_ms.sort()
        p95_ms = latencies_ms[int(len(latencies_ms) * 0.9) - 1]
        assert_latency_under_ms(p95_ms, max_ms=5.0)


# ── F5: WS/SSE Handshake Auth & RBAC ──────────────────────────────────────────


class TestF5WSSSEHandshakeAuthTier1:
    def test_f5_ws_handshake_via_httponly_cookie_viewer(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")
        conn = platform.open_ws(viewer, ws_id, branch="main")
        state = conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        assert any(u["user_id"] == viewer.user_id for u in state["users"])

    def test_f5_ws_handshake_via_query_token_contributor(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        assert contrib.session_jwt
        conn = platform.open_ws(None, ws_id, branch="main", token=contrib.session_jwt)
        state = conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        assert any(u["user_id"] == contrib.user_id for u in state["users"])

    def test_f5_sse_handshake_via_bearer_header_admin(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        assert admin.session_jwt
        sse = platform.open_sse(
            None,
            ws_id,
            branch="main",
            headers={"Authorization": f"Bearer {admin.session_jwt}"},
        )
        state = sse.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        assert any(u["user_id"] == admin.user_id for u in state["users"])

    def test_f5_ws_branch_name_and_uuid_resolve_to_same_room(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        ws_by_name = platform.open_ws(admin, ws_id, branch="main")
        ws_by_uuid = platform.open_ws(viewer, ws_id, branch=br_id)
        ws_by_name.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_by_uuid.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        join_evt = ws_by_name.recv_until(lambda e: e.get("type") == "PRESENCE_JOIN")
        assert join_evt["user_id"] == viewer.user_id
        assert join_evt["branch_id"] == br_id

    def test_f5_ws_default_branch_omitted_resolves_to_main(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        ws_main = platform.open_ws(admin, ws_id, branch="main")
        ws_default = platform.open_ws(viewer, ws_id, branch=None)  # type: ignore[arg-type]
        ws_main.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_default.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        join_evt = ws_main.recv_until(lambda e: e.get("type") == "PRESENCE_JOIN")
        assert join_evt["user_id"] == viewer.user_id
        assert join_evt["branch_id"] == br_id


# ── F6: RFC 6749 GitHub OAuth2 Handshake ──────────────────────────────────────


class TestF6GitHubOAuth2Tier1:
    def test_f6_oauth_login_redirects_with_csrf_state_cookie(
        self,
        platform: PlatformAdapter,
    ) -> None:
        resp = platform.request(None, "GET", "/auth/github/login")
        assert resp.status_code == 302
        location = resp.headers["location"]
        parsed = urllib.parse.urlparse(location)
        qs = urllib.parse.parse_qs(parsed.query)
        assert "/login/oauth/authorize" in parsed.path
        assert qs.get("state") and len(qs["state"][0]) >= 8
        cookie_state = assert_httponly_cookie(resp, "sync_oauth_state")
        assert cookie_state == qs["state"][0]

    def test_f6_oauth_callback_issues_httponly_session_cookie(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
    ) -> None:
        client, _, cb_resp = _complete_manual_oauth(
            platform,
            e2e_config,
            login=f"oauth-{uuid.uuid4().hex[:6]}",
            name="OAuth User",
            avatar_url="https://avatars.example.test/oauth.png",
        )
        try:
            assert cb_resp.status_code == 302
            assert cb_resp.headers["location"].startswith(e2e_config.frontend_url)
            session_jwt = assert_httponly_cookie(cb_resp, "sync_session")
            assert_jwt_structure(session_jwt, expected_typ="session")
            assert_cookie_cleared(cb_resp, "sync_oauth_state")
        finally:
            client.close()

    def test_f6_oauth_preserves_safe_relative_redirect(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
    ) -> None:
        client, _, cb_resp = _complete_manual_oauth(
            platform,
            e2e_config,
            login=f"redir-{uuid.uuid4().hex[:6]}",
            name="Redirect User",
            redirect="/conflicts",
        )
        try:
            assert cb_resp.status_code == 302
            assert cb_resp.headers["location"] == f"{e2e_config.frontend_url.rstrip('/')}/conflicts"
        finally:
            client.close()

    def test_f6_oauth_handles_github_null_name(
        self,
        platform: PlatformAdapter,
    ) -> None:
        handle = f"nullname-{uuid.uuid4().hex[:6]}"
        actor = platform.login_via_oauth(login=handle, name=None, avatar_url=None)
        me_resp = platform.request(actor, "GET", "/auth/me")
        assert me_resp.status_code == 200
        user = me_resp.json()["user"]
        assert user["login"] == handle
        assert user["name"] is None

    def test_f6_two_distinct_github_users_get_distinct_sessions(
        self,
        platform: PlatformAdapter,
    ) -> None:
        u1 = platform.login_via_oauth(login=f"dev1-{uuid.uuid4().hex[:6]}", name="Dev One")
        u2 = platform.login_via_oauth(login=f"dev2-{uuid.uuid4().hex[:6]}", name="Dev Two")
        assert u1.user_id != u2.user_id
        assert u1.github_id != u2.github_id
        assert u1.session_jwt != u2.session_jwt
        assert platform.request(u1, "GET", "/auth/me").json()["user"]["id"] == u1.user_id
        assert platform.request(u2, "GET", "/auth/me").json()["user"]["id"] == u2.user_id


# ── F7: PG User Upsert & Default Workspace Provisioning ───────────────────────


class TestF7UserUpsertWorkspaceProvisioningTier1:
    def test_f7_first_login_provisions_user_workspace_main_admin(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory(login=f"first-{uuid.uuid4().hex[:6]}", name="First User")
        me = platform.request(actor, "GET", "/auth/me").json()
        assert len(me["workspaces"]) == 1
        ws = me["workspaces"][0]
        assert ws["role"] == "admin"

        br_resp = platform.request(actor, "GET", f"/api/workspaces/{ws['id']}/branches")
        assert br_resp.status_code == 200
        branches = br_resp.json()["branches"]
        assert len(branches) == 1
        assert branches[0]["name"] == "main"
        assert branches[0]["mutation_version"] == 1
        assert branches[0]["is_active"] is True

    def test_f7_repeat_login_reuses_user_and_workspace_no_duplicates(
        self,
        platform: PlatformAdapter,
    ) -> None:
        handle = f"repeat-{uuid.uuid4().hex[:6]}"
        first = platform.login_via_oauth(login=handle, name="Repeat One", github_id=881001)
        second = platform.login_via_oauth(login=handle, name="Repeat One", github_id=881001)

        assert second.user_id == first.user_id
        ws_list = platform.request(second, "GET", "/api/workspaces").json()["workspaces"]
        assert len(ws_list) == 1

        branches = platform.request(
            second, "GET", f"/api/workspaces/{ws_list[0]['id']}/branches"
        ).json()["branches"]
        assert len([b for b in branches if b["name"] == "main"]) == 1

    def test_f7_repeat_login_updates_name_and_avatar_url(
        self,
        platform: PlatformAdapter,
    ) -> None:
        handle = f"profile-{uuid.uuid4().hex[:6]}"
        first = platform.login_via_oauth(
            login=handle,
            name="Old Name",
            avatar_url="https://avatars.example.test/old.png",
            github_id=881002,
        )
        second = platform.login_via_oauth(
            login=handle,
            name="New Display Name",
            avatar_url="https://avatars.example.test/new.png",
            github_id=881002,
        )
        assert second.user_id == first.user_id
        me_user = platform.request(second, "GET", "/auth/me").json()["user"]
        assert me_user["name"] == "New Display Name"
        assert me_user["avatar_url"] == "https://avatars.example.test/new.png"

    def test_f7_preassigned_contributor_preserves_role_on_login(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        handle = f"contrib-{uuid.uuid4().hex[:6]}"
        first = platform.login_via_oauth(login=handle, name="Contrib", github_id=881003)
        platform.set_member_role(ws_id, first.user_id, "contributor")

        second = platform.login_via_oauth(login=handle, name="Contrib", github_id=881003)
        workspaces = platform.request(second, "GET", "/auth/me").json()["workspaces"]
        shared = next(w for w in workspaces if w["id"] == ws_id)
        assert shared["role"] == "contributor"

    def test_f7_multi_workspace_user_sees_all_memberships(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        user = actor_factory(workspace_id=ws_a, role="viewer")
        me = platform.request(user, "GET", "/auth/me").json()
        by_ws = {w["id"]: w["role"] for w in me["workspaces"]}
        assert len(by_ws) == 2
        assert by_ws[ws_a] == "viewer"
        other_roles = [r for wid, r in by_ws.items() if wid != ws_a]
        assert other_roles == ["admin"]


# ── F8: Ed25519 Session JWT Issuance & Cookie/Bearer ──────────────────────────


class TestF8SessionJWTCookieBearerTier1:
    def test_f8_auth_me_with_session_cookie(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory(login=f"cookie-{uuid.uuid4().hex[:6]}", name="Cookie Dev")
        resp = platform.request(actor, "GET", "/auth/me")
        assert resp.status_code == 200
        body = resp.json()
        assert body["user"]["id"] == actor.user_id
        assert body["user"]["login"] == actor.login
        assert body["user"]["name"] == "Cookie Dev"
        assert body["user"]["github_id"] == actor.github_id
        assert len(body["workspaces"]) >= 1

    def test_f8_auth_me_with_bearer_session_jwt_no_cookie(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        assert actor.session_jwt
        resp = platform.request(
            None,
            "GET",
            "/auth/me",
            headers={"Authorization": f"Bearer {actor.session_jwt}"},
        )
        assert resp.status_code == 200
        assert resp.json()["user"]["id"] == actor.user_id

    def test_f8_session_jwt_header_and_claims_valid(
        self,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        assert actor.session_jwt
        _, payload = assert_jwt_structure(
            actor.session_jwt,
            expected_alg="EdDSA",
            expected_typ="session",
            expected_iss="sync-tool",
            expected_sub=actor.user_id,
        )
        assert payload.get("ws", "") == ""

    def test_f8_logout_clears_cookie_and_subsequent_auth_me_401(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        logout_resp = platform.request(actor, "POST", "/auth/logout")
        assert logout_resp.status_code == 200
        assert logout_resp.json() == {"ok": True}
        assert_cookie_cleared(logout_resp, "sync_session")

        me_after = platform.request(actor, "GET", "/auth/me")
        assert_error_response(me_after, 401)

    def test_f8_bearer_header_takes_precedence_over_cookie(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor_a = actor_factory()
        actor_b = actor_factory()
        assert actor_b.session_jwt
        resp = platform.request(
            actor_a,
            "GET",
            "/auth/me",
            headers={"Authorization": f"Bearer {actor_b.session_jwt}"},
        )
        assert resp.status_code == 200
        assert resp.json()["user"]["id"] == actor_b.user_id


# ── F9: In-Memory Ed25519 JWT Verification ────────────────────────────────────


class TestF9InMemoryEd25519VerificationTier1:
    def test_f9_valid_session_jwt_verifies_on_auth_me_and_workspaces(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        tok = platform.mint_valid_jwt(sub=actor.user_id, typ="session", ttl_seconds=600)
        hdrs = {"Authorization": f"Bearer {tok}"}
        assert platform.request(None, "GET", "/auth/me", headers=hdrs).status_code == 200
        assert platform.request(None, "GET", "/api/workspaces", headers=hdrs).status_code == 200

    def test_f9_valid_api_jwt_verifies_on_v1_proxy(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        tok_resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/tokens",
            json={"name": "f9-proxy", "ttl_hours": 12},
        )
        assert tok_resp.status_code == 201
        api_jwt = tok_resp.json()["token"]

        proxy_resp = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {api_jwt}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "ping"}]},
        )
        assert proxy_resp.status_code == 200
        assert proxy_resp.json()["object"] == "chat.completion"

    def test_f9_gateway_restart_preserves_jwt_validity(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        assert platform.request(actor, "GET", "/auth/me").status_code == 200
        if platform.mode == "mock":
            platform.restart_gateway()  # type: ignore[attr-defined]
        after = platform.request(actor, "GET", "/auth/me")
        assert after.status_code == 200
        assert after.json()["user"]["id"] == actor.user_id

    def test_f9_concurrent_100_auth_me_verifications(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        e2e_config: E2EConfig,
    ) -> None:
        actor = actor_factory()
        assert actor.session_jwt
        headers = {"Authorization": f"Bearer {actor.session_jwt}"}

        def _worker(_idx: int) -> int:
            client = _new_raw_client(platform, e2e_config)
            try:
                ok = 0
                for _ in range(10):
                    r = client.get("/auth/me", headers=headers)
                    if r.status_code == 200 and r.json()["user"]["id"] == actor.user_id:
                        ok += 1
                return ok
            finally:
                client.close()

        with ThreadPoolExecutor(max_workers=10) as pool:
            counts = list(pool.map(_worker, range(10)))
        assert sum(counts) == 100

    def test_f9_short_lived_future_exp_still_valid(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        short_tok = platform.mint_valid_jwt(sub=actor.user_id, typ="session", ttl_seconds=10)
        resp = platform.request(
            None, "GET", "/auth/me", headers={"Authorization": f"Bearer {short_tok}"}
        )
        assert resp.status_code == 200
        assert resp.json()["user"]["id"] == actor.user_id


# ── F10: Intra-Workspace RBAC Enforcement ─────────────────────────────────────


class TestF10IntraWorkspaceRBACTier1:
    def test_f10_viewer_can_read_graph_conflicts_blueprint_queen_ws(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        assert platform.request(viewer, "GET", f"/api/workspaces/{ws_id}/branches").status_code == 200
        g = platform.request(viewer, "GET", f"/api/workspaces/{ws_id}/branches/main/graph")
        assert g.status_code == 200
        assert_graph_snapshot_schema(g.json())
        assert (
            platform.request(viewer, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts").status_code
            == 200
        )
        assert (
            platform.request(
                viewer,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/queen",
                json={"query": "status", "synthesize": True},
            ).status_code
            == 200
        )
        assert (
            platform.request(viewer, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint").status_code
            == 200
        )
        ws_conn = platform.open_ws(viewer, ws_id, branch="main")
        ws_conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

    def test_f10_contributor_can_create_branch_and_ingest(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")

        br = platform.request(
            contrib, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/contrib-br"}
        )
        assert br.status_code == 201
        ing = platform.request(
            contrib,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={"branch": "feat/contrib-br", "source_type": "rfc", "content": SAMPLE_DESIGN_DOC},
        )
        assert ing.status_code == 202

    def test_f10_admin_can_approve_conflict_mint_token_put_byok(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]

        tok = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "admin-tok"}
        )
        assert tok.status_code == 201

        byok = platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
        )
        assert byok.status_code == 200

        conflict = platform.seed_conflict(ws_id, br_id)
        app = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/approve",
        )
        assert app.status_code == 200

    def test_f10_cross_workspace_role_isolation_viewer_vs_admin(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        user = actor_factory(workspace_id=ws_a, role="viewer")
        ws_b = next(
            w["id"]
            for w in platform.request(user, "GET", "/api/workspaces").json()["workspaces"]
            if w["id"] != ws_a
        )

        assert_error_response(platform.request(user, "GET", f"/api/workspaces/{ws_a}/byok"), 403)
        assert platform.request(user, "GET", f"/api/workspaces/{ws_b}/byok").status_code == 200

    def test_f10_api_token_works_on_v1_proxy_for_contributor_minimum(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        co_admin = actor_factory(workspace_id=ws_id, role="admin")
        tok_resp = platform.request(
            co_admin,
            "POST",
            f"/api/workspaces/{ws_id}/tokens",
            json={"name": "contrib-runtime", "ttl_hours": 24},
        )
        assert tok_resp.status_code == 201
        api_jwt = tok_resp.json()["token"]

        # Downgrade co_admin to contributor: /v1/* requires RoleContributor minimum
        platform.set_member_role(ws_id, co_admin.user_id, "contributor")
        proxy_resp = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {api_jwt}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
        )
        assert proxy_resp.status_code == 200


# ── F11: Workspace API Token Management ───────────────────────────────────────


class TestF11WorkspaceAPITokensTier1:
    def test_f11_admin_creates_api_token_valid_jwt(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        resp = platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/tokens",
            json={"name": "ci-runner", "ttl_hours": 24},
        )
        assert resp.status_code == 201, resp.text
        data = resp.json()
        assert data["name"] == "ci-runner"
        assert data["jti"]
        assert data["expires_at"]
        _, claims = assert_jwt_structure(
            data["token"],
            expected_alg="EdDSA",
            expected_typ="api",
            expected_sub=admin.user_id,
            expected_ws=ws_id,
        )
        assert claims["jti"] == data["jti"]

    def test_f11_minted_api_token_authenticates_v1_proxy(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        token = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "ide-cli"}
        ).json()["token"]

        resp = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {token}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hello"}]},
        )
        assert resp.status_code == 200
        assert resp.json()["choices"][0]["message"]["content"]

    def test_f11_list_tokens_shows_metadata_without_raw_jwt(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        created = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "list-check"}
        ).json()

        listed = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/tokens")
        assert listed.status_code == 200
        tokens = listed.json()["tokens"]
        match = next(t for t in tokens if t["jti"] == created["jti"])
        assert match["name"] == "list-check"
        assert match["user_id"] == admin.user_id
        assert match["revoked_at"] is None
        assert_no_secret_leak(listed.json(), [created["token"]])

    def test_f11_admin_revokes_token_updates_revoked_at(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        jti = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "to-revoke"}
        ).json()["jti"]

        rev = platform.request(admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/{jti}")
        assert rev.status_code == 200
        assert rev.json() == {"revoked": True, "jti": jti}

        tokens = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/tokens").json()["tokens"]
        match = next(t for t in tokens if t["jti"] == jti)
        assert match["revoked_at"] is not None

    def test_f11_revoked_token_immediately_rejected_on_v1_proxy(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        created = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "ephemeral"}
        ).json()
        headers = {"Authorization": f"Bearer {created['token']}"}

        assert (
            platform.request(
                None,
                "POST",
                "/v1/chat/completions",
                headers=headers,
                json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "1"}]},
            ).status_code
            == 200
        )

        assert (
            platform.request(
                admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/{created['jti']}"
            ).status_code
            == 200
        )

        rejected = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers=headers,
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "2"}]},
        )
        assert_error_response(rejected, (401, 403))
