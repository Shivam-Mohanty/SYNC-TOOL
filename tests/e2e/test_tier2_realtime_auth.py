"""Tier 2 boundary, corner-case, and negative E2E tests for Phase 8 Real-Time Hub & Auth (F1–F11)."""

from __future__ import annotations

import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

import httpx
import pytest

from adapters.base import ActorSession, PlatformAdapter
from adapters.sync_ws import WSClosedError, WSHandshakeError
from config import E2EConfig
from helpers.assertions import assert_error_response
from helpers.fixtures_data import SAMPLE_BYOK_KEYS, SAMPLE_DESIGN_DOC
from mocks.ws_hub_double import ConnectionClosedError

pytestmark = pytest.mark.tier2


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


# ── F1: In-House Go WebSocket/SSE Hub (Tier 2) ────────────────────────────────


class TestF1WebSocketSSEHubTier2:
    def test_f1_t2_slow_consumer_does_not_block_fast_peer(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        slow_ws = platform.open_ws(admin, ws_id, branch="main", queue_size=2)
        fast_ws = platform.open_ws(viewer, ws_id, branch="main", queue_size=64)
        fast_ws.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        t0 = time.perf_counter()
        for ver in range(2, 12):
            platform.publish_mutation(ws_id, br_id, mutation_version=ver, nodes_written=1)

        received = [
            fast_ws.recv_until(lambda e, v=ver: e.get("type") == "MUTATION_COMMITTED" and e.get("mutation_version") == v)
            for ver in range(2, 12)
        ]
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert len(received) == 10
        assert elapsed_ms < 200.0
        if platform.mode == "mock":
            assert slow_ws.dropped_count > 0  # type: ignore[attr-defined]

    def test_f1_t2_abrupt_disconnect_cleans_up_room_without_affecting_peer(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_b.close()
        leave = ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_LEAVE")
        assert leave["user_id"] == bob.user_id

        platform.publish_mutation(ws_id, br_id, mutation_version=3, nodes_written=1)
        mut = ws_a.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert mut["mutation_version"] == 3

    def test_f1_t2_malformed_non_json_ws_frame_handled_cleanly(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_a.send_text("not-valid-json{{{")
        if platform.mode == "mock":
            err = ws_a.recv_until(lambda e: e.get("type") == "ERROR")
            assert "error" in err

        platform.publish_mutation(ws_id, br_id, mutation_version=2, nodes_written=1)
        mut_b = ws_b.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert mut_b["mutation_version"] == 2

    def test_f1_t2_oversized_ws_frame_rejected_without_crashing_room(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        oversized = '{"type":"CURSOR_MOVE","pad":"' + ("x" * 70000) + '"}'
        try:
            ws_a.send_text(oversized)
            if platform.mode == "mock":
                err = ws_a.recv_until(lambda e: e.get("type") == "ERROR")
                assert "limit" in err["error"].lower()
        except (ConnectionClosedError, WSClosedError, OSError):
            pass

        platform.publish_mutation(ws_id, br_id, mutation_version=2, nodes_written=1)
        mut_b = ws_b.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert mut_b["mutation_version"] == 2

    def test_f1_t2_nonexistent_branch_or_workspace_rejected_before_upgrade(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]

        with pytest.raises(WSHandshakeError) as exc_br:
            platform.open_ws(admin, ws_id, branch="does-not-exist")
        assert exc_br.value.status_code in (400, 404)

        with pytest.raises(WSHandshakeError) as exc_sse:
            platform.open_sse(admin, ws_id, branch="does-not-exist")
        assert exc_sse.value.status_code in (400, 404)

        unknown_ws = str(uuid.uuid4())
        with pytest.raises(WSHandshakeError) as exc_ws:
            platform.open_ws(admin, unknown_ws, branch="main")
        assert exc_ws.value.status_code in (403, 404)


# ── F2: Redis Pub/Sub Mutation Subscription (Tier 2) ──────────────────────────


class TestF2RedisMutationPubSubTier2:
    def test_f2_t2_mutation_with_zero_clients_no_error(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        platform.publish_mutation(ws_id, br_id, mutation_version=2, nodes_written=1)

        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        platform.publish_mutation(ws_id, br_id, mutation_version=3, nodes_written=2)
        evt = conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert evt["mutation_version"] == 3

    def test_f2_t2_mutation_missing_workspace_or_branch_id_safely_dropped(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation("", br_id, mutation_version=2, nodes_written=1)
        platform.publish_mutation(ws_id, "", mutation_version=3, nodes_written=1)
        leaked = [e for e in conn.drain(timeout=0.06) if e.get("type") == "MUTATION_COMMITTED"]
        assert leaked == []

        platform.publish_mutation(ws_id, br_id, mutation_version=4, nodes_written=1)
        valid = conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert valid["mutation_version"] == 4

    def test_f2_t2_mutation_zero_nodes_zero_edges_still_delivered(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation(ws_id, br_id, mutation_version=5, nodes_written=0, edges_written=0)
        evt = conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")
        assert evt["mutation_version"] == 5
        assert evt["nodes_written"] == 0
        assert evt["edges_written"] == 0

    def test_f2_t2_mutation_for_unknown_workspace_uuid_ignored(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_mutation(str(uuid.uuid4()), br_id, mutation_version=99, nodes_written=5)
        leaked = [e for e in conn.drain(timeout=0.06) if e.get("type") == "MUTATION_COMMITTED"]
        assert leaked == []

    def test_f2_t2_burst_30_mutations_no_deadlock_and_all_arrive(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main", queue_size=64)
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        for ver in range(2, 32):
            platform.publish_mutation(ws_id, br_id, mutation_version=ver, nodes_written=1)

        versions = [
            conn.recv_until(lambda e: e.get("type") == "MUTATION_COMMITTED")["mutation_version"]
            for _ in range(30)
        ]
        assert versions == list(range(2, 32))


# ── F3: Redis Pub/Sub Cache Invalidation Subscription (Tier 2) ────────────────


class TestF3RedisInvalidationPubSubTier2:
    def test_f3_t2_invalidation_missing_ids_safely_ignored(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_invalidation("", br_id, mutation_version=2)
        platform.publish_invalidation(ws_id, "", mutation_version=3)
        leaked = [
            e
            for e in conn.drain(timeout=0.06)
            if (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        ]
        assert leaked == []

        platform.publish_invalidation(ws_id, br_id, mutation_version=4)
        evt = conn.recv_until(
            lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        )
        assert evt["mutation_version"] == 4

    def test_f3_t2_invalidation_zero_clients_no_error(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        platform.publish_invalidation(ws_id, br_id, mutation_version=2)

        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        platform.publish_invalidation(ws_id, br_id, mutation_version=3)
        evt = conn.recv_until(
            lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        )
        assert evt["mutation_version"] == 3

    def test_f3_t2_burst_50_invalidations_no_deadlock(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main", queue_size=128)
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        for ver in range(2, 52):
            platform.publish_invalidation(ws_id, br_id, mutation_version=ver)

        versions = [
            conn.recv_until(
                lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
            )["mutation_version"]
            for _ in range(50)
        ]
        assert versions == list(range(2, 52))

    def test_f3_t2_invalidation_unknown_branch_uuid_no_op(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        conn = platform.open_ws(seeded_workspace["admin"], ws_id, branch="main")
        conn.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        platform.publish_invalidation(ws_id, str(uuid.uuid4()), mutation_version=9)
        leaked = [
            e
            for e in conn.drain(timeout=0.06)
            if (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
        ]
        assert leaked == []

    def test_f3_t2_invalidation_slow_queue_backpressure_drops_safely(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        admin = seeded_workspace["admin"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")

        slow = platform.open_ws(admin, ws_id, branch="main", queue_size=2)
        fast = platform.open_ws(viewer, ws_id, branch="main", queue_size=64)
        fast.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        for ver in range(2, 12):
            platform.publish_invalidation(ws_id, br_id, mutation_version=ver)

        got = [
            fast.recv_until(
                lambda e: (e.get("type") or e.get("event")) == "BRANCH_CACHE_INVALIDATED"
            )["mutation_version"]
            for _ in range(10)
        ]
        assert got == list(range(2, 12))
        if platform.mode == "mock":
            assert slow.dropped_count > 0  # type: ignore[attr-defined]


# ── F4: Live Cursor & User Presence Broadcast (Tier 2) ────────────────────────


class TestF4LiveCursorPresenceTier2:
    def test_f4_t2_cursor_move_spoofed_identity_overwritten_by_server(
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

        ws_b.send_json(
            {
                "type": "CURSOR_MOVE",
                "user_id": alice.user_id,
                "login": "spoofed-admin",
                "name": "Fake Alice",
                "x": 50.0,
                "y": 60.0,
                "focused_node_id": None,
            }
        )
        evt = ws_a.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        assert evt["user_id"] == bob.user_id
        assert evt["login"] == bob.login
        assert evt["name"] == bob.name

    def test_f4_t2_cursor_move_extreme_and_non_numeric_coordinates(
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

        ws_a.send_json({"type": "CURSOR_MOVE", "x": -10000.0, "y": 1000000.0, "focused_node_id": None})
        extreme = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        assert extreme["x"] == pytest.approx(-10000.0)
        assert extreme["y"] == pytest.approx(1000000.0)

        ws_a.send_text('{"type":"CURSOR_MOVE","x":"not-a-num","y":0}')
        ws_a.send_text('{"type":"CURSOR_MOVE","x":NaN,"y":0}')
        if platform.mode == "mock":
            err = ws_a.recv_until(lambda e: e.get("type") == "ERROR")
            assert "error" in err

        leaked = [e for e in ws_b.drain(timeout=0.06) if e.get("type") == "CURSOR_MOVE"]
        assert leaked == []

        if platform.mode == "mock":
            ws_a.send_json({"type": "CURSOR_MOVE", "x": 12.0, "y": 34.0, "focused_node_id": None})
            recovered = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        else:
            try:
                ws_a.send_json({"type": "CURSOR_MOVE", "x": 12.0, "y": 34.0, "focused_node_id": None})
                recovered = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
            except (WSClosedError, OSError, TimeoutError):
                ws_a.close()
                ws_a = platform.open_ws(alice, ws_id, branch="main")
                ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
                ws_a.send_json({"type": "CURSOR_MOVE", "x": 12.0, "y": 34.0, "focused_node_id": None})
                recovered = ws_b.recv_until(lambda e: e.get("type") == "CURSOR_MOVE")
        assert recovered["x"] == pytest.approx(12.0)

    def test_f4_t2_multi_tab_same_user_close_one_preserves_presence(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        alice = seeded_workspace["admin"]
        bob = actor_factory(workspace_id=ws_id, role="viewer")

        ws_a1 = platform.open_ws(alice, ws_id, branch="main")
        ws_a2 = platform.open_ws(alice, ws_id, branch="main")
        ws_b = platform.open_ws(bob, ws_id, branch="main")
        ws_a1.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_a2.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")

        ws_a1.close()
        leaves_after_first = [
            e for e in ws_b.drain(timeout=0.06) if e.get("type") == "PRESENCE_LEAVE"
        ]
        assert leaves_after_first == []

        ws_a2.close()
        leave_final = ws_b.recv_until(lambda e: e.get("type") == "PRESENCE_LEAVE")
        assert leave_final["user_id"] == alice.user_id

    def test_f4_t2_unknown_ws_event_type_rejected_without_broadcast(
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

        ws_b.send_json({"type": "ADMIN_GRANT", "role": "admin"})
        if platform.mode == "mock":
            err = ws_b.recv_until(lambda e: e.get("type") == "ERROR")
            assert "unsupported" in err["error"].lower()
        leaked = [e for e in ws_a.drain(timeout=0.06) if e.get("type") == "ADMIN_GRANT"]
        assert leaked == []

    def test_f4_t2_disconnect_mid_cursor_burst_fires_presence_leave(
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

        for i in range(10):
            ws_b.send_json({"type": "CURSOR_MOVE", "x": float(i), "y": float(i), "focused_node_id": None})
        ws_b.close()

        leave = ws_a.recv_until(lambda e: e.get("type") == "PRESENCE_LEAVE")
        assert leave["user_id"] == bob.user_id

        ws_c = platform.open_ws(carol, ws_id, branch="main")
        state_c = ws_c.recv_until(lambda e: e.get("type") == "PRESENCE_STATE")
        assert bob.user_id not in {u["user_id"] for u in state_c["users"]}


# ── F5: WS/SSE Handshake Auth & RBAC (Tier 2) ─────────────────────────────────


class TestF5WSSSEHandshakeAuthTier2:
    def test_f5_t2_ws_and_sse_unauthenticated_rejected_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        with pytest.raises(WSHandshakeError) as exc_ws:
            platform.open_ws(None, ws_id, branch="main")
        assert exc_ws.value.status_code == 401

        with pytest.raises(WSHandshakeError) as exc_sse:
            platform.open_sse(None, ws_id, branch="main")
        assert exc_sse.value.status_code == 401

    def test_f5_t2_ws_expired_forged_none_jwt_rejected_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]

        for kind in ("expired", "wrong_key", "none"):
            bad_tok = platform.mint_forged_jwt(kind=kind, sub=admin.user_id, typ="session")
            with pytest.raises(WSHandshakeError) as exc:
                platform.open_ws(None, ws_id, branch="main", token=bad_tok)
            assert exc.value.status_code == 401

    def test_f5_t2_ws_and_sse_non_member_rejected_403(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        outsider = actor_factory()

        with pytest.raises(WSHandshakeError) as exc_ws:
            platform.open_ws(outsider, ws_id, branch="main")
        assert exc_ws.value.status_code == 403

        with pytest.raises(WSHandshakeError) as exc_sse:
            platform.open_sse(outsider, ws_id, branch="main")
        assert exc_sse.value.status_code == 403

    def test_f5_t2_ws_api_token_scoped_to_other_workspace_rejected_403(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        admin_a = seeded_workspace["admin"]
        admin_b = actor_factory()
        ws_b = platform.request(admin_b, "GET", "/api/workspaces").json()["workspaces"][0]["id"]

        tok_a = platform.request(
            admin_a, "POST", f"/api/workspaces/{ws_a}/tokens", json={"name": "ws-a-tok"}
        ).json()["token"]

        with pytest.raises(WSHandshakeError) as exc:
            platform.open_ws(None, ws_b, branch="main", token=tok_a)
        assert exc.value.status_code == 403

    def test_f5_t2_ws_nonexistent_or_inactive_branch_rejected_404(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]

        with pytest.raises(WSHandshakeError) as exc_missing:
            platform.open_ws(admin, ws_id, branch="nonexistent-branch")
        assert exc_missing.value.status_code in (400, 404)

        if platform.mode == "mock":
            br = platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat/archived"}
            ).json()["branch"]
            platform.store.branches[br["id"]]["is_active"] = False  # type: ignore[attr-defined]
            with pytest.raises(WSHandshakeError) as exc_inactive:
                platform.open_ws(admin, ws_id, branch="feat/archived")
            assert exc_inactive.value.status_code in (400, 404)


# ── F6: RFC 6749 GitHub OAuth2 Handshake (Tier 2) ─────────────────────────────


class TestF6GitHubOAuth2Tier2:
    def test_f6_t2_callback_missing_state_or_cookie_rejected(
        self,
        platform: PlatformAdapter,
    ) -> None:
        r_no_state = platform.request(None, "GET", "/auth/github/callback", params={"code": "abc"})
        assert_error_response(r_no_state, (400, 403))
        assert not any(c.startswith("sync_session=") for c in r_no_state.headers.get_list("set-cookie"))

        r_no_cookie = platform.request(
            None, "GET", "/auth/github/callback", params={"code": "abc", "state": "forged"}
        )
        assert_error_response(r_no_cookie, (400, 403))
        assert not any(c.startswith("sync_session=") for c in r_no_cookie.headers.get_list("set-cookie"))

    def test_f6_t2_callback_mismatched_csrf_state_rejected(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
    ) -> None:
        client = _new_raw_client(platform, e2e_config)
        try:
            assert client.get("/auth/github/login").status_code == 302
            cb = client.get(
                "/auth/github/callback", params={"code": "abc", "state": "attacker-csrf-state"}
            )
            assert_error_response(cb, (400, 403))
            assert "sync_session" not in client.cookies
        finally:
            client.close()

    def test_f6_t2_callback_access_denied_or_missing_code_rejected(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
    ) -> None:
        denied = platform.request(
            None, "GET", "/auth/github/callback", params={"error": "access_denied"}
        )
        assert_error_response(denied, (400, 401))

        client = _new_raw_client(platform, e2e_config)
        try:
            login_resp = client.get("/auth/github/login")
            state = urllib.parse.parse_qs(
                urllib.parse.urlparse(login_resp.headers["location"]).query
            )["state"][0]
            missing_code = client.get("/auth/github/callback", params={"state": state, "code": ""})
            assert_error_response(missing_code, (400, 401))
            assert "sync_session" not in client.cookies
        finally:
            client.close()

    def test_f6_t2_github_upstream_failure_returns_error_no_session(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
    ) -> None:
        client = _new_raw_client(platform, e2e_config)
        try:
            login_resp = client.get("/auth/github/login")
            state = urllib.parse.parse_qs(
                urllib.parse.urlparse(login_resp.headers["location"]).query
            )["state"][0]

            if platform.mode == "mock":
                platform.register_github_user("down-user")
                code = platform.issue_oauth_code("down-user")  # type: ignore[attr-defined]
                platform.set_fault("github_down", True)
                try:
                    cb = client.get("/auth/github/callback", params={"code": code, "state": state})
                    assert_error_response(cb, (401, 502))
                finally:
                    platform.set_fault("github_down", False)
            else:
                cb = client.get(
                    "/auth/github/callback", params={"code": "invalid-gh-code", "state": state}
                )
                assert_error_response(cb, (401, 502))

            assert "sync_session" not in client.cookies
            assert client.get("/auth/me").status_code == 401
        finally:
            client.close()

    def test_f6_t2_open_redirect_sanitized_to_root(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
    ) -> None:
        for evil in ("https://evil.example/phish", "//evil.example/steal"):
            client = _new_raw_client(platform, e2e_config)
            try:
                handle = f"safe-{uuid.uuid4().hex[:6]}"
                platform.register_github_user(handle, name="Safe")
                login_resp = client.get("/auth/github/login", params={"redirect": evil})
                assert login_resp.status_code == 302
                loc = login_resp.headers["location"]
                state = urllib.parse.parse_qs(urllib.parse.urlparse(loc).query)["state"][0]
                if platform.mode == "mock":
                    code = platform.issue_oauth_code(handle)  # type: ignore[attr-defined]
                else:
                    ar = httpx.get(loc, params={"login": handle}, follow_redirects=False, timeout=5.0)
                    code = urllib.parse.parse_qs(
                        urllib.parse.urlparse(ar.headers["location"]).query
                    )["code"][0]
                cb = client.get("/auth/github/callback", params={"code": code, "state": state})
                assert cb.status_code == 302
                assert cb.headers["location"] == f"{e2e_config.frontend_url.rstrip('/')}/"
                assert "evil.example" not in cb.headers["location"]
            finally:
                client.close()


# ── F7: PG User Upsert & Default Workspace Provisioning (Tier 2) ──────────────


class TestF7UserUpsertWorkspaceProvisioningTier2:
    def test_f7_t2_github_login_rename_same_github_id_updates_login(
        self,
        platform: PlatformAdapter,
    ) -> None:
        gh_id = 992001
        first = platform.login_via_oauth(login="old-handle", name="Rename Dev", github_id=gh_id)
        second = platform.login_via_oauth(login="new-handle", name="Rename Dev", github_id=gh_id)

        assert second.user_id == first.user_id
        me = platform.request(second, "GET", "/auth/me").json()
        assert me["user"]["login"] == "new-handle"
        assert len(me["workspaces"]) == 1

    def test_f7_t2_preseeded_user_without_github_id_links_cleanly(
        self,
        platform: PlatformAdapter,
    ) -> None:
        handle = f"cliseed-{uuid.uuid4().hex[:6]}"
        seeded_uid = platform.preseed_user_without_github_id(
            login=handle, name="Seeded CLI", avatar_url=None
        )
        actor = platform.login_via_oauth(login=handle, name="Seeded CLI", github_id=992002)
        assert actor.user_id == seeded_uid
        assert actor.github_id == 992002

    def test_f7_t2_long_github_name_over_255_chars_handled_without_500(
        self,
        platform: PlatformAdapter,
    ) -> None:
        handle = f"longname-{uuid.uuid4().hex[:6]}"
        actor = platform.login_via_oauth(login=handle, name="N" * 350, avatar_url="")
        me = platform.request(actor, "GET", "/auth/me")
        assert me.status_code == 200
        name = me.json()["user"]["name"]
        assert name is not None and len(name) <= 255

    def test_f7_t2_concurrent_oauth_callbacks_same_new_user_no_crash(
        self,
        platform: PlatformAdapter,
        e2e_config: E2EConfig,
    ) -> None:
        handle = f"race-{uuid.uuid4().hex[:6]}"
        gh_id = 992004
        platform.register_github_user(login=handle, name="Race User", github_id=gh_id)

        def _do_login(_i: int) -> tuple[int, str, int]:
            client = _new_raw_client(platform, e2e_config)
            try:
                lr = client.get("/auth/github/login")
                assert lr.status_code == 302
                loc = lr.headers["location"]
                state = urllib.parse.parse_qs(urllib.parse.urlparse(loc).query)["state"][0]
                if platform.mode == "mock":
                    code = platform.issue_oauth_code(gh_id)  # type: ignore[attr-defined]
                else:
                    ar = httpx.get(loc, params={"login": handle}, follow_redirects=False, timeout=5.0)
                    code = urllib.parse.parse_qs(
                        urllib.parse.urlparse(ar.headers["location"]).query
                    )["code"][0]
                cb = client.get("/auth/github/callback", params={"code": code, "state": state})
                assert cb.status_code == 302
                me = client.get("/auth/me").json()
                return cb.status_code, me["user"]["id"], len(me["workspaces"])
            finally:
                client.close()

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(_do_login, range(4)))
        user_ids = {r[1] for r in results}
        ws_counts = {r[2] for r in results}
        assert len(user_ids) == 1
        assert ws_counts == {1}

    def test_f7_t2_user_removed_from_all_workspaces_relogin_deterministic(
        self,
        platform: PlatformAdapter,
    ) -> None:
        handle = f"orphan-{uuid.uuid4().hex[:6]}"
        first = platform.login_via_oauth(login=handle, name="Orphan", github_id=992005)
        ws_id = platform.request(first, "GET", "/api/workspaces").json()["workspaces"][0]["id"]
        platform.set_member_role(ws_id, first.user_id, None)

        second = platform.login_via_oauth(login=handle, name="Orphan", github_id=992005)
        assert second.user_id == first.user_id
        me = platform.request(second, "GET", "/auth/me")
        assert me.status_code == 200
        assert len(me.json()["workspaces"]) >= 1


# ── F8: Ed25519 Session JWT Issuance & Cookie/Bearer (Tier 2) ─────────────────


class TestF8SessionJWTCookieBearerTier2:
    def test_f8_t2_auth_me_missing_credentials_returns_401(
        self,
        platform: PlatformAdapter,
    ) -> None:
        resp = platform.request(None, "GET", "/auth/me")
        assert_error_response(resp, 401)

    def test_f8_t2_auth_me_rejects_api_token_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        api_tok = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "not-session"}
        ).json()["token"]

        resp = platform.request(
            None, "GET", "/auth/me", headers={"Authorization": f"Bearer {api_tok}"}
        )
        assert_error_response(resp, 401)

    def test_f8_t2_auth_me_malformed_authorization_headers_401(
        self,
        platform: PlatformAdapter,
    ) -> None:
        for hdr in ("Bearer ", "Bearer", "Basic dXNlcjpwYXNz", "Token xyz"):
            resp = platform.request(None, "GET", "/auth/me", headers={"Authorization": hdr})
            assert_error_response(resp, 401)

    def test_f8_t2_logout_is_idempotent_when_unauthenticated(
        self,
        platform: PlatformAdapter,
    ) -> None:
        resp = platform.request(None, "POST", "/auth/logout")
        assert resp.status_code == 200
        assert resp.json() == {"ok": True}

    def test_f8_t2_deleted_user_session_jwt_rejected_401(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
    ) -> None:
        actor = actor_factory()
        jwt_tok = actor.session_jwt
        assert jwt_tok
        platform.delete_user(actor.user_id)

        resp = platform.request(
            None, "GET", "/auth/me", headers={"Authorization": f"Bearer {jwt_tok}"}
        )
        assert_error_response(resp, (401, 404))


# ── F9: In-Memory Ed25519 JWT Verification (Tier 2) ───────────────────────────


class TestF9InMemoryEd25519VerificationTier2:
    def test_f9_t2_alg_none_forged_jwt_rejected_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        forged = platform.mint_forged_jwt("none", sub=seeded_workspace["admin"].user_id)
        resp = platform.request(
            None, "GET", "/auth/me", headers={"Authorization": f"Bearer {forged}"}
        )
        assert_error_response(resp, 401)

    def test_f9_t2_hs256_key_confusion_jwt_rejected_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        forged = platform.mint_forged_jwt(
            "hs256_key_confusion", sub=seeded_workspace["admin"].user_id
        )
        resp = platform.request(
            None, "GET", "/auth/me", headers={"Authorization": f"Bearer {forged}"}
        )
        assert_error_response(resp, 401)

    def test_f9_t2_expired_jwt_rejected_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin_id = seeded_workspace["admin"].user_id
        for tok in (
            platform.mint_forged_jwt("expired", sub=admin_id),
            platform.mint_forged_jwt("expired", sub=admin_id, exp=int(time.time())),
        ):
            resp = platform.request(
                None, "GET", "/auth/me", headers={"Authorization": f"Bearer {tok}"}
            )
            assert_error_response(resp, 401)

    def test_f9_t2_wrong_ed25519_key_rejected_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        forged = platform.mint_forged_jwt("wrong_key", sub=seeded_workspace["admin"].user_id)
        resp = platform.request(
            None, "GET", "/auth/me", headers={"Authorization": f"Bearer {forged}"}
        )
        assert_error_response(resp, 401)

    def test_f9_t2_bad_issuer_missing_sub_missing_jti_malformed_rejected_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin_id = seeded_workspace["admin"].user_id
        for kind in ("bad_issuer", "missing_sub", "missing_jti", "malformed"):
            forged = platform.mint_forged_jwt(kind, sub=admin_id)
            resp = platform.request(
                None, "GET", "/auth/me", headers={"Authorization": f"Bearer {forged}"}
            )
            assert_error_response(resp, 401)


# ── F10: Intra-Workspace RBAC Enforcement (Tier 2) ────────────────────────────


class TestF10IntraWorkspaceRBACTier2:
    def test_f10_t2_viewer_forbidden_on_all_contributor_and_admin_routes(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        viewer = actor_factory(workspace_id=ws_id, role="viewer")
        conflict = platform.seed_conflict(ws_id, br_id)

        denied = [
            platform.request(viewer, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "v"}),
            platform.request(
                viewer,
                "POST",
                f"/api/workspaces/{ws_id}/ingest",
                json={"source_type": "rfc", "content": SAMPLE_DESIGN_DOC},
            ),
            platform.request(
                viewer,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/approve",
            ),
            platform.request(
                viewer,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/reject",
            ),
            platform.request(viewer, "GET", f"/api/workspaces/{ws_id}/byok"),
            platform.request(
                viewer,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
            ),
            platform.request(viewer, "GET", f"/api/workspaces/{ws_id}/tokens"),
            platform.request(viewer, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "v"}),
        ]
        for r in denied:
            assert_error_response(r, 403)

    def test_f10_t2_contributor_forbidden_on_all_admin_routes(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        br_id = seeded_workspace["branch_id"]
        contrib = actor_factory(workspace_id=ws_id, role="contributor")
        conflict = platform.seed_conflict(ws_id, br_id)

        denied = [
            platform.request(
                contrib,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/approve",
            ),
            platform.request(
                contrib,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/reject",
            ),
            platform.request(contrib, "GET", f"/api/workspaces/{ws_id}/byok"),
            platform.request(
                contrib,
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
            ),
            platform.request(contrib, "DELETE", f"/api/workspaces/{ws_id}/byok/openai"),
            platform.request(contrib, "GET", f"/api/workspaces/{ws_id}/tokens"),
            platform.request(
                contrib, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "c"}
            ),
            platform.request(
                contrib, "DELETE", f"/api/workspaces/{ws_id}/tokens/{uuid.uuid4()}"
            ),
        ]
        for r in denied:
            assert_error_response(r, 403)

    def test_f10_t2_v1_proxy_rejects_session_jwt_401(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        admin = seeded_workspace["admin"]
        assert admin.session_jwt
        resp = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {admin.session_jwt}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
        )
        assert_error_response(resp, 401)

    def test_f10_t2_v1_proxy_rejects_cross_workspace_header_403(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        admin_a = seeded_workspace["admin"]
        admin_b = actor_factory()
        ws_b = platform.request(admin_b, "GET", "/api/workspaces").json()["workspaces"][0]["id"]

        tok_a = platform.request(
            admin_a, "POST", f"/api/workspaces/{ws_a}/tokens", json={"name": "cross-ws"}
        ).json()["token"]
        resp = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {tok_a}", "X-Workspace-Id": ws_b},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
        )
        assert_error_response(resp, 403)

    def test_f10_t2_role_downgrade_takes_immediate_effect(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        user = actor_factory(workspace_id=ws_id, role="admin")
        assert platform.request(user, "GET", f"/api/workspaces/{ws_id}/byok").status_code == 200

        platform.set_member_role(ws_id, user.user_id, "viewer")
        assert_error_response(
            platform.request(user, "GET", f"/api/workspaces/{ws_id}/byok"), 403
        )


# ── F11: Workspace API Token Management (Tier 2) ──────────────────────────────


class TestF11WorkspaceAPITokensTier2:
    def test_f11_t2_non_admin_cannot_manage_tokens(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        for role in ("viewer", "contributor"):
            user = actor_factory(workspace_id=ws_id, role=role)
            assert_error_response(
                platform.request(user, "GET", f"/api/workspaces/{ws_id}/tokens"), 403
            )
            assert_error_response(
                platform.request(
                    user, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "x"}
                ),
                403,
            )
            assert_error_response(
                platform.request(
                    user, "DELETE", f"/api/workspaces/{ws_id}/tokens/{uuid.uuid4()}"
                ),
                403,
            )

    def test_f11_t2_create_token_empty_name_or_non_positive_ttl_400(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        for payload in (
            {"name": "", "ttl_hours": 24},
            {"name": "   ", "ttl_hours": 24},
            {"name": "ok", "ttl_hours": 0},
            {"name": "ok", "ttl_hours": -5},
        ):
            resp = platform.request(
                admin, "POST", f"/api/workspaces/{ws_id}/tokens", json=payload
            )
            assert_error_response(resp, 400)

    def test_f11_t2_revoke_cross_workspace_token_returns_404(
        self,
        platform: PlatformAdapter,
        actor_factory: Callable[..., ActorSession],
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_a = seeded_workspace["workspace_id"]
        admin_a = seeded_workspace["admin"]
        admin_b = actor_factory()
        ws_b = platform.request(admin_b, "GET", "/api/workspaces").json()["workspaces"][0]["id"]

        created_a = platform.request(
            admin_a, "POST", f"/api/workspaces/{ws_a}/tokens", json={"name": "tenant-a"}
        ).json()
        cross = platform.request(
            admin_b, "DELETE", f"/api/workspaces/{ws_b}/tokens/{created_a['jti']}"
        )
        assert_error_response(cross, 404)

        # Ensure tenant A's token still works
        ok = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {created_a['token']}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
        )
        assert ok.status_code == 200

    def test_f11_t2_revoke_already_revoked_or_invalid_jti(
        self,
        platform: PlatformAdapter,
        seeded_workspace: dict[str, Any],
    ) -> None:
        ws_id = seeded_workspace["workspace_id"]
        admin = seeded_workspace["admin"]
        jti = platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/tokens", json={"name": "dup-rev"}
        ).json()["jti"]

        assert (
            platform.request(admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/{jti}").status_code
            == 200
        )
        second = platform.request(admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/{jti}")
        assert_error_response(second, (404, 409))

        bad_uuid = platform.request(
            admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/not-a-uuid"
        )
        assert_error_response(bad_uuid, 400)

    def test_f11_t2_create_token_name_over_100_chars_returns_400(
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
            json={"name": "t" * 101, "ttl_hours": 24},
        )
        assert_error_response(resp, 400)
