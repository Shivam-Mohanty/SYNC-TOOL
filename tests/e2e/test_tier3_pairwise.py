from __future__ import annotations

import hashlib
import time
import urllib.parse
import uuid
from collections import Counter

import pytest

from adapters.base import PlatformAdapter
from adapters.sync_ws import WSHandshakeError
from helpers.assertions import (
    assert_cookie_cleared,
    assert_conflict_schema,
    assert_error_response,
    assert_graph_snapshot_schema,
    assert_httponly_cookie,
    assert_jwt_structure,
    assert_latency_under_ms,
    assert_no_secret_leak,
    assert_ws_event,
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


def _evt_type(evt: dict) -> str | None:
    return evt.get("type") or evt.get("event")


def _create_branch(platform: PlatformAdapter, actor, ws_id: str, name: str) -> dict:
    resp = platform.request(
        actor, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": name}
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["branch"]


def _ingest_doc(
    platform: PlatformAdapter,
    actor,
    ws_id: str,
    content: str,
    branch: str = "main",
    source_type: str = "design_doc",
    title: str = "Architecture Doc",
) -> dict:
    prev_ver: int | None = None
    prev_conf: int | None = None
    if platform.mode != "mock":
        pre = platform.request(
            actor,
            "GET",
            f"/api/workspaces/{ws_id}/branches/{branch}/graph",
        )
        if pre.status_code == 200:
            pre_data = pre.json()
            prev_ver = pre_data.get("mutation_version")
            prev_conf = pre_data.get("pending_conflicts_count")
    resp = platform.request(
        actor,
        "POST",
        f"/api/workspaces/{ws_id}/ingest",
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
        ws_id,
        branch=branch,
        prev_version=prev_ver,
        prev_conflicts=prev_conf,
    )
    return resp.json()


def _get_graph(
    platform: PlatformAdapter, actor, ws_id: str, branch: str = "main"
) -> dict:
    resp = platform.request(
        actor, "GET", f"/api/workspaces/{ws_id}/branches/{branch}/graph"
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert_graph_snapshot_schema(data)
    return data


@pytest.mark.tier3
def test_p01_oauth_handshake_and_provisioning_lifecycle(
    platform: PlatformAdapter,
) -> None:
    """P1 (F6 + F7): First OAuth login provisions workspace/branch/admin; repeat updates profile only; pre-seeded user links github_id."""
    suffix = uuid.uuid4().hex[:6]
    login = f"p1-alice-{suffix}"
    gh_id = 910000 + int(suffix, 16) % 100000

    first = platform.login_via_oauth(
        login=login,
        name="Alice One",
        avatar_url=f"https://avatars.example.test/{login}-1.png",
        github_id=gh_id,
    )
    me1 = platform.request(first, "GET", "/auth/me")
    assert me1.status_code == 200, me1.text
    body1 = me1.json()
    assert body1["user"]["login"] == login
    assert body1["user"]["name"] == "Alice One"
    assert len(body1["workspaces"]) == 1
    ws_id = body1["workspaces"][0]["id"]
    assert body1["workspaces"][0]["role"] == "admin"

    branches = platform.request(first, "GET", f"/api/workspaces/{ws_id}/branches")
    assert branches.status_code == 200
    assert any(
        b["name"] == "main" and b["mutation_version"] == 1 and b["is_active"]
        for b in branches.json()["branches"]
    )

    # Repeat login updates profile without duplicating workspace or resetting role
    platform.set_member_role(ws_id, first.user_id, "contributor")
    updated_login = f"{login}-renamed"
    second = platform.login_via_oauth(
        login=updated_login,
        name="Alice Two",
        avatar_url=f"https://avatars.example.test/{login}-2.png",
        github_id=gh_id,
    )
    assert second.user_id == first.user_id
    me2 = platform.request(second, "GET", "/auth/me")
    assert me2.status_code == 200
    body2 = me2.json()
    assert body2["user"]["login"] == updated_login
    assert body2["user"]["name"] == "Alice Two"
    assert len(body2["workspaces"]) == 1
    assert body2["workspaces"][0]["id"] == ws_id
    assert body2["workspaces"][0]["role"] == "contributor"

    # Pre-seeded user without github_id links cleanly and retains pre-assigned role
    pre_login = f"p1-preseed-{suffix}"
    pre_uid = platform.preseed_user_without_github_id(
        login=pre_login, name="Preseed User"
    )
    platform.set_member_role(ws_id, pre_uid, "viewer")
    linked = platform.login_via_oauth(
        login=pre_login, name="Linked User", github_id=gh_id + 1
    )
    assert linked.user_id == pre_uid
    me_linked = platform.request(linked, "GET", "/auth/me")
    assert me_linked.status_code == 200
    ws_roles = {w["id"]: w["role"] for w in me_linked.json()["workspaces"]}
    assert ws_roles == {ws_id: "viewer"}


@pytest.mark.tier3
def test_p02_session_jwt_and_rbac_token_type_separation(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P2 (F8 + F10): Session JWT works on workspace API with RBAC, rejected on /v1/*; API JWT works on /v1/*, rejected on /auth/me."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    viewer = actor_factory(role="viewer", workspace_id=ws_id)

    # Session JWT works on /auth/me and viewer routes, blocked on contributor/admin routes
    assert platform.request(viewer, "GET", "/auth/me").status_code == 200
    assert (
        platform.request(
            viewer, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
        ).status_code
        == 200
    )
    assert_error_response(
        platform.request(
            viewer, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "nope"}
        ),
        403,
    )

    # Session JWT strictly rejected on /v1/* LLM proxy
    assert admin.session_jwt
    v1_with_session = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {admin.session_jwt}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert_error_response(v1_with_session, 401)

    # Mint API token -> works on /v1/*, rejected on /auth/me
    tok_resp = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "proxy-only", "ttl_hours": 24},
    )
    assert tok_resp.status_code == 201, tok_resp.text
    api_token = tok_resp.json()["token"]
    assert_jwt_structure(
        api_token, expected_typ="api", expected_sub=admin.user_id, expected_ws=ws_id
    )

    v1_with_api = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_token}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert v1_with_api.status_code == 200, v1_with_api.text

    me_with_api = platform.request(
        None, "GET", "/auth/me", headers={"Authorization": f"Bearer {api_token}"}
    )
    assert_error_response(me_with_api, 401)

    # Bearer header takes precedence over sync_session cookie when both are present
    me_precedence = platform.request(
        admin,
        "GET",
        "/auth/me",
        headers={"Authorization": f"Bearer {viewer.session_jwt}"},
    )
    assert me_precedence.status_code == 200
    assert me_precedence.json()["user"]["id"] == viewer.user_id


@pytest.mark.tier3
def test_p03_api_token_lifecycle_and_rbac_revocation(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P3 (F11 + F10): Minted API token authorizes /v1/*; immediate revocation or role downgrade to viewer blocks /v1/*."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    contrib = actor_factory(role="contributor", workspace_id=ws_id)

    t1_resp = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "cli-t1", "ttl_hours": 12},
    )
    assert t1_resp.status_code == 201
    t1 = t1_resp.json()

    t2_jwt = platform.mint_valid_jwt(sub=contrib.user_id, typ="api", ws=ws_id)
    # Register second token cleanly via admin mint + role check on admin's second token
    t2_resp = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "cli-t2", "ttl_hours": 12},
    )
    assert t2_resp.status_code == 201
    t2 = t2_resp.json()
    del t2_jwt

    # T1 works on /v1/chat/completions
    ok_resp = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {t1['token']}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "ping"}]},
    )
    assert ok_resp.status_code == 200

    # Contributor cannot revoke tokens
    assert_error_response(
        platform.request(
            contrib, "DELETE", f"/api/workspaces/{ws_id}/tokens/{t1['jti']}"
        ),
        403,
    )

    # Admin revokes T1 -> immediate rejection on /v1/*
    rev_resp = platform.request(
        admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/{t1['jti']}"
    )
    assert rev_resp.status_code == 200
    assert rev_resp.json()["revoked"] is True

    listed = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/tokens").json()[
        "tokens"
    ]
    t1_rec = next(item for item in listed if item["jti"] == t1["jti"])
    assert t1_rec["revoked_at"] is not None

    rejected_revoked = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {t1['token']}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "ping"}]},
    )
    assert_error_response(rejected_revoked, (401, 403))

    # Downgrading admin user's workspace role to viewer immediately invalidates T2 on /v1/*
    assert (
        platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {t2['token']}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "ok"}]},
        ).status_code
        == 200
    )
    platform.set_member_role(ws_id, admin.user_id, "viewer")
    downgraded_resp = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {t2['token']}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "fail"}]},
    )
    assert_error_response(downgraded_resp, 403)


@pytest.mark.tier3
def test_p04_byok_vault_kms_and_llm_proxy_secret_hygiene(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """P4 (F21 + F10/Proxy): BYOK Vault KMS encryption/rotation feeds /v1/* proxy without leaking raw secrets."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    key1 = SAMPLE_BYOK_KEYS["openai"]
    key2 = SAMPLE_BYOK_KEYS["openai_rotated"]

    put1 = platform.request(
        admin,
        "PUT",
        f"/api/workspaces/{ws_id}/byok",
        json={"provider": "openai", "api_key": key1},
    )
    assert put1.status_code == 200, put1.text
    expected_hash1 = hashlib.sha256(key1.encode("utf-8")).hexdigest()
    assert put1.json()["key_hash"] == expected_hash1

    if platform.mode == "mock":
        rec1 = platform.get_byok_db_record(ws_id, "openai")
        assert rec1 is not None
        nonce1 = rec1["key_nonce"]
        ct1 = rec1["encrypted_key"]
        assert key1.encode("utf-8") not in ct1

    # Rotate key
    put2 = platform.request(
        admin,
        "PUT",
        f"/api/workspaces/{ws_id}/byok",
        json={"provider": "openai", "api_key": key2},
    )
    assert put2.status_code == 200
    expected_hash2 = hashlib.sha256(key2.encode("utf-8")).hexdigest()
    assert put2.json()["key_hash"] == expected_hash2

    list_resp = platform.request(admin, "GET", f"/api/workspaces/{ws_id}/byok")
    assert list_resp.status_code == 200
    assert_no_secret_leak(list_resp.json(), [key1, key2])

    tok = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "byok-proxy", "ttl_hours": 2},
    ).json()["token"]

    proxy_resp = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {tok}", "X-Workspace-Id": ws_id},
        json={"model": "gpt-4o", "messages": [{"role": "user", "content": "hello"}]},
    )
    assert proxy_resp.status_code == 200, proxy_resp.text
    assert_no_secret_leak(proxy_resp.json(), [key1, key2])

    if platform.mode == "mock":
        rec2 = platform.get_byok_db_record(ws_id, "openai")
        assert rec2 is not None
        assert rec2["key_nonce"] != nonce1
        assert rec2["encrypted_key"] != ct1
        captures = platform.get_upstream_captures()
        assert captures and captures[-1]["byok_used"] is True
        assert captures[-1]["decrypted_key_sha256"] == expected_hash2
        assert "authorization" not in captures[-1]["forwarded_headers"]
        assert "x-workspace-id" not in captures[-1]["forwarded_headers"]
        logs = "\n".join(platform.get_sanitized_logs())
        assert_no_secret_leak(logs, [key1, key2, tok])


@pytest.mark.tier3
def test_p05_ws_sse_handshake_auth_and_rbac(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P5 (F5 + F10): WS/SSE enforce viewer RBAC, reject non-members (403), invalid JWTs (401), and bad branches (404/400)."""
    ws_id = seeded_workspace["workspace_id"]
    viewer = actor_factory(role="viewer", workspace_id=ws_id)
    outsider = actor_factory()

    ws_conn = platform.open_ws(viewer, ws_id, branch="main")
    state_evt = ws_conn.recv(timeout=1.0)
    assert_ws_event(state_evt, "PRESENCE_STATE")
    ws_conn.close()

    sse_conn = platform.open_sse(viewer, ws_id, branch="main")
    sse_conn.close()

    # Non-member rejected 403
    with pytest.raises(WSHandshakeError) as exc_nonmember:
        platform.open_ws(outsider, ws_id, branch="main")
    assert exc_nonmember.value.status_code == 403

    # Unauthenticated rejected 401
    with pytest.raises(WSHandshakeError) as exc_anon:
        platform.open_ws(None, ws_id, branch="main")
    assert exc_anon.value.status_code == 401

    # Expired JWT rejected 401
    expired = platform.mint_forged_jwt("expired", sub=viewer.user_id, typ="session")
    with pytest.raises(WSHandshakeError) as exc_exp:
        platform.open_ws(None, ws_id, branch="main", token=expired)
    assert exc_exp.value.status_code == 401

    # Unknown branch rejected 400/404
    with pytest.raises(WSHandshakeError) as exc_branch:
        platform.open_ws(viewer, ws_id, branch="nonexistent-branch")
    assert exc_branch.value.status_code in (400, 404)


@pytest.mark.tier3
def test_p06_ws_hub_presence_cursors_and_canvas_focus(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P6 (F1 + F4 + F17): Room presence syncs across users, overwrites spoofed identity, delivers <5ms cursors, handles multi-tab leave."""
    alice = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    bob = actor_factory(login=f"bob-{uuid.uuid4().hex[:5]}", name="Bob Viewer", role="viewer", workspace_id=ws_id)

    ws_alice = platform.open_ws(alice, ws_id, branch="main")
    assert_ws_event(ws_alice.recv(timeout=1.0), "PRESENCE_STATE")

    ws_bob = platform.open_ws(bob, ws_id, branch="main")
    bob_state = ws_bob.recv(timeout=1.0)
    assert_ws_event(bob_state, "PRESENCE_STATE")
    assert {u["user_id"] for u in bob_state["users"]} == {alice.user_id, bob.user_id}

    join_evt = ws_alice.recv_until(lambda e: _evt_type(e) == "PRESENCE_JOIN")
    assert join_evt["user_id"] == bob.user_id

    # Alice opens a second tab on the same room
    ws_alice_tab2 = platform.open_ws(alice, ws_id, branch="main")
    assert_ws_event(ws_alice_tab2.recv(timeout=1.0), "PRESENCE_STATE")
    ws_bob.drain(timeout=0.05)

    # Alice sends CURSOR_MOVE with spoofed identity fields -> hub overwrites with Alice's verified identity
    t0 = time.perf_counter()
    ws_alice.send_json(
        {
            "type": "CURSOR_MOVE",
            "user_id": bob.user_id,
            "login": "spoofed-root",
            "x": 245.5,
            "y": 118.25,
            "focused_node_id": "authservice",
        }
    )
    cursor_evt = ws_bob.recv_until(lambda e: _evt_type(e) == "CURSOR_MOVE")
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert_latency_under_ms(elapsed_ms, max_ms=5.0 if platform.mode == "mock" else 25.0)
    assert cursor_evt["user_id"] == alice.user_id
    assert cursor_evt["login"] == alice.login
    assert cursor_evt["x"] == pytest.approx(245.5)
    assert cursor_evt["y"] == pytest.approx(118.25)
    assert cursor_evt["focused_node_id"] == "authservice"

    # Closing one of Alice's two tabs does not emit PRESENCE_LEAVE yet
    ws_alice_tab2.close()
    assert not any(_evt_type(e) == "PRESENCE_LEAVE" for e in ws_bob.drain(timeout=0.05))

    # Closing final tab emits PRESENCE_LEAVE for Alice
    ws_alice.close()
    leave_evt = ws_bob.recv_until(lambda e: _evt_type(e) == "PRESENCE_LEAVE")
    assert leave_evt["user_id"] == alice.user_id
    ws_bob.close()


@pytest.mark.tier3
def test_p07_manual_ingest_mutation_pubsub_and_canvas_refresh(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P7 (F20 + F2 + F14): Manual ingestion triggers worker commit + Redis MUTATION_COMMITTED -> canvas snapshot refreshes."""
    ws_id = seeded_workspace["workspace_id"]
    contrib = actor_factory(role="contributor", workspace_id=ws_id)
    viewer = actor_factory(role="viewer", workspace_id=ws_id)

    ws_viewer = platform.open_ws(viewer, ws_id, branch="main")
    assert_ws_event(ws_viewer.recv(timeout=1.0), "PRESENCE_STATE")

    ingest_res = _ingest_doc(
        platform, contrib, ws_id, SAMPLE_DESIGN_DOC, source_type="design_doc"
    )
    assert ingest_res["accepted"] is True

    mut_evt = ws_viewer.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert mut_evt["workspace_id"] == ws_id
    assert mut_evt["branch_id"] == seeded_workspace["branch_id"]
    assert mut_evt["mutation_version"] == 2
    assert mut_evt["nodes_written"] >= 5
    assert mut_evt["edges_written"] >= 3

    snap = _get_graph(platform, viewer, ws_id, "main")
    assert snap["mutation_version"] == 2
    node_types = {n["node_type"] for n in snap["nodes"]}
    assert {"Component", "Decision", "Constraint", "Task"} <= node_types
    assert len(snap["edges"]) >= 3
    assert snap["commits"][0]["mutation_version"] == 2
    ws_viewer.close()


@pytest.mark.tier3
def test_p08_manual_ingest_cache_invalidation_and_queen_refresh(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P8 (F20 + F3 + F16): Queen caches at v2; new ingestion emits BRANCH_CACHE_INVALIDATED at v3 and invalidates Queen cache."""
    ws_id = seeded_workspace["workspace_id"]
    contrib = actor_factory(role="contributor", workspace_id=ws_id)
    viewer = actor_factory(role="viewer", workspace_id=ws_id)

    _ingest_doc(platform, contrib, ws_id, SAMPLE_DESIGN_DOC)

    q_text = "How does AuthService use Ed25519?"
    q1 = platform.request(
        viewer,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/queen",
        json={"query": q_text, "synthesize": True},
    )
    assert q1.status_code == 200, q1.text
    assert q1.json()["cache_hit"] is False
    assert q1.json()["mutation_version"] == 2

    q2 = platform.request(
        viewer,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/queen",
        json={"query": q_text, "synthesize": True},
    )
    assert q2.status_code == 200
    assert q2.json()["cache_hit"] is True
    assert q2.json()["mutation_version"] == 2

    ws_viewer = platform.open_ws(viewer, ws_id, branch="main")
    assert_ws_event(ws_viewer.recv(timeout=1.0), "PRESENCE_STATE")

    _ingest_doc(platform, contrib, ws_id, SAMPLE_RFC_DOC, source_type="rfc")
    inv_evt = ws_viewer.recv_until(lambda e: _evt_type(e) == "BRANCH_CACHE_INVALIDATED")
    assert inv_evt["mutation_version"] == 3

    q3 = platform.request(
        viewer,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/queen",
        json={"query": q_text, "synthesize": True},
    )
    assert q3.status_code == 200
    assert q3.json()["cache_hit"] is False
    assert q3.json()["mutation_version"] == 3
    ws_viewer.close()


@pytest.mark.tier3
def test_p09_manual_ingest_conflict_parking_and_diff_viewer(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P9 (F20 + F18): Divergent ingestions park slug_collision, dependency_cycle, and constraint_contradiction diffs."""
    ws_id = seeded_workspace["workspace_id"]
    contrib = actor_factory(role="contributor", workspace_id=ws_id)

    _ingest_doc(platform, contrib, ws_id, SAMPLE_DESIGN_DOC)
    _ingest_doc(platform, contrib, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")
    _ingest_doc(platform, contrib, ws_id, SAMPLE_CYCLE_DOC, source_type="rfc")
    _ingest_doc(
        platform, contrib, ws_id, SAMPLE_CONSTRAINT_CONTRADICTION_DOC, source_type="rfc"
    )

    c_resp = platform.request(
        contrib, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
    )
    assert c_resp.status_code == 200
    conflicts = c_resp.json()["conflicts"]
    assert len(conflicts) >= 3
    for c in conflicts:
        assert_conflict_schema(c)
    assert {c["conflict_type"] for c in conflicts} == {
        "slug_collision",
        "dependency_cycle",
        "constraint_contradiction",
    }

    snap = _get_graph(platform, contrib, ws_id, "main")
    assert snap["pending_conflicts_count"] == len(conflicts)
    auth_node = next(n for n in snap["nodes"] if n["id"] == "authservice")
    assert "Ed25519" in auth_node["description"]


@pytest.mark.tier3
def test_p10_conflict_approve_mutation_pubsub_and_canvas_sync(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P10 (F19 + F2 + F14): Admin conflict approve commits proposed node, broadcasts MUTATION_COMMITTED, updates graph."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    contrib = actor_factory(role="contributor", workspace_id=ws_id)

    _ingest_doc(platform, contrib, ws_id, SAMPLE_DESIGN_DOC)
    _ingest_doc(platform, contrib, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")

    conflicts = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
    ).json()["conflicts"]
    assert len(conflicts) == 1
    cid = conflicts[0]["id"]

    ws_conn = platform.open_ws(admin, ws_id, branch="main")
    assert_ws_event(ws_conn.recv(timeout=1.0), "PRESENCE_STATE")

    app_resp = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/conflicts/{cid}/approve",
    )
    assert app_resp.status_code == 200, app_resp.text
    app_data = app_resp.json()
    assert app_data["conflict_id"] == cid
    assert app_data["conflicts_raised"] == 0
    assert app_data["nodes_written"] >= 1

    mut_evt = ws_conn.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert mut_evt["mutation_version"] == app_data["mutation_version"]

    snap = _get_graph(platform, admin, ws_id, "main")
    assert snap["pending_conflicts_count"] == 0
    auth_node = next(n for n in snap["nodes"] if n["id"] == "authservice")
    assert "SAML2" in auth_node["description"]
    assert (
        platform.request(
            admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).json()["conflicts"]
        == []
    )
    ws_conn.close()


@pytest.mark.tier3
def test_p11_conflict_reject_diff_and_blueprint_omission(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """P11 (F19 + F18 + F16): Admin conflict reject keeps mutation_version intact and removes conflict notice from blueprint."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]

    _ingest_doc(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
    _ingest_doc(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")

    bp_before = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
    )
    assert bp_before.status_code == 200
    assert "Pending Conflicts" in bp_before.json()["markdown"]

    snap_before = _get_graph(platform, admin, ws_id, "main")
    ver_before = snap_before["mutation_version"]
    cid = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
    ).json()["conflicts"][0]["id"]

    rej_resp = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/conflicts/{cid}/reject",
    )
    assert rej_resp.status_code == 200
    assert rej_resp.json() == {"rejected": True, "conflict_id": cid}

    snap_after = _get_graph(platform, admin, ws_id, "main")
    assert snap_after["mutation_version"] == ver_before
    assert snap_after["pending_conflicts_count"] == 0
    auth_node = next(n for n in snap_after["nodes"] if n["id"] == "authservice")
    assert "SAML2" not in auth_node["description"]

    bp_after = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
    ).json()["markdown"]
    assert "Pending Conflicts" not in bp_after
    assert "SAML2" not in bp_after


@pytest.mark.tier3
def test_p12_branch_switcher_ws_room_isolation_and_canvas(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P12 (F13 + F1 + F14): Switching WS room from main to feat-v2 triggers leave on main and isolates feat-v2 mutations."""
    alice = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    peer = actor_factory(role="viewer", workspace_id=ws_id)
    _create_branch(platform, alice, ws_id, "feat-v2")

    ws_peer = platform.open_ws(peer, ws_id, branch="main")
    assert_ws_event(ws_peer.recv(timeout=1.0), "PRESENCE_STATE")

    ws_alice_main = platform.open_ws(alice, ws_id, branch="main")
    assert_ws_event(ws_alice_main.recv(timeout=1.0), "PRESENCE_STATE")
    assert_ws_event(
        ws_peer.recv_until(lambda e: _evt_type(e) == "PRESENCE_JOIN"), "PRESENCE_JOIN"
    )

    # Alice switches to feat-v2
    ws_alice_main.close()
    leave = ws_peer.recv_until(lambda e: _evt_type(e) == "PRESENCE_LEAVE")
    assert leave["user_id"] == alice.user_id

    ws_alice_feat = platform.open_ws(alice, ws_id, branch="feat-v2")
    assert_ws_event(ws_alice_feat.recv(timeout=1.0), "PRESENCE_STATE")

    _ingest_doc(platform, alice, ws_id, SAMPLE_RFC_DOC, branch="feat-v2")
    mut_feat = ws_alice_feat.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert mut_feat["mutation_version"] == 2

    # main peer must not receive feat-v2 mutation
    peer_events = ws_peer.drain(timeout=0.05)
    assert not any(_evt_type(e) == "MUTATION_COMMITTED" for e in peer_events)

    assert len(_get_graph(platform, alice, ws_id, "main")["nodes"]) == 0
    assert any(
        n["id"] == "stripewebhook"
        for n in _get_graph(platform, alice, ws_id, "feat-v2")["nodes"]
    )
    ws_peer.close()
    ws_alice_feat.close()


@pytest.mark.tier3
def test_p13_branch_switcher_filter_counts_and_search(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """P13 (F13 + F15 + F14): Switching branches updates node-type counts and yields isolated filter/search subsets."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    _create_branch(platform, admin, ws_id, "feat-ui")

    _ingest_doc(platform, admin, ws_id, SAMPLE_DESIGN_DOC, branch="main")
    _ingest_doc(platform, admin, ws_id, SAMPLE_RFC_DOC, branch="feat-ui")

    main_nodes = _get_graph(platform, admin, ws_id, "main")["nodes"]
    feat_nodes = _get_graph(platform, admin, ws_id, "feat-ui")["nodes"]

    main_counts = Counter(n["node_type"] for n in main_nodes)
    feat_counts = Counter(n["node_type"] for n in feat_nodes)

    assert main_counts["Decision"] == 1
    assert main_counts["Constraint"] == 1
    assert main_counts["Task"] == 1
    assert feat_counts["Constraint"] == 0
    assert feat_counts["Task"] == 0

    def _filter_search(nodes: list[dict], allowed_types: set[str], q: str) -> list[dict]:
        needle = q.strip().lower()
        return [
            n
            for n in nodes
            if n["node_type"] in allowed_types
            and (
                needle in n["name"].lower()
                or needle in n["id"].lower()
                or needle in n["description"].lower()
            )
        ]

    assert [n["id"] for n in _filter_search(main_nodes, {"Component"}, "  AUTH  ")] == [
        "authservice",
        "auth-service",
    ] or "authservice" in {n["id"] for n in _filter_search(main_nodes, {"Component"}, "  AUTH  ")}
    assert _filter_search(main_nodes, {"Component"}, "stripe") == []
    feat_stripe = _filter_search(feat_nodes, {"Component"}, "stripe")
    assert [n["id"] for n in feat_stripe] == ["stripewebhook"]


@pytest.mark.tier3
def test_p14_canvas_node_selection_metadata_queen_and_blueprint(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """P14 (F14 + F16): Inspecting a node from graph snapshot pairs with Queen context/conflict warnings and Blueprint export."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]

    _ingest_doc(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
    _ingest_doc(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")

    snap = _get_graph(platform, admin, ws_id, "main")
    selected = next(n for n in snap["nodes"] if n["id"] == "authservice")
    assert selected["node_type"] == "Component"
    assert "Ed25519" in selected["description"]

    conflicts = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
    ).json()["conflicts"]
    node_conflicts = [c for c in conflicts if selected["id"] in c["entity_ids"]]
    assert len(node_conflicts) == 1

    queen = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/queen",
        json={"query": "Tell me about AuthService", "synthesize": True},
    )
    assert queen.status_code == 200
    q_data = queen.json()
    assert "AuthService" in q_data["context"]
    assert len(q_data["conflicts"]) == 1

    bp = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
    )
    assert bp.status_code == 200
    md = bp.json()["markdown"]
    assert "AuthService" in md
    assert "Pending Conflicts" in md


@pytest.mark.tier3
def test_p15_auth_guard_and_role_gated_admin_views(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """P15 (F12 + F18 + F21): Viewer sees read-only views and is blocked 403 on mutations; Admin sees admin views and succeeds."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    viewer_login = f"p15-viewer-{uuid.uuid4().hex[:6]}"
    viewer_uid = platform.preseed_user_without_github_id(
        login=viewer_login, name="P15 Viewer"
    )
    platform.set_member_role(ws_id, viewer_uid, "viewer")
    viewer = platform.login_via_oauth(login=viewer_login, name="P15 Viewer")
    conflict = platform.seed_conflict(ws_id, seeded_workspace["branch_id"])

    # Web app shell routes
    v_conflicts = platform.web_get(viewer, "/conflicts")
    v_settings = platform.web_get(viewer, "/settings")
    assert v_conflicts.status_code == 200
    assert v_settings.status_code == 200
    if platform.mode == "mock":
        assert "data-role='viewer'" in v_conflicts.text
        assert "data-role='viewer'" in v_settings.text

    # Viewer can read conflicts but cannot approve/reject or mutate BYOK/tokens
    assert (
        platform.request(
            viewer, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
        ).status_code
        == 200
    )
    for method, path, payload in (
        (
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/approve",
            None,
        ),
        (
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/reject",
            None,
        ),
        ("GET", f"/api/workspaces/{ws_id}/byok", None),
        (
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            {"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
        ),
        ("GET", f"/api/workspaces/{ws_id}/tokens", None),
        (
            "POST",
            f"/api/workspaces/{ws_id}/tokens",
            {"name": "blocked", "ttl_hours": 10},
        ),
    ):
        resp = platform.request(viewer, method, path, json=payload)
        assert_error_response(resp, 403)

    # Admin loads web views and executes mutations cleanly
    a_settings = platform.web_get(admin, "/settings")
    assert a_settings.status_code == 200
    if platform.mode == "mock":
        assert "data-role='admin'" in a_settings.text

    assert (
        platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
        ).status_code
        == 200
    )
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/tokens",
            json={"name": "admin-tok", "ttl_hours": 10},
        ).status_code
        == 201
    )
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/conflicts/{conflict['id']}/approve",
        ).status_code
        == 200
    )


@pytest.mark.tier3
def test_p16_ws_and_sse_realtime_event_parity(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P16 (F1 + F2 + F3): WS and SSE clients in the same room receive identical invalidation and mutation events."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    br_id = seeded_workspace["branch_id"]
    viewer = actor_factory(role="viewer", workspace_id=ws_id)

    ws_conn = platform.open_ws(admin, ws_id, branch="main")
    sse_conn = platform.open_sse(viewer, ws_id, branch="main")
    ws_conn.drain(timeout=0.05)
    sse_conn.drain(timeout=0.05)

    platform.publish_invalidation(ws_id, br_id, mutation_version=7)
    platform.publish_mutation(
        ws_id, br_id, mutation_version=7, nodes_written=3, edges_written=2
    )

    ws_inv = ws_conn.recv_until(lambda e: _evt_type(e) == "BRANCH_CACHE_INVALIDATED")
    sse_inv = sse_conn.recv_until(lambda e: _evt_type(e) == "BRANCH_CACHE_INVALIDATED")
    assert ws_inv["mutation_version"] == sse_inv["mutation_version"] == 7
    assert ws_inv["workspace_id"] == sse_inv["workspace_id"] == ws_id
    assert ws_inv["branch_id"] == sse_inv["branch_id"] == br_id

    ws_mut = ws_conn.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    sse_mut = sse_conn.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert ws_mut["mutation_version"] == sse_mut["mutation_version"] == 7
    assert ws_mut["nodes_written"] == sse_mut["nodes_written"] == 3
    assert ws_mut["edges_written"] == sse_mut["edges_written"] == 2

    ws_conn.close()
    sse_conn.close()


@pytest.mark.tier3
def test_p17_create_branch_ingest_and_blueprint_divergence(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P17 (F22 + F20 + F16): Branch creation + branch-targeted ingestion keeps main blueprint clean while updating feature blueprint."""
    ws_id = seeded_workspace["workspace_id"]
    contrib = actor_factory(role="contributor", workspace_id=ws_id)

    feat = _create_branch(platform, contrib, ws_id, "feat-payments")
    assert feat["mutation_version"] == 1
    assert feat["is_active"] is True

    _ingest_doc(
        platform, contrib, ws_id, SAMPLE_RFC_DOC, branch="feat-payments", source_type="rfc"
    )

    bp_main = platform.request(
        contrib, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
    ).json()
    bp_feat = platform.request(
        contrib, "GET", f"/api/workspaces/{ws_id}/branches/feat-payments/blueprint"
    ).json()

    assert bp_main["mutation_version"] == 1
    assert "StripeWebhook" not in bp_main["markdown"]
    assert "_No architectural context recorded on this branch yet._" in bp_main["markdown"]

    assert bp_feat["mutation_version"] == 2
    assert "StripeWebhook" in bp_feat["markdown"]
    assert "PaymentGateway" in bp_feat["markdown"]
    assert "StripeIdempotency" in bp_feat["markdown"]


@pytest.mark.tier3
def test_p18_stale_conflict_approve_and_commits_timeline(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """P18 (F19 + F22): Approving a conflict after a newer commit computes accurate versions_behind and newest-first commits."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]

    _ingest_doc(platform, admin, ws_id, SAMPLE_DESIGN_DOC)  # v2
    _ingest_doc(platform, admin, ws_id, SAMPLE_CONFLICT_COLLISION_DOC, source_type="rfc")  # v3 (conflict base_version=3)
    _ingest_doc(platform, admin, ws_id, SAMPLE_RFC_DOC, source_type="rfc")  # v4

    conflicts = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
    ).json()["conflicts"]
    assert len(conflicts) == 1
    c = conflicts[0]
    snap_before = _get_graph(platform, admin, ws_id, "main")
    assert c["base_version"] == 3
    assert snap_before["mutation_version"] == 4
    assert snap_before["mutation_version"] - c["base_version"] == 1

    app_resp = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/conflicts/{c['id']}/approve",
    )
    assert app_resp.status_code == 200, app_resp.text
    app_data = app_resp.json()
    assert app_data["versions_behind"] == 1
    assert app_data["mutation_version"] == 5

    snap_after = _get_graph(platform, admin, ws_id, "main")
    commit_versions = [cm["mutation_version"] for cm in snap_after["commits"]]
    assert commit_versions == sorted(commit_versions, reverse=True)
    assert commit_versions[:4] == [5, 4, 3, 2]


@pytest.mark.tier3
def test_p19_ws_mutation_updates_live_filter_and_search_results(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P19 (F1 + F15): Active node-type filter and search view updates consistently when WS MUTATION_COMMITTED arrives."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    viewer = actor_factory(role="viewer", workspace_id=ws_id)

    _ingest_doc(platform, admin, ws_id, SAMPLE_DESIGN_DOC)
    ws_viewer = platform.open_ws(viewer, ws_id, branch="main")
    assert_ws_event(ws_viewer.recv(timeout=1.0), "PRESENCE_STATE")

    snap_v2 = _get_graph(platform, viewer, ws_id, "main")
    constraints_v2 = [n for n in snap_v2["nodes"] if n["node_type"] == "Constraint"]
    assert len(constraints_v2) == 1

    _ingest_doc(
        platform,
        admin,
        ws_id,
        "[Constraint] RateLimitPolicy: Enforce 100 req/min rate limit per workspace token",
        source_type="rfc",
    )
    mut = ws_viewer.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert mut["mutation_version"] == 3

    snap_v3 = _get_graph(platform, viewer, ws_id, "main")
    constraints_v3 = [n for n in snap_v3["nodes"] if n["node_type"] == "Constraint"]
    assert len(constraints_v3) == 2
    search_hits = [
        n
        for n in constraints_v3
        if "ratelimit" in n["name"].lower() or "ratelimit" in n["description"].lower()
    ]
    assert len(search_hits) == 1
    assert search_hits[0]["id"] == "ratelimitpolicy"
    ws_viewer.close()


@pytest.mark.tier3
def test_p20_ingest_stream_dual_pubsub_mutation_and_invalidation(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """P20 (F2 + F3 + F20): Manual ingestion with structured turns enqueues StreamEvent and publishes both invalidation + mutation."""
    ws_id = seeded_workspace["workspace_id"]
    br_id = seeded_workspace["branch_id"]
    contrib = actor_factory(role="contributor", workspace_id=ws_id)

    ws_conn = platform.open_ws(contrib, ws_id, branch="main")
    sse_conn = platform.open_sse(contrib, ws_id, branch="main")
    ws_conn.drain(timeout=0.05)
    sse_conn.drain(timeout=0.05)

    resp = platform.request(
        contrib,
        "POST",
        f"/api/workspaces/{ws_id}/ingest",
        json={
            "branch": "main",
            "title": "Structured Turns RFC",
            "source_type": "transcript",
            "turns": [
                {
                    "role": "user",
                    "content": "[Component] BillingWorker: Processes async invoice webhooks",
                    "timestamp": 1700000001,
                }
            ],
        },
    )
    assert resp.status_code == 202, resp.text

    for conn in (ws_conn, sse_conn):
        inv = conn.recv_until(lambda e: _evt_type(e) == "BRANCH_CACHE_INVALIDATED")
        mut = conn.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
        assert inv["mutation_version"] == 2
        assert mut["mutation_version"] == 2
        assert mut["nodes_written"] >= 1

    if platform.mode == "mock":
        events = platform.get_stream_events()
        assert len(events) == 1
        data = events[0]["data"]
        assert data["provider"] == "manual"
        assert data["model"] == "manual-import"
        assert data["turns"][0]["role"] == "user"
        assert platform.get_redis_branch_version(ws_id, br_id) == 2

    ws_conn.close()
    sse_conn.close()


@pytest.mark.tier3
def test_p21_oauth_redirect_provisioning_and_web_dashboard_load(
    platform: PlatformAdapter,
) -> None:
    """P21 (F6 + F7 + F12): Unauthenticated web redirect -> OAuth login/callback with safe redirect -> provisioned web dashboard load."""
    anon_conflicts = platform.web_get(None, "/conflicts")
    assert anon_conflicts.status_code in (302, 307, 200)
    if anon_conflicts.status_code in (302, 307):
        assert "/login" in anon_conflicts.headers.get("location", "")

    login_handle = f"p21-dev-{uuid.uuid4().hex[:6]}"
    reg = platform.register_github_user(login=login_handle, name="P21 Developer")

    # Drive OAuth manually using actor_factory-compatible client or login_via_oauth with redirect
    actor = platform.login_via_oauth(
        login=login_handle,
        name="P21 Developer",
        github_id=reg["id"],
        redirect="/conflicts",
    )

    # Verify raw cookie/redirect behavior directly via anonymous client + fresh OAuth login
    login_resp = platform.request(
        None, "GET", "/auth/github/login", params={"redirect": "/conflicts"}
    )
    assert login_resp.status_code == 302
    oauth_state_cookie = assert_httponly_cookie(login_resp, "sync_oauth_state")
    qs = urllib.parse.parse_qs(urllib.parse.urlparse(login_resp.headers["location"]).query)
    assert qs["state"][0] == oauth_state_cookie

    dash = platform.web_get(actor, "/")
    conflicts_page = platform.web_get(actor, "/conflicts")
    assert dash.status_code == 200
    assert conflicts_page.status_code == 200
    if platform.mode == "mock":
        assert f"data-user='{login_handle}'" in dash.text
        assert "data-role='admin'" in dash.text
        assert "data-route='/conflicts'" in conflicts_page.text


@pytest.mark.tier3
def test_p22_api_token_and_byok_multi_provider_rotation(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """P22 (F11 + F21): Multi-provider BYOK keys coexist, rotate/delete independently, and pair with API token /v1/* proxy."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]

    for prov in ("openai", "anthropic", "gemini"):
        r = platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": prov, "api_key": SAMPLE_BYOK_KEYS[prov]},
        )
        assert r.status_code == 200, r.text

    tok = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "multi-prov", "ttl_hours": 24},
    ).json()

    for model in ("gpt-4o-mini", "claude-3-5-sonnet", "gemini-2.0-flash"):
        r = platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {tok['token']}"},
            json={"model": model, "messages": [{"role": "user", "content": "test"}]},
        )
        assert r.status_code == 200, r.text

    # Rotate openai and delete anthropic -> gemini unaffected
    rot = platform.request(
        admin,
        "PUT",
        f"/api/workspaces/{ws_id}/byok",
        json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai_rotated"]},
    )
    assert rot.status_code == 200
    d_ant = platform.request(
        admin, "DELETE", f"/api/workspaces/{ws_id}/byok/anthropic"
    )
    assert d_ant.status_code == 200

    keys = {
        k["provider"]: k["key_hash"]
        for k in platform.request(admin, "GET", f"/api/workspaces/{ws_id}/byok").json()[
            "keys"
        ]
    }
    assert set(keys.keys()) == {"openai", "gemini"}
    assert keys["openai"] == hashlib.sha256(
        SAMPLE_BYOK_KEYS["openai_rotated"].encode("utf-8")
    ).hexdigest()
    assert keys["gemini"] == hashlib.sha256(
        SAMPLE_BYOK_KEYS["gemini"].encode("utf-8")
    ).hexdigest()

    # Revoke token -> all /v1/* calls stop
    assert (
        platform.request(
            admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/{tok['jti']}"
        ).status_code
        == 200
    )
    assert_error_response(
        platform.request(
            None,
            "POST",
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {tok['token']}"},
            json={"model": "gemini-2.0-flash", "messages": [{"role": "user", "content": "no"}]},
        ),
        (401, 403),
    )
