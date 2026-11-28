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
    SAMPLE_INJECTION_PAYLOADS,
    SAMPLE_RFC_DOC,
)


def _evt_type(evt: dict) -> str | None:
    return evt.get("type") or evt.get("event")


@pytest.mark.tier4
def test_s01_cold_start_onboarding_flow(platform: PlatformAdapter) -> None:
    """S1: Cold-start onboarding (OAuth2 -> Workspace -> BYOK -> Token -> Ingest -> Canvas -> Blueprint)."""
    # 1. Anonymous visitor redirected to /login
    anon_home = platform.web_get(None, "/")
    assert anon_home.status_code in (302, 307, 200)
    if anon_home.status_code in (302, 307):
        assert "/login" in anon_home.headers.get("location", "")

    login_page = platform.web_get(None, "/login")
    assert login_page.status_code == 200

    # 2. Complete OAuth2 login -> default workspace + main branch + admin membership
    alice = platform.login_via_oauth(
        login=f"s1-alice-{uuid.uuid4().hex[:6]}",
        name="Alice Lead",
        avatar_url="https://avatars.example.test/alice-lead.png",
    )
    assert alice.session_jwt
    assert_jwt_structure(alice.session_jwt, expected_typ="session", expected_sub=alice.user_id)

    me = platform.request(alice, "GET", "/auth/me").json()
    assert len(me["workspaces"]) == 1
    ws_id = me["workspaces"][0]["id"]
    assert me["workspaces"][0]["role"] == "admin"

    # 3. Settings: BYOK OpenAI setup + API token minting
    assert platform.web_get(alice, "/settings").status_code == 200
    raw_openai = SAMPLE_BYOK_KEYS["openai"]
    byok_put = platform.request(
        alice,
        "PUT",
        f"/api/workspaces/{ws_id}/byok",
        json={"provider": "openai", "api_key": raw_openai},
    )
    assert byok_put.status_code == 200
    byok_list = platform.request(alice, "GET", f"/api/workspaces/{ws_id}/byok").json()
    assert len(byok_list["keys"]) == 1
    assert byok_list["keys"][0]["key_hash"] == hashlib.sha256(raw_openai.encode()).hexdigest()
    assert_no_secret_leak(byok_list, [raw_openai])

    tok_resp = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "alice-ide", "ttl_hours": 720},
    )
    assert tok_resp.status_code == 201
    assert_jwt_structure(
        tok_resp.json()["token"],
        expected_typ="api",
        expected_sub=alice.user_id,
        expected_ws=ws_id,
    )

    # 4. Ingest design doc while WS listener watches live events
    assert platform.web_get(alice, "/ingest").status_code == 200
    ws_conn = platform.open_ws(alice, ws_id, branch="main")
    assert_ws_event(ws_conn.recv(timeout=1.0), "PRESENCE_STATE")

    ingest_resp = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_id}/ingest",
        json={
            "branch": "main",
            "title": "Initial Platform Design",
            "source_type": "design_doc",
            "content": SAMPLE_DESIGN_DOC,
        },
    )
    assert ingest_resp.status_code == 202
    assert ingest_resp.json()["accepted"] is True

    inv = ws_conn.recv_until(lambda e: _evt_type(e) == "BRANCH_CACHE_INVALIDATED")
    mut = ws_conn.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert inv["mutation_version"] == mut["mutation_version"] == 2

    # 5. Canvas load, node metadata inspection, and Blueprint export
    assert platform.web_get(alice, "/").status_code == 200
    graph_resp = platform.request(
        alice, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    )
    assert graph_resp.status_code == 200
    graph = graph_resp.json()
    assert_graph_snapshot_schema(graph)
    assert graph["mutation_version"] == 2
    assert {"Component", "Decision", "Constraint", "Task"} <= {
        n["node_type"] for n in graph["nodes"]
    }
    assert graph["commits"][0]["mutation_version"] == 2
    auth_node = next(n for n in graph["nodes"] if n["id"] == "authservice")
    assert "Ed25519" in auth_node["description"]

    bp_resp = platform.request(
        alice, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
    )
    assert bp_resp.status_code == 200
    bp_md = bp_resp.json()["markdown"]
    assert "# Workspace Context Blueprint" in bp_md
    assert "AuthService" in bp_md
    assert "MaxRetries" in bp_md
    ws_conn.close()


@pytest.mark.tier4
def test_s02_multi_user_realtime_collaboration_presence_and_branch_isolation(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """S2: Multi-user real-time collaboration (<5ms presence, live cursors, node focus, filter/branch isolation)."""
    alice = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    bob = actor_factory(
        login=f"s2-bob-{uuid.uuid4().hex[:5]}",
        name="Bob Viewer",
        role="viewer",
        workspace_id=ws_id,
    )

    # 1. Both connect to (ws, main)
    ws_alice = platform.open_ws(alice, ws_id, branch="main")
    state_alice = ws_alice.recv(timeout=1.0)
    assert_ws_event(state_alice, "PRESENCE_STATE")
    assert len(state_alice["users"]) == 1

    ws_bob = platform.open_ws(bob, ws_id, branch="main")
    state_bob = ws_bob.recv(timeout=1.0)
    assert_ws_event(state_bob, "PRESENCE_STATE")
    assert {u["user_id"] for u in state_bob["users"]} == {alice.user_id, bob.user_id}
    join_evt = ws_alice.recv_until(lambda e: _evt_type(e) == "PRESENCE_JOIN")
    assert join_evt["user_id"] == bob.user_id

    # 2. Alice moves cursor & focuses AuthService -> Bob sees cursor in <5ms
    t0 = time.perf_counter()
    ws_alice.send_json(
        {
            "type": "CURSOR_MOVE",
            "x": 420.0,
            "y": 195.5,
            "focused_node_id": "authservice",
        }
    )
    cursor_evt = ws_bob.recv_until(lambda e: _evt_type(e) == "CURSOR_MOVE")
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert_latency_under_ms(elapsed_ms, max_ms=5.0 if platform.mode == "mock" else 25.0)
    assert cursor_evt["user_id"] == alice.user_id
    assert cursor_evt["focused_node_id"] == "authservice"

    # 3. Ingest design doc on main; Bob filters Components & searches "auth"
    assert (
        platform.request(
            alice,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Design",
                "source_type": "design_doc",
                "content": SAMPLE_DESIGN_DOC,
            },
        ).status_code
        == 202
    )
    assert _evt_type(ws_bob.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")) == "MUTATION_COMMITTED"

    main_graph = platform.request(
        bob, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    ).json()
    filtered = [
        n
        for n in main_graph["nodes"]
        if n["node_type"] == "Component" and "auth" in n["name"].lower()
    ]
    assert any(n["id"] == "authservice" for n in filtered)

    # 4. Alice creates feat-stripe, switches WS room -> Bob sees PRESENCE_LEAVE, branches stay isolated
    br_resp = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_id}/branches",
        json={"name": "feat-stripe"},
    )
    assert br_resp.status_code == 201

    ws_alice.close()
    leave_evt = ws_bob.recv_until(lambda e: _evt_type(e) == "PRESENCE_LEAVE")
    assert leave_evt["user_id"] == alice.user_id

    ws_alice_feat = platform.open_ws(alice, ws_id, branch="feat-stripe")
    assert_ws_event(ws_alice_feat.recv(timeout=1.0), "PRESENCE_STATE")

    assert (
        platform.request(
            alice,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "feat-stripe",
                "title": "Stripe RFC",
                "source_type": "rfc",
                "content": SAMPLE_RFC_DOC,
            },
        ).status_code
        == 202
    )
    assert (
        ws_alice_feat.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")[
            "mutation_version"
        ]
        == 2
    )
    assert not any(
        _evt_type(e) == "MUTATION_COMMITTED" for e in ws_bob.drain(timeout=0.05)
    )

    feat_graph = platform.request(
        alice, "GET", f"/api/workspaces/{ws_id}/branches/feat-stripe/graph"
    ).json()
    assert any(n["id"] == "stripewebhook" for n in feat_graph["nodes"])
    main_graph_after = platform.request(
        bob, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    ).json()
    assert not any(n["id"] == "stripewebhook" for n in main_graph_after["nodes"])

    ws_bob.close()
    ws_alice_feat.close()


@pytest.mark.tier4
def test_s03_conflict_lifecycle_stale_drift_rbac_and_double_approve_409(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """S3: Conflict lifecycle (divergent RFC -> stale version drift -> viewer/contributor denial -> admin approve/reject -> double-approve 409)."""
    alice = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    carol = actor_factory(role="contributor", workspace_id=ws_id)
    bob = actor_factory(role="viewer", workspace_id=ws_id)

    # 1. Carol ingests baseline doc (v2)
    assert (
        platform.request(
            carol,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Baseline",
                "source_type": "design_doc",
                "content": SAMPLE_DESIGN_DOC,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, carol, ws_id, branch="main", prev_version=1, prev_conflicts=0)

    # 2. Carol ingests divergent constraint contradiction + dependency cycle (v3, base_version=3)
    divergent_rfc = f"{SAMPLE_CONSTRAINT_CONTRADICTION_DOC}\n{SAMPLE_CYCLE_DOC}"
    assert (
        platform.request(
            carol,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Divergent RFC",
                "source_type": "rfc",
                "content": divergent_rfc,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, carol, ws_id, branch="main", prev_version=2, prev_conflicts=0)

    # 3. Clean commit bumps branch to v4 (causing 1 version drift)
    assert (
        platform.request(
            carol,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Clean Stripe RFC",
                "source_type": "rfc",
                "content": SAMPLE_RFC_DOC,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, carol, ws_id, branch="main", prev_version=3, prev_conflicts=2)

    # 4. Carol & Bob inspect conflicts (stale base_version=3 < 4), denied approve/reject
    conflicts_resp = platform.request(
        carol, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
    )
    assert conflicts_resp.status_code == 200
    conflicts = conflicts_resp.json()["conflicts"]
    assert len(conflicts) == 2
    for c in conflicts:
        assert_conflict_schema(c)
        assert c["base_version"] == 3

    graph_v4 = platform.request(
        carol, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    ).json()
    assert graph_v4["mutation_version"] == 4
    assert graph_v4["pending_conflicts_count"] == 2

    contradiction = next(
        c for c in conflicts if c["conflict_type"] == "constraint_contradiction"
    )
    cycle = next(c for c in conflicts if c["conflict_type"] == "dependency_cycle")

    for non_admin in (bob, carol):
        assert_error_response(
            platform.request(
                non_admin,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{contradiction['id']}/approve",
            ),
            403,
        )
        assert_error_response(
            platform.request(
                non_admin,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{cycle['id']}/reject",
            ),
            403,
        )

    # 5. Alice approves contradiction (versions_behind == 1, WS MUTATION_COMMITTED) and rejects cycle
    ws_carol = platform.open_ws(carol, ws_id, branch="main")
    assert_ws_event(ws_carol.recv(timeout=1.0), "PRESENCE_STATE")

    app_resp = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/conflicts/{contradiction['id']}/approve",
    )
    assert app_resp.status_code == 200, app_resp.text
    app_data = app_resp.json()
    assert app_data["versions_behind"] == 1
    assert app_data["mutation_version"] == 5

    mut_evt = ws_carol.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert mut_evt["mutation_version"] == 5

    rej_resp = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/conflicts/{cycle['id']}/reject",
    )
    assert rej_resp.status_code == 200
    assert rej_resp.json() == {"rejected": True, "conflict_id": cycle["id"]}

    # 6. Double-approve returns 409 Conflict
    dup_resp = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/conflicts/{contradiction['id']}/approve",
    )
    assert_error_response(dup_resp, 409)

    final_graph = platform.request(
        alice, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    ).json()
    assert final_graph["pending_conflicts_count"] == 0
    assert not any(
        e["source"] == "postgresdb" and e["target"] == "auth-service"
        for e in final_graph["edges"]
    )
    ws_carol.close()


@pytest.mark.tier4
def test_s04_queen_graphrag_and_semantic_cache_invalidation(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """S4: Queen GraphRAG & semantic cache invalidation across ingestion bump."""
    ws_id = seeded_workspace["workspace_id"]
    br_id = seeded_workspace["branch_id"]
    carol = actor_factory(role="contributor", workspace_id=ws_id)
    bob = actor_factory(role="viewer", workspace_id=ws_id)

    assert (
        platform.request(
            carol,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Stripe RFC",
                "source_type": "rfc",
                "content": SAMPLE_RFC_DOC,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, carol, ws_id, branch="main", prev_version=1, prev_conflicts=0)
    platform.seed_conflict(
        ws_id,
        br_id,
        conflict_type="slug_collision",
        entity_ids=["paymentgateway"],
        existing={
            "node_type": "Component",
            "name": "PaymentGateway",
            "description": "Coordinates billing mutations",
        },
        proposed={
            "has_meaningful_context": True,
            "nodes": [
                {
                    "id": "paymentgateway",
                    "node_type": "Component",
                    "name": "PaymentGateway",
                    "description": "Multi-PSP billing orchestrator",
                }
            ],
            "edges": [],
        },
    )

    q_text = "What constraints apply to PaymentGateway?"
    q1 = platform.request(
        bob,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/queen",
        json={"query": q_text, "synthesize": True},
    )
    assert q1.status_code == 200, q1.text
    d1 = q1.json()
    assert d1["cache_hit"] is False
    assert d1["mutation_version"] == 2
    assert len(d1["conflicts"]) == 1
    assert "PaymentGateway" in d1["context"]

    # Repeat query hits semantic cache at v2
    q2 = platform.request(
        bob,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/queen",
        json={"query": q_text, "synthesize": True},
    )
    assert q2.status_code == 200
    assert q2.json()["cache_hit"] is True
    assert q2.json()["mutation_version"] == 2

    # Carol ingests new constraint -> bumps to v3 and emits BRANCH_CACHE_INVALIDATED
    ws_bob = platform.open_ws(bob, ws_id, branch="main")
    assert_ws_event(ws_bob.recv(timeout=1.0), "PRESENCE_STATE")

    assert (
        platform.request(
            carol,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Payment Constraint",
                "source_type": "rfc",
                "content": "[Constraint] PaymentIdempotency: PaymentGateway must enforce 24h idempotency window",
            },
        ).status_code
        == 202
    )
    inv = ws_bob.recv_until(lambda e: _evt_type(e) == "BRANCH_CACHE_INVALIDATED")
    assert inv["mutation_version"] == 3
    wait_for_ingest_settled(platform, carol, ws_id, branch="main", prev_version=2, prev_conflicts=1)

    q3 = platform.request(
        bob,
        "POST",
        f"/api/workspaces/{ws_id}/branches/main/queen",
        json={"query": q_text, "synthesize": True},
    )
    assert q3.status_code == 200
    d3 = q3.json()
    assert d3["cache_hit"] is False
    assert d3["mutation_version"] == 3
    assert "PaymentIdempotency" in d3["context"]
    ws_bob.close()


@pytest.mark.tier4
def test_s05_byok_vault_rotation_api_token_lifecycle_and_v1_boundary(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """S5: BYOK Vault KMS key rotation + API token mint/use/revoke + session vs API token boundary on /v1/*."""
    alice = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    key1 = SAMPLE_BYOK_KEYS["openai"]
    key2 = SAMPLE_BYOK_KEYS["openai_rotated"]

    # 1. Store key 1 and mint token T1
    r_put1 = platform.request(
        alice,
        "PUT",
        f"/api/workspaces/{ws_id}/byok",
        json={"provider": "openai", "api_key": key1},
    )
    assert r_put1.status_code == 200
    h1 = hashlib.sha256(key1.encode()).hexdigest()
    assert r_put1.json()["key_hash"] == h1

    t1 = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "ide-token", "ttl_hours": 48},
    ).json()

    # 2. /v1/chat/completions succeeds with Bearer T1, fails 401 with session JWT
    p1 = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {t1['token']}"},
        json={"model": "gpt-4o", "messages": [{"role": "user", "content": "hello"}]},
    )
    assert p1.status_code == 200

    assert alice.session_jwt
    p_sess = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {alice.session_jwt}"},
        json={"model": "gpt-4o", "messages": [{"role": "user", "content": "hello"}]},
    )
    assert_error_response(p_sess, 401)

    if platform.mode == "mock":
        nonce1 = platform.get_byok_db_record(ws_id, "openai")["key_nonce"]
        assert platform.get_upstream_captures()[-1]["decrypted_key_sha256"] == h1

    # 3. Rotate BYOK key -> verify hash/nonce rotation and proxy uses key 2
    r_put2 = platform.request(
        alice,
        "PUT",
        f"/api/workspaces/{ws_id}/byok",
        json={"provider": "openai", "api_key": key2},
    )
    assert r_put2.status_code == 200
    h2 = hashlib.sha256(key2.encode()).hexdigest()
    assert r_put2.json()["key_hash"] == h2

    p2 = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {t1['token']}"},
        json={"model": "gpt-4o", "messages": [{"role": "user", "content": "rotated"}]},
    )
    assert p2.status_code == 200

    if platform.mode == "mock":
        nonce2 = platform.get_byok_db_record(ws_id, "openai")["key_nonce"]
        assert nonce2 != nonce1
        assert platform.get_upstream_captures()[-1]["decrypted_key_sha256"] == h2
        logs = "\n".join(platform.get_sanitized_logs())
        assert_no_secret_leak(logs, [key1, key2, t1["token"]])

    # 4. Revoke T1 -> immediate rejection on /v1/*
    rev = platform.request(
        alice, "DELETE", f"/api/workspaces/{ws_id}/tokens/{t1['jti']}"
    )
    assert rev.status_code == 200
    p3 = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {t1['token']}"},
        json={"model": "gpt-4o", "messages": [{"role": "user", "content": "revoked"}]},
    )
    assert_error_response(p3, (401, 403))


@pytest.mark.tier4
def test_s06_multi_tenant_and_injection_isolation_adversarial(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """S6: Multi-tenant & injection isolation under adversarial requests (wsA vs wsB, spoofed headers, Cypher/SQL injection, forged JWT)."""
    alice = seeded_workspace["admin"]
    ws_a = seeded_workspace["workspace_id"]
    br_a = seeded_workspace["branch_id"]

    # Seed private data in wsA
    assert (
        platform.request(
            alice,
            "POST",
            f"/api/workspaces/{ws_a}/ingest",
            json={
                "branch": "main",
                "title": "Tenant A Secret Architecture",
                "source_type": "design_doc",
                "content": SAMPLE_DESIGN_DOC,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, alice, ws_a, branch="main", prev_version=1, prev_conflicts=0)
    conflict_a = platform.seed_conflict(ws_a, br_a)
    assert (
        platform.request(
            alice,
            "PUT",
            f"/api/workspaces/{ws_a}/byok",
            json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
        ).status_code
        == 200
    )
    tok_a = platform.request(
        alice,
        "POST",
        f"/api/workspaces/{ws_a}/tokens",
        json={"name": "tenant-a-tok", "ttl_hours": 10},
    ).json()

    # Mallory is admin of wsB (completely separate tenant)
    mallory = actor_factory(login=f"mallory-{uuid.uuid4().hex[:6]}")
    ws_b = platform.request(mallory, "GET", "/api/workspaces").json()["workspaces"][0]["id"]
    assert ws_b != ws_a
    tok_b = platform.request(
        mallory,
        "POST",
        f"/api/workspaces/{ws_b}/tokens",
        json={"name": "tenant-b-tok", "ttl_hours": 10},
    ).json()

    # Cross-tenant REST attacks -> all 403
    for method, path in (
        ("GET", f"/api/workspaces/{ws_a}/branches/main/graph"),
        (
            "POST",
            f"/api/workspaces/{ws_a}/branches/main/conflicts/{conflict_a['id']}/approve",
        ),
        ("GET", f"/api/workspaces/{ws_a}/byok"),
        ("DELETE", f"/api/workspaces/{ws_a}/tokens/{tok_a['jti']}"),
    ):
        assert_error_response(platform.request(mallory, method, path), 403)

    # Cross-tenant WS handshake -> 403
    with pytest.raises(WSHandshakeError) as exc_ws:
        platform.open_ws(mallory, ws_a, branch="main")
    assert exc_ws.value.status_code == 403

    # Cross-tenant X-Workspace-Id spoof with wsB API token -> 403
    spoof_v1 = platform.request(
        None,
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {tok_b['token']}", "X-Workspace-Id": ws_a},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "steal"}]},
    )
    assert_error_response(spoof_v1, 403)

    # Forged JWTs (alg:none, HS256 key-confusion, wrong_key, expired, malformed) -> all 401
    for kind in ("none", "hs256_key_confusion", "wrong_key", "expired", "malformed"):
        forged = platform.mint_forged_jwt(kind, sub=alice.user_id, typ="session")
        assert_error_response(
            platform.request(
                None,
                "GET",
                f"/api/workspaces/{ws_a}/branches/main/graph",
                headers={"Authorization": f"Bearer {forged}"},
            ),
            401,
        )

    # Injection payloads via Manual Ingestion on wsB -> safely handled, wsA untouched
    for payload in SAMPLE_INJECTION_PAYLOADS:
        ing = platform.request(
            mallory,
            "POST",
            f"/api/workspaces/{ws_b}/ingest",
            json={
                "branch": "main",
                "title": payload,
                "source_type": "transcript",
                "content": payload,
            },
        )
        assert ing.status_code in (202, 400)

    ws_a_graph = platform.request(
        alice, "GET", f"/api/workspaces/{ws_a}/branches/main/graph"
    ).json()
    assert any(n["id"] == "authservice" for n in ws_a_graph["nodes"])


@pytest.mark.tier4
def test_s07_ws_and_sse_parity_plus_offline_reconnect_convergence(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """S7: WS + SSE parity & offline reconnect convergence."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    viewer = actor_factory(role="viewer", workspace_id=ws_id)

    ws_client = platform.open_ws(admin, ws_id, branch="main")
    sse_client = platform.open_sse(viewer, ws_id, branch="main")
    ws_client.drain(timeout=0.05)
    sse_client.drain(timeout=0.05)

    # Mutation 1 while both online
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Design M1",
                "source_type": "design_doc",
                "content": SAMPLE_DESIGN_DOC,
            },
        ).status_code
        == 202
    )
    ws_m1 = ws_client.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    sse_m1 = sse_client.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert ws_m1["mutation_version"] == sse_m1["mutation_version"] == 2

    # SSE client goes offline; Mutation 2 commits
    sse_client.close()
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "RFC M2",
                "source_type": "rfc",
                "content": SAMPLE_RFC_DOC,
            },
        ).status_code
        == 202
    )
    ws_m2 = ws_client.recv_until(lambda e: _evt_type(e) == "MUTATION_COMMITTED")
    assert ws_m2["mutation_version"] == 3

    # SSE client reconnects and fetches /graph -> converges to v3
    sse_reconnected = platform.open_sse(viewer, ws_id, branch="main")
    assert_ws_event(sse_reconnected.recv(timeout=1.0), "PRESENCE_STATE")
    converged = platform.request(
        viewer, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    ).json()
    assert converged["mutation_version"] == 3
    node_ids = {n["id"] for n in converged["nodes"]}
    assert {"authservice", "stripewebhook", "paymentgateway"} <= node_ids

    ws_client.close()
    sse_reconnected.close()


@pytest.mark.tier4
def test_s08_full_rbac_role_matrix_sweep(
    platform: PlatformAdapter, seeded_workspace: dict, actor_factory
) -> None:
    """S8: Full RBAC role matrix sweep (viewer vs contributor vs admin across all REST/WS/SSE routes)."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]
    br_id = seeded_workspace["branch_id"]
    viewer = actor_factory(role="viewer", workspace_id=ws_id)
    contrib = actor_factory(role="contributor", workspace_id=ws_id)

    c_app = platform.seed_conflict(ws_id, br_id)
    c_rej = platform.seed_conflict(ws_id, br_id, entity_ids=["paymentgateway"])
    assert (
        platform.request(
            admin,
            "PUT",
            f"/api/workspaces/{ws_id}/byok",
            json={"provider": "openai", "api_key": SAMPLE_BYOK_KEYS["openai"]},
        ).status_code
        == 200
    )
    tok = platform.request(
        admin,
        "POST",
        f"/api/workspaces/{ws_id}/tokens",
        json={"name": "matrix-tok", "ttl_hours": 10},
    ).json()

    # Viewer routes allowed for all 3 roles
    for actor in (viewer, contrib, admin):
        assert (
            platform.request(actor, "GET", f"/api/workspaces/{ws_id}/branches").status_code
            == 200
        )
        assert (
            platform.request(
                actor, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
            ).status_code
            == 200
        )
        assert (
            platform.request(
                actor, "GET", f"/api/workspaces/{ws_id}/branches/main/conflicts"
            ).status_code
            == 200
        )
        assert (
            platform.request(
                actor,
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/queen",
                json={"query": "status", "synthesize": False},
            ).status_code
            == 200
        )
        assert (
            platform.request(
                actor, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
            ).status_code
            == 200
        )
        ws = platform.open_ws(actor, ws_id, branch="main")
        assert_ws_event(ws.recv(timeout=1.0), "PRESENCE_STATE")
        ws.close()
        sse = platform.open_sse(actor, ws_id, branch="main")
        sse.close()

    # Contributor+ routes: viewer -> 403, contributor & admin -> 201/202
    assert_error_response(
        platform.request(
            viewer, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "v-br"}
        ),
        403,
    )
    assert_error_response(
        platform.request(
            viewer,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={"branch": "main", "source_type": "rfc", "content": SAMPLE_RFC_DOC},
        ),
        403,
    )
    assert (
        platform.request(
            contrib, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "c-br"}
        ).status_code
        == 201
    )
    assert (
        platform.request(
            contrib,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={"branch": "c-br", "source_type": "rfc", "content": SAMPLE_RFC_DOC},
        ).status_code
        == 202
    )

    # Admin-only routes: viewer & contributor -> 403
    for actor in (viewer, contrib):
        for method, path, body in (
            (
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{c_app['id']}/approve",
                None,
            ),
            (
                "POST",
                f"/api/workspaces/{ws_id}/branches/main/conflicts/{c_rej['id']}/reject",
                None,
            ),
            ("GET", f"/api/workspaces/{ws_id}/byok", None),
            (
                "PUT",
                f"/api/workspaces/{ws_id}/byok",
                {"provider": "gemini", "api_key": SAMPLE_BYOK_KEYS["gemini"]},
            ),
            ("DELETE", f"/api/workspaces/{ws_id}/byok/openai", None),
            ("GET", f"/api/workspaces/{ws_id}/tokens", None),
            (
                "POST",
                f"/api/workspaces/{ws_id}/tokens",
                {"name": "denied", "ttl_hours": 5},
            ),
            ("DELETE", f"/api/workspaces/{ws_id}/tokens/{tok['jti']}", None),
        ):
            assert_error_response(platform.request(actor, method, path, json=body), 403)

    # Admin succeeds on all admin routes
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/conflicts/{c_app['id']}/approve",
        ).status_code
        == 200
    )
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches/main/conflicts/{c_rej['id']}/reject",
        ).status_code
        == 200
    )
    assert platform.request(admin, "GET", f"/api/workspaces/{ws_id}/byok").status_code == 200
    assert (
        platform.request(
            admin, "DELETE", f"/api/workspaces/{ws_id}/byok/openai"
        ).status_code
        == 200
    )
    assert platform.request(admin, "GET", f"/api/workspaces/{ws_id}/tokens").status_code == 200
    assert (
        platform.request(
            admin, "DELETE", f"/api/workspaces/{ws_id}/tokens/{tok['jti']}"
        ).status_code
        == 200
    )


@pytest.mark.tier4
def test_s09_repeat_oauth_profile_update_safe_redirect_expiry_and_logout(
    platform: PlatformAdapter,
) -> None:
    """S9: Repeat OAuth2 profile update, safe redirect preservation, session expiry & logout flow."""
    # 1. Unsafe open-redirect payloads sanitized to /
    for evil in ("https://evil.example/phish", "//evil.example/steal"):
        r_login = platform.request(None, "GET", "/auth/github/login", params={"redirect": evil})
        assert r_login.status_code == 302
        state_cookie = assert_httponly_cookie(r_login, "sync_oauth_state")
        assert state_cookie
        assert "evil.example" not in r_login.headers["location"]

    # 2. Safe relative redirect & profile update across repeat logins
    gh_id = 882200 + int(uuid.uuid4().hex[:4], 16)
    login_name = f"s9-user-{uuid.uuid4().hex[:5]}"
    first = platform.login_via_oauth(
        login=login_name,
        name="Initial Name",
        avatar_url="https://avatars.example.test/v1.png",
        github_id=gh_id,
        redirect="/ingest",
    )
    ws_first = platform.request(first, "GET", "/api/workspaces").json()["workspaces"]
    assert len(ws_first) == 1

    second = platform.login_via_oauth(
        login=login_name,
        name="Updated Name",
        avatar_url="https://avatars.example.test/v2.png",
        github_id=gh_id,
        redirect="/settings",
    )
    me2 = platform.request(second, "GET", "/auth/me").json()
    assert me2["user"]["id"] == first.user_id
    assert me2["user"]["name"] == "Updated Name"
    assert me2["user"]["avatar_url"] == "https://avatars.example.test/v2.png"
    assert len(me2["workspaces"]) == 1

    # 3. Expired session JWT returns 401
    expired_jwt = platform.mint_forged_jwt("expired", sub=second.user_id, typ="session")
    assert_error_response(
        platform.request(
            None, "GET", "/auth/me", headers={"Authorization": f"Bearer {expired_jwt}"}
        ),
        401,
    )

    # 4. Logout clears sync_session cookie -> subsequent /auth/me returns 401
    logout_resp = platform.request(second, "POST", "/auth/logout")
    assert logout_resp.status_code == 200
    assert logout_resp.json() == {"ok": True}
    assert_cookie_cleared(logout_resp, "sync_session")
    assert_error_response(platform.request(second, "GET", "/auth/me"), 401)


@pytest.mark.tier4
def test_s10_multi_branch_switching_large_graph_filtering_and_search(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """S10: Multi-branch workspace switching, rapid branch toggles, filtering & search on large graph."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]

    assert (
        platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat-alpha"}
        ).status_code
        == 201
    )
    assert (
        platform.request(
            admin, "POST", f"/api/workspaces/{ws_id}/branches", json={"name": "feat-beta"}
        ).status_code
        == 201
    )

    # Build large graph (56 typed nodes + 40 edges) on feat-alpha
    lines: list[str] = []
    for i in range(20):
        lines.append(f"[Component] CompNode{i}: Microservice component alpha-{i} for routing")
    for i in range(12):
        lines.append(f"[Decision] DecNode{i}: Architectural decision beta-{i} for caching")
    for i in range(12):
        lines.append(f"[Constraint] ConstNode{i}: Operational constraint gamma-{i} latency SLA")
    for i in range(12):
        lines.append(f"[Task] TaskNode{i}: Implementation task delta-{i} rollout")
    for i in range(19):
        lines.append(f"(compnode{i})-[DEPENDS_ON]->(compnode{i + 1})")
    for i in range(11):
        lines.append(f"(compnode{i})-[DECIDED_IN]->(decnode{i})")
    for i in range(10):
        lines.append(f"(compnode{i})-[CONSTRAINED_BY]->(constnode{i})")

    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "feat-alpha",
                "title": "Large Graph Import",
                "source_type": "design_doc",
                "content": "\n".join(lines),
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, admin, ws_id, branch="feat-alpha", prev_version=1, prev_conflicts=0)
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "feat-beta",
                "title": "Beta RFC",
                "source_type": "rfc",
                "content": SAMPLE_RFC_DOC,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, admin, ws_id, branch="feat-beta", prev_version=1, prev_conflicts=0)

    # Rapid multi-branch read checks ensure no cross-branch bleed
    snap_main = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    ).json()
    snap_beta = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/feat-beta/graph"
    ).json()
    snap_alpha = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/feat-alpha/graph"
    ).json()

    assert len(snap_main["nodes"]) == 0
    assert snap_beta["branch_name"] == "feat-beta"
    assert any(n["id"] == "stripewebhook" for n in snap_beta["nodes"])

    assert snap_alpha["branch_name"] == "feat-alpha"
    assert len(snap_alpha["nodes"]) >= 56
    assert len(snap_alpha["edges"]) >= 40
    counts = Counter(n["node_type"] for n in snap_alpha["nodes"])
    assert counts["Component"] == 20
    assert counts["Decision"] == 12
    assert counts["Constraint"] == 12
    assert counts["Task"] == 12

    # Literal search (including regex metacharacters) + type filtering
    literal_q = "[alpha].*("
    assert (
        [
            n
            for n in snap_alpha["nodes"]
            if literal_q in n["name"].lower() or literal_q in n["description"].lower()
        ]
        == []
    )
    matched_comp = [
        n
        for n in snap_alpha["nodes"]
        if n["node_type"] == "Constraint" and "gamma-5" in n["description"].lower()
    ]
    assert [n["id"] for n in matched_comp] == ["constnode5"]


@pytest.mark.tier4
def test_s11_multi_branch_isolation_and_blueprint_divergence(
    platform: PlatformAdapter, seeded_workspace: dict
) -> None:
    """S11: Multi-branch isolation (feature branch ingest + blueprint divergence from main)."""
    admin = seeded_workspace["admin"]
    ws_id = seeded_workspace["workspace_id"]

    # 1. Baseline on main
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "main",
                "title": "Main Auth Design",
                "source_type": "design_doc",
                "content": SAMPLE_DESIGN_DOC,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, admin, ws_id, branch="main", prev_version=1, prev_conflicts=0)

    # 2. Create feat-billing and ingest Stripe RFC
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/branches",
            json={"name": "feat-billing"},
        ).status_code
        == 201
    )
    assert (
        platform.request(
            admin,
            "POST",
            f"/api/workspaces/{ws_id}/ingest",
            json={
                "branch": "feat-billing",
                "title": "Billing RFC",
                "source_type": "rfc",
                "content": SAMPLE_RFC_DOC,
            },
        ).status_code
        == 202
    )
    wait_for_ingest_settled(platform, admin, ws_id, branch="feat-billing", prev_version=1, prev_conflicts=0)

    # 3. Verify complete divergence of graphs and exported Markdown blueprints
    main_graph = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/graph"
    ).json()
    feat_graph = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/feat-billing/graph"
    ).json()

    main_ids = {n["id"] for n in main_graph["nodes"]}
    feat_ids = {n["id"] for n in feat_graph["nodes"]}
    assert "authservice" in main_ids
    assert "stripewebhook" not in main_ids
    assert {"stripewebhook", "paymentgateway", "stripeidempotency"} <= feat_ids
    assert "authservice" not in feat_ids

    bp_main = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/main/blueprint"
    ).json()
    bp_feat = platform.request(
        admin, "GET", f"/api/workspaces/{ws_id}/branches/feat-billing/blueprint"
    ).json()

    assert bp_main["branch_name"] == "main"
    assert "AuthService" in bp_main["markdown"]
    assert "StripeWebhook" not in bp_main["markdown"]

    assert bp_feat["branch_name"] == "feat-billing"
    assert "StripeWebhook" in bp_feat["markdown"]
    assert "AuthService" not in bp_feat["markdown"]
