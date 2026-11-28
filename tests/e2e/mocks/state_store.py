from __future__ import annotations

import math
import re
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

from .ws_hub_double import WSHubDouble

ROLE_LEVELS: dict[str, int] = {
    "viewer": 1,
    "contributor": 2,
    "admin": 3,
}

NODE_TYPES = ("Component", "Decision", "Constraint", "Task")
EDGE_TYPES = ("DEPENDS_ON", "MODIFIES", "CONSTRAINED_BY", "DECIDED_IN", "BLOCKS")

TRIVIAL_RE = re.compile(
    r"^(hi|hello|hey|good (morning|afternoon|evening)|howdy|greetings|"
    r"thanks|thank you|thx|many thanks|ok|okay|sure|yes|yeah|yep|no|nope|got it|sounds good|understood|"
    r"you('re| are) welcome|happy to help|glad to hear|no problem|anytime|great|done|"
    r"sorry|my mistake|apologies|never mind|nevermind)\b",
    re.IGNORECASE,
)

ARCH_MARKERS_RE = re.compile(
    r"\b(component|decision|constraint|task|architecture|database|storage|"
    r"postgresql|postgres|apache age|cypher|redis|kafka|vault|kms|dek|kek|"
    r"aes-256-gcm|graphql|grpc|pgvector|mutation_version|oauth|oauth2|jwt|ed25519|"
    r"webhook|websocket|sse|schema|migration|endpoint|cache|queue|microservice|"
    r"auth|encryption|rbac|ttl|transaction|sla|stripe|payment|gateway|retries|"
    r"service|api|token|conflict|branch)\b",
    re.IGNORECASE,
)

_TYPED_LINE_RE = re.compile(
    r"^\s*(?:[-*]\s*)?\[?(Component|Decision|Constraint|Task)\]?\s+([A-Za-z0-9_\- ]{2,80}?)\s*:\s*(.+)$",
    re.IGNORECASE,
)
_EDGE_LINE_RE = re.compile(
    r"\(?([A-Za-z0-9_\-]+)\)?\s*-\s*\[(DEPENDS_ON|MODIFIES|CONSTRAINED_BY|DECIDED_IN|BLOCKS)\]\s*->\s*\(?([A-Za-z0-9_\-]+)\)?",
    re.IGNORECASE,
)
_SIMPLE_EDGE_RE = re.compile(
    r"\b([A-Za-z0-9_\-]+)\s+(DEPENDS_ON|MODIFIES|CONSTRAINED_BY|DECIDED_IN|BLOCKS)\s+([A-Za-z0-9_\-]+)\b",
    re.IGNORECASE,
)
_CONTRADICTS_TAG_RE = re.compile(r"\[CONTRADICTS\s+([a-z0-9][a-z0-9\-_]*)\]", re.IGNORECASE)
_NUMBER_RE = re.compile(r"\b\d+\b")


class ConflictNotFoundError(Exception):
    pass


class ConflictAlreadyResolvedError(Exception):
    pass


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _slugify(name: str) -> str:
    slug = re.sub(r"[^a-z0-9\-_]+", "-", name.strip().lower()).strip("-")
    if not slug:
        slug = f"entity-{uuid.uuid4().hex[:8]}"
    return slug[:128]


def _embed_text(text: str, dims: int = 64) -> list[float]:
    vec = [0.0] * dims
    cleaned = re.sub(r"\s+", " ", text.lower().strip())
    if not cleaned:
        return vec
    tokens = re.findall(r"[a-z0-9]+", cleaned)
    for tok in tokens:
        idx = hash(("tok", tok)) % dims
        vec[idx] += 2.0
    for i in range(max(0, len(cleaned) - 2)):
        tri = cleaned[i : i + 3]
        idx = hash(("tri", tri)) % dims
        vec[idx] += 1.0
    norm = math.sqrt(sum(v * v for v in vec))
    if norm > 0:
        vec = [v / norm for v in vec]
    return vec


def _cosine(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b))


def _jaccard_similarity(a: str, b: str) -> float:
    ta = set(re.findall(r"[a-z0-9]+", a.lower()))
    tb = set(re.findall(r"[a-z0-9]+", b.lower()))
    if not ta and not tb:
        return 1.0
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


class StateStore:
    """In-memory transactional state store mirroring PG, AGE, Redis, and Worker pipelines."""

    def __init__(self, ws_hub: WSHubDouble) -> None:
        self._lock = threading.RLock()
        self.ws_hub = ws_hub

        # PG Tables
        self.users: dict[str, dict[str, Any]] = {}
        self.users_by_github_id: dict[int, str] = {}
        self.users_by_login: dict[str, str] = {}

        self.workspaces: dict[str, dict[str, Any]] = {}
        self.branches: dict[str, dict[str, Any]] = {}
        self.workspace_members: dict[tuple[str, str], dict[str, Any]] = {}
        self.api_tokens: dict[str, dict[str, Any]] = {}
        self.token_cache: dict[str, dict[str, Any]] = {}
        self.workspace_provider_keys: dict[tuple[str, str], dict[str, Any]] = {}

        # Graph, commits, conflicts
        self.graph_nodes: dict[tuple[str, str], dict[str, dict[str, Any]]] = defaultdict(dict)
        self.graph_edges: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        self.context_commits: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        self.context_conflicts: dict[str, dict[str, Any]] = {}

        # Redis / Queue / Cache / OAuth state
        self.stream_events: list[dict[str, Any]] = []
        self.idempotency_keys: set[str] = set()
        self.redis_branch_versions: dict[str, int] = {}
        self.queen_semcache: dict[tuple[str, str, int], list[tuple[list[float], dict[str, Any]]]] = defaultdict(list)
        self.oauth_states: dict[str, dict[str, Any]] = {}

        # Faults & captures
        self.faults: dict[str, Any] = {
            "vault_down": False,
            "worker_down": False,
        }
        self.upstream_captures: list[dict[str, Any]] = []

    def clear(self) -> None:
        with self._lock:
            self.users.clear()
            self.users_by_github_id.clear()
            self.users_by_login.clear()
            self.workspaces.clear()
            self.branches.clear()
            self.workspace_members.clear()
            self.api_tokens.clear()
            self.token_cache.clear()
            self.workspace_provider_keys.clear()
            self.graph_nodes.clear()
            self.graph_edges.clear()
            self.context_commits.clear()
            self.context_conflicts.clear()
            self.stream_events.clear()
            self.idempotency_keys.clear()
            self.redis_branch_versions.clear()
            self.queen_semcache.clear()
            self.oauth_states.clear()
            self.faults = {"vault_down": False, "worker_down": False}
            self.upstream_captures.clear()

    # ── User & Workspace Provisioning ──────────────────────────────────────────

    def preseed_user_without_github_id(
        self, login: str, name: str | None = None, avatar_url: str | None = None
    ) -> str:
        with self._lock:
            uid = self.users_by_login.get(login)
            if uid is not None:
                return uid
            uid = str(uuid.uuid4())
            self.users[uid] = {
                "id": uid,
                "github_id": None,
                "login": login,
                "name": name[:255] if name else None,
                "avatar_url": avatar_url,
                "created_at": _now_iso(),
            }
            self.users_by_login[login] = uid
            return uid

    def upsert_oauth_user(
        self,
        github_id: int,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
    ) -> dict[str, Any]:
        clean_name = name[:255] if isinstance(name, str) else name
        clean_avatar = avatar_url or None
        with self._lock:
            uid = self.users_by_github_id.get(github_id)
            if uid is None:
                # Link pre-seeded user matching login with github_id IS NULL
                candidate_uid = self.users_by_login.get(login)
                if candidate_uid is not None and self.users[candidate_uid]["github_id"] is None:
                    uid = candidate_uid

            if uid is None:
                uid = str(uuid.uuid4())
                self.users[uid] = {
                    "id": uid,
                    "github_id": github_id,
                    "login": login,
                    "name": clean_name,
                    "avatar_url": clean_avatar,
                    "created_at": _now_iso(),
                }
            else:
                user = self.users[uid]
                old_login = user["login"]
                if old_login != login:
                    self.users_by_login.pop(old_login, None)
                user["github_id"] = github_id
                user["login"] = login
                user["name"] = clean_name
                user["avatar_url"] = clean_avatar

            self.users_by_github_id[github_id] = uid
            self.users_by_login[login] = uid

            memberships = [
                ws_id
                for (ws_id, member_uid) in self.workspace_members
                if member_uid == uid
            ]
            if not memberships:
                self.create_workspace_locked(f"{login}'s Workspace", uid)

            return dict(self.users[uid])

    def delete_user(self, user_id: str) -> None:
        with self._lock:
            user = self.users.pop(user_id, None)
            if user is not None:
                if user.get("github_id") is not None:
                    self.users_by_github_id.pop(user["github_id"], None)
                self.users_by_login.pop(user["login"], None)
            for key in [k for k in self.workspace_members if k[1] == user_id]:
                self.workspace_members.pop(key, None)

    def create_workspace(self, name: str, owner_user_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
        with self._lock:
            return self.create_workspace_locked(name, owner_user_id)

    def create_workspace_locked(
        self, name: str, owner_user_id: str
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        ws_id = str(uuid.uuid4())
        created = _now_iso()
        age_graph = f"workspace_graph_{ws_id.replace('-', '')}"
        ws = {
            "id": ws_id,
            "name": name,
            "created_at": created,
            "age_graph_name": age_graph,
        }
        self.workspaces[ws_id] = ws
        self.workspace_members[(ws_id, owner_user_id)] = {
            "role": "admin",
            "added_at": created,
        }
        branch = self.create_branch_locked(ws_id, "main")
        return dict(ws), dict(branch)

    def create_branch(self, workspace_id: str, name: str) -> dict[str, Any]:
        with self._lock:
            return self.create_branch_locked(workspace_id, name)

    def create_branch_locked(self, workspace_id: str, name: str) -> dict[str, Any]:
        for br in self.branches.values():
            if br["workspace_id"] == workspace_id and br["name"] == name:
                raise ValueError(f"Branch {name!r} already exists in workspace {workspace_id}")
        br_id = str(uuid.uuid4())
        branch = {
            "id": br_id,
            "workspace_id": workspace_id,
            "name": name,
            "mutation_version": 1,
            "is_active": True,
            "created_at": _now_iso(),
        }
        self.branches[br_id] = branch
        self.redis_branch_versions[f"branch:{workspace_id}:{br_id}:version"] = 1
        return dict(branch)

    def get_user_workspaces(self, user_id: str) -> list[dict[str, Any]]:
        with self._lock:
            out: list[dict[str, Any]] = []
            for (ws_id, uid), mem in self.workspace_members.items():
                if uid == user_id and ws_id in self.workspaces:
                    ws = self.workspaces[ws_id]
                    out.append(
                        {
                            "id": ws["id"],
                            "name": ws["name"],
                            "role": mem["role"],
                            "created_at": ws["created_at"],
                        }
                    )
            return out

    def set_member_role(self, workspace_id: str, user_id: str, role: str | None) -> None:
        with self._lock:
            if role is None:
                self.workspace_members.pop((workspace_id, user_id), None)
            else:
                if role not in ROLE_LEVELS:
                    raise ValueError(f"Invalid role: {role!r}")
                self.workspace_members[(workspace_id, user_id)] = {
                    "role": role,
                    "added_at": _now_iso(),
                }
            # Evict token cache entries for this workspace/user so role changes take immediate effect
            for jti, tok in list(self.api_tokens.items()):
                if tok["workspace_id"] == workspace_id and tok["user_id"] == user_id:
                    self.token_cache.pop(jti, None)

    def get_member_role(self, workspace_id: str, user_id: str) -> str | None:
        with self._lock:
            mem = self.workspace_members.get((workspace_id, user_id))
            return mem["role"] if mem else None

    def resolve_branch(self, workspace_id: str, branch_or_uuid: str) -> dict[str, Any] | None:
        with self._lock:
            target = (branch_or_uuid or "main").strip()
            for br in self.branches.values():
                if (
                    br["workspace_id"] == workspace_id
                    and br["is_active"]
                    and (br["id"] == target or br["name"] == target)
                ):
                    return dict(br)
            return None

    # ── API Tokens ─────────────────────────────────────────────────────────────

    def insert_api_token(
        self, jti: str, workspace_id: str, user_id: str, name: str, expires_at_ts: int
    ) -> dict[str, Any]:
        with self._lock:
            now = _now_iso()
            exp_iso = datetime.fromtimestamp(expires_at_ts, tz=timezone.utc).isoformat()
            rec = {
                "jti": jti,
                "workspace_id": workspace_id,
                "user_id": user_id,
                "name": name,
                "created_at": now,
                "expires_at": exp_iso,
                "revoked_at": None,
            }
            self.api_tokens[jti] = rec
            self.token_cache[jti] = rec
            return dict(rec)

    def list_api_tokens(self, workspace_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "jti": t["jti"],
                    "name": t["name"],
                    "user_id": t["user_id"],
                    "created_at": t["created_at"],
                    "expires_at": t["expires_at"],
                    "revoked_at": t["revoked_at"],
                }
                for t in self.api_tokens.values()
                if t["workspace_id"] == workspace_id
            ]

    def revoke_api_token(self, workspace_id: str, jti: str) -> str:
        """Returns 'revoked', 'already_revoked', or 'not_found'."""
        with self._lock:
            rec = self.api_tokens.get(jti)
            if rec is None or rec["workspace_id"] != workspace_id:
                return "not_found"
            if rec["revoked_at"] is not None:
                return "already_revoked"
            rec["revoked_at"] = _now_iso()
            # Immediate token cache eviction per TEST_INFRA.md §4
            self.token_cache.pop(jti, None)
            return "revoked"

    def check_api_token(self, jti: str, workspace_id: str, user_id: str) -> str | None:
        """Verifies API token is active, unrevoked, and returns member role."""
        with self._lock:
            rec = self.token_cache.get(jti) or self.api_tokens.get(jti)
            if rec is None:
                return None
            if rec["workspace_id"] != workspace_id or rec["user_id"] != user_id:
                return None
            if rec["revoked_at"] is not None:
                return None
            return self.get_member_role(workspace_id, user_id)

    # ── BYOK ───────────────────────────────────────────────────────────────────

    def upsert_byok_key(
        self,
        workspace_id: str,
        provider: str,
        encrypted_dek: str,
        encrypted_key: bytes,
        key_nonce: bytes,
        key_hash: str,
        created_by: str,
    ) -> dict[str, Any]:
        with self._lock:
            now = _now_iso()
            existing = self.workspace_provider_keys.get((workspace_id, provider))
            created_at = existing["created_at"] if existing else now
            rec = {
                "provider": provider,
                "encrypted_dek": encrypted_dek,
                "encrypted_key": bytes(encrypted_key),
                "key_nonce": bytes(key_nonce),
                "key_hash": key_hash,
                "created_by": created_by,
                "created_at": created_at,
                "updated_at": now,
            }
            self.workspace_provider_keys[(workspace_id, provider)] = rec
            return {
                "provider": provider,
                "key_hash": key_hash,
                "updated_at": now,
            }

    def list_byok_keys(self, workspace_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "provider": rec["provider"],
                    "key_hash": rec["key_hash"],
                    "created_by": rec["created_by"],
                    "created_at": rec["created_at"],
                    "updated_at": rec["updated_at"],
                }
                for (ws_id, _), rec in self.workspace_provider_keys.items()
                if ws_id == workspace_id
            ]

    def delete_byok_key(self, workspace_id: str, provider: str) -> bool:
        with self._lock:
            return self.workspace_provider_keys.pop((workspace_id, provider), None) is not None

    def get_byok_db_record(self, workspace_id: str, provider: str) -> dict[str, Any] | None:
        with self._lock:
            rec = self.workspace_provider_keys.get((workspace_id, provider))
            return dict(rec) if rec else None

    # ── Manual Ingestion, Deterministic Extraction & Conflicts ─────────────────

    def enqueue_and_process_stream_event(self, event: dict[str, Any]) -> None:
        with self._lock:
            self.stream_events.append(
                {
                    "stream": "queue:transcripts:completed",
                    "id": f"{int(time.time() * 1000)}-{len(self.stream_events)}",
                    "data": event,
                }
            )
            self._process_stream_event_locked(event)

    def _minimize_turns(self, turns: list[dict[str, Any]]) -> list[dict[str, Any]]:
        kept: list[dict[str, Any]] = []
        for turn in turns:
            role = str(turn.get("role", "user")).lower()
            if role == "system":
                continue
            content = str(turn.get("content", "")).strip()
            if not content:
                continue
            if ARCH_MARKERS_RE.search(content):
                kept.append(turn)
                continue
            if TRIVIAL_RE.match(content[:120]) and len(content.split()) <= 8:
                continue
            kept.append(turn)
        return kept

    def _extract_deterministic(
        self, text: str
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
        nodes: list[dict[str, Any]] = []
        edges: list[dict[str, Any]] = []
        contradicts_targets: list[str] = _CONTRADICTS_TAG_RE.findall(text)
        seen_slugs: set[str] = set()

        for line in text.splitlines():
            m = _TYPED_LINE_RE.match(line)
            if m:
                raw_type, raw_name, desc = m.groups()
                ntype = next(t for t in NODE_TYPES if t.lower() == raw_type.lower())
                name = raw_name.strip()
                slug = _slugify(name)
                if slug not in seen_slugs:
                    seen_slugs.add(slug)
                    nodes.append(
                        {
                            "id": slug,
                            "node_type": ntype,
                            "name": name,
                            "description": desc.strip(),
                        }
                    )
            em = _EDGE_LINE_RE.search(line)
            if em:
                src, etype, dst = em.groups()
                edges.append(
                    {
                        "source": _slugify(src),
                        "target": _slugify(dst),
                        "edge_type": etype.upper(),
                    }
                )
            else:
                sm = _SIMPLE_EDGE_RE.search(line)
                if sm:
                    src, etype, dst = sm.groups()
                    edges.append(
                        {
                            "source": _slugify(src),
                            "target": _slugify(dst),
                            "edge_type": etype.upper(),
                        }
                    )

        # Fallback deterministic extraction from prose when no explicit [Type] lines exist
        if not nodes and ARCH_MARKERS_RE.search(text):
            words = re.findall(r"[A-Za-z][A-Za-z0-9\-_]{2,30}", text)
            primary = next(
                (w for w in words if w.lower() not in {"the", "and", "with", "for", "use", "using", "this"}),
                "architecture-node",
            )
            slug = _slugify(primary)
            lower = text.lower()
            if "constraint" in lower or "max " in lower or "must " in lower or "never " in lower:
                ntype = "Constraint"
            elif "decision" in lower or "choose" in lower or "adopt" in lower:
                ntype = "Decision"
            elif "task" in lower or "todo" in lower or "implement" in lower:
                ntype = "Task"
            else:
                ntype = "Component"
            nodes.append(
                {
                    "id": slug,
                    "node_type": ntype,
                    "name": primary,
                    "description": text.strip()[:240],
                }
            )

        return nodes, edges, [t.lower() for t in contradicts_targets]

    def _has_path(
        self, ws_id: str, br_id: str, start: str, goal: str
    ) -> list[str] | None:
        if start == goal:
            return [start]
        adj: dict[str, list[str]] = defaultdict(list)
        for edge in self.graph_edges[(ws_id, br_id)]:
            adj[edge["source"]].append(edge["target"])
        visited: set[str] = {start}
        stack: list[tuple[str, list[str]]] = [(start, [start])]
        while stack:
            curr, path = stack.pop(0)
            for nxt in adj.get(curr, []):
                if nxt == goal:
                    return path + [nxt]
                if nxt not in visited:
                    visited.add(nxt)
                    stack.append((nxt, path + [nxt]))
        return None

    def _process_stream_event_locked(self, event: dict[str, Any]) -> None:
        idem_key = event.get("idempotency_key")
        if idem_key:
            if f"idem:{idem_key}" in self.idempotency_keys:
                return
            self.idempotency_keys.add(f"idem:{idem_key}")

        ws_id = event["workspace_id"]
        br_id = event["branch_id"]
        if br_id not in self.branches:
            return

        minimized = self._minimize_turns(event.get("turns") or [])
        if not minimized:
            return

        combined_text = "\n".join(str(t.get("content", "")) for t in minimized)
        nodes, edges, contradicts_targets = self._extract_deterministic(combined_text)
        if not nodes and not edges:
            return

        self._commit_to_graph_locked(
            workspace_id=ws_id,
            branch_id=br_id,
            transcript_id=event.get("transcript_id", str(uuid.uuid4())),
            nodes=nodes,
            edges=edges,
            contradicts_targets=contradicts_targets,
            resolve_conflict_id=None,
        )

    def _commit_to_graph_locked(
        self,
        workspace_id: str,
        branch_id: str,
        transcript_id: str,
        nodes: list[dict[str, Any]],
        edges: list[dict[str, Any]],
        contradicts_targets: list[str] | None = None,
        resolve_conflict_id: str | None = None,
    ) -> dict[str, int]:
        branch = self.branches[branch_id]
        new_version = int(branch["mutation_version"]) + 1
        branch["mutation_version"] = new_version
        self.redis_branch_versions[f"branch:{workspace_id}:{branch_id}:version"] = new_version
        self.queen_semcache.pop((workspace_id, branch_id, new_version - 1), None)

        room_nodes = self.graph_nodes[(workspace_id, branch_id)]
        room_edges = self.graph_edges[(workspace_id, branch_id)]
        contradicts_targets = contradicts_targets or []

        clean_nodes: list[dict[str, Any]] = []
        conflicts_raised = 0

        if resolve_conflict_id is None:
            existing_constraints = [
                n for n in room_nodes.values() if n["node_type"] == "Constraint"
            ]
            for node in nodes:
                slug = node["id"]
                existing = room_nodes.get(slug)
                if existing is not None:
                    sim = _jaccard_similarity(existing["description"], node["description"])
                    if sim < 0.80 and (
                        existing["description"] != node["description"]
                        or existing["node_type"] != node["node_type"]
                    ):
                        self._record_conflict_locked(
                            workspace_id=workspace_id,
                            branch_id=branch_id,
                            transcript_id=transcript_id,
                            conflict_type="slug_collision",
                            entity_ids=[slug],
                            existing={
                                "node_type": existing["node_type"],
                                "name": existing["name"],
                                "description": existing["description"],
                            },
                            proposed={
                                "has_meaningful_context": True,
                                "nodes": [node],
                                "edges": [],
                            },
                            base_version=new_version,
                        )
                        conflicts_raised += 1
                        continue

                # Check constraint contradiction
                contradicted: dict[str, Any] | None = None
                if node["node_type"] == "Constraint":
                    if slug in contradicts_targets:
                        contradicted = room_nodes.get(slug)
                    if contradicted is None:
                        for target_slug in contradicts_targets:
                            if target_slug in room_nodes:
                                contradicted = room_nodes[target_slug]
                                break
                    if contradicted is None:
                        new_nums = set(_NUMBER_RE.findall(node["description"]))
                        for ec in existing_constraints:
                            if ec["id"] == slug:
                                continue
                            old_nums = set(_NUMBER_RE.findall(ec["description"]))
                            overlap = _jaccard_similarity(ec["description"], node["description"])
                            if (new_nums and old_nums and new_nums != old_nums and overlap >= 0.3) or (
                                ("never" in node["description"].lower() and "must" in ec["description"].lower())
                                or ("must" in node["description"].lower() and "never" in ec["description"].lower())
                            ):
                                contradicted = ec
                                break
                if contradicted is not None:
                    self._record_conflict_locked(
                        workspace_id=workspace_id,
                        branch_id=branch_id,
                        transcript_id=transcript_id,
                        conflict_type="constraint_contradiction",
                        entity_ids=sorted({slug, contradicted["id"]}),
                        existing={
                            "constraint_id": contradicted["id"],
                            "name": contradicted["name"],
                            "description": contradicted["description"],
                        },
                        proposed={
                            "has_meaningful_context": True,
                            "nodes": [node],
                            "edges": [],
                        },
                        base_version=new_version,
                    )
                    conflicts_raised += 1
                    continue

                clean_nodes.append(node)
        else:
            clean_nodes = list(nodes)

        nodes_written = 0
        for node in clean_nodes:
            room_nodes[node["id"]] = {
                "id": node["id"],
                "node_type": node["node_type"],
                "name": node["name"],
                "description": node["description"],
                "mutation_version": new_version,
            }
            nodes_written += 1

        edges_written = 0
        for edge in edges:
            src = edge["source"]
            dst = edge["target"]
            etype = edge["edge_type"]
            if resolve_conflict_id is None:
                cycle_path = self._has_path(workspace_id, branch_id, dst, src)
                if cycle_path is not None:
                    self._record_conflict_locked(
                        workspace_id=workspace_id,
                        branch_id=branch_id,
                        transcript_id=transcript_id,
                        conflict_type="dependency_cycle",
                        entity_ids=[src, dst],
                        existing={
                            "edge_type": etype,
                            "path": cycle_path + [dst],
                        },
                        proposed={
                            "has_meaningful_context": True,
                            "nodes": [],
                            "edges": [edge],
                        },
                        base_version=new_version,
                    )
                    conflicts_raised += 1
                    continue

            # Ensure endpoints exist if referenced in edge
            for slug in (src, dst):
                if slug not in room_nodes:
                    room_nodes[slug] = {
                        "id": slug,
                        "node_type": "Component",
                        "name": slug,
                        "description": f"Auto-created reference for {slug}",
                        "mutation_version": new_version,
                    }
                    nodes_written += 1

            edge_id = f"{src}-{etype}-{dst}"
            if not any(e["id"] == edge_id for e in room_edges):
                room_edges.append(
                    {
                        "id": edge_id,
                        "source": src,
                        "target": dst,
                        "edge_type": etype,
                        "source_name": room_nodes[src]["name"],
                        "target_name": room_nodes[dst]["name"],
                    }
                )
                edges_written += 1

        commit_id = str(uuid.uuid4())
        self.context_commits[(workspace_id, branch_id)].insert(
            0,
            {
                "id": commit_id,
                "transcript_id": transcript_id,
                "mutation_version": new_version,
                "nodes_written": nodes_written,
                "edges_written": edges_written,
                "created_at": _now_iso(),
            },
        )

        # Publish invalidation and mutation events to WS/SSE Hub
        self.ws_hub.publish_invalidation(workspace_id, branch_id, new_version)
        self.ws_hub.publish_mutation(
            workspace_id,
            branch_id,
            new_version,
            nodes_written=nodes_written,
            edges_written=edges_written,
        )

        return {
            "mutation_version": new_version,
            "nodes_written": nodes_written,
            "edges_written": edges_written,
            "conflicts_raised": conflicts_raised,
        }

    def _record_conflict_locked(
        self,
        workspace_id: str,
        branch_id: str,
        transcript_id: str,
        conflict_type: str,
        entity_ids: list[str],
        existing: dict[str, Any],
        proposed: dict[str, Any],
        base_version: int,
    ) -> dict[str, Any]:
        cid = str(uuid.uuid4())
        rec = {
            "id": cid,
            "workspace_id": workspace_id,
            "branch_id": branch_id,
            "transcript_id": transcript_id,
            "conflict_type": conflict_type,
            "entity_ids": list(entity_ids),
            "existing": existing,
            "proposed": proposed,
            "base_version": int(base_version),
            "status": "pending",
            "resolved_by": None,
            "resolved_at": None,
            "created_at": _now_iso(),
        }
        self.context_conflicts[cid] = rec
        return dict(rec)

    def seed_conflict(
        self,
        workspace_id: str,
        branch_id: str,
        conflict_type: str = "slug_collision",
        entity_ids: list[str] | None = None,
        existing: dict[str, Any] | None = None,
        proposed: dict[str, Any] | None = None,
        base_version: int | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            br = self.branches[branch_id]
            ver = int(br["mutation_version"]) if base_version is None else int(base_version)
            ents = entity_ids or ["auth-service"]
            ex = existing or {
                "node_type": "Component",
                "name": "AuthService",
                "description": "Legacy OAuth handler",
            }
            prop = proposed or {
                "has_meaningful_context": True,
                "nodes": [
                    {
                        "id": ents[0],
                        "node_type": "Component",
                        "name": "AuthService",
                        "description": "Ed25519 JWT and GitHub OAuth2 engine",
                    }
                ],
                "edges": [],
            }
            return self._record_conflict_locked(
                workspace_id=workspace_id,
                branch_id=branch_id,
                transcript_id=str(uuid.uuid4()),
                conflict_type=conflict_type,
                entity_ids=ents,
                existing=ex,
                proposed=prop,
                base_version=ver,
            )

    def list_conflicts(self, workspace_id: str, branch_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "id": c["id"],
                    "conflict_type": c["conflict_type"],
                    "entity_ids": list(c["entity_ids"]),
                    "existing": c["existing"],
                    "proposed": c["proposed"],
                    "base_version": c["base_version"],
                    "created_at": c["created_at"],
                }
                for c in self.context_conflicts.values()
                if c["workspace_id"] == workspace_id
                and c["branch_id"] == branch_id
                and c["status"] == "pending"
            ]

    def approve_conflict(
        self, conflict_id: str, workspace_id: str, branch_id: str, actor_id: str
    ) -> dict[str, Any]:
        with self._lock:
            c = self.context_conflicts.get(conflict_id)
            if c is None or c["workspace_id"] != workspace_id or c["branch_id"] != branch_id:
                raise ConflictNotFoundError(f"Conflict not found: {conflict_id}")
            if c["status"] != "pending":
                raise ConflictAlreadyResolvedError(f"Conflict {conflict_id} is already {c['status']}")

            c["status"] = "approved"
            c["resolved_by"] = actor_id
            c["resolved_at"] = _now_iso()

            proposed = c["proposed"]
            res = self._commit_to_graph_locked(
                workspace_id=workspace_id,
                branch_id=branch_id,
                transcript_id=c["transcript_id"],
                nodes=list(proposed.get("nodes") or []),
                edges=list(proposed.get("edges") or []),
                resolve_conflict_id=conflict_id,
            )
            res["versions_behind"] = max(0, (res["mutation_version"] - 1) - int(c["base_version"]))
            res["conflict_id"] = conflict_id
            res["conflicts_raised"] = 0
            return res

    def reject_conflict(
        self, conflict_id: str, workspace_id: str, branch_id: str, actor_id: str
    ) -> dict[str, Any]:
        with self._lock:
            c = self.context_conflicts.get(conflict_id)
            if c is None or c["workspace_id"] != workspace_id or c["branch_id"] != branch_id:
                raise ConflictNotFoundError(f"Conflict not found: {conflict_id}")
            if c["status"] != "pending":
                raise ConflictAlreadyResolvedError(f"Conflict {conflict_id} is already {c['status']}")
            c["status"] = "rejected"
            c["resolved_by"] = actor_id
            c["resolved_at"] = _now_iso()
            return {"rejected": True, "conflict_id": conflict_id}

    # ── Graph Snapshot, Queen & Blueprint ──────────────────────────────────────

    def get_graph_snapshot(self, workspace_id: str, branch_id: str) -> dict[str, Any]:
        with self._lock:
            br = self.branches[branch_id]
            nodes = list(self.graph_nodes[(workspace_id, branch_id)].values())
            edges = list(self.graph_edges[(workspace_id, branch_id)])
            commits = list(self.context_commits[(workspace_id, branch_id)])
            pending = self.list_conflicts(workspace_id, branch_id)
            version = int(br["mutation_version"])
            return {
                "workspace_id": workspace_id,
                "branch_id": branch_id,
                "branch_name": br["name"],
                "mutation_version": version,
                "nodes": nodes,
                "edges": edges,
                "commits": commits,
                "pending_conflicts_count": len(pending),
                "cache_status": {"version": version},
            }

    def ask_queen(
        self, workspace_id: str, branch_id: str, query: str, synthesize: bool = True
    ) -> dict[str, Any]:
        clean_q = (query or "").strip()
        if not clean_q or len(clean_q) > 2000:
            raise ValueError("Query must be 1-2000 characters")

        with self._lock:
            br = self.branches[branch_id]
            version = int(br["mutation_version"])
            qv = _embed_text(clean_q)

            cached_list = self.queen_semcache[(workspace_id, branch_id, version)]
            for cached_vec, cached_payload in cached_list:
                if _cosine(qv, cached_vec) >= 0.92:
                    return {
                        "answer": cached_payload["answer"],
                        "context": cached_payload["context"],
                        "conflicts": list(cached_payload["conflicts"]),
                        "mutation_version": version,
                        "cache_hit": True,
                    }

            room_nodes = list(self.graph_nodes[(workspace_id, branch_id)].values())
            room_edges = list(self.graph_edges[(workspace_id, branch_id)])
            q_tokens = set(re.findall(r"[a-z0-9]+", clean_q.lower()))

            matched_nodes: list[dict[str, Any]] = []
            for n in room_nodes:
                node_tokens = set(
                    re.findall(
                        r"[a-z0-9]+",
                        f"{n['id']} {n['name']} {n['description']} {n['node_type']}".lower(),
                    )
                )
                if q_tokens & node_tokens:
                    matched_nodes.append(n)
            if not matched_nodes and room_nodes:
                matched_nodes = room_nodes[:5]

            matched_ids = {n["id"] for n in matched_nodes}
            matched_edges = [
                e for e in room_edges if e["source"] in matched_ids or e["target"] in matched_ids
            ]

            pending = self.list_conflicts(workspace_id, branch_id)
            relevant_conflicts = [
                c for c in pending if set(c["entity_ids"]) & matched_ids
            ]

            context_lines = [
                f"[{n['node_type']}] {n['name']}: {n['description']}" for n in matched_nodes
            ] + [
                f"({e['source']})-[{e['edge_type']}]->({e['target']})" for e in matched_edges
            ]
            context_str = "\n".join(context_lines)

            if not context_str:
                answer = "No team context found for this query on this branch."
            elif not synthesize:
                answer = context_str
            else:
                conflict_note = (
                    f" Pending conflicts: {len(relevant_conflicts)}."
                    if relevant_conflicts
                    else ""
                )
                answer = f"Architectural memory ({br['name']} v{version}): {context_str}{conflict_note}"

            result = {
                "answer": answer,
                "context": context_str,
                "conflicts": relevant_conflicts,
                "mutation_version": version,
                "cache_hit": False,
            }
            cached_list.append((qv, dict(result)))
            return result

    def export_blueprint(
        self, workspace_id: str, branch_id: str, token_budget: int = 2000
    ) -> dict[str, Any]:
        with self._lock:
            br = self.branches[branch_id]
            version = int(br["mutation_version"])
            budget = max(200, min(int(token_budget), 32000))
            max_chars = budget * 4

            header = (
                f"# Workspace Context Blueprint\n"
                f"- **Workspace**: `{workspace_id}`\n"
                f"- **Branch**: `{br['name']}` (`{branch_id}`) — `v{version}`"
            )
            entities = sorted(
                self.graph_nodes[(workspace_id, branch_id)].values(),
                key=lambda e: (e["node_type"], e["name"]),
            )
            edges = self.graph_edges[(workspace_id, branch_id)][:200]
            conflicts = self.list_conflicts(workspace_id, branch_id)

            if not entities and not edges and not conflicts:
                return {
                    "markdown": f"{header}\n\n_No architectural context recorded on this branch yet._",
                    "branch_name": br["name"],
                    "mutation_version": version,
                }

            by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for ent in entities:
                by_type[ent["node_type"]].append(ent)

            sections: list[tuple[str, list[str]]] = []
            if conflicts:
                sections.append(
                    (
                        "## Pending Conflicts (Awaiting Human Sign-Off)",
                        [
                            f"- **{c['conflict_type']}** on `{', '.join(c['entity_ids'])}` (base `v{c['base_version']}`)"
                            for c in conflicts
                        ],
                    )
                )
            for ntype, title in (
                ("Constraint", "Constraints"),
                ("Decision", "Decisions"),
                ("Component", "Components"),
                ("Task", "Tasks"),
            ):
                items = by_type.get(ntype)
                if items:
                    sections.append(
                        (
                            f"## {title}",
                            [f"- **{e['name']}** (`{e['id']}`): {e['description']}" for e in items],
                        )
                    )
            if edges:
                sections.append(
                    (
                        "## Relationships",
                        [
                            f"- ({e['source_name'] or e['source']})-[{e['edge_type']}]->({e['target_name'] or e['target']})"
                            for e in edges
                        ],
                    )
                )

            footer_reserve = 72
            limit = max(len(header), max_chars - footer_reserve)
            out = [header]
            used = len(header)
            omitted = 0

            for heading, lines in sections:
                heading_block = f"\n\n{heading}"
                section_started = False
                for line in lines:
                    addition = f"{heading_block}\n{line}" if not section_started else f"\n{line}"
                    if used + len(addition) <= limit:
                        out.append(addition)
                        used += len(addition)
                        section_started = True
                    else:
                        omitted += 1

            if omitted:
                out.append(f"\n\n... (+{omitted} items omitted to fit {budget}-token budget)")

            return {
                "markdown": "".join(out),
                "branch_name": br["name"],
                "mutation_version": version,
            }
