from __future__ import annotations

import json
import math
import queue
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable


class ConnectionClosedError(Exception):
    """Raised when reading from or writing to a closed WS/SSE connection."""


@dataclass
class ClientIdentity:
    user_id: str
    login: str
    name: str | None = None
    avatar_url: str | None = None


@dataclass
class _HubClient:
    conn_id: str
    kind: str  # "ws" or "sse"
    workspace_id: str
    branch_id: str
    identity: ClientIdentity
    send_queue: queue.Queue[dict[str, Any]]
    x: float = 0.0
    y: float = 0.0
    focused_node_id: str | None = None
    closed: bool = False
    dropped_count: int = 0
    _hub: WSHubDouble | None = field(default=None, repr=False)

    def enqueue_nonblocking(self, message: dict[str, Any]) -> bool:
        if self.closed:
            return False
        try:
            self.send_queue.put_nowait(message)
            return True
        except queue.Full:
            self.dropped_count += 1
            return False


class MockWSConnection:
    """Synchronous room-scoped WebSocket connection backed by WSHubDouble."""

    def __init__(self, hub: WSHubDouble, client: _HubClient) -> None:
        self._hub = hub
        self._client = client

    @property
    def conn_id(self) -> str:
        return self._client.conn_id

    @property
    def dropped_count(self) -> int:
        return self._client.dropped_count

    def send_json(self, payload: dict[str, Any]) -> None:
        if self._client.closed:
            raise ConnectionClosedError("WebSocket connection is closed")
        self._hub._handle_client_frame(self._client, payload)

    def send_text(self, text: str) -> None:
        if self._client.closed:
            raise ConnectionClosedError("WebSocket connection is closed")
        if len(text.encode("utf-8")) > 65536:
            self._client.enqueue_nonblocking(
                {"type": "ERROR", "error": "message exceeds maximum read limit"}
            )
            self.close()
            return
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            self._client.enqueue_nonblocking(
                {"type": "ERROR", "error": "malformed json frame"}
            )
            return
        if not isinstance(payload, dict):
            self._client.enqueue_nonblocking(
                {"type": "ERROR", "error": "frame must be a json object"}
            )
            return
        self._hub._handle_client_frame(self._client, payload)

    def recv(self, timeout: float = 1.0) -> dict[str, Any]:
        if self._client.closed and self._client.send_queue.empty():
            raise ConnectionClosedError("WebSocket connection is closed")
        try:
            return self._client.send_queue.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError("Timed out waiting for WebSocket event") from exc

    def recv_until(
        self, predicate: Callable[[dict[str, Any]], bool], timeout: float = 2.0
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Timed out waiting for matching WebSocket event")
            msg = self.recv(timeout=remaining)
            if predicate(msg):
                return msg

    def drain(self, timeout: float = 0.05) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                items.append(self._client.send_queue.get(timeout=min(remaining, 0.01)))
            except queue.Empty:
                if self._client.send_queue.empty():
                    break
        return items

    def close(self) -> None:
        self._hub._disconnect(self._client)


class MockSSEStream:
    """Synchronous room-scoped SSE stream backed by WSHubDouble."""

    def __init__(self, hub: WSHubDouble, client: _HubClient) -> None:
        self._hub = hub
        self._client = client

    @property
    def conn_id(self) -> str:
        return self._client.conn_id

    def recv(self, timeout: float = 1.0) -> dict[str, Any]:
        if self._client.closed and self._client.send_queue.empty():
            raise ConnectionClosedError("SSE stream is closed")
        try:
            return self._client.send_queue.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError("Timed out waiting for SSE event") from exc

    def recv_until(
        self, predicate: Callable[[dict[str, Any]], bool], timeout: float = 2.0
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Timed out waiting for matching SSE event")
            msg = self.recv(timeout=remaining)
            if predicate(msg):
                return msg

    def drain(self, timeout: float = 0.05) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                items.append(self._client.send_queue.get(timeout=min(remaining, 0.01)))
            except queue.Empty:
                if self._client.send_queue.empty():
                    break
        return items

    def close(self) -> None:
        self._hub._disconnect(self._client)


class WSHubDouble:
    """Room-scoped (workspace_id, branch_id) synchronous WebSocket/SSE Hub double."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._rooms: dict[tuple[str, str], dict[str, _HubClient]] = {}

    def connect_ws(
        self,
        workspace_id: str,
        branch_id: str,
        identity: ClientIdentity,
        queue_size: int = 64,
    ) -> MockWSConnection:
        client = self._register("ws", workspace_id, branch_id, identity, queue_size)
        return MockWSConnection(self, client)

    def connect_sse(
        self,
        workspace_id: str,
        branch_id: str,
        identity: ClientIdentity,
        queue_size: int = 64,
    ) -> MockSSEStream:
        client = self._register("sse", workspace_id, branch_id, identity, queue_size)
        return MockSSEStream(self, client)

    def _register(
        self,
        kind: str,
        workspace_id: str,
        branch_id: str,
        identity: ClientIdentity,
        queue_size: int,
    ) -> _HubClient:
        room_key = (workspace_id, branch_id)
        conn_id = str(uuid.uuid4())
        client = _HubClient(
            conn_id=conn_id,
            kind=kind,
            workspace_id=workspace_id,
            branch_id=branch_id,
            identity=identity,
            send_queue=queue.Queue(maxsize=max(1, int(queue_size))),
            _hub=self,
        )
        with self._lock:
            room = self._rooms.setdefault(room_key, {})
            existing_peers = list(room.values())
            room[conn_id] = client
            presence_users = self._build_presence_snapshot_locked(room)

        # Send initial PRESENCE_STATE snapshot to the joining client
        client.enqueue_nonblocking(
            {
                "type": "PRESENCE_STATE",
                "workspace_id": workspace_id,
                "branch_id": branch_id,
                "users": presence_users,
                "timestamp_ms": int(time.time() * 1000),
            }
        )

        # Broadcast PRESENCE_JOIN to existing peers in the same room
        join_evt = {
            "type": "PRESENCE_JOIN",
            "workspace_id": workspace_id,
            "branch_id": branch_id,
            "user_id": identity.user_id,
            "login": identity.login,
            "name": identity.name,
            "avatar_url": identity.avatar_url,
            "timestamp_ms": int(time.time() * 1000),
        }
        for peer in existing_peers:
            peer.enqueue_nonblocking(join_evt)
        return client

    def _build_presence_snapshot_locked(
        self, room: dict[str, _HubClient]
    ) -> list[dict[str, Any]]:
        by_user: dict[str, dict[str, Any]] = {}
        for cli in room.values():
            by_user[cli.identity.user_id] = {
                "user_id": cli.identity.user_id,
                "login": cli.identity.login,
                "name": cli.identity.name,
                "avatar_url": cli.identity.avatar_url,
                "x": cli.x,
                "y": cli.y,
                "focused_node_id": cli.focused_node_id,
            }
        return list(by_user.values())

    def get_room_presence(self, workspace_id: str, branch_id: str) -> list[dict[str, Any]]:
        with self._lock:
            room = self._rooms.get((workspace_id, branch_id), {})
            return self._build_presence_snapshot_locked(room)

    def _disconnect(self, client: _HubClient) -> None:
        room_key = (client.workspace_id, client.branch_id)
        remaining_peers: list[_HubClient] = []
        should_emit_leave = False
        with self._lock:
            if client.closed:
                return
            client.closed = True
            room = self._rooms.get(room_key)
            if room is not None:
                room.pop(client.conn_id, None)
                remaining_peers = list(room.values())
                still_present = any(
                    peer.identity.user_id == client.identity.user_id
                    for peer in remaining_peers
                )
                should_emit_leave = not still_present
                if not room:
                    self._rooms.pop(room_key, None)

        if should_emit_leave and remaining_peers:
            leave_evt = {
                "type": "PRESENCE_LEAVE",
                "workspace_id": client.workspace_id,
                "branch_id": client.branch_id,
                "user_id": client.identity.user_id,
                "login": client.identity.login,
                "timestamp_ms": int(time.time() * 1000),
            }
            for peer in remaining_peers:
                peer.enqueue_nonblocking(leave_evt)

    def _handle_client_frame(self, client: _HubClient, payload: dict[str, Any]) -> None:
        evt_type = payload.get("type")
        if evt_type == "PING":
            client.enqueue_nonblocking(
                {"type": "PONG", "timestamp_ms": int(time.time() * 1000)}
            )
            return

        if evt_type == "CURSOR_MOVE":
            raw_x = payload.get("x", 0.0)
            raw_y = payload.get("y", 0.0)
            try:
                x = float(raw_x)
                y = float(raw_y)
            except (TypeError, ValueError):
                client.enqueue_nonblocking(
                    {"type": "ERROR", "error": "invalid cursor coordinates"}
                )
                return
            if not (math.isfinite(x) and math.isfinite(y)):
                client.enqueue_nonblocking(
                    {"type": "ERROR", "error": "non-finite cursor coordinates"}
                )
                return

            focused = payload.get("focused_node_id")
            if focused is not None:
                focused = str(focused)

            with self._lock:
                client.x = x
                client.y = y
                client.focused_node_id = focused
                room = self._rooms.get((client.workspace_id, client.branch_id), {})
                peers = [p for cid, p in room.items() if cid != client.conn_id]

            # Server overwrites identity fields from verified auth context (never trusts spoofed body)
            out_evt = {
                "type": "CURSOR_MOVE",
                "workspace_id": client.workspace_id,
                "branch_id": client.branch_id,
                "user_id": client.identity.user_id,
                "login": client.identity.login,
                "name": client.identity.name,
                "avatar_url": client.identity.avatar_url,
                "x": x,
                "y": y,
                "focused_node_id": focused,
                "timestamp_ms": int(time.time() * 1000),
            }
            for peer in peers:
                peer.enqueue_nonblocking(out_evt)
            return

        client.enqueue_nonblocking(
            {"type": "ERROR", "error": f"unsupported event type: {evt_type!r}"}
        )

    def publish_mutation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
        nodes_written: int = 0,
        edges_written: int = 0,
    ) -> None:
        if not workspace_id or not branch_id:
            return
        evt = {
            "type": "MUTATION_COMMITTED",
            "workspace_id": workspace_id,
            "branch_id": branch_id,
            "mutation_version": int(mutation_version),
            "nodes_written": int(nodes_written),
            "edges_written": int(edges_written),
            "timestamp_ms": int(time.time() * 1000),
        }
        self._broadcast_room(workspace_id, branch_id, evt)

    def publish_invalidation(
        self,
        workspace_id: str,
        branch_id: str,
        mutation_version: int,
    ) -> None:
        if not workspace_id or not branch_id:
            return
        evt = {
            "type": "BRANCH_CACHE_INVALIDATED",
            "event": "BRANCH_CACHE_INVALIDATED",
            "workspace_id": workspace_id,
            "branch_id": branch_id,
            "mutation_version": int(mutation_version),
            "timestamp": time.time(),
        }
        self._broadcast_room(workspace_id, branch_id, evt)

    def _broadcast_room(
        self, workspace_id: str, branch_id: str, event: dict[str, Any]
    ) -> None:
        with self._lock:
            room = self._rooms.get((workspace_id, branch_id), {})
            targets = list(room.values())
        for cli in targets:
            cli.enqueue_nonblocking(event)

    def clear(self) -> None:
        with self._lock:
            for room in self._rooms.values():
                for cli in room.values():
                    cli.closed = True
            self._rooms.clear()
