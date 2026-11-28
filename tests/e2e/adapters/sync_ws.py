from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import time
import urllib.parse
from typing import Any, Callable

_WS_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class WSHandshakeError(Exception):
    """Raised when the HTTP Upgrade handshake returns a non-101 status."""

    def __init__(self, status_code: int, body: str = "") -> None:
        super().__init__(f"WebSocket handshake failed with HTTP {status_code}: {body}")
        self.status_code = status_code
        self.body = body


class WSClosedError(Exception):
    """Raised when the remote WebSocket peer closes the connection."""


class SyncWebSocketClient:
    """Pure-stdlib synchronous RFC 6455 WebSocket client (zero asyncio)."""

    def __init__(
        self,
        url: str,
        headers: dict[str, str] | None = None,
        connect_timeout: float = 5.0,
    ) -> None:
        parsed = urllib.parse.urlparse(url)
        scheme = parsed.scheme.lower()
        if scheme not in ("ws", "wss", "http", "https"):
            raise ValueError(f"Unsupported WebSocket URL scheme: {scheme!r}")

        use_tls = scheme in ("wss", "https")
        host = parsed.hostname or "localhost"
        port = parsed.port or (443 if use_tls else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        raw_sock = socket.create_connection((host, port), timeout=connect_timeout)
        if use_tls:
            ctx = ssl.create_default_context()
            self._sock: socket.socket = ctx.wrap_socket(raw_sock, server_hostname=host)
        else:
            self._sock = raw_sock

        self._closed = False
        self._rx_buf = bytearray()
        self._perform_handshake(host, port, path, headers or {})

    def _perform_handshake(
        self, host: str, port: int, path: str, headers: dict[str, str]
    ) -> None:
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        host_header = f"{host}:{port}" if port not in (80, 443) else host

        req_lines = [
            f"GET {path} HTTP/1.1",
            f"Host: {host_header}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
        ]
        for k, v in headers.items():
            req_lines.append(f"{k}: {v}")
        req_bytes = ("\r\n".join(req_lines) + "\r\n\r\n").encode("utf-8")
        self._sock.sendall(req_bytes)

        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                self.close()
                raise WSHandshakeError(0, "Connection closed during handshake")
            buf += chunk

        header_raw, rest = buf.split(b"\r\n\r\n", 1)
        self._rx_buf = bytearray(rest)
        lines = header_raw.decode("utf-8", errors="replace").split("\r\n")
        status_line = lines[0] if lines else ""
        parts = status_line.split(" ", 2)
        status_code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0

        if status_code != 101:
            self.close()
            raise WSHandshakeError(status_code, status_line)

        resp_headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_headers[k.strip().lower()] = v.strip()

        expected_accept = base64.b64encode(
            hashlib.sha1(key.encode("ascii") + _WS_GUID).digest()
        ).decode("ascii")
        actual_accept = resp_headers.get("sec-websocket-accept", "")
        if actual_accept != expected_accept:
            self.close()
            raise WSHandshakeError(101, "Invalid Sec-WebSocket-Accept header")

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        if self._closed:
            raise WSClosedError("WebSocket is closed")
        fin_opcode = 0x80 | (opcode & 0x0F)
        length = len(payload)
        mask_key = os.urandom(4)

        header = bytearray([fin_opcode])
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        header.extend(mask_key)

        masked = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
        self._sock.sendall(bytes(header) + masked)

    def send_text(self, text: str) -> None:
        self._send_frame(0x1, text.encode("utf-8"))

    def send_json(self, payload: dict[str, Any]) -> None:
        self.send_text(json.dumps(payload))

    def _recv_exact(self, n: int) -> bytes:
        if n == 0:
            return b""
        while len(self._rx_buf) < n:
            chunk = self._sock.recv(max(4096, n - len(self._rx_buf)))
            if not chunk:
                raise WSClosedError("Socket closed by peer")
            self._rx_buf.extend(chunk)
        out = bytes(self._rx_buf[:n])
        del self._rx_buf[:n]
        return out

    def _read_raw_frame(self, timeout: float) -> tuple[bool, int, bytes]:
        if self._closed:
            raise WSClosedError("WebSocket is closed")
        self._sock.settimeout(timeout)
        try:
            b1, b2 = self._recv_exact(2)
        except socket.timeout as exc:
            raise TimeoutError("Timed out reading WebSocket frame") from exc

        fin = bool(b1 & 0x80)
        opcode = b1 & 0x0F
        masked = bool(b2 & 0x80)
        length = b2 & 0x7F

        if length == 126:
            (length,) = struct.unpack("!H", self._recv_exact(2))
        elif length == 127:
            (length,) = struct.unpack("!Q", self._recv_exact(8))

        mask_key = self._recv_exact(4) if masked else b""
        payload = self._recv_exact(length) if length > 0 else b""
        if masked:
            payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
        return fin, opcode, payload

    def recv_text(self, timeout: float = 2.0) -> str:
        if self._closed:
            raise WSClosedError("WebSocket is closed")
        deadline = time.monotonic() + timeout
        fragments: list[bytes] = []
        while True:
            remaining = max(0.01, deadline - time.monotonic())
            fin, opcode, payload = self._read_raw_frame(remaining)
            if opcode == 0x8:  # Close
                self.close()
                raise WSClosedError("Received WebSocket close frame")
            if opcode == 0x9:  # Ping -> send Pong
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:  # Pong
                continue
            if opcode in (0x1, 0x2, 0x0):
                fragments.append(payload)
                if fin:
                    return b"".join(fragments).decode("utf-8")

    def recv(self, timeout: float = 2.0) -> dict[str, Any]:
        raw = self.recv_text(timeout=timeout)
        return json.loads(raw)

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
                items.append(self.recv(timeout=min(remaining, 0.02)))
            except (TimeoutError, WSClosedError):
                break
        return items

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._send_frame(0x8, b"")
        except Exception:
            pass
        self._closed = True
        self._rx_buf.clear()
        try:
            self._sock.close()
        except Exception:
            pass
