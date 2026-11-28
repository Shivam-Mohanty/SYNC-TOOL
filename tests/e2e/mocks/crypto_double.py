from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import threading
import time
import uuid
from dataclasses import dataclass

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

ISSUER = "sync-tool"

_OPENAI_RE = re.compile(r"sk-[a-zA-Z0-9_\-]{20,}")
_GEMINI_RE = re.compile(r"AIza[0-9A-Za-z\-_]{35}")
_ANTHROPIC_RE = re.compile(r"ant-[a-zA-Z0-9_\-]{20,}")
_BEARER_RE = re.compile(r"(?i)Bearer\s+[a-zA-Z0-9_\-\.]+")


class InvalidTokenError(Exception):
    """Raised when an Ed25519 JWT fails structural, algorithm, issuer, or signature checks."""


class TokenExpiredError(InvalidTokenError):
    """Raised when a validly signed JWT has reached or passed its exp timestamp."""


class VaultUnavailableError(Exception):
    """Raised when the Vault Transit double is faulted down."""


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    return base64.urlsafe_b64decode(segment + padding)


def _decode_seed(seed_b64: str) -> bytes:
    raw = seed_b64.strip()
    if not raw:
        return hashlib.sha256(b"sync-tool-phase8-e2e-default-ed25519-seed").digest()
    padding = "=" * (-len(raw) % 4)
    seed = base64.b64decode(raw + padding)
    if len(seed) != 32:
        raise ValueError(f"Invalid Ed25519 seed length: expected 32, got {len(seed)}")
    return seed


class Ed25519Signer:
    """In-memory EdDSA (Ed25519) JWT issuer and verifier matching gateway/internal/auth/jwt.go."""

    def __init__(self, seed: bytes | None = None, seed_b64: str = "") -> None:
        if seed is None:
            seed = _decode_seed(seed_b64)
        if len(seed) != 32:
            raise ValueError(f"Expected 32-byte seed, got {len(seed)}")
        self._seed = seed
        self._private_key = Ed25519PrivateKey.from_private_bytes(seed)
        self._public_key: Ed25519PublicKey = self._private_key.public_key()

    @property
    def public_key_bytes(self) -> bytes:
        return self._public_key.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )

    @property
    def public_key_base64(self) -> str:
        return base64.b64encode(self.public_key_bytes).decode("ascii")

    @property
    def seed_base64(self) -> str:
        return base64.b64encode(self._seed).decode("ascii")

    def issue(
        self,
        sub: str,
        typ: str = "api",
        ws: str = "",
        jti: str | None = None,
        iat: int | None = None,
        exp: int | None = None,
        ttl_seconds: int = 3600,
        iss: str = ISSUER,
    ) -> str:
        now = int(time.time())
        issued_at = now if iat is None else int(iat)
        expires_at = (issued_at + ttl_seconds) if exp is None else int(exp)
        token_jti = jti if jti is not None else str(uuid.uuid4())
        if not sub or not token_jti or expires_at <= 0:
            raise ValueError("sub, jti, and positive exp are required")

        claims: dict[str, object] = {
            "iss": iss,
            "sub": sub,
            "typ": typ or "api",
            "jti": token_jti,
            "iat": issued_at,
            "exp": expires_at,
        }
        if ws:
            claims["ws"] = ws

        return jwt.encode(
            claims,
            self._private_key,
            algorithm="EdDSA",
            headers={"alg": "EdDSA", "typ": "JWT"},
        )

    def verify(self, token: str) -> dict[str, object]:
        parts = token.split(".")
        if len(parts) != 3 or any(not p for p in parts):
            raise InvalidTokenError("malformed token structure")

        try:
            header_bytes = _b64url_decode(parts[0])
            header = json.loads(header_bytes.decode("utf-8"))
        except Exception as exc:
            raise InvalidTokenError("invalid token header") from exc

        if not isinstance(header, dict) or header.get("alg") != "EdDSA":
            raise InvalidTokenError("unsupported jwt algorithm")

        try:
            sig = _b64url_decode(parts[2])
        except Exception as exc:
            raise InvalidTokenError("invalid signature encoding") from exc
        if len(sig) != 64:
            raise InvalidTokenError("invalid ed25519 signature length")

        try:
            claims = jwt.decode(
                token,
                self._public_key,
                algorithms=["EdDSA"],
                options={
                    "verify_signature": True,
                    "verify_exp": False,
                    "verify_iat": False,
                    "verify_iss": False,
                },
            )
        except jwt.PyJWTError as exc:
            raise InvalidTokenError(f"signature verification failed: {exc}") from exc

        if (
            claims.get("iss") != ISSUER
            or not claims.get("sub")
            or not claims.get("jti")
            or int(claims.get("exp", 0)) <= 0
        ):
            raise InvalidTokenError("missing or invalid required claims")

        if int(time.time()) >= int(claims["exp"]):
            raise TokenExpiredError("token expired")

        return claims

    def mint_forged_jwt(
        self,
        kind: str,
        sub: str = "00000000-0000-0000-0000-000000000001",
        ws: str = "",
        typ: str = "session",
        jti: str | None = None,
        exp: int | None = None,
    ) -> str:
        now = int(time.time())
        token_jti = jti or str(uuid.uuid4())
        payload: dict[str, object] = {
            "iss": ISSUER,
            "sub": sub,
            "typ": typ,
            "jti": token_jti,
            "iat": now,
            "exp": exp if exp is not None else now + 3600,
        }
        if ws:
            payload["ws"] = ws

        if kind == "none":
            hdr = _b64url_encode(json.dumps({"alg": "none", "typ": "JWT"}).encode("utf-8"))
            pay = _b64url_encode(json.dumps(payload).encode("utf-8"))
            return f"{hdr}.{pay}."

        if kind == "hs256_key_confusion":
            hdr = _b64url_encode(json.dumps({"alg": "HS256", "typ": "JWT"}).encode("utf-8"))
            pay = _b64url_encode(json.dumps(payload).encode("utf-8"))
            signing_input = f"{hdr}.{pay}".encode("ascii")
            mac = hmac.new(self.public_key_bytes, signing_input, hashlib.sha256).digest()
            return f"{hdr}.{pay}.{_b64url_encode(mac)}"

        if kind == "wrong_key":
            other_priv = Ed25519PrivateKey.generate()
            return jwt.encode(
                payload,
                other_priv,
                algorithm="EdDSA",
                headers={"alg": "EdDSA", "typ": "JWT"},
            )

        if kind == "expired":
            payload["exp"] = now - 30 if exp is None else exp
            return jwt.encode(
                payload,
                self._private_key,
                algorithm="EdDSA",
                headers={"alg": "EdDSA", "typ": "JWT"},
            )

        if kind == "bad_issuer":
            payload["iss"] = "untrusted-issuer"
            return jwt.encode(
                payload,
                self._private_key,
                algorithm="EdDSA",
                headers={"alg": "EdDSA", "typ": "JWT"},
            )

        if kind == "missing_sub":
            payload["sub"] = ""
            return jwt.encode(
                payload,
                self._private_key,
                algorithm="EdDSA",
                headers={"alg": "EdDSA", "typ": "JWT"},
            )

        if kind == "missing_jti":
            payload["jti"] = ""
            return jwt.encode(
                payload,
                self._private_key,
                algorithm="EdDSA",
                headers={"alg": "EdDSA", "typ": "JWT"},
            )

        if kind == "malformed":
            return "not-a-jwt.only-two-parts"

        raise ValueError(f"Unknown forged JWT kind: {kind!r}")


def encrypt_with_dek(dek: bytes, plaintext: bytes) -> tuple[bytes, bytes, str]:
    """AES-256-GCM encryption with fresh 12-byte nonce and SHA-256 fingerprint."""
    if len(dek) != 32:
        raise ValueError("invalid DEK length: must be 32 bytes")
    nonce = os.urandom(12)
    ciphertext = AESGCM(dek).encrypt(nonce, plaintext, None)
    key_hash = hashlib.sha256(plaintext).hexdigest()
    return ciphertext, nonce, key_hash


def decrypt_with_dek(dek: bytes, ciphertext: bytes, nonce: bytes) -> bytes:
    """AES-256-GCM decryption matching gateway/internal/crypto/envelope.go."""
    if len(dek) != 32:
        raise ValueError("invalid DEK length: must be 32 bytes")
    if len(nonce) != 12:
        raise ValueError("invalid nonce length: must be 12 bytes")
    return AESGCM(dek).decrypt(nonce, ciphertext, None)


def wipe_bytes(buf: bytearray) -> None:
    """Explicitly zeros mutable byte buffer (equivalent to crypto.WipeBytes)."""
    for idx in range(len(buf)):
        buf[idx] = 0


class VaultTransitDouble:
    """In-memory Vault KMS Transit double for workspace-kek DEK generation and unwrap."""

    def __init__(self, kek: bytes | None = None) -> None:
        self._kek = kek or hashlib.sha256(b"sync-tool-e2e-vault-workspace-kek").digest()
        self.vault_down: bool = False

    def generate_data_key(self) -> tuple[bytearray, str]:
        if self.vault_down:
            raise VaultUnavailableError("Vault transit endpoint unavailable")
        dek = bytearray(os.urandom(32))
        nonce = os.urandom(12)
        wrapped_ct = AESGCM(self._kek).encrypt(nonce, bytes(dek), None)
        wrapped = "vault:v1:" + base64.b64encode(nonce + wrapped_ct).decode("ascii")
        return dek, wrapped

    def decrypt_data_key(self, wrapped_dek: str) -> bytearray:
        if self.vault_down:
            raise VaultUnavailableError("Vault transit endpoint unavailable")
        if not wrapped_dek.startswith("vault:v1:"):
            raise ValueError("invalid vault ciphertext prefix")
        raw = base64.b64decode(wrapped_dek[len("vault:v1:") :])
        nonce, ct = raw[:12], raw[12:]
        plaintext_dek = AESGCM(self._kek).decrypt(nonce, ct, None)
        return bytearray(plaintext_dek)


def sanitize_log_string(text: str) -> str:
    """Scrubs OpenAI/Gemini/Anthropic API keys and Bearer tokens matching sanitizer.go."""
    text = _OPENAI_RE.sub("[REDACTED]", text)
    text = _GEMINI_RE.sub("[REDACTED]", text)
    text = _ANTHROPIC_RE.sub("[REDACTED]", text)
    text = _BEARER_RE.sub("Bearer [REDACTED]", text)
    return text


@dataclass
class SanitizedLogCapture:
    """Captures gateway log records after passing through sanitize_log_string."""

    _lock: threading.Lock = threading.Lock()

    def __post_init__(self) -> None:
        self._lines: list[str] = []

    def log(self, message: str) -> None:
        clean = sanitize_log_string(message)
        with self._lock:
            self._lines.append(clean)

    def get_lines(self) -> list[str]:
        with self._lock:
            return list(self._lines)

    def clear(self) -> None:
        with self._lock:
            self._lines.clear()
