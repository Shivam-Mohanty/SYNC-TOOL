from __future__ import annotations

import os
from dataclasses import dataclass

VALID_MODES = ("mock", "live")


@dataclass(frozen=True)
class E2EConfig:
    """Configuration for the Phase 8 synchronous E2E test suite."""

    mode: str = "mock"
    gateway_url: str = "http://localhost:8080"
    worker_url: str = "http://localhost:8000"
    web_url: str = "http://localhost:3000"
    frontend_url: str = "http://localhost:3000"
    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql://postgres:postgres@localhost:5432/sync_tool"
    vault_addr: str = "http://localhost:8200"
    vault_token: str = "root"
    github_oauth_url: str = "http://localhost:9000"
    jwt_seed: str = ""

    @classmethod
    def from_env(cls, mode_override: str | None = None) -> E2EConfig:
        raw_mode = (mode_override or os.environ.get("E2E_MODE", "mock")).strip().lower()
        if raw_mode not in VALID_MODES:
            raise ValueError(f"Invalid E2E_MODE={raw_mode!r}; expected one of {VALID_MODES}")

        web_url = os.environ.get("E2E_WEB_URL", "http://localhost:3000").rstrip("/")
        frontend_url = os.environ.get("E2E_FRONTEND_URL", os.environ.get("FRONTEND_URL", web_url)).rstrip("/")

        return cls(
            mode=raw_mode,
            gateway_url=os.environ.get("E2E_GATEWAY_URL", "http://localhost:8080").rstrip("/"),
            worker_url=os.environ.get("E2E_WORKER_URL", "http://localhost:8000").rstrip("/"),
            web_url=web_url,
            frontend_url=frontend_url,
            redis_url=os.environ.get("E2E_REDIS_URL", "redis://localhost:6379/0"),
            database_url=os.environ.get(
                "E2E_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/sync_tool"
            ),
            vault_addr=os.environ.get("E2E_VAULT_ADDR", "http://localhost:8200").rstrip("/"),
            vault_token=os.environ.get("E2E_VAULT_TOKEN", "root"),
            github_oauth_url=os.environ.get("E2E_GITHUB_OAUTH_URL", "http://localhost:9000").rstrip("/"),
            jwt_seed=os.environ.get("E2E_JWT_SEED", "").strip(),
        )
