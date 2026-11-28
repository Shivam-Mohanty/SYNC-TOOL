from __future__ import annotations

import sys
import uuid
from pathlib import Path
from typing import Any, Callable, Iterator

import pytest

_E2E_ROOT = Path(__file__).resolve().parent
if str(_E2E_ROOT) not in sys.path:
    sys.path.insert(0, str(_E2E_ROOT))

from adapters import ActorSession, LivePlatformAdapter, MockPlatformAdapter, PlatformAdapter
from config import E2EConfig


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    del config
    cfg = E2EConfig.from_env()
    if cfg.mode == "mock":
        skip_live = pytest.mark.skip(reason="Skipped in mock mode (@pytest.mark.live_only)")
        for item in items:
            if "live_only" in item.keywords:
                item.add_marker(skip_live)


@pytest.fixture(scope="session")
def e2e_config() -> E2EConfig:
    return E2EConfig.from_env()


@pytest.fixture(scope="function")
def platform(e2e_config: E2EConfig) -> Iterator[PlatformAdapter]:
    adapter: PlatformAdapter
    if e2e_config.mode == "mock":
        adapter = MockPlatformAdapter(e2e_config)
    else:
        adapter = LivePlatformAdapter(e2e_config)
    try:
        yield adapter
    finally:
        adapter.close()


@pytest.fixture(scope="function")
def actor_factory(
    platform: PlatformAdapter,
) -> Iterator[Callable[..., ActorSession]]:
    created: list[ActorSession] = []

    def _make_actor(
        login: str | None = None,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
        role: str | None = None,
        workspace_id: str | None = None,
        redirect: str = "/",
    ) -> ActorSession:
        handle = login or f"dev-{uuid.uuid4().hex[:8]}"
        display_name = name if name is not None else f"User {handle}"
        avatar = (
            avatar_url
            if avatar_url is not None
            else f"https://avatars.example.test/{handle}.png"
        )
        actor = platform.login_via_oauth(
            login=handle,
            name=display_name,
            avatar_url=avatar,
            github_id=github_id,
            redirect=redirect,
        )
        if workspace_id is not None and role is not None:
            platform.set_member_role(workspace_id, actor.user_id, role)
        created.append(actor)
        return actor

    try:
        yield _make_actor
    finally:
        for actor in created:
            actor.close()


@pytest.fixture(scope="function")
def seeded_workspace(
    platform: PlatformAdapter,
    actor_factory: Callable[..., ActorSession],
) -> dict[str, Any]:
    admin = actor_factory(login=f"alice-{uuid.uuid4().hex[:6]}", name="Alice Admin")
    ws_resp = platform.request(admin, "GET", "/api/workspaces")
    assert ws_resp.status_code == 200, ws_resp.text
    ws = ws_resp.json()["workspaces"][0]

    br_resp = platform.request(admin, "GET", f"/api/workspaces/{ws['id']}/branches")
    assert br_resp.status_code == 200, br_resp.text
    main_branch = next(b for b in br_resp.json()["branches"] if b["name"] == "main")

    return {
        "admin": admin,
        "workspace_id": ws["id"],
        "workspace_name": ws["name"],
        "branch_id": main_branch["id"],
        "branch_name": main_branch["name"],
    }
