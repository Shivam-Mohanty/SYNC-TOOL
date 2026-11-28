# Phase 8 E2E Test Suite (`tests/e2e/`)

Pure-synchronous, requirement-driven opaque-box E2E test infrastructure for the Collaborative AI Context Synchronization Platform (Phase 8: `F1`–`F22`).

## Quick Usage

```powershell
# Default mock mode (in-process synchronous doubles + real Ed25519/AES-GCM crypto)
python tests/e2e/run_e2e.py

# Run specific tier(s)
python tests/e2e/run_e2e.py --tier 1
python tests/e2e/run_e2e.py --tier 1,2 -v --fail-fast

# Emit JSON summary report
python tests/e2e/run_e2e.py --mode mock --tier all --json-report artifacts/e2e_report.json

# Run against live stack (Gateway :8080, Worker :8000, Web :3000, Redis, PG, Vault)
python tests/e2e/run_e2e.py --mode live --tier all
```

### Exit Codes
- `0`: All selected tests passed
- `1`: One or more tests failed (or no tests matched)
- `2`: Invalid CLI/config or `live` mode preflight health check failure

## Environment Variables (`live` mode)

| Variable | Default | Description |
|---|---|---|
| `E2E_MODE` | `mock` | Execution mode (`mock` or `live`) |
| `E2E_GATEWAY_URL` | `http://localhost:8080` | Go Gateway base URL |
| `E2E_WORKER_URL` | `http://localhost:8000` | Python Worker HTTP base URL |
| `E2E_WEB_URL` | `http://localhost:3000` | Next.js 15 frontend base URL |
| `E2E_FRONTEND_URL` | `$E2E_WEB_URL` | Expected `FRONTEND_URL` for CORS & OAuth redirects |
| `E2E_REDIS_URL` | `redis://localhost:6379/0` | Redis URL for Pub/Sub, Streams & branch version keys |
| `E2E_DATABASE_URL` | `postgresql://postgres:postgres@localhost:5432/sync_tool` | PostgreSQL DSN |
| `E2E_VAULT_ADDR` | `http://localhost:8200` | HashiCorp Vault address |
| `E2E_VAULT_TOKEN` | `root` | Vault token |
| `E2E_GITHUB_OAUTH_URL` | `http://localhost:9000` | Controllable GitHub OAuth2 mock URL |
| `E2E_JWT_SEED` | `""` | Optional base64 32-byte Ed25519 seed matching `JWT_ED25519_SEED` |

## `mock` vs `live` Parity

- **100% Synchronous Python**: Neither `mock` nor `live` mode uses `asyncio.run`, `pytest-asyncio`, `httpx.AsyncClient`, or `Starlette TestClient`.
- **`mock` mode**: Uses `httpx.Client(transport=MockGatewayTransport)` + real `PyJWT` (`EdDSA`/Ed25519) + real `cryptography` (`AESGCM`) + `WSHubDouble` (`queue.Queue` room fan-out) + `StateStore` (PG/AGE/Redis/Worker extraction/Queen/Blueprint/conflict doubles).
- **`live` mode**: Uses `httpx.Client` + `SyncWebSocketClient` (pure-stdlib synchronous RFC 6455 `socket` client) + `redis.Redis` + `psycopg`. Mock-only white-box introspection/fault hooks (`set_fault`, `get_sanitized_logs`, `get_upstream_captures`) raise `NotImplementedError` in `live` mode.

## `PlatformAdapter` API Reference (for Test Writers)

Fixtures injected by `conftest.py`:
- `e2e_config`: session-scoped `E2EConfig`
- `platform`: function-scoped `PlatformAdapter` (cleanly reset per test)
- `actor_factory(login=None, name=None, avatar_url=None, github_id=None, role=None, workspace_id=None)`: creates an authenticated `ActorSession` with an isolated `httpx.Client` cookie jar
- `seeded_workspace`: returns `{"admin", "workspace_id", "workspace_name", "branch_id", "branch_name"}`

Core `PlatformAdapter` methods:
- `register_github_user(...)`, `login_via_oauth(...)`
- `request(actor, method, path, **kwargs)`
- `web_get(actor, path, **kwargs)`
- `open_ws(actor, workspace_id, branch="main", token=None, headers=None, queue_size=64)`
- `open_sse(actor, workspace_id, branch="main", token=None, headers=None)`
- `publish_mutation(...)`, `publish_invalidation(...)`
- `seed_conflict(...)`, `set_member_role(...)`, `delete_user(...)`, `preseed_user_without_github_id(...)`
- `set_fault(...)`, `get_sanitized_logs()`, `get_byok_db_record(...)`, `get_stream_events()`, `get_redis_branch_version(...)`, `get_upstream_captures()`
- `mint_forged_jwt(kind, ...)`, `mint_valid_jwt(...)`
