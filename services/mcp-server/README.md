# SYNC TOOL Read-Only MCP Server (Mode A)

Exposes the team knowledge graph to Cursor, VS Code, Windsurf, and Claude Code over MCP (`stdio` or `streamable-http`). Postgres sessions run with `default_transaction_read_only=on`.

## Tools
- `get_workspace_context` — token-budgeted Markdown blueprint of active constraints, decisions, components, tasks, relations, and pending conflicts.
- `query_knowledge_graph` — Hybrid GraphRAG search (`pgvector` k-NN + cross-encoder re-rank + AGE 2-hop expansion + Redis semantic cache).
- `get_task_spec` — task summary, prerequisites (`DEPENDS_ON`), blockers (`BLOCKS`), constraints (`CONSTRAINED_BY`), decisions (`DECIDED_IN`), and touching conflicts.
- `list_active_conflicts` — pending conflict diffs awaiting human sign-off on the branch.

## IDE Config (`stdio`)

```json
{
  "mcpServers": {
    "sync-tool": {
      "command": "python",
      "args": ["services/mcp-server/server.py"],
      "env": {
        "DATABASE_URL": "postgresql://postgres:postgres@localhost:5432/sync_tool",
        "REDIS_URL": "redis://localhost:6379/0",
        "SYNC_WORKSPACE_ID": "<workspace-uuid>",
        "SYNC_BRANCH_ID": "<branch-uuid>",
        "SYNC_ORG_ID": "<org-id>"
      }
    }
  }
}
```

## Streamable HTTP Transport

```bash
python services/mcp-server/server.py --transport streamable-http --port 8090
```

## Standalone Markdown Export (Mode B)

```bash
python -m services.worker.src.export.blueprint --workspace <workspace-uuid> --branch <branch-uuid> --budget 2000
```

