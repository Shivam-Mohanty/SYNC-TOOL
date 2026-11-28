"""
Mode B: Token-budgeted Markdown blueprint exporter for a workspace branch.

Shared by standalone CLI export and the Mode A read-only MCP `get_workspace_context` tool.
"""
import argparse
import asyncio
import json
import sys
from collections import defaultdict
from typing import Dict, List, Optional

import psycopg
from psycopg.rows import dict_row

from ..config import config as worker_config
from ..minimizer import AVG_CHARS_PER_TOKEN
from ..orchestration.conflicts import list_branch_conflicts
from ..storage.graph import graph_name_for, safe_branch_id, use_age

DEFAULT_TOKEN_BUDGET = 2000
MIN_TOKEN_BUDGET = 200
MAX_TOKEN_BUDGET = 32000
MAX_EDGES = 200

# Section priority: critical governance survives tight token budgets first.
SECTION_ORDER = (
    ("Constraint", "Constraints"),
    ("Decision", "Decisions"),
    ("Component", "Components"),
    ("Task", "Tasks"),
)


def _decode_agtype(val):
    return json.loads(val) if val is not None else None


async def fetch_branch_snapshot(
    conn: psycopg.AsyncConnection,
    workspace_id: str,
    branch_id: str,
    org_id: Optional[str] = None,
) -> dict:
    """Loads branch metadata, active entities, AGE edges, and pending conflicts."""
    safe_branch_id(branch_id)
    graph_name = graph_name_for(org_id or workspace_id)

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT name, mutation_version FROM branches WHERE id = %s AND workspace_id = %s;",
            (branch_id, workspace_id),
        )
        branch = await cur.fetchone()
        if not branch:
            raise ValueError(f"Branch not found: {branch_id}")

        await cur.execute(
            """
            SELECT graph_node_id AS id, node_type, name, description, mutation_version
            FROM entity_embeddings
            WHERE workspace_id = %s AND branch_id = %s
            ORDER BY node_type, name;
            """,
            (workspace_id, branch_id),
        )
        entities = await cur.fetchall()

    triples = []
    if entities:
        await use_age(conn)
        try:
            cur = await conn.execute(f"""
                SELECT * FROM cypher('{graph_name}', $$
                    MATCH (a)-[r]->(b)
                    WHERE r.branch_id = '{branch_id}' AND a.branch_id = '{branch_id}' AND b.branch_id = '{branch_id}'
                    RETURN a.id, a.name, type(r), b.id, b.name
                    LIMIT {MAX_EDGES}
                $$) AS (a_id agtype, a_name agtype, rel agtype, b_id agtype, b_name agtype);
            """)
            triples = sorted(
                {tuple(_decode_agtype(x) for x in row) for row in await cur.fetchall()},
                key=lambda t: tuple("" if x is None else str(x) for x in t),
            )
        except psycopg.Error as e:
            if "does not exist" not in str(e):
                raise

    conflicts = await list_branch_conflicts(conn, workspace_id, branch_id)
    return {
        "workspace_id": workspace_id,
        "branch_id": branch_id,
        "branch_name": branch["name"],
        "mutation_version": int(branch["mutation_version"]),
        "entities": entities,
        "triples": triples,
        "conflicts": conflicts,
    }


def render_blueprint(snapshot: dict, token_budget: int = DEFAULT_TOKEN_BUDGET) -> str:
    """Pure formatter: renders a branch snapshot into token-budgeted Markdown."""
    budget = max(MIN_TOKEN_BUDGET, min(int(token_budget), MAX_TOKEN_BUDGET))
    max_chars = budget * AVG_CHARS_PER_TOKEN

    header = (
        f"# Workspace Context Blueprint\n"
        f"- **Workspace**: `{snapshot['workspace_id']}`\n"
        f"- **Branch**: `{snapshot['branch_name']}` (`{snapshot['branch_id']}`) — `v{snapshot['mutation_version']}`"
    )
    entities = snapshot.get("entities") or []
    triples = snapshot.get("triples") or []
    conflicts = snapshot.get("conflicts") or []

    if not entities and not triples and not conflicts:
        return f"{header}\n\n_No architectural context recorded on this branch yet._"

    by_type: Dict[str, List[dict]] = defaultdict(list)
    for ent in entities:
        by_type[ent["node_type"]].append(ent)

    sections: List[tuple[str, List[str]]] = []
    if conflicts:
        sections.append((
            "## Pending Conflicts (Awaiting Human Sign-Off)",
            [
                f"- **{c['conflict_type']}** on `{', '.join(c['entity_ids'])}` (base `v{c['base_version']}`)"
                for c in conflicts
            ],
        ))
    for ntype, title in SECTION_ORDER:
        items = by_type.get(ntype)
        if items:
            sections.append((
                f"## {title}",
                [f"- **{e['name']}** (`{e['id']}`): {e['description']}" for e in items],
            ))
    if triples:
        sections.append((
            "## Relationships",
            [f"- ({an or a})-[{rel}]->({bn or b})" for a, an, rel, b, bn in triples],
        ))

    footer_reserve = 72  # room for "\n\n... (+N items omitted to fit X-token budget)"
    limit = max(len(header), max_chars - footer_reserve)
    out = [header]
    used = len(header)
    omitted = 0

    for heading, lines in sections:
        heading_block = f"\n\n{heading}"
        section_started = False
        for line in lines:
            addition = (f"{heading_block}\n{line}" if not section_started else f"\n{line}")
            if used + len(addition) <= limit:
                out.append(addition)
                used += len(addition)
                section_started = True
            else:
                omitted += 1

    if omitted:
        out.append(f"\n\n... (+{omitted} items omitted to fit {budget}-token budget)")
    return "".join(out)


async def export_blueprint(
    workspace_id: str,
    branch_id: str,
    org_id: Optional[str] = None,
    token_budget: int = DEFAULT_TOKEN_BUDGET,
    conn: Optional[psycopg.AsyncConnection] = None,
) -> str:
    """Exports a formatted, token-budgeted Markdown blueprint for one branch."""
    own_conn = conn is None
    if conn is None:
        conn = await psycopg.AsyncConnection.connect(
            worker_config.db_url,
            autocommit=True,
            options="-c default_transaction_read_only=on",
        )
    try:
        snapshot = await fetch_branch_snapshot(conn, workspace_id, branch_id, org_id=org_id)
        return render_blueprint(snapshot, token_budget=token_budget)
    finally:
        if own_conn:
            await conn.close()


def _cli() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    p = argparse.ArgumentParser(description="Export a SYNC TOOL branch as a Markdown blueprint.")
    p.add_argument("--workspace", required=True, help="Workspace UUID")
    p.add_argument("--branch", required=True, help="Branch UUID")
    p.add_argument("--org", default=None, help="Org ID (defaults to workspace UUID)")
    p.add_argument("--budget", type=int, default=DEFAULT_TOKEN_BUDGET, help="Token budget (default 2000)")
    p.add_argument("--out", default=None, help="Optional output file path (stdout if omitted)")
    args = p.parse_args()

    md = asyncio.run(export_blueprint(args.workspace, args.branch, org_id=args.org, token_budget=args.budget))
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(md + "\n")
    else:
        print(md)


if __name__ == "__main__":
    _cli()

