#!/usr/bin/env python3
"""
Idempotent backfill for per-branch Apache AGE vertices.

Splits any cross-branch edges (where a.branch_id != r.branch_id or b.branch_id != r.branch_id)
onto branch-local vertices keyed by (id, branch_id), sourcing metadata from entity_embeddings.
"""
import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Optional

import psycopg
from psycopg.rows import dict_row

_REPO_ROOT = str(Path(__file__).resolve().parents[2])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from services.worker.src.storage.graph import (
    safe_branch_id,
    safe_label,
    safe_name,
    safe_org_id,
    safe_slug,
    safe_summary,
    use_age,
)


class _DryRunRollback(Exception):
    pass


def _decode(val):
    return json.loads(val) if val is not None else None


async def _lookup_node_meta(
    conn: psycopg.AsyncConnection,
    branch_id: str,
    node_id: str,
    labels_val,
    fallback_name: Optional[str],
    fallback_summary: Optional[str],
) -> tuple[str, str, str]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT node_type, name, description
            FROM entity_embeddings
            WHERE branch_id = %s AND graph_node_id = %s
            LIMIT 1;
            """,
            (branch_id, node_id),
        )
        row = await cur.fetchone()

    raw_label = row["node_type"] if row else (labels_val[0] if isinstance(labels_val, list) and labels_val else "Component")
    raw_name = (row["name"] if row else fallback_name) or node_id
    raw_summary = (row["description"] if row else fallback_summary) or ""
    return safe_label(raw_label), safe_name(raw_name), safe_summary(raw_summary)


async def backfill_graph(
    conn: psycopg.AsyncConnection,
    graph_name: str,
    dry_run: bool = False,
) -> dict:
    """Clones shared endpoint vertices onto each edge's branch_id in one transaction."""
    if not graph_name.startswith("workspace_graph_"):
        raise ValueError(f"Unexpected graph name: {graph_name!r}")
    safe_org_id(graph_name[len("workspace_graph_"):])

    cloned: set[tuple[str, str]] = set()
    edges_migrated = 0

    try:
        async with conn.transaction():
            await use_age(conn)
            cur = await conn.execute(f"""
                SELECT * FROM cypher('{graph_name}', $$
                    MATCH (a)-[r]->(b)
                    WHERE a.branch_id <> r.branch_id OR b.branch_id <> r.branch_id
                       OR a.branch_id IS NULL OR b.branch_id IS NULL
                    RETURN id(r), type(r), r.branch_id,
                           a.id, labels(a), a.name, a.summary,
                           b.id, labels(b), b.name, b.summary
                $$) AS (rid agtype, rtype agtype, r_br agtype,
                        a_id agtype, a_labels agtype, a_name agtype, a_summary agtype,
                        b_id agtype, b_labels agtype, b_name agtype, b_summary agtype);
            """)
            rows = await cur.fetchall()

            for row in rows:
                rid, rtype, r_br, a_id, a_labels, a_name, a_summary, b_id, b_labels, b_name, b_summary = (
                    _decode(x) for x in row
                )
                if not r_br or not a_id or not b_id:
                    continue

                branch_id = safe_branch_id(str(r_br))
                src = safe_slug(str(a_id))
                tgt = safe_slug(str(b_id))
                etype = safe_label(str(rtype))

                for nid, labels_val, v_name, v_summary in (
                    (src, a_labels, a_name, a_summary),
                    (tgt, b_labels, b_name, b_summary),
                ):
                    label, name, summary = await _lookup_node_meta(
                        conn, branch_id, nid, labels_val, v_name, v_summary
                    )
                    await conn.execute(f"""
                        SELECT * FROM cypher('{graph_name}', $$
                            MERGE (v:{label} {{id: '{nid}', branch_id: '{branch_id}'}})
                            SET v.name='{name}', v.summary='{summary}', v.updated_at=timestamp()
                            RETURN v
                        $$) AS (v agtype);
                    """)
                    cloned.add((branch_id, nid))

                await conn.execute(f"""
                    SELECT * FROM cypher('{graph_name}', $$
                        MATCH (a {{id:'{src}', branch_id:'{branch_id}'}}),
                              (b {{id:'{tgt}', branch_id:'{branch_id}'}})
                        MERGE (a)-[r:{etype} {{branch_id:'{branch_id}'}}]->(b)
                        RETURN r
                    $$) AS (r agtype);
                """)
                await conn.execute(f"""
                    SELECT * FROM cypher('{graph_name}', $$
                        MATCH ()-[r]->()
                        WHERE id(r) = {int(rid)}
                        DELETE r
                    $$) AS (d agtype);
                """)
                edges_migrated += 1

            if dry_run:
                raise _DryRunRollback()
    except _DryRunRollback:
        pass

    return {
        "graph": graph_name,
        "vertices_cloned": len(cloned),
        "edges_migrated": edges_migrated,
        "dry_run": dry_run,
    }


async def run_backfill(db_url: str, dry_run: bool = False) -> dict:
    conn = await psycopg.AsyncConnection.connect(db_url)
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT name FROM ag_catalog.ag_graph WHERE name LIKE 'workspace_graph_%' ORDER BY name;"
            )
            graphs = [r["name"] for r in await cur.fetchall()]

        total_vertices = 0
        total_edges = 0
        for gname in graphs:
            stats = await backfill_graph(conn, gname, dry_run=dry_run)
            total_vertices += stats["vertices_cloned"]
            total_edges += stats["edges_migrated"]
            print(json.dumps(stats))

        summary = {
            "graphs_scanned": len(graphs),
            "vertices_cloned": total_vertices,
            "edges_migrated": total_edges,
            "dry_run": dry_run,
        }
        print(json.dumps(summary))
        return summary
    finally:
        await conn.close()


def main() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    p = argparse.ArgumentParser(description="Backfill per-branch Apache AGE vertices.")
    p.add_argument(
        "--db-url",
        default=os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/sync_tool"),
    )
    p.add_argument("--dry-run", action="store_true", help="Inspect and roll back changes without committing")
    args = p.parse_args()
    asyncio.run(run_backfill(args.db_url, dry_run=args.dry_run))


if __name__ == "__main__":
    main()

