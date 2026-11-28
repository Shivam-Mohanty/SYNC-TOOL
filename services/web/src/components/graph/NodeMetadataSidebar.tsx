"use client";

import * as React from "react";
import { ArrowRight, Info } from "lucide-react";
import { NODE_TYPE_META } from "@/lib/utils";
import { useGraphStore } from "@/stores/graph-store";
import { Badge } from "@/components/ui/badge";
import { BlueprintDrawer } from "./BlueprintDrawer";
import { ConflictQuickPanel } from "./ConflictQuickPanel";
import { QueenQueryPanel } from "./QueenQueryPanel";

export function NodeMetadataSidebar() {
  const nodes = useGraphStore((s) => s.nodes);
  const edges = useGraphStore((s) => s.edges);
  const conflicts = useGraphStore((s) => s.conflicts);
  const selectedNodeId = useGraphStore((s) => s.selectedNodeId);

  const selectedNode = React.useMemo(
    () => nodes.find((n) => n.id === selectedNodeId) ?? null,
    [nodes, selectedNodeId],
  );

  const incomingEdges = React.useMemo(
    () =>
      selectedNode ? edges.filter((e) => e.target === selectedNode.id) : [],
    [edges, selectedNode],
  );

  const outgoingEdges = React.useMemo(
    () =>
      selectedNode ? edges.filter((e) => e.source === selectedNode.id) : [],
    [edges, selectedNode],
  );

  const nodeConflicts = React.useMemo(
    () =>
      selectedNode
        ? conflicts.filter((c) => c.entity_ids.includes(selectedNode.id))
        : [],
    [conflicts, selectedNode],
  );

  return (
    <aside
      aria-label="Node metadata and tools"
      className="flex w-80 shrink-0 flex-col gap-3 overflow-y-auto border-l border-slate-800 bg-slate-950/90 p-4"
    >
      <section className="rounded-md border border-slate-800 bg-slate-900/70 p-3">
        <div className="mb-2 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-slate-200">
          <Info className="h-3.5 w-3.5 text-sky-400" />
          <span>Node Metadata</span>
        </div>

        {!selectedNode ? (
          <p className="text-xs text-slate-500">
            Select a node on the canvas to inspect its slug, description,
            mutation version, and relationships.
          </p>
        ) : (
          <div data-testid="selected-node-details" className="space-y-2.5 text-xs">
            <div className="flex items-center justify-between gap-2">
              <span
                className={`rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase ${
                  NODE_TYPE_META[selectedNode.node_type]?.badgeClass ?? ""
                }`}
              >
                {selectedNode.node_type}
              </span>
              <span className="font-mono text-[11px] text-slate-400">
                v{selectedNode.mutation_version}
              </span>
            </div>

            <div>
              <div className="text-sm font-semibold text-slate-100">
                {selectedNode.name}
              </div>
              <div className="font-mono text-[11px] text-sky-300">
                {selectedNode.id}
              </div>
            </div>

            <p className="text-slate-300">{selectedNode.description}</p>

            {nodeConflicts.length > 0 && (
              <div className="rounded border border-amber-500/40 bg-amber-950/30 p-2">
                <div className="mb-1 text-[10px] font-semibold uppercase text-amber-300">
                  Touching Pending Conflicts ({nodeConflicts.length})
                </div>
                {nodeConflicts.map((c) => (
                  <div key={c.id} className="text-[11px] text-amber-200">
                    {c.conflict_type} (base v{c.base_version})
                  </div>
                ))}
              </div>
            )}

            <div className="space-y-1.5 border-t border-slate-800 pt-2">
              <div className="text-[11px] font-semibold text-slate-400">
                Outgoing ({outgoingEdges.length})
              </div>
              {outgoingEdges.length === 0 ? (
                <div className="text-[11px] text-slate-500">None</div>
              ) : (
                outgoingEdges.map((edge) => (
                  <div
                    key={edge.id}
                    className="flex items-center gap-1 text-[11px] text-slate-300"
                  >
                    <Badge variant="outline" className="text-[10px]">
                      {edge.edge_type}
                    </Badge>
                    <ArrowRight className="h-3 w-3 text-slate-500" />
                    <span className="truncate font-mono">{edge.target}</span>
                  </div>
                ))
              )}

              <div className="pt-1 text-[11px] font-semibold text-slate-400">
                Incoming ({incomingEdges.length})
              </div>
              {incomingEdges.length === 0 ? (
                <div className="text-[11px] text-slate-500">None</div>
              ) : (
                incomingEdges.map((edge) => (
                  <div
                    key={edge.id}
                    className="flex items-center gap-1 text-[11px] text-slate-300"
                  >
                    <span className="truncate font-mono">{edge.source}</span>
                    <ArrowRight className="h-3 w-3 text-slate-500" />
                    <Badge variant="outline" className="text-[10px]">
                      {edge.edge_type}
                    </Badge>
                  </div>
                ))
              )}
            </div>
          </div>
        )}
      </section>

      <ConflictQuickPanel />
      <QueenQueryPanel />
      <BlueprintDrawer />
    </aside>
  );
}
