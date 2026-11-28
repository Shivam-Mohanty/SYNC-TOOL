"use client";

import * as React from "react";
import {
  Background,
  Controls,
  MarkerType,
  MiniMap,
  ReactFlow,
  ReactFlowProvider,
  type Edge,
} from "@xyflow/react";
import { EDGE_TYPE_META, NODE_TYPE_META } from "@/lib/utils";
import { filterGraphData, useGraphStore } from "@/stores/graph-store";
import { usePresenceStore } from "@/stores/presence-store";
import { useRealtimeClient } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";
import { knowledgeNodeTypes, type KnowledgeFlowNode } from "./CustomNodes";
import { layoutGraphNodes } from "./layout";
import { PresenceOverlay } from "./PresenceOverlay";

function KnowledgeGraphInner() {
  const nodes = useGraphStore((s) => s.nodes);
  const edges = useGraphStore((s) => s.edges);
  const conflicts = useGraphStore((s) => s.conflicts);
  const selectedNodeId = useGraphStore((s) => s.selectedNodeId);
  const nodeTypeFilters = useGraphStore((s) => s.nodeTypeFilters);
  const searchQuery = useGraphStore((s) => s.searchQuery);
  const filterActive = useGraphStore((s) => s.filterActive);
  const loading = useGraphStore((s) => s.loading);
  const error = useGraphStore((s) => s.error);
  const setSelectedNodeId = useGraphStore((s) => s.setSelectedNodeId);
  const resetFilters = useGraphStore((s) => s.resetFilters);

  const collaborators = usePresenceStore((s) => s.collaborators);
  const realtimeClient = useRealtimeClient();
  const containerRef = React.useRef<HTMLDivElement | null>(null);

  const conflictEntitySet = React.useMemo(() => {
    const ids = new Set<string>();
    for (const conflict of conflicts) {
      for (const entityId of conflict.entity_ids) {
        ids.add(entityId);
      }
    }
    return ids;
  }, [conflicts]);

  const focusedUsersByNode = React.useMemo(() => {
    const map = new Map<string, string[]>();
    for (const collab of Object.values(collaborators)) {
      if (!collab.focused_node_id) continue;
      const list = map.get(collab.focused_node_id) ?? [];
      list.push(collab.login);
      map.set(collab.focused_node_id, list);
    }
    return map;
  }, [collaborators]);

  const { nodes: visibleNodes, edges: visibleEdges } = React.useMemo(
    () =>
      filterGraphData(
        nodes,
        edges,
        nodeTypeFilters,
        searchQuery,
        filterActive,
      ),
    [nodes, edges, nodeTypeFilters, searchQuery, filterActive],
  );

  const positions = React.useMemo(
    () => layoutGraphNodes(visibleNodes, visibleEdges),
    [visibleNodes, visibleEdges],
  );

  const flowNodes = React.useMemo<KnowledgeFlowNode[]>(
    () =>
      visibleNodes.map((node) => ({
        id: node.id,
        type: node.node_type,
        position: positions[node.id] ?? { x: 60, y: 60 },
        data: {
          node,
          selected: selectedNodeId === node.id,
          hasConflict: conflictEntitySet.has(node.id),
          focusedBy: focusedUsersByNode.get(node.id) ?? [],
        },
      })),
    [
      visibleNodes,
      positions,
      selectedNodeId,
      conflictEntitySet,
      focusedUsersByNode,
    ],
  );

  const flowEdges = React.useMemo<Edge[]>(
    () =>
      visibleEdges.map((edge) => {
        const meta = EDGE_TYPE_META[edge.edge_type] ?? {
          stroke: "#64748b",
          label: edge.edge_type,
        };
        return {
          id: edge.id,
          source: edge.source,
          target: edge.target,
          label: meta.label,
          animated: edge.edge_type === "BLOCKS",
          style: { stroke: meta.stroke, strokeWidth: 1.75 },
          labelStyle: { fill: "#cbd5e1", fontSize: 10, fontWeight: 600 },
          labelBgStyle: { fill: "#0f172a", fillOpacity: 0.85 },
          markerEnd: {
            type: MarkerType.ArrowClosed,
            color: meta.stroke,
          },
        };
      }),
    [visibleEdges],
  );

  const handleMouseMove = (e: React.MouseEvent<HTMLDivElement>) => {
    if (!realtimeClient || !containerRef.current) return;
    const rect = containerRef.current.getBoundingClientRect();
    const x = Math.round(e.clientX - rect.left);
    const y = Math.round(e.clientY - rect.top);
    realtimeClient.sendCursorMove(x, y, selectedNodeId);
  };

  return (
    <div
      ref={containerRef}
      onMouseMove={handleMouseMove}
      data-testid="knowledge-graph-canvas"
      className="relative flex-1 bg-slate-950"
    >
      {error && (
        <div
          role="alert"
          className="absolute left-4 top-4 z-30 rounded-md border border-rose-500/40 bg-rose-950/90 px-3 py-2 text-xs text-rose-200"
        >
          {error}
        </div>
      )}

      {loading && nodes.length === 0 && (
        <div className="absolute inset-0 z-10 flex items-center justify-center text-xs text-slate-400">
          Loading knowledge graph...
        </div>
      )}

      {!loading && nodes.length === 0 && !error && (
        <div className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-2 text-center text-xs text-slate-400">
          <p className="text-sm font-medium text-slate-300">
            No knowledge graph nodes on this branch yet.
          </p>
          <p>Ingest a transcript, RFC, or design doc to populate the graph.</p>
        </div>
      )}

      {nodes.length > 0 && visibleNodes.length === 0 && (
        <div
          data-testid="empty-filter-state"
          className="absolute inset-0 z-20 flex flex-col items-center justify-center gap-3 bg-slate-950/80 text-center"
        >
          <p className="text-sm font-medium text-slate-200">
            No nodes match the current filters.
          </p>
          <Button size="sm" variant="outline" onClick={resetFilters}>
            Reset Filters
          </Button>
        </div>
      )}

      <div className="h-full w-full min-h-[480px]">
        <ReactFlow
          nodes={flowNodes}
          edges={flowEdges}
          nodeTypes={knowledgeNodeTypes}
          fitView
          minZoom={0.2}
          maxZoom={2}
          onNodeClick={(_, node) => {
            setSelectedNodeId(node.id);
            realtimeClient?.sendCursorMove(
              Math.round(node.position.x),
              Math.round(node.position.y),
              node.id,
            );
          }}
          onPaneClick={() => setSelectedNodeId(null)}
        >
          <Background color="#1e293b" gap={20} />
          <Controls />
          <MiniMap
            pannable
            zoomable
            nodeColor={(node) => {
              const type = node.type as keyof typeof NODE_TYPE_META | undefined;
              return (type && NODE_TYPE_META[type]?.dotColor) || "#64748b";
            }}
            className="!bg-slate-900 !border !border-slate-800"
          />
        </ReactFlow>
      </div>

      <PresenceOverlay nodes={nodes} />
    </div>
  );
}

export function KnowledgeGraphCanvas() {
  return (
    <ReactFlowProvider>
      <KnowledgeGraphInner />
    </ReactFlowProvider>
  );
}
