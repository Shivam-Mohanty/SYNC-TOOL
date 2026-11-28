"use client";

import * as React from "react";
import {
  Handle,
  Position,
  type Node,
  type NodeProps,
  type NodeTypes,
} from "@xyflow/react";
import {
  AlertTriangle,
  Box,
  CheckSquare,
  Compass,
  ShieldCheck,
} from "lucide-react";
import type { GraphNodeData, NodeType } from "@/lib/types";
import { NODE_TYPE_META, cn } from "@/lib/utils";

export interface KnowledgeFlowNodeData extends Record<string, unknown> {
  node: GraphNodeData;
  selected: boolean;
  hasConflict: boolean;
  focusedBy: string[];
}

export type KnowledgeFlowNode = Node<KnowledgeFlowNodeData, NodeType>;

const NODE_ICONS: Record<NodeType, React.ComponentType<{ className?: string }>> =
  {
    Component: Box,
    Decision: Compass,
    Constraint: ShieldCheck,
    Task: CheckSquare,
  };

function KnowledgeNodeCard({ data }: NodeProps) {
  const { node, selected, hasConflict, focusedBy } =
    data as KnowledgeFlowNodeData;
  const meta = NODE_TYPE_META[node.node_type] ?? NODE_TYPE_META.Component;
  const Icon = NODE_ICONS[node.node_type] ?? Box;

  return (
    <div
      data-testid={`graph-node-${node.id}`}
      className={cn(
        "w-[240px] rounded-lg border bg-slate-900/95 p-3 text-left shadow-md transition-all",
        meta.borderClass,
        selected && "ring-2 ring-sky-400 ring-offset-2 ring-offset-slate-950",
        hasConflict && "border-amber-400",
      )}
    >
      <Handle
        type="target"
        position={Position.Left}
        className="!h-2.5 !w-2.5 !border-slate-900 !bg-slate-400"
      />

      <div className="mb-1.5 flex items-center justify-between gap-1.5">
        <span
          className={cn(
            "inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wide",
            meta.badgeClass,
          )}
        >
          <Icon className="h-3 w-3" />
          {meta.label}
        </span>
        <div className="flex items-center gap-1">
          {hasConflict && (
            <span
              title="Pending conflict affects this node"
              className="inline-flex items-center gap-0.5 rounded bg-amber-500/20 px-1 py-0.5 text-[10px] font-medium text-amber-300"
            >
              <AlertTriangle className="h-3 w-3" />
              Conflict
            </span>
          )}
          <span className="font-mono text-[10px] text-slate-400">
            v{node.mutation_version}
          </span>
        </div>
      </div>

      <div className="truncate text-sm font-semibold text-slate-100">
        {node.name}
      </div>
      <div className="truncate font-mono text-[11px] text-slate-400">
        {node.id}
      </div>
      <p className="mt-1.5 line-clamp-2 text-xs text-slate-300">
        {node.description}
      </p>

      {focusedBy.length > 0 && (
        <div className="mt-2 flex flex-wrap gap-1 border-t border-slate-800 pt-1.5">
          {focusedBy.map((login) => (
            <span
              key={login}
              className="rounded-full bg-sky-500/20 px-2 py-0.5 text-[10px] font-medium text-sky-300"
            >
              @{login}
            </span>
          ))}
        </div>
      )}

      <Handle
        type="source"
        position={Position.Right}
        className="!h-2.5 !w-2.5 !border-slate-900 !bg-sky-400"
      />
    </div>
  );
}

export const knowledgeNodeTypes: NodeTypes = {
  Component: KnowledgeNodeCard,
  Decision: KnowledgeNodeCard,
  Constraint: KnowledgeNodeCard,
  Task: KnowledgeNodeCard,
};
