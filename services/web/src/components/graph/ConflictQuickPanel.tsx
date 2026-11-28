"use client";

import * as React from "react";
import Link from "next/link";
import { AlertTriangle, Check, ExternalLink, X } from "lucide-react";
import { ApiError, api } from "@/lib/api";
import type { ConflictExisting, ConflictItem } from "@/lib/types";
import { hasRole } from "@/lib/utils";
import { useGraphStore } from "@/stores/graph-store";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";

export function formatConflictExistingLines(
  conflict: ConflictItem,
): string[] {
  const existing: ConflictExisting = conflict.existing;
  if ("path" in existing) {
    return [
      `Edge Type: ${existing.edge_type}`,
      `Cycle Path: ${existing.path.join(" -> ")}`,
    ];
  }
  if ("constraint_id" in existing) {
    return [
      `Constraint ID: ${existing.constraint_id}`,
      `Description: ${existing.description}`,
    ];
  }
  return [
    `Node Type: ${existing.node_type}`,
    `Description: ${existing.description}`,
  ];
}

export function ConflictQuickPanel() {
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const activeBranchName = useWorkspaceStore((s) => s.activeBranchName);
  const workspaces = useWorkspaceStore((s) => s.workspaces);

  const conflicts = useGraphStore((s) => s.conflicts);
  const mutationVersion = useGraphStore((s) => s.mutationVersion);
  const loadGraph = useGraphStore((s) => s.loadGraph);
  const loadConflicts = useGraphStore((s) => s.loadConflicts);

  const [busyId, setBusyId] = React.useState<string | null>(null);
  const [feedback, setFeedback] = React.useState<string | null>(null);

  const activeRole =
    workspaces.find((w) => w.id === activeWorkspaceId)?.role ?? null;
  const isAdmin = hasRole(activeRole, "admin");
  const topConflict = conflicts[0] ?? null;

  const handleAction = async (
    action: "approve" | "reject",
    conflictId: string,
  ) => {
    if (!activeWorkspaceId || !activeBranchName) return;
    setBusyId(conflictId);
    setFeedback(null);
    try {
      if (action === "approve") {
        await api.approveConflict(
          activeWorkspaceId,
          activeBranchName,
          conflictId,
        );
        setFeedback("Conflict approved and committed.");
      } else {
        await api.rejectConflict(
          activeWorkspaceId,
          activeBranchName,
          conflictId,
        );
        setFeedback("Conflict rejected.");
      }
      await Promise.all([
        loadGraph(activeWorkspaceId, activeBranchName),
        loadConflicts(activeWorkspaceId, activeBranchName),
      ]);
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setFeedback(err.message || "Conflict already resolved.");
        await Promise.all([
          loadGraph(activeWorkspaceId, activeBranchName),
          loadConflicts(activeWorkspaceId, activeBranchName),
        ]);
      } else {
        setFeedback(
          err instanceof ApiError ? err.message : "Failed to update conflict.",
        );
      }
    } finally {
      setBusyId(null);
    }
  };

  return (
    <section className="rounded-md border border-slate-800 bg-slate-900/70 p-3">
      <div className="mb-2 flex items-center justify-between">
        <div className="flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-slate-200">
          <AlertTriangle className="h-3.5 w-3.5 text-amber-400" />
          <span>Context Diff</span>
        </div>
        <Link
          href="/conflicts"
          className="inline-flex items-center gap-1 text-[11px] font-medium text-sky-400 hover:text-sky-300"
        >
          <span>All ({conflicts.length})</span>
          <ExternalLink className="h-3 w-3" />
        </Link>
      </div>

      {feedback && (
        <p className="mb-2 rounded border border-slate-700 bg-slate-950 px-2 py-1 text-[11px] text-slate-200">
          {feedback}
        </p>
      )}

      {!topConflict ? (
        <p className="text-xs text-slate-500">
          No pending conflicts on this branch.
        </p>
      ) : (
        <div className="space-y-2 text-xs">
          <div className="flex flex-wrap items-center justify-between gap-1">
            <Badge variant="warning">{topConflict.conflict_type}</Badge>
            <span className="font-mono text-[10px] text-slate-400">
              base v{topConflict.base_version}
              {mutationVersion > topConflict.base_version &&
                ` (${mutationVersion - topConflict.base_version} behind)`}
            </span>
          </div>

          <div className="rounded border border-rose-500/30 bg-rose-950/30 p-2">
            <div className="mb-1 text-[10px] font-semibold uppercase text-rose-300">
              - was
            </div>
            {formatConflictExistingLines(topConflict).map((line) => (
              <p key={line} className="break-words text-[11px] text-rose-100">
                {line}
              </p>
            ))}
          </div>

          <div className="rounded border border-emerald-500/30 bg-emerald-950/30 p-2">
            <div className="mb-1 text-[10px] font-semibold uppercase text-emerald-300">
              + now
            </div>
            {(topConflict.proposed?.nodes ?? []).map((n) => (
              <p key={n.id} className="break-words text-[11px] text-emerald-100">
                [{n.node_type}] {n.name}: {n.summary}
              </p>
            ))}
            {(topConflict.proposed?.edges ?? []).map((e, idx) => (
              <p
                key={`${e.source_id}-${e.edge_type}-${e.target_id}-${idx}`}
                className="font-mono text-[11px] text-emerald-200"
              >
                {e.source_id} --{e.edge_type}--&gt; {e.target_id}
              </p>
            ))}
          </div>

          <div className="flex gap-2">
            <Button
              size="sm"
              variant="default"
              disabled={!isAdmin || busyId === topConflict.id}
              title={isAdmin ? "Approve merge" : "Admin role required"}
              onClick={() => void handleAction("approve", topConflict.id)}
              className="flex-1"
            >
              <Check className="h-3.5 w-3.5" />
              <span>Approve</span>
            </Button>
            <Button
              size="sm"
              variant="destructive"
              disabled={!isAdmin || busyId === topConflict.id}
              title={isAdmin ? "Reject proposal" : "Admin role required"}
              onClick={() => void handleAction("reject", topConflict.id)}
              className="flex-1"
            >
              <X className="h-3.5 w-3.5" />
              <span>Reject</span>
            </Button>
          </div>
        </div>
      )}
    </section>
  );
}
