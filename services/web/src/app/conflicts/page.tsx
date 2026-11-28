"use client";

import * as React from "react";
import { RefreshCw, ShieldAlert } from "lucide-react";
import { useGraphStore } from "@/stores/graph-store";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { ConflictActions } from "@/components/conflicts/ConflictActions";
import { ConflictDiffViewer } from "@/components/conflicts/ConflictDiffViewer";
import { ConflictList } from "@/components/conflicts/ConflictList";
import { AppShell } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";

export default function ConflictsPage() {
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const activeBranchName = useWorkspaceStore((s) => s.activeBranchName);
  const workspaces = useWorkspaceStore((s) => s.workspaces);

  const conflicts = useGraphStore((s) => s.conflicts);
  const mutationVersion = useGraphStore((s) => s.mutationVersion);
  const conflictsLoading = useGraphStore((s) => s.conflictsLoading);
  const loadConflicts = useGraphStore((s) => s.loadConflicts);
  const loadGraph = useGraphStore((s) => s.loadGraph);

  const [selectedId, setSelectedId] = React.useState<string | null>(null);
  const [statusMessage, setStatusMessage] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (conflicts.length === 0) {
      setSelectedId(null);
      return;
    }
    if (!selectedId || !conflicts.some((c) => c.id === selectedId)) {
      setSelectedId(conflicts[0].id);
    }
  }, [conflicts, selectedId]);

  const activeRole =
    workspaces.find((w) => w.id === activeWorkspaceId)?.role ?? null;
  const selectedConflict =
    conflicts.find((c) => c.id === selectedId) ?? null;

  const handleRefresh = async () => {
    if (!activeWorkspaceId || !activeBranchName) return;
    await Promise.all([
      loadGraph(activeWorkspaceId, activeBranchName),
      loadConflicts(activeWorkspaceId, activeBranchName),
    ]);
  };

  const handleResolved = async (message: string) => {
    setStatusMessage(message);
    await handleRefresh();
  };

  return (
    <AppShell>
      <div className="mx-auto flex w-full max-w-7xl flex-1 flex-col gap-4 p-6">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h1 className="flex items-center gap-2 text-lg font-semibold text-slate-100">
              <ShieldAlert className="h-5 w-5 text-amber-400" />
              <span>Conflict Resolution Dashboard</span>
            </h1>
            <p className="text-xs text-slate-400">
              Review pending slug collisions, dependency cycles, and constraint
              contradictions on{" "}
              <code className="text-sky-300">{activeBranchName}</code>.
            </p>
          </div>
          <Button
            size="sm"
            variant="outline"
            disabled={conflictsLoading || !activeWorkspaceId}
            onClick={() => void handleRefresh()}
          >
            <RefreshCw className="h-3.5 w-3.5" />
            <span>Refresh</span>
          </Button>
        </div>

        {statusMessage && (
          <div
            role="status"
            className="rounded-md border border-emerald-500/40 bg-emerald-950/35 px-3 py-2 text-xs text-emerald-200"
          >
            {statusMessage}
          </div>
        )}

        <div className="grid flex-1 gap-6 lg:grid-cols-12">
          <div className="lg:col-span-4">
            <ConflictList
              conflicts={conflicts}
              selectedId={selectedId}
              mutationVersion={mutationVersion}
              onSelect={setSelectedId}
            />
          </div>
          <div className="space-y-4 lg:col-span-8">
            <ConflictDiffViewer
              conflict={selectedConflict}
              mutationVersion={mutationVersion}
            />
            {selectedConflict && activeWorkspaceId && (
              <ConflictActions
                key={selectedConflict.id}
                workspaceId={activeWorkspaceId}
                branchName={activeBranchName}
                conflict={selectedConflict}
                role={activeRole}
                onResolved={handleResolved}
              />
            )}
          </div>
        </div>
      </div>
    </AppShell>
  );
}
