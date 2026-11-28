"use client";

import * as React from "react";
import { RealtimeClient } from "@/lib/ws";
import { useGraphStore } from "@/stores/graph-store";
import { usePresenceStore } from "@/stores/presence-store";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { AuthGuard } from "./AuthGuard";
import { TimelineBar } from "./TimelineBar";
import { TopHeader } from "./TopHeader";

export const RealtimeContext = React.createContext<RealtimeClient | null>(null);

export function useRealtimeClient(): RealtimeClient | null {
  return React.useContext(RealtimeContext);
}

export function AppShell({ children }: { children: React.ReactNode }) {
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const activeBranchName = useWorkspaceStore((s) => s.activeBranchName);
  const branchesReadyForWsId = useWorkspaceStore((s) => s.branchesReadyForWsId);
  const updateBranchVersion = useWorkspaceStore((s) => s.updateBranchVersion);

  const loadGraph = useGraphStore((s) => s.loadGraph);
  const loadConflicts = useGraphStore((s) => s.loadConflicts);
  const bumpCacheVersion = useGraphStore((s) => s.bumpCacheVersion);

  const setConnectionMode = usePresenceStore((s) => s.setConnectionMode);
  const applyRealtimeEvent = usePresenceStore((s) => s.applyRealtimeEvent);
  const resetPresence = usePresenceStore((s) => s.reset);

  const [client, setClient] = React.useState<RealtimeClient | null>(null);

  React.useEffect(() => {
    if (
      !activeWorkspaceId ||
      !activeBranchName ||
      branchesReadyForWsId !== activeWorkspaceId
    ) {
      setClient(null);
      resetPresence();
      return;
    }

    void loadGraph(activeWorkspaceId, activeBranchName);
    void loadConflicts(activeWorkspaceId, activeBranchName);

    const rt = new RealtimeClient({
      workspaceId: activeWorkspaceId,
      branch: activeBranchName,
      onModeChange: (mode) => setConnectionMode(mode),
      onEvent: (event) => {
        applyRealtimeEvent(event);
        if (event.type === "MUTATION_COMMITTED") {
          updateBranchVersion(activeBranchName, event.mutation_version);
          void loadGraph(activeWorkspaceId, activeBranchName);
          void loadConflicts(activeWorkspaceId, activeBranchName);
        } else if (event.type === "BRANCH_CACHE_INVALIDATED") {
          bumpCacheVersion(event.mutation_version);
          void loadGraph(activeWorkspaceId, activeBranchName);
        }
      },
    });

    setClient(rt);
    rt.connect();

    return () => {
      rt.disconnect();
      setClient(null);
      resetPresence();
    };
  }, [
    activeWorkspaceId,
    activeBranchName,
    branchesReadyForWsId,
    loadGraph,
    loadConflicts,
    bumpCacheVersion,
    updateBranchVersion,
    setConnectionMode,
    applyRealtimeEvent,
    resetPresence,
  ]);

  return (
    <AuthGuard>
      <RealtimeContext.Provider value={client}>
        <div className="flex min-h-screen flex-col bg-slate-950 text-slate-100">
          <TopHeader />
          <main className="flex flex-1 flex-col overflow-hidden">{children}</main>
          <TimelineBar />
        </div>
      </RealtimeContext.Provider>
    </AuthGuard>
  );
}
