"use client";

import * as React from "react";
import { Activity, Clock, Database, Radio } from "lucide-react";
import { formatTimestamp } from "@/lib/utils";
import { useGraphStore } from "@/stores/graph-store";
import { usePresenceStore } from "@/stores/presence-store";
import { Badge } from "@/components/ui/badge";

export function TimelineBar() {
  const commits = useGraphStore((s) => s.commits);
  const mutationVersion = useGraphStore((s) => s.mutationVersion);
  const cacheVersion = useGraphStore((s) => s.cacheVersion);
  const connectionMode = usePresenceStore((s) => s.connectionMode);

  const latestCommit = commits[0] ?? null;
  const cacheSynced = cacheVersion >= mutationVersion;

  const modeBadge = (() => {
    switch (connectionMode) {
      case "ws":
        return { label: "WS Live", variant: "success" as const };
      case "sse":
        return { label: "SSE Fallback", variant: "warning" as const };
      case "connecting":
        return { label: "Connecting", variant: "info" as const };
      default:
        return { label: "Offline", variant: "default" as const };
    }
  })();

  return (
    <footer
      aria-label="Timeline bar"
      className="flex flex-wrap items-center justify-between gap-3 border-t border-slate-800 bg-slate-950 px-4 py-2 text-xs text-slate-300"
    >
      <div className="flex flex-wrap items-center gap-4">
        <div className="flex items-center gap-1.5 font-medium text-slate-200">
          <Clock className="h-3.5 w-3.5 text-sky-400" />
          <span>TIMELINE</span>
        </div>
        {latestCommit ? (
          <div className="flex items-center gap-2 text-slate-300">
            <span className="font-mono text-sky-300">
              Commit #{latestCommit.mutation_version}
            </span>
            <span className="text-slate-500">•</span>
            <span>
              +{latestCommit.nodes_written} nodes / +{latestCommit.edges_written}{" "}
              edges
            </span>
            <span className="text-slate-500">•</span>
            <span className="text-slate-400">
              {formatTimestamp(latestCommit.created_at)}
            </span>
          </div>
        ) : (
          <span className="text-slate-500">No commits recorded yet</span>
        )}
      </div>

      <div className="flex flex-wrap items-center gap-3">
        <span className="inline-flex items-center gap-1 font-mono text-slate-300">
          <Activity className="h-3.5 w-3.5 text-emerald-400" />
          Version: v{mutationVersion}
        </span>

        <span className="inline-flex items-center gap-1 font-mono text-slate-300">
          <Database className="h-3.5 w-3.5 text-violet-400" />
          Cache: v{cacheVersion} ({cacheSynced ? "Synced" : "Stale"})
        </span>

        <Badge variant={modeBadge.variant} className="gap-1 font-mono">
          <Radio className="h-3 w-3" />
          <span>{modeBadge.label}</span>
        </Badge>
      </div>
    </footer>
  );
}
